package ydbstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

var errManagedStorageFixture = errors.New("controlled managed storage error")

// Hold mutations only escape the pending maps on Commit. The fixture
// accepts the exact point-key SQL and has no access to a database server.
type managedHoldSQLFixture struct {
	quotaCapacitySQLFixture
	at, expires       time.Time
	bucket            uint32
	reservationID     domain.QuotaReservationID
	physicalKey       string
	slot, pendingSlot []driver.Value
	authorityReads    map[string]managedHoldAuthorityRead
	dispatch          *managedDispatchFixtureGraph
}

type managedHoldAuthorityRead struct {
	args []driver.Value
	row  []driver.Value
}

func (f *managedHoldSQLFixture) Connect(context.Context) (driver.Conn, error) { return f, nil }

func (f *managedHoldSQLFixture) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	tx, err := f.quotaCapacitySQLFixture.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	f.pendingSlot = append([]driver.Value(nil), f.slot...)
	if f.dispatch != nil {
		f.dispatch.pending = cloneLocalInstallationRows(f.dispatch.rows)
	}
	return managedHoldSQLTx{Tx: tx, owner: f}, nil
}

type managedHoldSQLTx struct {
	driver.Tx
	owner *managedHoldSQLFixture
}

func (tx managedHoldSQLTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	tx.owner.slot = append([]driver.Value(nil), tx.owner.pendingSlot...)
	if g := tx.owner.dispatch; g != nil {
		g.rows = cloneLocalInstallationRows(g.pending)
		if ack := g.firstCommitACK; ack != nil {
			g.firstCommitACK = nil
			return ack()
		}
	}
	return nil
}

func (f *managedHoldSQLFixture) QueryContext(ctx context.Context, statement string, args []driver.NamedValue) (driver.Rows, error) {
	if g := f.dispatch; g != nil && quotaCapacityFlat(statement) == "SELECT payload FROM dispatch_outbox WHERE tenant_id = $1 AND dispatch_outbox_id = $2" {
		// The ordinary dispatcher wake reads the committed row outside an
		// authority callback, not the snapshot staged by a previous call.
		if len(args) != 2 || args[0].Value != string(g.outbox.TenantID) || args[1].Value != string(g.outbox.ID) {
			return nil, errManagedStorageFixture
		}
		return &explanationFixtureRows{values: g.rows["outbox"]}, ctx.Err()
	}
	var row []driver.Value
	switch statement {
	case "SELECT CurrentUtcTimestamp()":
		row = []driver.Value{f.at}
	case admittedSnapshotMetadataSQL:
		g := f.dispatch
		if g == nil || g.outbox.ContextWindow == nil || len(args) != 4 || args[0].Value != string(g.run.TenantID) ||
			args[1].Value != string(g.run.SessionID) || args[2].Value != int64(g.outbox.ContextWindow.ThroughSequence) || args[3].Value != int64(16) {
			return nil, errManagedStorageFixture
		}
		f.queries++
		f.queriesThisTx++
		return &managedDispatchSnapshotRows{graph: g}, ctx.Err()
	case managedSlotReadSQLV2:
		if len(args) != 2 || args[0].Value != string(f.run.TenantID) || args[1].Value != f.physicalKey {
			return nil, errManagedStorageFixture
		}
		row = f.pendingSlot
	case managedExpiryReadSQLV2:
		if !f.matchesExpiryKey(args) {
			return nil, errManagedStorageFixture
		}
		row = f.pendingExpiry[quotaCapacityExpiryKey(args[0].Value, args[1].Value, args[2].Value, args[3].Value)]
	case quotaReservationStorageSQLV1:
		if f.dispatch == nil {
			return f.quotaCapacitySQLFixture.QueryContext(ctx, statement, args)
		}
		if len(args) != 2 || args[0].Value != string(f.run.TenantID) || args[1].Value != string(f.reservationID) {
			return nil, errManagedStorageFixture
		}
		row = f.pendingQuota
	default:
		if f.dispatch != nil {
			bounded, _, _ := ownedCanonicalJSONSelect(`SELECT payload FROM quota_reservations WHERE tenant_id=$1 AND quota_reservation_id=$2`)
			if statement == bounded {
				if len(args) != 2 || args[0].Value != string(f.run.TenantID) || args[1].Value != string(f.reservationID) {
					return nil, errManagedStorageFixture
				}
				f.queries++
				f.queriesThisTx++
				if len(f.pendingQuota) != 0 {
					row = f.pendingQuota[:1]
				}
				return &explanationFixtureRows{values: row}, ctx.Err()
			}
		}
		extra, ok := f.authorityReads[statement]
		if !ok && f.dispatch != nil {
			extra, ok = f.dispatch.lookup(statement)
		}
		if !ok {
			return f.quotaCapacitySQLFixture.QueryContext(ctx, statement, args)
		}
		actual := make([]driver.Value, len(args))
		for i := range args {
			actual[i] = args[i].Value
		}
		if !reflect.DeepEqual(actual, extra.args) {
			return nil, errManagedStorageFixture
		}
		row = extra.row
	}
	f.queries++
	f.queriesThisTx++
	return &explanationFixtureRows{values: row}, ctx.Err()
}

func (f *managedHoldSQLFixture) matchesExpiryKey(args []driver.NamedValue) bool {
	return len(args) >= 4 && args[0].Value == int64(f.bucket) && args[1].Value == f.expires &&
		args[2].Value == string(f.run.TenantID) && args[3].Value == string(f.reservationID)
}

func (f *managedHoldSQLFixture) ExecContext(ctx context.Context, statement string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.writes++
	if f.failWrite == f.writes {
		return nil, errManagedStorageFixture
	}
	values := make([]driver.Value, len(args))
	for i := range args {
		values[i] = args[i].Value
	}
	switch statement {
	case managedQuotaWriteSQLV2:
		if len(values) != 10 || values[0] != string(f.run.TenantID) || values[1] != string(f.reservationID) || values[2] != string(f.run.ID) || values[3] != "" {
			return nil, errManagedStorageFixture
		}
		f.pendingQuota = []driver.Value{values[9], values[1], values[0], values[2], values[3], values[4], values[5], values[6], values[7], values[8]}
	case managedExpiryWriteSQLV2:
		if len(values) != 10 || !f.matchesExpiryKey(args) || values[4] != string(f.run.ID) || values[5] != f.physicalKey || values[6] != nil || values[7] != nil || values[8] == nil || values[9] == nil {
			return nil, errManagedStorageFixture
		}
		f.pendingExpiry[quotaCapacityExpiryKey(values[0], values[1], values[2], values[3])] = values
	case managedExpiryDeleteSQLV2:
		if len(values) != 4 || !f.matchesExpiryKey(args) {
			return nil, errManagedStorageFixture
		}
		delete(f.pendingExpiry, quotaCapacityExpiryKey(values[0], values[1], values[2], values[3]))
	case managedSlotWriteSQLV2:
		if len(values) != 11 || values[0] != string(f.run.TenantID) || values[1] != f.physicalKey || values[7] != nil || values[8] != nil || values[9] == nil || values[10] == nil {
			return nil, errManagedStorageFixture
		}
		f.pendingSlot = values[2:]
	default:
		if f.dispatch != nil {
			return f.dispatch.write(statement, values)
		}
		return nil, errManagedStorageFixture
	}
	return driver.RowsAffected(1), nil
}

func newManagedHoldSQLFixture(t *testing.T) (*managedHoldSQLFixture, *Store, domain.QuotaReservation) {
	t.Helper()
	at := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	a := &domain.ManagedCapacityAssociationV1{Version: 1, TenantID: "managed-tenant", OwnerUserID: "owner", ResourceKind: domain.ProviderResourceAPIAccountV1, ResourceID: "resource"}
	run := domain.Run{TenantID: a.TenantID, ID: "run", SessionID: "session", TriggerEventID: "trigger", ManagedCapacityAssociation: a,
		Status: domain.RunQueued, IdempotencyKey: "managed-hold", CreatedAt: at, UpdatedAt: at}
	hold := domain.QuotaReservation{TenantID: a.TenantID, ID: "reservation", RunID: run.ID, ManagedCapacityAssociation: a,
		Status: domain.ReservationHeld, CapacityUnits: 1, HeldAt: at, UpdatedAt: at, ExpiresAt: at.Add(time.Minute)}
	physicalKey, err := a.CapacityKey()
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := ydbpartition.BucketV1(string(hold.ID))
	if err != nil {
		t.Fatal(err)
	}
	f := &managedHoldSQLFixture{
		quotaCapacitySQLFixture: quotaCapacitySQLFixture{run: run, expiry: make(map[string][]driver.Value)},
		at:                      at, expires: hold.ExpiresAt, bucket: bucket, reservationID: hold.ID, physicalKey: physicalKey,
	}
	db := sql.OpenDB(f)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return f, s, hold
}

func exerciseManagedHold(t *testing.T, s *Store, run domain.Run, hold domain.QuotaReservation, to domain.ReservationStatus) (bool, error) {
	t.Helper()
	var replay bool
	err := s.ownedAuthorityTx(t.Context(), func(ctx context.Context, q *ownedAuthorityQuery) error {
		m, err := newManagedCapacityHoldV2(ctx, q.canonicalState(s, run.TenantID), run, hold)
		if err != nil {
			return err
		}
		if to == domain.ReservationHeld {
			replay, err = m.reserve(ctx)
		} else {
			replay, err = m.release(ctx, to)
		}
		if err != nil {
			return err
		}
		wantStatements := 7 // clock, 3 point reads, 3 writes
		if replay {
			wantStatements = 4
		}
		if q.budget.callbacks != 1 || q.budget.statements != wantStatements || q.budget.bytes < 8 {
			t.Errorf("unexpected bounded graph: callbacks=%d statements=%d bytes=%d", q.budget.callbacks, q.budget.statements, q.budget.bytes)
		}
		return nil
	})
	return replay && err == nil, err
}

func TestManagedCapacityAtomicHoldAndReleaseReplay(t *testing.T) {
	for _, status := range []domain.ReservationStatus{domain.ReservationCommitted, domain.ReservationExpired, domain.ReservationReleased} {
		t.Run(string(status), func(t *testing.T) {
			f, s, hold := newManagedHoldSQLFixture(t)
			if replay, err := exerciseManagedHold(t, s, f.run, hold, domain.ReservationHeld); err != nil || replay || f.writes != 3 || f.commits != 1 ||
				len(f.expiry) != 1 || f.slot[0] != string(domain.SchedulerPressured) || f.quota[5] != string(domain.ReservationHeld) {
				t.Fatalf("fresh hold: err=%v replay=%t writes=%d commits=%d", err, replay, f.writes, f.commits)
			}
			originalQuota := append([]driver.Value(nil), f.quota...)
			f.at = hold.HeldAt.Add(time.Second)
			if replay, err := exerciseManagedHold(t, s, f.run, hold, domain.ReservationHeld); err != nil || !replay || f.writes != 3 || !reflect.DeepEqual(f.quota, originalQuota) {
				t.Fatalf("confirmed replay retimed or rewrote hold: err=%v replay=%t writes=%d", err, replay, f.writes)
			}
			f.at = hold.ExpiresAt
			run := f.run.Clone()
			switch status {
			case domain.ReservationCommitted:
				if err := run.Transition(domain.RunRunning, f.at); err != nil {
					t.Fatal(err)
				}
				if err := run.Transition(domain.RunSucceeded, f.at); err != nil {
					t.Fatal(err)
				}
			case domain.ReservationReleased:
				if err := run.Transition(domain.RunCancelled, f.at); err != nil {
					t.Fatal(err)
				}
			}
			if replay, err := exerciseManagedHold(t, s, run, hold, status); err != nil || replay || f.writes != 6 ||
				len(f.expiry) != 0 || f.slot[0] != string(domain.SchedulerReady) || f.slot[1] != "" || f.slot[2] != "" || f.quota[5] != string(status) {
				t.Fatalf("terminal or expiry transition: err=%v replay=%t writes=%d", err, replay, f.writes)
			}
			var settled domain.QuotaReservation
			if err := json.Unmarshal([]byte(f.quota[0].(string)), &settled); err != nil || settled.Status != status ||
				!settled.ExpiresAt.Equal(hold.ExpiresAt) || !settled.UpdatedAt.Equal(f.at) || *settled.ManagedCapacityAssociation != *hold.ManagedCapacityAssociation {
				t.Fatalf("transition rewrote original identity or expiry: %v", err)
			}
			f.at = f.at.Add(time.Second)
			if status == domain.ReservationExpired {
				if err := run.Transition(domain.RunQuotaBlocked, f.at); err != nil {
					t.Fatal(err)
				}
			}
			f.slot[0], f.slot[1], f.slot[2] = string(domain.SchedulerPressured), "new-holder", "new-reservation"
			before := append([]driver.Value(nil), f.slot...)
			if replay, err := exerciseManagedHold(t, s, run, hold, status); err != nil || !replay || f.writes != 6 || !reflect.DeepEqual(f.slot, before) {
				t.Fatalf("exact replay disturbed a new holder: err=%v replay=%t writes=%d", err, replay, f.writes)
			}
		})
	}
}

func TestManagedCapacityAtomicHoldRollbackAndConflict(t *testing.T) {
	for _, action := range []domain.ReservationStatus{domain.ReservationHeld, domain.ReservationExpired} {
		t.Run(string(action), func(t *testing.T) {
			for writeIndex := 1; writeIndex <= 3; writeIndex++ {
				t.Run(string(rune('0'+writeIndex)), func(t *testing.T) {
					f, s, hold := newManagedHoldSQLFixture(t)
					if action == domain.ReservationExpired {
						if _, err := exerciseManagedHold(t, s, f.run, hold, domain.ReservationHeld); err != nil {
							t.Fatal(err)
						}
						f.at = hold.ExpiresAt
					}
					quota, slot, expiry := append([]driver.Value(nil), f.quota...), append([]driver.Value(nil), f.slot...), cloneLocalInstallationRows(f.expiry)
					commits, writes := f.commits, f.writes
					f.failWrite = writes + writeIndex
					if replay, err := exerciseManagedHold(t, s, f.run, hold, action); !errors.Is(err, domain.ErrMembershipDenied) || replay ||
						f.writes != writes+writeIndex || f.commits != commits || f.rollbacks != 1 ||
						!reflect.DeepEqual(f.quota, quota) || !reflect.DeepEqual(f.slot, slot) || !reflect.DeepEqual(f.expiry, expiry) {
						t.Fatalf("failed write %d leaked partial commit: err=%v writes=%d commits=%d rollbacks=%d", writeIndex, err, f.writes, f.commits, f.rollbacks)
					}
				})
			}
		})
	}
	for _, fault := range []string{"before deadline", "running", "quota-blocked without settled expiry", "missing expiry", "mixed expiry", "foreign hold", "ready with hold"} {
		t.Run(fault, func(t *testing.T) {
			f, s, hold := newManagedHoldSQLFixture(t)
			if _, err := exerciseManagedHold(t, s, f.run, hold, domain.ReservationHeld); err != nil {
				t.Fatal(err)
			}
			f.at = hold.ExpiresAt
			run := f.run.Clone()
			switch fault {
			case "before deadline":
				f.at = hold.ExpiresAt.Add(-time.Microsecond)
			case "running":
				if err := run.Transition(domain.RunRunning, f.at); err != nil {
					t.Fatal(err)
				}
			case "quota-blocked without settled expiry":
				if err := run.Transition(domain.RunQuotaBlocked, f.at); err != nil {
					t.Fatal(err)
				}
			case "missing expiry":
				clear(f.expiry)
			case "mixed expiry":
				for _, row := range f.expiry {
					row[6], row[7] = "unexpected legacy record", "unexpected legacy digest"
				}
			case "foreign hold":
				f.slot[1], f.slot[2] = "foreign-run", "foreign-reservation"
			case "ready with hold":
				f.slot[0] = string(domain.SchedulerReady)
			}
			if replay, err := exerciseManagedHold(t, s, run, hold, domain.ReservationExpired); !errors.Is(err, domain.ErrMembershipDenied) || replay || f.writes != 3 || f.commits != 1 {
				t.Fatalf("invalid expiry mutated hold: err=%v writes=%d commits=%d", err, f.writes, f.commits)
			}
		})
	}
}
