package ydbstore

import (
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/outboxwake"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/scheduler"
	"gitcode.com/urandon/sessionless/internal/testkit"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func (g *managedDispatchFixtureGraph) leaseExpiryKey() []driver.Value {
	c := g.leaseClaim
	bucket, err := ydbpartition.BucketV1(string(c.RunID))
	if err != nil {
		panic(err)
	}
	return []driver.Value{int64(bucket), g.outbox.CreatedAt.Add(time.Minute), string(c.TenantID), string(c.RunID)}
}

func (g *managedDispatchFixtureGraph) lookupLease(statement string) (managedHoldAuthorityRead, bool) {
	c := g.leaseClaim
	if c == nil {
		return managedHoldAuthorityRead{}, false
	}
	rows := g.pending
	query := func(row []driver.Value, args ...driver.Value) (managedHoldAuthorityRead, bool) {
		return managedHoldAuthorityRead{args: args, row: row}, true
	}
	switch statement {
	case managedWorkerLeaseHeadSQL:
		var result []driver.Value
		if v := rows["lease-head"]; len(v) == 8 {
			result = []driver.Value{v[2], v[5]}
		}
		return query(result, string(c.TenantID), string(c.RunID))
	case managedWorkerLeaseByIDSQL:
		var result []driver.Value
		if v := rows["lease-row"]; len(v) == 10 {
			result = []driver.Value{v[2]}
		}
		return query(result, string(c.TenantID), string(c.LeaseID))
	case managedWorkerLeaseExpirySQL:
		var result []driver.Value
		if v := rows["lease-expiry"]; len(v) == 6 {
			result = v[4:]
		}
		return query(result, g.leaseExpiryKey()...)
	case ownedAttemptEffectLeaseSQL:
		var result []driver.Value
		if h, l := rows["lease-head"], rows["lease-row"]; len(h) == 8 && len(l) == 10 {
			result = append(append([]driver.Value(nil), h...), l[:8]...)
			result = append(result, l[9])
		}
		return query(result, string(c.TenantID), string(c.RunID))
	}
	return managedHoldAuthorityRead{}, false
}

func (g *managedDispatchFixtureGraph) writeLease(statement string, v []driver.Value) (driver.Result, error) {
	c := g.leaseClaim
	if c == nil {
		return nil, errManagedStorageFixture
	}
	var key string
	var prefix []driver.Value
	switch statement {
	case managedWorkerLeaseInsertSQL:
		key, prefix = "lease-row", []driver.Value{string(c.TenantID), string(c.LeaseID), string(c.RunID), string(c.AttemptID), c.WorkerID, int64(1)}
		if len(v) != 10 {
			return nil, errManagedStorageFixture
		}
	case managedWorkerLeaseHeadInsertSQL:
		key, prefix = "lease-head", []driver.Value{string(c.TenantID), string(c.RunID), string(c.LeaseID), string(c.AttemptID), c.WorkerID, int64(1)}
		if len(v) != 8 {
			return nil, errManagedStorageFixture
		}
	case managedWorkerLeaseExpiryInsertSQL:
		key, prefix = "lease-expiry", append(g.leaseExpiryKey(), string(c.LeaseID), int64(1))
		if len(v) != 6 {
			return nil, errManagedStorageFixture
		}
	default:
		return nil, errManagedStorageFixture
	}
	if g.pending[key] != nil || !reflect.DeepEqual(v[:len(prefix)], prefix) {
		return nil, errManagedStorageFixture
	}
	g.pending[key] = append([]driver.Value(nil), v...)
	return driver.RowsAffected(1), nil
}

func TestManagedWorkerLeaseWaitsForCanonicalPublicationAfterAckFailure(t *testing.T) {
	ctx := t.Context()
	f, store, req := newManagedDispatchAckFixture(t)
	g := f.dispatch
	claim := LeaseClaim{TenantID: req.TenantID, RunID: req.RunID, AttemptID: req.AttemptID, LeaseID: "managed-first-lease", WorkerID: "synthetic-managed-worker",
		Now: req.Now, ExpiresAt: req.HoldUntil.Add(time.Minute)}
	g.leaseClaim = &claim
	wake := testkit.NewMemoryQueue()
	q := &managedDispatchObserveQueue{MemoryQueue: testkit.NewMemoryQueue()}
	pub, err := outboxwake.NewPublisher(wake)
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := scheduler.NewDispatcher(scheduler.Config{Limits: req.Limits, DefaultWorkload: req.Workload,
		ReservationTTL: req.HoldUntil.Sub(req.Now)}, testkit.NewFakeClock(req.Now), managedDispatchWakeFixtureStore{store}, q)
	if err != nil {
		t.Fatal(err)
	}
	runWake := func() (scheduler.WakeResult, error) {
		if err := pub.PublishDispatchWake(ctx, req.TenantID, req.OutboxID, req.Now); err != nil {
			t.Fatal(err)
		}
		return dispatcher.RunWake(ctx, wake)
	}
	f.failWrite = 13 // stage ready removal, but fail to update status after publish
	if _, err := runWake(); !errors.Is(err, domain.ErrMembershipDenied) || len(q.published) != 1 || g.rows["dispatch-ready"] == nil {
		t.Fatalf("test did not leave the real publication/ACK split: err=%v publications=%d", err, len(q.published))
	}
	message, err := q.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before, writes := cloneLocalInstallationRows(g.rows), f.writes
	lease, err := store.claimPublishedManagedWorkerLeaseV2(ctx, message.Envelope, claim)
	if !errors.Is(err, errManagedDispatchPublicationPending) || lease != (domain.Lease{}) || f.writes != writes || !reflect.DeepEqual(before, g.rows) {
		t.Fatalf("premature delivery reached the lease/start boundary: err=%v writes=%d", err, f.writes-writes)
	}
	// The consumer keeps the actual receipt on the existing retry path. Wake
	// redelivery confirms the original admission and then the original outbox.
	if err := q.Retry(ctx, message.ReceiptHandle, 0); err != nil {
		t.Fatal(err)
	}
	f.at = f.at.Add(time.Second)
	if got, err := runWake(); err != nil || got.Code != "already_admitted" || got.Outcome != "published" || len(q.published) != 2 ||
		q.published[0].MessageID != q.published[1].MessageID || g.rows["dispatch-ready"] != nil || g.rows["counters"][0] != int64(1) {
		t.Fatalf("wake did not recover exact confirmed publication: code=%q outcome=%q err=%v", got.Code, got.Outcome, err)
	}
	message, err = q.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Lose confirmation after the three lease records really commit. The same
	// logical callback may observe the first fence, not mint a different one.
	g.firstCommitACK = func() error {
		return retry.RetryableError(errors.New("synthetic lease commit response loss"), retry.WithBackoff(retry.TypeNoBackoff))
	}
	writes = f.writes
	lease, err = store.claimPublishedManagedWorkerLeaseV2(ctx, message.Envelope, claim)
	if err != nil || lease.ID != claim.LeaseID || lease.FenceToken != 1 || !lease.AcquiredAt.Equal(f.at) || !lease.ExpiresAt.Equal(req.HoldUntil) || f.writes-writes != 3 || g.rows["lease-expiry"] == nil {
		t.Fatalf("confirmed message failed original lease custody: err=%v fence=%d writes=%d", err, lease.FenceToken, f.writes-writes)
	}
	before, writes = cloneLocalInstallationRows(g.rows), f.writes
	if same, err := store.claimPublishedManagedWorkerLeaseV2(ctx, message.Envelope, claim); err != nil || !reflect.DeepEqual(lease, same) || f.writes != writes || !reflect.DeepEqual(before, g.rows) {
		t.Fatalf("lease replay changed the original fence: %v", err)
	}
	for _, fault := range []string{"foreign-envelope", "foreign-worker", "partial-publication", "missing-lease-expiry", "zero-queue", "lost-current-membership"} {
		t.Run(fault, func(t *testing.T) {
			envelope, requested := message.Envelope, claim
			g.rows = cloneLocalInstallationRows(before)
			switch fault {
			case "foreign-envelope":
				envelope.MessageID = queuecontract.DispatchMessageID("different-dispatch")
			case "foreign-worker":
				requested.WorkerID = "other-worker"
			case "partial-publication":
				g.rows["dispatch-ready"] = []driver.Value{string(req.RunID), string(req.AttemptID)}
			case "missing-lease-expiry":
				delete(g.rows, "lease-expiry")
			case "zero-queue":
				g.rows["counters"][0] = int64(0)
			case "lost-current-membership":
				old := f.authorityReads[ownedAdmissionPrincipalSQL]
				missing := old
				missing.row = nil // exact INNER JOIN misses revoked/removed membership
				f.authorityReads[ownedAdmissionPrincipalSQL] = missing
				t.Cleanup(func() { f.authorityReads[ownedAdmissionPrincipalSQL] = old })
			}
			state := cloneLocalInstallationRows(g.rows)
			if got, err := store.claimPublishedManagedWorkerLeaseV2(ctx, envelope, requested); !errors.Is(err, domain.ErrMembershipDenied) || got != (domain.Lease{}) || f.writes != writes || !reflect.DeepEqual(state, g.rows) {
				t.Fatalf("invalid transport/fence was accepted or repaired: %v", err)
			}
		})
	}
}
