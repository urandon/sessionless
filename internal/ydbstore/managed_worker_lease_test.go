package ydbstore

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/outboxwake"
	"gitcode.com/urandon/sessionless/internal/ports"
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
	g.rows = cloneLocalInstallationRows(before)
	assertManagedWorkerStartsOnce(t, f, store, req, message.Envelope, claim, lease)
}

func assertManagedWorkerStartsOnce(t *testing.T, f *managedHoldSQLFixture, store *Store, req ports.DispatchAdmissionRequest,
	envelope queuecontract.Envelope, claim LeaseClaim, lease domain.Lease) {
	t.Helper()
	ctx := t.Context()
	g := f.dispatch
	before := cloneLocalInstallationRows(g.rows)
	writes := f.writes
	for _, fault := range []string{"expired_lease", "foreign_fence", "changed_lease", "active_limit", "wrong_attempt_projection", "stale_publication", "revoked_current"} {
		t.Run(fault, func(t *testing.T) {
			g.rows = cloneLocalInstallationRows(before)
			at := f.at
			t.Cleanup(func() { f.at = at })
			expected := lease
			switch fault {
			case "expired_lease":
				f.at = lease.ExpiresAt
			case "foreign_fence":
				expected.FenceToken++
			case "changed_lease":
				expected.ExpiresAt = expected.ExpiresAt.Add(time.Second)
			case "active_limit":
				g.rows["counters"][1] = int64(req.Limits.MaxActiveRuns)
			case "wrong_attempt_projection":
				g.rows["attempt-index"][2] = "unknown-worker"
			case "stale_publication":
				g.rows["dispatch-ready"] = []driver.Value{string(req.RunID), string(req.AttemptID)}
			case "revoked_current":
				read := f.authorityReads[ownedAdmissionPrincipalSQL]
				missing := read
				missing.row = nil
				f.authorityReads[ownedAdmissionPrincipalSQL] = missing
				t.Cleanup(func() { f.authorityReads[ownedAdmissionPrincipalSQL] = read })
			}
			state := cloneLocalInstallationRows(g.rows)
			if err := store.startPublishedManagedWorkerJobV2(t.Context(), envelope, expected); !errors.Is(err, domain.ErrMembershipDenied) ||
				f.writes != writes || !reflect.DeepEqual(state, g.rows) {
				t.Fatalf("unconfirmed start changed durable graph: err=%v writes=%d", err, f.writes-writes)
			}
		})
	}
	g.rows = cloneLocalInstallationRows(before)
	f.at = f.at.Add(time.Second)
	rollbacks, commits := f.rollbacks, f.commits
	f.failWrite = writes + 4 // fail after both Run rows and Attempt were staged
	if err := store.startPublishedManagedWorkerJobV2(ctx, envelope, lease); !errors.Is(err, domain.ErrMembershipDenied) ||
		f.writes != writes+4 || !reflect.DeepEqual(before, g.rows) || f.rollbacks != rollbacks+1 || f.commits != commits {
		t.Fatalf("late start failure was not atomic: err=%v writes=%d rollbacks=%d", err, f.writes-writes, f.rollbacks)
	}
	writes = f.writes
	startedAt := f.at
	ackRan := false
	g.firstCommitACK = func() error {
		ackRan = true
		return errors.New("synthetic unconfirmed running commit")
	}
	if err := store.startPublishedManagedWorkerJobV2(ctx, envelope, lease); !errors.Is(err, domain.ErrMembershipDenied) || !ackRan || f.writes != writes+4 {
		t.Fatalf("ambiguous start was improperly returned as success: err=%v lost=%t writes=%d", err, ackRan, f.writes-writes)
	}
	var run domain.Run
	var attempt domain.Attempt
	if json.Unmarshal([]byte(g.rows["run"][0].(string)), &run) != nil || json.Unmarshal([]byte(g.rows["attempt"][0].(string)), &attempt) != nil ||
		run.Status != domain.RunRunning || run.StartedAt == nil || !run.StartedAt.Equal(startedAt) || g.rows["run-index"][1] != string(run.Status) ||
		attempt.Status != domain.AttemptRunning || attempt.WorkerID != claim.WorkerID || !attempt.UpdatedAt.Equal(startedAt) ||
		g.rows["attempt-index"][1] != string(attempt.Status) || g.rows["counters"][0] != int64(0) || g.rows["counters"][1] != int64(1) {
		t.Fatal("start commit did not move the original Run, Attempt and one counter unit together")
	}
	for key, value := range before {
		switch key {
		case "run", "run-index", "attempt", "attempt-index", "counters":
		default:
			if !reflect.DeepEqual(value, g.rows[key]) {
				t.Fatalf("start changed immutable/non-start row %s", key)
			}
		}
	}
	state, writes := cloneLocalInstallationRows(g.rows), f.writes
	f.at = f.at.Add(time.Second)
	// The ordinary Manager claims before Start on every received receipt.
	// Exercise that order after the lost running commit, not Start alone.
	reclaimed, err := store.claimPublishedManagedWorkerLeaseV2(ctx, envelope, claim)
	if err != nil || !reflect.DeepEqual(reclaimed, lease) || f.writes != writes || !reflect.DeepEqual(state, g.rows) {
		t.Fatalf("running redelivery did not recover its exact original first fence: err=%v", err)
	}
	if err := store.startPublishedManagedWorkerJobV2(ctx, envelope, reclaimed); err != nil || f.writes != writes || !reflect.DeepEqual(state, g.rows) {
		t.Fatalf("confirmed start replay refreshed or charged the first start: err=%v", err)
	}
	for _, fault := range []string{"running_without_head", "running_foreign_claim", "running_zero_active"} {
		t.Run(fault, func(t *testing.T) {
			asked := claim
			g.rows = cloneLocalInstallationRows(state)
			switch fault {
			case "running_without_head":
				delete(g.rows, "lease-head")
			case "running_foreign_claim":
				asked.LeaseID = "other-lease"
			case "running_zero_active":
				g.rows["counters"][1] = int64(0)
			}
			broken := cloneLocalInstallationRows(g.rows)
			if got, err := store.claimPublishedManagedWorkerLeaseV2(t.Context(), envelope, asked); !errors.Is(err, domain.ErrMembershipDenied) || got != (domain.Lease{}) ||
				f.writes != writes || !reflect.DeepEqual(broken, g.rows) {
				t.Fatalf("running redelivery re-created lease authority: err=%v", err)
			}
		})
	}
	g.rows = cloneLocalInstallationRows(state)
	assertManagedWorkerEffectFenced(t, f, store, lease)
}
