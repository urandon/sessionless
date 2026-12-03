package ydbstore

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/outboxwake"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/scheduler"
	"gitcode.com/urandon/sessionless/internal/serverlessharness"
	"gitcode.com/urandon/sessionless/internal/testkit"
)

type managedDeliveryStoreProbe struct {
	*Store
	graph      *managedDispatchFixtureGraph
	intakes    int
	lastBudget int
	envelope   queuecontract.Envelope
	request    ports.WorkerLeaseRequest
}

func (s *managedDeliveryStoreProbe) EnterManagedWorkerDeliveryV2(ctx context.Context, env queuecontract.Envelope,
	req ports.WorkerLeaseRequest, claim string,
) (ports.ManagedWorkerDeliveryEntryV2, error) {
	s.intakes++
	s.envelope, s.request = env, req
	// Only supplies the scripted driver's expectations; all production
	// transactions and decisions run through Store.
	expected := LeaseClaim{TenantID: req.TenantID, RunID: req.RunID, AttemptID: req.AttemptID, LeaseID: req.LeaseID,
		WorkerID: req.WorkerID, Now: req.Now, ExpiresAt: req.ExpiresAt}
	s.graph.leaseClaim = &expected
	ctx, cancel := ownedAuthorityCallContext(ctx)
	defer cancel()
	got, err := s.Store.EnterManagedWorkerDeliveryV2(ctx, env, req, claim)
	budget := ctx.Value(ownedAuthorityCallContextKey{}).(*ownedAuthorityBudget)
	s.lastBudget = budget.statements
	return got, err
}

type managedOwnedRunnerProbe func(context.Context, ports.AttemptEffectOwnershipGrantV1) error

func (run managedOwnedRunnerProbe) RunManagedOwnedWorkerV2(ctx context.Context, grant ports.AttemptEffectOwnershipGrantV1) error {
	return run(ctx, grant)
}

type managedDeliveryQueueProbe struct {
	*testkit.MemoryQueue
	acks int
}

func (q *managedDeliveryQueueProbe) Ack(ctx context.Context, receipt string) error {
	q.acks++
	return q.MemoryQueue.Ack(ctx, receipt)
}

type managedDeliveryProjectionProbe struct{ wakes int }

func (p *managedDeliveryProjectionProbe) PublishFrontendProjectionWake(context.Context, domain.TenantID, domain.RunID, time.Time) error {
	p.wakes++
	return nil
}

// ExerciseManagedDeliveryManagerForTest keeps the scripted SQL graph private
// while the external test constructs the real ordinary worker without an
// import cycle (worker also composes the production YDB Store).
func ExerciseManagedDeliveryManagerForTest(t *testing.T, construct func(
	ports.WorkerStateStore, ports.Queue, ports.Clock, ports.FrontendProjectionWakePublisher,
	ports.ManagedOwnedWorkerRunnerV2, func(context.Context) (string, error),
) (func(context.Context) (string, error), error)) {
	t.Helper()
	ctx := t.Context()
	f, store, req := newManagedDispatchAckFixture(t)
	g := f.dispatch
	issuer, err := serverlessharness.NewCapabilityIssuer(func() time.Time { return f.at }, bytes.NewReader(bytes.Repeat([]byte{25}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	opIssuer, err := serverlessharness.NewOperationCapabilityIssuer(func() time.Time { return f.at }, bytes.NewReader(bytes.Repeat([]byte{26}, 32)), 8)
	if err != nil {
		t.Fatal(err)
	}
	store.attemptEffectGrantIssuer, store.ownedPreparationGrantVerifier, store.attemptOperationIssuer = issuer, issuer, opIssuer

	clock := testkit.NewFakeClock(req.Now)
	q := &managedDeliveryQueueProbe{MemoryQueue: testkit.NewMemoryQueue()}
	wakes := testkit.NewMemoryQueue()
	pub, err := outboxwake.NewPublisher(wakes)
	if err != nil {
		t.Fatal(err)
	}
	d, err := scheduler.NewDispatcher(scheduler.Config{Limits: req.Limits, DefaultWorkload: req.Workload,
		ReservationTTL: req.HoldUntil.Sub(req.Now)}, clock, managedDispatchWakeFixtureStore{store}, q)
	if err != nil {
		t.Fatal(err)
	}
	sendWake := func() (scheduler.WakeResult, error) {
		if err := pub.PublishDispatchWake(ctx, req.TenantID, req.OutboxID, req.Now); err != nil {
			return scheduler.WakeResult{}, err
		}
		return d.RunWake(ctx, wakes)
	}

	projection := &managedDeliveryProjectionProbe{}
	intake := &managedDeliveryStoreProbe{Store: store, graph: g}
	var claimNumber, runnerCalls int
	runOnce, err := construct(intake, q, clock, projection,
		managedOwnedRunnerProbe(func(runCtx context.Context, grant ports.AttemptEffectOwnershipGrantV1) error {
			runnerCalls++
			if _, finite := runCtx.Deadline(); !finite || runCtx.Err() != nil {
				t.Fatal("runner received an expired or unbounded invocation")
			}
			// A repeated queue call with the original claimant still may not
			// fetch a usable preparation grant before that grant's first burn.
			writes := f.writes
			replay, err := store.EnterManagedWorkerDeliveryV2(runCtx, intake.envelope, intake.request, grant.Reservation.PhysicalInvocationClaimID)
			if err == nil || replay.Effect.Grant != nil || f.writes != writes {
				t.Fatalf("same-claim pre-burn replay returned execution authority: err=%v writes=%d", err, f.writes-writes)
			}
			assertManagedAllocationRegistered(t, runCtx, f, store, issuer, grant)
			return nil // allocation persisted, but no real provider or terminal publication
		}),
		func(context.Context) (string, error) {
			claimNumber++
			return fmt.Sprintf("managed-test-claim-%d", claimNumber), nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	f.failWrite = 13 // receive the original transport before its ACK commits
	if _, err := sendWake(); err == nil {
		t.Fatal("fixture did not encounter the intended publication gap")
	}
	before, writes := cloneLocalInstallationRows(g.rows), f.writes
	if got, err := runOnce(ctx); err != nil || got != "retried" || f.writes != writes ||
		intake.intakes != 0 || !reflect.DeepEqual(before, g.rows) {
		t.Fatalf("unconfirmed publication reached intake: outcome=%q err=%v intakes=%d", got, err, intake.intakes)
	}

	f.at = f.at.Add(time.Second)
	clock.Advance(time.Second)
	if got, err := sendWake(); err != nil || got.Outcome != "published" {
		t.Fatalf("could not confirm original publication: %v %v", got.Outcome, err)
	}
	if got, err := runOnce(ctx); err != nil || got != "retried" || intake.intakes != 1 || runnerCalls != 1 ||
		intake.lastBudget == 0 || intake.lastBudget > ownedAuthorityMaxTotalStatements || g.rows["allocation"] == nil {
		t.Fatalf("ordinary worker did not register the original allocation under its bound: outcome=%q err=%v intakes=%d runs=%d statements=%d", got, err, intake.intakes, runnerCalls, intake.lastBudget)
	}
	before, writes = cloneLocalInstallationRows(g.rows), f.writes
	for range 2 {
		if got, err := runOnce(ctx); err != nil || got != "retried" || runnerCalls != 1 || f.writes != writes ||
			!reflect.DeepEqual(before, g.rows) || q.acks != 0 || projection.wakes != 0 {
			t.Fatalf("redelivery repeated the effect or acknowledged an unfinished Run: outcome=%q err=%v runs=%d writes=%d ack=%d wakes=%d",
				got, err, runnerCalls, f.writes-writes, q.acks, projection.wakes)
		}
	}
}
