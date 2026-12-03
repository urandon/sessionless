package worker

import (
	"context"
	"reflect"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
)

func validateManagedOwnedDeliveryV2(envelope queuecontract.Envelope, state ports.WorkerJobState) bool {
	return envelope.Validate() == nil && envelope.Kind == queuecontract.KindDispatchRun &&
		state.Run.ManagedCapacityAssociation != nil && state.Job.ManagedCapacityAssociation != nil && state.Job.Origin != nil &&
		state.Run.TenantID == envelope.TenantID && string(state.Run.ID) == envelope.SubjectID &&
		envelope.MessageID == queuecontract.DispatchMessageID(state.Job.ManagedDispatchOutboxID) &&
		state.Job.ValidateForRun(state.Run) == nil && state.Attempt.ValidateForRun(state.Run) == nil &&
		state.Reservation.ValidateForRun(state.Run) == nil && state.InputManifest.ValidateForRun(state.Run) == nil &&
		validateLoadedWorkerJob(state) == nil
}

func (manager *Manager) runManagedOwnedDeliveryV2(ctx context.Context, message ports.ReceivedMessage) (Outcome, error) {
	deny := func() (Outcome, error) { return manager.retry(ctx, message, domain.ErrMembershipDenied) }
	loaded, err := manager.managed.LoadManagedWorkerDeliveryV2(ctx, message.Envelope)
	if err != nil || !validateManagedOwnedDeliveryV2(message.Envelope, loaded) {
		return deny()
	}
	if loaded.Run.Status.Terminal() {
		return manager.ackManagedOwnedDeliveryV2(ctx, message, loaded, true)
	}
	now := manager.clock.Now().UTC()
	if loaded.Reservation.Status != domain.ReservationHeld || !loaded.Reservation.ExpiresAt.After(now) ||
		loaded.Run.CancellationRequestedAt != nil {
		return deny()
	}
	claim, err := manager.config.PhysicalClaimGenerator(ctx)
	if err != nil || domain.ValidateOpaqueID("worker.physical_claim_id", claim) != nil {
		return deny()
	}
	request := ports.WorkerLeaseRequest{
		TenantID: loaded.Run.TenantID, RunID: loaded.Run.ID, AttemptID: loaded.Attempt.ID,
		LeaseID:  domain.LeaseID(stableID("lea", string(loaded.Run.ID), string(loaded.Attempt.ID))),
		WorkerID: manager.config.WorkerID, Now: now, ExpiresAt: now.Add(manager.config.LeaseTTL),
	}
	entry, err := manager.managed.EnterManagedWorkerDeliveryV2(ctx, message.Envelope, request, claim)
	if err != nil || entry.Effect.Status != ports.AttemptEffectOwnedV1 || entry.Effect.Grant == nil ||
		entry.Lease.ValidateForAttempt(loaded.Run, loaded.Attempt) != nil || entry.Lease.ID != request.LeaseID ||
		entry.Lease.WorkerID != request.WorkerID || entry.Lease.FenceToken != 1 || entry.Lease.ExpiresAt.After(request.ExpiresAt) ||
		validateAttemptEffectResult(entry.Effect, loaded, entry.Lease, claim) != nil {
		// Redelivery and unknown effects can only move through bounded original
		// owner reconciliation, never call the runner or use the legacy path.
		return deny()
	}
	grant := entry.Effect.Grant.Clone()
	contextDigest, inputDigest, err := domain.ServerlessWorkerJobDigestsV1(loaded.Job, loaded.InputManifest)
	if err != nil || !reflect.DeepEqual(grant.Authority.Lease, entry.Lease) ||
		grant.Authority.ContextManifestDigest != contextDigest || grant.Authority.InputManifestDigest != inputDigest ||
		!reflect.DeepEqual(grant.Authority.HarnessBinding, loaded.Job.HarnessBinding) ||
		loaded.Job.SubstrateBinding == nil || grant.Authority.SubstrateBinding != *loaded.Job.SubstrateBinding ||
		loaded.Job.AdmissionCostCeiling == nil || !reflect.DeepEqual(grant.Authority.AdmissionCostCeiling, *loaded.Job.AdmissionCostCeiling) ||
		!reflect.DeepEqual(grant.Authority.ExecutionPlacementV2, loaded.Job.ExecutionPlacementV2) {
		return deny()
	}
	// Preparation must still start within its original grant. The full loop
	// also has its own admitted deadline (including lease and max runtime);
	// opening preparation neither renews nor replaces that deadline.
	now = manager.clock.Now().UTC()
	remaining := grant.Authority.InvocationDeadline.Sub(now)
	if !now.Before(grant.GrantExpiresAt) || remaining <= 0 || !entry.Lease.ActiveAt(now) ||
		grant.Authority.InvocationDeadline.After(entry.Lease.AcquiredAt.Add(loaded.Job.Limits.MaxRuntime)) ||
		grant.Authority.ValidateAt(now) != nil {
		return deny()
	}
	runCtx, cancel := context.WithTimeout(ctx, remaining)
	err = manager.config.ManagedOwnedRunner.RunManagedOwnedWorkerV2(runCtx, grant)
	cancel()
	if err != nil || ctx.Err() != nil {
		return deny()
	}
	confirmed, err := manager.managed.LoadManagedWorkerDeliveryV2(ctx, message.Envelope)
	if err != nil || !validateManagedOwnedDeliveryV2(message.Envelope, confirmed) ||
		!reflect.DeepEqual(confirmed.Job, loaded.Job) || !confirmed.Run.Status.Terminal() {
		return deny()
	}
	return manager.ackManagedOwnedDeliveryV2(ctx, message, confirmed, false)
}

func (manager *Manager) ackManagedOwnedDeliveryV2(ctx context.Context, message ports.ReceivedMessage, state ports.WorkerJobState, replayed bool) (Outcome, error) {
	var outcome Outcome
	if state.Reservation.Status == domain.ReservationHeld || !state.Attempt.Status.Terminal() {
		return manager.retry(ctx, message, domain.ErrMembershipDenied)
	}
	switch state.Run.Status {
	case domain.RunSucceeded:
		custody := state.Run.TerminalCustody
		if state.Attempt.Status != domain.AttemptSucceeded || state.Reservation.Status != domain.ReservationCommitted ||
			custody == nil || custody.Correspondence == nil || custody.LocalEvidence != nil ||
			custody.Plan.Scope.AttemptID != state.Attempt.ID || custody.Plan.Scope.OwnerUserID != state.Job.CredentialOwnerUserID {
			return manager.retry(ctx, message, domain.ErrMembershipDenied)
		}
		outcome = OutcomeCompleted
	case domain.RunFailed:
		if state.Attempt.Status != domain.AttemptFailed {
			return manager.retry(ctx, message, domain.ErrMembershipDenied)
		}
		outcome = OutcomeFailed
	case domain.RunCancelled:
		if state.Attempt.Status != domain.AttemptCancelled {
			return manager.retry(ctx, message, domain.ErrMembershipDenied)
		}
		outcome = OutcomeCancelled
	default:
		return manager.retry(ctx, message, domain.ErrMembershipDenied)
	}
	manager.observeManagedReadback(ctx, state, state.Run.TenantID, state.Run.ID, state.Attempt.ID, replayed, nil)
	if err := manager.config.ProjectionWakePublisher.PublishFrontendProjectionWake(
		ctx, state.Run.TenantID, state.Run.ID, manager.clock.Now().UTC().Truncate(time.Microsecond),
	); err != nil {
		return manager.retry(ctx, message, domain.ErrMembershipDenied)
	}
	if err := manager.queue.Ack(ctx, message.ReceiptHandle); err != nil {
		return "", err
	}
	if replayed {
		return OutcomeDuplicate, nil
	}
	return outcome, nil
}
