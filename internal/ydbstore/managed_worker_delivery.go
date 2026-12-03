package ydbstore

import (
	"context"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
)

var _ ports.ManagedWorkerDeliveryStoreV2 = (*Store)(nil)

func (store *Store) managedDeliveryConfiguredV2() bool {
	if store == nil || store.db == nil || store.localBootstrap != nil ||
		store.attemptEffectGrantIssuer == nil || store.ownedPreparationGrantVerifier == nil {
		return false
	}
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	return ok && verifier != nil
}

func (store *Store) LoadManagedWorkerDeliveryV2(ctx context.Context, envelope queuecontract.Envelope) (ports.WorkerJobState, error) {
	if !store.managedDeliveryConfiguredV2() || ctx == nil || ctx.Err() != nil || envelope.Validate() != nil || envelope.Kind != queuecontract.KindDispatchRun {
		return ports.WorkerJobState{}, domain.ErrMembershipDenied
	}
	var result ports.WorkerJobState
	if err := store.ownedAuthorityTx(ctx, func(ctx context.Context, q *ownedAuthorityQuery) error {
		result = ports.WorkerJobState{}
		loaded, err := loadOwnedWorkerJobV2(ctx, q, envelope.TenantID, domain.RunID(envelope.SubjectID), "")
		if err != nil || loaded.Run.ManagedCapacityAssociation == nil || loaded.Job.Origin == nil ||
			envelope.MessageID != queuecontract.DispatchMessageID(loaded.Job.ManagedDispatchOutboxID) {
			return q.budget.deny()
		}
		outbox, err := readManagedDispatchAckOutboxV2(ctx, q, loaded.Run.TenantID, loaded.Job.ManagedDispatchOutboxID)
		if err != nil || outbox.ValidateForAttempt(loaded.Run, loaded.Attempt) != nil {
			return q.budget.deny()
		}
		_, ready, err := readManagedDispatchReadyV2(ctx, q, outbox)
		if err != nil || ready != (outbox.Status == domain.DispatchPending) {
			return q.budget.deny()
		}
		if outbox.Status != domain.DispatchPublished {
			return errManagedDispatchPublicationPending
		}
		result = loaded
		return nil
	}); err != nil {
		return ports.WorkerJobState{}, err
	}
	return result, nil
}

// Rejoin the original transport proof at both state mutations. An unknown
// callback may commit data, but cannot return fresh authority. SDK retries
// draw from the same deadline, callback, statement and materialization budget.
func (store *Store) EnterManagedWorkerDeliveryV2(ctx context.Context, envelope queuecontract.Envelope,
	request ports.WorkerLeaseRequest, physicalClaimID string,
) (ports.ManagedWorkerDeliveryEntryV2, error) {
	if !store.managedDeliveryConfiguredV2() || ctx == nil || ctx.Err() != nil ||
		domain.ValidateOpaqueID("worker.physical_claim_id", physicalClaimID) != nil {
		return ports.ManagedWorkerDeliveryEntryV2{}, domain.ErrMembershipDenied
	}
	ctx, cancel := ownedAuthorityCallContext(ctx)
	defer cancel()
	claim := LeaseClaim{TenantID: request.TenantID, RunID: request.RunID, AttemptID: request.AttemptID,
		LeaseID: request.LeaseID, WorkerID: request.WorkerID, Now: request.Now, ExpiresAt: request.ExpiresAt}
	lease, err := store.claimPublishedManagedWorkerLeaseV2(ctx, envelope, claim)
	if err != nil {
		return ports.ManagedWorkerDeliveryEntryV2{}, err
	}
	if err := store.startPublishedManagedWorkerJobV2(ctx, envelope, lease); err != nil {
		return ports.ManagedWorkerDeliveryEntryV2{}, err
	}
	effect, err := store.reserveBoundedOwnedAttemptEffect(ctx, ports.ReserveAttemptEffectRequestV1{
		TenantID: lease.TenantID, RunID: lease.RunID, AttemptID: lease.AttemptID, LeaseID: lease.ID,
		FenceToken: lease.FenceToken, PhysicalInvocationClaimID: physicalClaimID,
	})
	if err != nil {
		return ports.ManagedWorkerDeliveryEntryV2{}, err
	}
	if effect.Status == ports.AttemptEffectReplayedV1 {
		// The lower-level owner can recognize its exact prior grant. A
		// queue delivery must not expose that grant as a new invocation.
		return ports.ManagedWorkerDeliveryEntryV2{}, domain.ErrMembershipDenied
	}
	return ports.ManagedWorkerDeliveryEntryV2{Lease: lease, Effect: effect}, nil
}
