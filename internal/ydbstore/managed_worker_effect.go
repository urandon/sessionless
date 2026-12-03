package ydbstore

import (
	"context"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

// Reuse the sole owned effect parent/fence. This join is only reached from the
// bounded owned path, never the public legacy single-turn reservation. It
// reconstructs current preparation authority; it does not allocate, acquire
// credentials or authorize a provider send by itself.
func (store *Store) currentManagedAttemptEffectAuthorityV2(ctx context.Context, q *ownedAuthorityQuery, request ports.ReserveAttemptEffectRequestV1,
	loaded ports.WorkerJobState) (domain.ServerlessInvocationAuthorityV1, domain.AttemptExecutionAdmissionV1, error) {
	deny := func() (domain.ServerlessInvocationAuthorityV1, domain.AttemptExecutionAdmissionV1, error) {
		return domain.ServerlessInvocationAuthorityV1{}, domain.AttemptExecutionAdmissionV1{}, q.budget.deny()
	}
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	if !ok || verifier == nil || request.FenceToken != 1 || loaded.Run.Status != domain.RunRunning || loaded.Attempt.Status != domain.AttemptRunning ||
		loaded.Run.TenantID != request.TenantID || loaded.Run.ID != request.RunID || loaded.Attempt.ID != request.AttemptID {
		return deny()
	}
	checked, err := store.checkManagedWorkerCurrentStateV2(ctx, q, verifier, loaded)
	if err != nil || !checked.published || validateManagedWorkerStartProjectionsV2(ctx, q, loaded.Run, loaded.Attempt) != nil {
		return deny()
	}
	bucket, err := ydbpartition.BucketV1(string(request.RunID))
	if err != nil {
		return deny()
	}
	claim := LeaseClaim{TenantID: request.TenantID, RunID: request.RunID, AttemptID: request.AttemptID, LeaseID: request.LeaseID, WorkerID: loaded.Attempt.WorkerID}
	lease, err := readManagedConfirmedWorkerLeaseV2(ctx, q, loaded, checked.source, claim, bucket, request.FenceToken)
	if err != nil || !managedWorkerStartedWithinLeaseV2(loaded.Run, loaded.Attempt, lease) || validateCurrentServerlessLease(loaded, lease, request, q.at) != nil {
		return deny()
	}
	return buildOwnedAttemptInvocationAuthorityV1(q, loaded, lease, checked.final)
}
