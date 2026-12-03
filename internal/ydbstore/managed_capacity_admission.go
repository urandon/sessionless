package ydbstore

import (
	"context"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
)

// reserveManagedDispatchCapacityV2 composes current authority and storage
// in the caller's single bounded callback. The Run, Attempt and outbox must
// have been read as canonical parents in that callback; a fresh caller
// passes the queued Run it is about to persist. This is not a new serving
// admission entrypoint: the outer graph still owns the tenant counters,
// canonical Run/job/final-admission writes and queue publication.
func (store *Store) reserveManagedDispatchCapacityV2(ctx context.Context, tx *stateTx, run domain.Run, attempt domain.Attempt, outbox domain.DispatchOutbox, reservation domain.QuotaReservation) (bool, error) {
	if store == nil || tx == nil || tx.store != store || ctx == nil || ctx.Err() != nil {
		return false, domain.ErrMembershipDenied
	}
	q, bounded := tx.sqlTx.(*ownedAuthorityQuery)
	if !bounded || q == nil || q.budget == nil {
		return false, domain.ErrMembershipDenied
	}
	deny := func() (bool, error) { return false, q.budget.deny() }
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	if !ok || verifier == nil || q.budget.check() != nil || run.ManagedCapacityAssociation == nil ||
		run.Status != domain.RunQueued || run.CancellationRequestedAt != nil ||
		attempt.Status != domain.AttemptCreated || attempt.UpdatedAt.After(q.at) ||
		outbox.Status != domain.DispatchPending || outbox.UpdatedAt.After(q.at) || outbox.ValidateForAttempt(run, attempt) != nil {
		return deny()
	}
	hold, err := newManagedCapacityHoldV2(ctx, tx, run, reservation)
	if err != nil {
		return deny()
	}
	source, err := domain.DecodeAttemptExecutionSourceV1([]byte(outbox.OwnedExecutionSourceRecord))
	if err != nil || reservation.ExpiresAt.After(source.ExpiresAt) || verifier.VerifyOwnedAttemptEffectSource(source) != nil {
		return deny()
	}
	if readOwnedAdmissionPrincipal(ctx, q, source.Scope) != nil {
		return deny()
	}
	if _, err := readOwnedAdmissionSources(ctx, q, source); err != nil {
		return deny()
	}
	if currentServerlessProviderResourceTx(ctx, q, outbox.HarnessBinding, &source.Profile, q.at) != nil || ctx.Err() != nil {
		return deny()
	}
	replayed, err := hold.reserve(ctx)
	if err != nil {
		return false, err
	}
	return replayed, nil
}
