package ydbstore

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

var errManagedDispatchPublicationPending = errors.New("managed dispatch publication awaiting confirmation")

const managedWorkerLeaseHeadSQL = `SELECT SUBSTRING(CAST(lease_id AS String),0,161), fence_token FROM lease_heads WHERE tenant_id=$1 AND run_id=$2`
const managedWorkerLeaseByIDSQL = `SELECT SUBSTRING(CAST(run_id AS String),0,161) FROM leases WHERE tenant_id=$1 AND lease_id=$2`
const managedWorkerLeaseExpirySQL = `SELECT SUBSTRING(CAST(lease_id AS String),0,161), fence_token
 FROM lease_expiry_v2 WHERE shard_bucket=$1 AND expires_at=$2 AND tenant_id=$3 AND run_id=$4`
const managedWorkerLeaseInsertSQL = `INSERT INTO leases
 (tenant_id,lease_id,run_id,attempt_id,worker_id,fence_token,acquired_at,expires_at,retention_expire_at,payload)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,CAST($10 AS JsonDocument))`
const managedWorkerLeaseHeadInsertSQL = `INSERT INTO lease_heads
 (tenant_id,run_id,lease_id,attempt_id,worker_id,fence_token,expires_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`
const managedWorkerLeaseExpiryInsertSQL = `INSERT INTO lease_expiry_v2
 (shard_bucket,expires_at,tenant_id,run_id,lease_id,fence_token) VALUES ($1,$2,$3,$4,$5,$6)`

// claimPublishedManagedWorkerLeaseV2 is the private managed first-claim owner.
// Publication, original/current source and the first fence are checked in the
// same bounded transaction. Pending publication requests redelivery, never
// start. Expired claims are reconciliation-only, not a second invocation.
// A lease alone authorizes neither a provider call nor a running transition.
func (store *Store) claimPublishedManagedWorkerLeaseV2(ctx context.Context, envelope queuecontract.Envelope, claim LeaseClaim) (domain.Lease, error) {
	if store == nil || ctx == nil || ctx.Err() != nil || validateLeaseClaim(claim) != nil || envelope.Validate() != nil ||
		envelope.Kind != queuecontract.KindDispatchRun || envelope.TenantID != claim.TenantID || envelope.SubjectID != string(claim.RunID) {
		return domain.Lease{}, domain.ErrMembershipDenied
	}
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	if !ok || verifier == nil {
		return domain.Lease{}, domain.ErrMembershipDenied
	}
	var result domain.Lease
	var pending bool
	err := store.ownedAuthorityTx(ctx, func(ctx context.Context, q *ownedAuthorityQuery) error {
		result, pending = domain.Lease{}, false
		q.metadataCache = make(map[string]ownedMetadataCacheEntry)
		checked, err := store.checkManagedWorkerPublicationV2(ctx, q, verifier, envelope, claim)
		if err != nil {
			return err
		}
		if !checked.published {
			pending = true
			return nil
		}
		result, err = store.commitManagedFirstWorkerLeaseV2(ctx, q, checked.job, checked.source, claim)
		return err
	})
	if err != nil {
		return domain.Lease{}, err
	}
	if pending {
		return domain.Lease{}, errManagedDispatchPublicationPending
	}
	return result, nil
}

type checkedManagedWorkerV2 struct {
	job           ports.WorkerJobState
	source        domain.AttemptExecutionSourceV1
	final         domain.AttemptExecutionAdmissionV1
	published     bool
	queue, active uint32
}

func (store *Store) checkManagedWorkerPublicationV2(ctx context.Context, q *ownedAuthorityQuery, verifier *managedsource.VerifierV1,
	envelope queuecontract.Envelope, claim LeaseClaim) (checkedManagedWorkerV2, error) {
	loaded, err := loadOwnedWorkerJob(ctx, q, claim.TenantID, claim.RunID, claim.AttemptID)
	if err != nil || queuecontract.DispatchMessageID(loaded.Job.ManagedDispatchOutboxID) != envelope.MessageID ||
		(loaded.Run.Status == domain.RunRunning && loaded.Attempt.WorkerID != claim.WorkerID) {
		return checkedManagedWorkerV2{}, q.budget.deny()
	}
	return store.checkManagedWorkerCurrentStateV2(ctx, q, verifier, loaded)
}

// loaded comes from the same bounded canonical point reads, never from a
// caller. Queue receipt validation is only done at the transport edge; effect
// operations rejoin the exact durable publication rather than invent a receipt.
func (store *Store) checkManagedWorkerCurrentStateV2(ctx context.Context, q *ownedAuthorityQuery, verifier *managedsource.VerifierV1,
	loaded ports.WorkerJobState) (checkedManagedWorkerV2, error) {
	deny := func() (checkedManagedWorkerV2, error) {
		return checkedManagedWorkerV2{}, q.budget.deny()
	}
	queued := loaded.Run.Status == domain.RunQueued && loaded.Run.StartedAt == nil && loaded.Attempt.Status == domain.AttemptCreated && loaded.Attempt.WorkerID == ""
	started := loaded.Run.Status == domain.RunRunning && loaded.Run.StartedAt != nil &&
		loaded.Attempt.Status == domain.AttemptRunning && loaded.Attempt.WorkerID != ""
	if (!queued && !started) || loaded.Run.CancellationRequestedAt != nil || loaded.Run.ManagedCapacityAssociation == nil ||
		loaded.Attempt.UpdatedAt.After(q.at) || loaded.Job.CreatedAt.After(q.at) {
		return deny()
	}
	tx := q.canonicalState(store, loaded.Run.TenantID)
	physical, found, err := readQuotaReservationStorageV1(ctx, tx, loaded.Run, loaded.Job.ReservationID)
	if err != nil || !found || !reflect.DeepEqual(physical, loaded.Reservation) || !physical.ExpiresAt.After(q.at) {
		return deny()
	}
	hold, err := newManagedCapacityHoldV2(ctx, tx, loaded.Run, physical)
	if err != nil {
		return deny()
	}
	outbox, err := readManagedDispatchAckOutboxV2(ctx, q, loaded.Run.TenantID, loaded.Job.ManagedDispatchOutboxID)
	if err != nil || outbox.ValidateForAttempt(loaded.Run, loaded.Attempt) != nil || !managedDispatchContextMatches(outbox.ContextWindow, loaded.Job.ContextWindow) ||
		!reflect.DeepEqual(loaded.Job, managedDispatchWorkerJobV2(loaded.Run, outbox, ports.DispatchAdmissionRequest{ReservationID: physical.ID, Limits: loaded.Job.Limits}, loaded.Job.ContextWindow, physical.HeldAt)) {
		return deny()
	}
	source, err := domain.DecodeAttemptExecutionSourceV1([]byte(outbox.OwnedExecutionSourceRecord))
	if err != nil || !source.ExpiresAt.After(q.at) || physical.ExpiresAt.After(source.ExpiresAt) || verifier.VerifyOwnedAttemptEffectSource(source) != nil || readOwnedAdmissionPrincipal(ctx, q, source.Scope) != nil {
		return deny()
	}
	if _, err := readOwnedAdmissionSources(ctx, q, source); err != nil || currentServerlessProviderResourceTx(ctx, q, loaded.Job.HarnessBinding, &source.Profile, q.at) != nil {
		return deny()
	}
	final, err := readOwnedAdmission(ctx, q, source.Scope)
	if err != nil || !ownedAdmissionMatches(final, source, outbox.OwnedExecutionSourceRecord, physical, loaded.Job) {
		return deny()
	}
	var indexed string
	if err := q.scanMetadata(ctx, managedDispatchFinalIndexSQL, []any{loaded.Run.TenantID, loaded.Run.SessionID, loaded.Attempt.ID}, &indexed); err != nil || indexed != string(loaded.Run.ID) {
		return deny()
	}
	slot, found, err := hold.readSlot(ctx)
	if err != nil || !found || !hold.slotOwnsHold(slot) {
		return deny()
	}
	if found, err := hold.readExpiry(ctx); err != nil || !found {
		return deny()
	}
	queue, active, found, err := readManagedDispatchCountersV2(ctx, q, loaded.Run.TenantID)
	if err != nil || !found || (queued && queue == 0) || (started && active == 0) {
		return deny()
	}
	_, ready, err := readManagedDispatchReadyV2(ctx, q, outbox)
	if err != nil || ready != (outbox.Status == domain.DispatchPending) || (started && outbox.Status != domain.DispatchPublished) {
		return deny()
	}
	return checkedManagedWorkerV2{job: loaded, source: source, final: final.Clone(), published: outbox.Status == domain.DispatchPublished, queue: queue, active: active}, nil
}

func (store *Store) commitManagedFirstWorkerLeaseV2(ctx context.Context, q *ownedAuthorityQuery, loaded ports.WorkerJobState,
	source domain.AttemptExecutionSourceV1, claim LeaseClaim) (domain.Lease, error) {
	deny := func() (domain.Lease, error) { return domain.Lease{}, q.budget.deny() }
	bucket, err := ydbpartition.BucketV1(string(claim.RunID))
	if err != nil {
		return deny()
	}
	var headID string
	var fence uint64
	err = q.scanMetadata(ctx, managedWorkerLeaseHeadSQL, []any{claim.TenantID, claim.RunID}, &headID, &fence)
	if err == nil {
		if headID != string(claim.LeaseID) || fence != 1 {
			return deny()
		}
		lease, err := readManagedConfirmedWorkerLeaseV2(ctx, q, loaded, source, claim, bucket, fence)
		if err != nil || (loaded.Run.Status == domain.RunRunning && !managedWorkerStartedWithinLeaseV2(loaded.Run, loaded.Attempt, lease)) {
			return deny()
		}
		return lease, nil
	}
	// Ordinary receipt redelivery claims before it calls Start again. If a
	// start commit was lost, Running can observe its original head, never mint
	// a replacement. A missing head here belongs to future reconciliation.
	if !errors.Is(err, sql.ErrNoRows) || loaded.Run.Status != domain.RunQueued {
		return deny()
	}
	var orphan string
	if err := q.scanMetadata(ctx, managedWorkerLeaseByIDSQL, []any{claim.TenantID, claim.LeaseID}, &orphan); !errors.Is(err, sql.ErrNoRows) {
		return deny()
	}
	lease := domain.Lease{TenantID: claim.TenantID, RunID: claim.RunID, AttemptID: claim.AttemptID, ID: claim.LeaseID, WorkerID: claim.WorkerID, FenceToken: 1,
		AcquiredAt: q.at, ExpiresAt: claim.ExpiresAt.UTC().Truncate(time.Microsecond)}
	for _, capAt := range []time.Time{loaded.Reservation.ExpiresAt, source.ExpiresAt} {
		if capAt.Before(lease.ExpiresAt) {
			lease.ExpiresAt = capAt
		}
	}
	if lease.ValidateForAttempt(loaded.Run, loaded.Attempt) != nil {
		return deny()
	}
	var expiryID string
	var expiryFence uint64
	if err := q.scanMetadata(ctx, managedWorkerLeaseExpirySQL, []any{bucket, lease.ExpiresAt, claim.TenantID, claim.RunID}, &expiryID, &expiryFence); !errors.Is(err, sql.ErrNoRows) {
		return deny()
	}
	payload, err := marshal(lease)
	if err != nil || len(payload) > 8192 {
		return deny()
	}
	if _, err := q.ExecContext(ctx, managedWorkerLeaseInsertSQL, lease.TenantID, lease.ID, lease.RunID, lease.AttemptID, lease.WorkerID, lease.FenceToken,
		lease.AcquiredAt, lease.ExpiresAt, lease.ExpiresAt.Add(store.operationalRetention), payload); err != nil {
		return domain.Lease{}, err
	}
	if _, err := q.ExecContext(ctx, managedWorkerLeaseHeadInsertSQL, lease.TenantID, lease.RunID, lease.ID, lease.AttemptID, lease.WorkerID, lease.FenceToken, lease.ExpiresAt, q.at); err != nil {
		return domain.Lease{}, err
	}
	if _, err := q.ExecContext(ctx, managedWorkerLeaseExpiryInsertSQL, bucket, lease.ExpiresAt, lease.TenantID, lease.RunID, lease.ID, lease.FenceToken); err != nil {
		return domain.Lease{}, err
	}
	return lease, nil
}

func managedWorkerStartedWithinLeaseV2(run domain.Run, attempt domain.Attempt, lease domain.Lease) bool {
	return run.StartedAt != nil && !run.StartedAt.Before(lease.AcquiredAt) && run.StartedAt.Before(lease.ExpiresAt) && !attempt.UpdatedAt.Before(*run.StartedAt)
}

func readManagedConfirmedWorkerLeaseV2(ctx context.Context, q *ownedAuthorityQuery, loaded ports.WorkerJobState,
	source domain.AttemptExecutionSourceV1, claim LeaseClaim, bucket uint32, fence uint64) (domain.Lease, error) {
	deny := func() (domain.Lease, error) { return domain.Lease{}, q.budget.deny() }
	if fence != 1 {
		return deny()
	}
	lease, err := readOwnedAttemptEffectLease(ctx, q, ports.ReserveAttemptEffectRequestV1{TenantID: claim.TenantID, RunID: claim.RunID,
		AttemptID: claim.AttemptID, LeaseID: claim.LeaseID, FenceToken: fence})
	if err != nil || lease.WorkerID != claim.WorkerID || lease.ValidateForAttempt(loaded.Run, loaded.Attempt) != nil || !lease.ActiveAt(q.at) ||
		lease.AcquiredAt.Before(loaded.Reservation.HeldAt) || lease.ExpiresAt.After(loaded.Reservation.ExpiresAt) || lease.ExpiresAt.After(source.ExpiresAt) {
		return deny()
	}
	var expiryID string
	var expiryFence uint64
	if err := q.scanMetadata(ctx, managedWorkerLeaseExpirySQL, []any{bucket, lease.ExpiresAt, claim.TenantID, claim.RunID}, &expiryID, &expiryFence); err != nil || expiryID != string(lease.ID) || expiryFence != fence {
		return deny()
	}
	return lease, nil // confirmed original; no refresh or new fence
}
