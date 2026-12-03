package ydbstore

import (
	"context"
	"reflect"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

const managedWorkerStartAttemptProjectionSQL = `SELECT SUBSTRING(CAST(run_id AS String),0,161),
 SUBSTRING(CAST(status AS String),0,33), SUBSTRING(CAST(worker_id AS String),0,161), updated_at
 FROM attempts WHERE tenant_id=$1 AND attempt_id=$2`
const managedWorkerStartAttemptUpdateSQL = `UPDATE attempts SET status=$1, worker_id=$2, updated_at=$3, payload=CAST($4 AS JsonDocument)
 WHERE tenant_id=$5 AND attempt_id=$6`
const managedWorkerStartCountersSQL = `UPDATE tenant_scheduler_counters SET queue_depth=$1, active_runs=$2, updated_at=$3 WHERE tenant_id=$4`

// startPublishedManagedWorkerJobV2 is the private queued→running mutation for
// one confirmed first lease. The shared publication/source/hold join, lease
// re-read and counter movement happen in the same bounded callback. Running
// replay is read-only and does not issue effect, renewal or provider authority.
func (store *Store) startPublishedManagedWorkerJobV2(ctx context.Context, envelope queuecontract.Envelope, expected domain.Lease) error {
	claim := LeaseClaim{TenantID: expected.TenantID, RunID: expected.RunID, AttemptID: expected.AttemptID, LeaseID: expected.ID,
		WorkerID: expected.WorkerID, Now: expected.AcquiredAt, ExpiresAt: expected.ExpiresAt}
	if store == nil || ctx == nil || ctx.Err() != nil || expected.FenceToken != 1 || validateLeaseClaim(claim) != nil ||
		envelope.Validate() != nil || envelope.Kind != queuecontract.KindDispatchRun || envelope.TenantID != claim.TenantID || envelope.SubjectID != string(claim.RunID) {
		return domain.ErrMembershipDenied
	}
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	if !ok || verifier == nil {
		return domain.ErrMembershipDenied
	}
	return store.ownedAuthorityTx(ctx, func(ctx context.Context, q *ownedAuthorityQuery) error {
		q.metadataCache = make(map[string]ownedMetadataCacheEntry)
		checked, err := store.checkManagedWorkerPublicationV2(ctx, q, verifier, envelope, claim)
		if err != nil || !checked.published {
			return q.budget.deny()
		}
		bucket, err := ydbpartition.BucketV1(string(claim.RunID))
		if err != nil {
			return q.budget.deny()
		}
		lease, err := readManagedConfirmedWorkerLeaseV2(ctx, q, checked.job, checked.source, claim, bucket, expected.FenceToken)
		if err != nil || !reflect.DeepEqual(lease, expected) {
			return q.budget.deny()
		}
		return store.commitManagedWorkerStartV2(ctx, q, checked, lease)
	})
}

func validateManagedWorkerStartProjectionsV2(ctx context.Context, q *ownedAuthorityQuery, run domain.Run, attempt domain.Attempt) error {
	var indexedEvent, indexedStatus string
	if err := q.scanMetadata(ctx, managedDispatchRunIndexSQL, []any{run.TenantID, run.SessionID, run.CreatedAt, run.ID}, &indexedEvent, &indexedStatus); err != nil ||
		indexedEvent != string(run.TriggerEventID) || indexedStatus != string(run.Status) {
		return q.budget.deny()
	}
	var indexedRun, attemptStatus, worker string
	var updated time.Time
	if err := q.scanMetadata(ctx, managedWorkerStartAttemptProjectionSQL, []any{run.TenantID, attempt.ID}, &indexedRun, &attemptStatus, &worker, &updated); err != nil ||
		indexedRun != string(run.ID) || attemptStatus != string(attempt.Status) || worker != attempt.WorkerID || !quotaStorageTimestampEqual(attempt.UpdatedAt, updated) {
		return q.budget.deny()
	}
	return nil
}

func (store *Store) commitManagedWorkerStartV2(ctx context.Context, q *ownedAuthorityQuery, checked checkedManagedWorkerV2, lease domain.Lease) error {
	run, attempt := checked.job.Run, checked.job.Attempt
	if err := validateManagedWorkerStartProjectionsV2(ctx, q, run, attempt); err != nil {
		return err
	}
	if run.Status == domain.RunRunning {
		if !managedWorkerStartedWithinLeaseV2(run, attempt, lease) {
			return q.budget.deny()
		}
		return nil
	}
	if checked.queue == 0 || checked.active >= checked.job.Job.Limits.MaxActiveRuns {
		return q.budget.deny()
	}
	if run.Transition(domain.RunRunning, q.at) != nil || attempt.Transition(domain.AttemptRunning, q.at) != nil {
		return q.budget.deny()
	}
	attempt.WorkerID = lease.WorkerID
	runPayload, err := marshalRunPayload(run)
	if err != nil {
		return q.budget.deny()
	}
	attemptPayload, err := marshal(attempt)
	if err != nil || len(attemptPayload) > ownedAuthorityHeadBytes || attempt.ValidateForRun(run) != nil {
		return q.budget.deny()
	}
	tx := q.canonicalState(store, run.TenantID)
	if err := invalidateRunExplanationTx(ctx, tx, run); err != nil {
		return err
	}
	if err := invalidateAttemptExplanationTx(ctx, tx, run, attempt); err != nil {
		return err
	}
	// These are updates of existing exact rows, not creation or retention TTL
	// refresh. No outbox, lease, quota, source or execution record is rewritten.
	if _, err := q.ExecContext(ctx, managedDispatchRunUpdateSQL, run.Status, run.UpdatedAt, runPayload, run.TenantID, run.ID); err != nil {
		return err
	}
	if _, err := q.ExecContext(ctx, managedDispatchRunBySessionUpdateSQL, run.Status, run.TenantID, run.SessionID, run.CreatedAt, run.ID); err != nil {
		return err
	}
	if _, err := q.ExecContext(ctx, managedWorkerStartAttemptUpdateSQL, attempt.Status, attempt.WorkerID, attempt.UpdatedAt, attemptPayload, run.TenantID, attempt.ID); err != nil {
		return err
	}
	_, err = q.ExecContext(ctx, managedWorkerStartCountersSQL, checked.queue-1, checked.active+1, q.at, run.TenantID)
	return err
}
