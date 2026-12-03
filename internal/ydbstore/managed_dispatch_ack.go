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
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

const managedDispatchAckOutboxSQL = `SELECT SUBSTRING(CAST(payload AS String),0,131073),
 SUBSTRING(CAST(run_id AS String),0,161), SUBSTRING(CAST(attempt_id AS String),0,161), SUBSTRING(CAST(status AS String),0,33), created_at, updated_at
 FROM dispatch_outbox WHERE tenant_id=$1 AND dispatch_outbox_id=$2`
const managedDispatchAckReadySQL = `SELECT SUBSTRING(CAST(run_id AS String),0,161), SUBSTRING(CAST(attempt_id AS String),0,161)
 FROM dispatch_ready_v2 WHERE shard_bucket=$1 AND available_at=$2 AND tenant_id=$3 AND dispatch_outbox_id=$4`
const managedDispatchAckReadyDeleteSQL = `DELETE FROM dispatch_ready_v2
 WHERE shard_bucket=$1 AND available_at=$2 AND tenant_id=$3 AND dispatch_outbox_id=$4`
const managedDispatchAckPublishSQL = `UPDATE dispatch_outbox SET status=$1, updated_at=$2, payload=CAST($3 AS JsonDocument)
 WHERE tenant_id=$4 AND dispatch_outbox_id=$5`

// acknowledgeManagedResourceDispatchV2 is the private storage transition for
// the trusted dispatcher AFTER a successful queue Publish. An ACK records
// transport progress only: it neither grants current execution authority nor
// renews the hold. A worker may already have consumed the queue message.
func (store *Store) acknowledgeManagedResourceDispatchV2(ctx context.Context, tenant domain.TenantID, id domain.DispatchOutboxID) error {
	if store == nil || ctx == nil || ctx.Err() != nil || tenant.Validate() != nil || id.Validate() != nil {
		return domain.ErrMembershipDenied
	}
	verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1)
	if !ok || verifier == nil {
		return domain.ErrMembershipDenied
	}
	return store.ownedAuthorityTx(ctx, func(ctx context.Context, q *ownedAuthorityQuery) error {
		outbox, err := readManagedDispatchAckOutboxV2(ctx, q, tenant, id)
		if err != nil {
			return err
		}
		if err := store.checkManagedDispatchAckOriginalV2(ctx, q, verifier, outbox); err != nil {
			return err
		}
		return writeManagedDispatchAckV2(ctx, q, outbox)
	})
}

func readManagedDispatchAckOutboxV2(ctx context.Context, q *ownedAuthorityQuery, tenant domain.TenantID, id domain.DispatchOutboxID) (domain.DispatchOutbox, error) {
	var outbox domain.DispatchOutbox
	var raw, run, attempt, status string
	var created, updated time.Time
	err := q.scanMetadata(ctx, managedDispatchAckOutboxSQL, []any{tenant, id}, &raw, &run, &attempt, &status, &created, &updated)
	if err != nil || len(raw) > ownedCanonicalEnvelopeBytes || decodeOwnedEffectCanonicalJSON(raw, &outbox) != nil ||
		outbox.TenantID != tenant || outbox.ID != id || string(outbox.RunID) != run || string(outbox.AttemptID) != attempt ||
		string(outbox.Status) != status || (outbox.Status != domain.DispatchPending && outbox.Status != domain.DispatchPublished) ||
		!quotaStorageTimestampEqual(outbox.CreatedAt, created) || !quotaStorageTimestampEqual(outbox.UpdatedAt, updated) || outbox.UpdatedAt.After(q.at) ||
		outbox.ManagedCapacityAssociation == nil || outbox.Origin == nil || outbox.Origin.Frontend != domain.FrontendWeb || outbox.DeliveryChat.ChatID != 0 {
		return domain.DispatchOutbox{}, q.budget.deny()
	}
	return outbox, nil
}

func (store *Store) checkManagedDispatchAckOriginalV2(ctx context.Context, q *ownedAuthorityQuery, verifier *managedsource.VerifierV1, outbox domain.DispatchOutbox) error {
	tx := q.canonicalState(store, outbox.TenantID)
	run, found, err := tx.GetRun(ctx, outbox.RunID)
	if err != nil || !found || run.ID != outbox.RunID || run.TenantID != outbox.TenantID || run.ManagedCapacityAssociation == nil || run.UpdatedAt.After(q.at) ||
		(run.Status != domain.RunQueued && run.Status != domain.RunRunning && run.Status != domain.RunQuotaBlocked && !run.Status.Terminal()) {
		return q.budget.deny()
	}
	attempt, found, err := tx.GetAttempt(ctx, outbox.AttemptID)
	if err != nil || !found || attempt.ID != outbox.AttemptID || attempt.UpdatedAt.After(q.at) || outbox.ValidateForAttempt(run, attempt) != nil {
		return q.budget.deny()
	}
	rawJob, err := q.readCanonicalJSON(ctx, `SELECT payload FROM worker_jobs WHERE tenant_id=$1 AND run_id=$2`, run.TenantID, run.ID)
	var job domain.WorkerJob
	if err != nil || decodeOwnedEffectCanonicalJSON(rawJob, &job) != nil || job.ValidateForRun(run) != nil || !managedDispatchContextMatches(outbox.ContextWindow, job.ContextWindow) ||
		!reflect.DeepEqual(job, managedDispatchWorkerJobV2(run, outbox, ports.DispatchAdmissionRequest{ReservationID: job.ReservationID, Limits: job.Limits}, job.ContextWindow, job.CreatedAt)) {
		return q.budget.deny()
	}
	reservation, found, err := readQuotaReservationStorageV1(ctx, tx, run, job.ReservationID)
	if err != nil || !found || reservation.UpdatedAt.After(q.at) {
		return q.budget.deny()
	}
	source, err := domain.DecodeAttemptExecutionSourceV1([]byte(outbox.OwnedExecutionSourceRecord))
	if err != nil || verifier.VerifyOwnedAttemptEffectSource(source) != nil {
		return q.budget.deny()
	}
	final, err := readOwnedAdmission(ctx, q, source.Scope)
	if err != nil || !ownedAdmissionMatches(final, source, outbox.OwnedExecutionSourceRecord, reservation, job) {
		return q.budget.deny()
	}
	var indexedRun string
	if err := q.scanMetadata(ctx, managedDispatchFinalIndexSQL, []any{run.TenantID, run.SessionID, attempt.ID}, &indexedRun); err != nil || indexedRun != string(run.ID) {
		return q.budget.deny()
	}
	return nil
}

func writeManagedDispatchAckV2(ctx context.Context, q *ownedAuthorityQuery, outbox domain.DispatchOutbox) error {
	key, ready, err := readManagedDispatchReadyV2(ctx, q, outbox)
	if err != nil {
		return err
	}
	if outbox.Status == domain.DispatchPublished {
		if ready {
			return q.budget.deny() // never repair a partial acknowledgement
		}
		return nil
	}
	if !ready || outbox.Transition(domain.DispatchPublished, q.at) != nil {
		return q.budget.deny()
	}
	payload, err := marshal(outbox)
	if err != nil || len(payload) > ownedCanonicalEnvelopeBytes {
		return q.budget.deny()
	}
	if _, err := q.ExecContext(ctx, managedDispatchAckReadyDeleteSQL, key...); err != nil {
		return err
	}
	// This receipt never moves retention or overwrites the original key/tuple.
	_, err = q.ExecContext(ctx, managedDispatchAckPublishSQL, outbox.Status, outbox.UpdatedAt, payload, outbox.TenantID, outbox.ID)
	return err
}

func readManagedDispatchReadyV2(ctx context.Context, q *ownedAuthorityQuery, outbox domain.DispatchOutbox) ([]any, bool, error) {
	bucket, err := ydbpartition.BucketV1(string(outbox.ID))
	if err != nil {
		return nil, false, q.budget.deny()
	}
	key := []any{bucket, outbox.CreatedAt, outbox.TenantID, outbox.ID}
	var indexedRun, indexedAttempt string
	err = q.scanMetadata(ctx, managedDispatchAckReadySQL, key, &indexedRun, &indexedAttempt)
	if errors.Is(err, sql.ErrNoRows) {
		return key, false, nil
	}
	if err != nil || indexedRun != string(outbox.RunID) || indexedAttempt != string(outbox.AttemptID) {
		return nil, false, q.budget.deny()
	}
	return key, true, nil
}
