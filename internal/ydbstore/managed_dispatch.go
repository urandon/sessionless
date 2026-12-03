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
	"gitcode.com/urandon/sessionless/internal/runexplanation"
	"gitcode.com/urandon/sessionless/internal/scheduler"
)

const managedDispatchFinalIndexSQL = `SELECT SUBSTRING(CAST(run_id AS String),0,161)
 FROM attempt_execution_admissions_by_session_v1 WHERE tenant_id=$1 AND session_id=$2 AND attempt_id=$3`
const managedDispatchCountersSQL = `SELECT queue_depth, active_runs, updated_at
 FROM tenant_scheduler_counters WHERE tenant_id=$1`
const managedDispatchRunIndexSQL = `SELECT SUBSTRING(CAST(trigger_event_id AS String),0,161), SUBSTRING(CAST(status AS String),0,33)
 FROM runs_by_session WHERE tenant_id=$1 AND session_id=$2 AND created_at=$3 AND run_id=$4`
const managedDispatchQueueInsertSQL = `INSERT INTO tenant_scheduler_counters
 (tenant_id, queue_depth, active_runs, updated_at) VALUES ($1,$2,$3,$4)`
const managedDispatchQueueUpdateSQL = `UPDATE tenant_scheduler_counters
 SET queue_depth=queue_depth+$1, updated_at=$2 WHERE tenant_id=$3`
const managedDispatchRunUpdateSQL = `UPDATE runs SET status=$1, updated_at=$2, payload=CAST($3 AS JsonDocument)
 WHERE tenant_id=$4 AND run_id=$5`
const managedDispatchRunBySessionUpdateSQL = `UPDATE runs_by_session SET status=$1
 WHERE tenant_id=$2 AND session_id=$3 AND created_at=$4 AND run_id=$5`
const managedDispatchJobInsertSQL = `INSERT INTO worker_jobs
 (tenant_id,run_id,attempt_id,reservation_id,created_at,retention_expire_at,payload)
 VALUES ($1,$2,$3,$4,$5,$6,CAST($7 AS JsonDocument))`

// admitManagedResourceDispatchV2 is the unmounted managed counterpart of the
// existing scheduler callback. It commits the whole queue admission before
// exposing an outcome. It does not publish to the queue or enable serving,
// claims, reconciliation or execution. The caller must be trusted composition.
func (store *Store) admitManagedResourceDispatchV2(ctx context.Context, request ports.DispatchAdmissionRequest) (ports.DispatchAdmissionResult, error) {
	bare := ports.DispatchAdmissionResult{RunID: request.RunID, AttemptID: request.AttemptID}
	if store == nil || ctx == nil || ctx.Err() != nil {
		return bare, domain.ErrMembershipDenied
	}
	if err := validateAdmissionRequest(request); err != nil {
		return bare, err
	}
	if verifier, ok := store.ownedAttemptEffectSourceVerifier.(*managedsource.VerifierV1); !ok || verifier == nil {
		return bare, domain.ErrMembershipDenied
	}
	result := bare
	err := store.ownedAuthorityTx(ctx, func(ctx context.Context, q *ownedAuthorityQuery) error {
		result = bare // never leak a previous callback's speculative result
		q.ownedAdmission = true
		q.metadataCache = make(map[string]ownedMetadataCacheEntry)
		q.explanationPending = make(map[domain.RunID]runexplanation.HeadV1)
		return store.admitManagedResourceDispatchCallbackV2(ctx, q, request, &result)
	})
	if err != nil {
		return bare, err
	}
	return result, nil
}

func (store *Store) admitManagedResourceDispatchCallbackV2(ctx context.Context, q *ownedAuthorityQuery, request ports.DispatchAdmissionRequest, result *ports.DispatchAdmissionResult) error {
	tx := q.canonicalState(store, request.TenantID)
	run, found, err := tx.GetRun(ctx, request.RunID)
	if err != nil || !found || run.Validate() != nil || run.ID != request.RunID || run.TenantID != request.TenantID ||
		run.ManagedCapacityAssociation == nil || run.CancellationRequestedAt != nil || run.UpdatedAt.After(q.at) {
		return q.budget.deny()
	}
	var indexedEvent, indexedStatus string
	if err := q.scanMetadata(ctx, managedDispatchRunIndexSQL, []any{run.TenantID, run.SessionID, run.CreatedAt, run.ID}, &indexedEvent, &indexedStatus); err != nil ||
		indexedEvent != string(run.TriggerEventID) || indexedStatus != string(run.Status) {
		return q.budget.deny()
	}
	attempt, found, err := tx.GetAttempt(ctx, request.AttemptID)
	if err != nil || !found || attempt.ID != request.AttemptID || attempt.ValidateForRun(run) != nil || attempt.Status != domain.AttemptCreated ||
		attempt.UpdatedAt.After(q.at) {
		return q.budget.deny()
	}
	outbox, found, err := readJSON[domain.DispatchOutbox](ctx, q,
		`SELECT payload FROM dispatch_outbox WHERE tenant_id = $1 AND dispatch_outbox_id = $2`, request.TenantID, request.OutboxID)
	if err != nil || !found || outbox.ID != request.OutboxID || outbox.Status != domain.DispatchPending ||
		outbox.Origin == nil || outbox.Origin.Frontend != domain.FrontendWeb || outbox.DeliveryChat.ChatID != 0 ||
		outbox.ValidateForAttempt(run, attempt) != nil || outbox.UpdatedAt.After(q.at) {
		return q.budget.deny()
	}
	result.SessionID, result.Delivery = run.SessionID, ports.DispatchDeliveryManagedQueue
	if outbox.ContextWindow != nil {
		result.ThroughSequence = outbox.ContextWindow.ThroughSequence
	}
	modeled := run.Clone()
	switch run.Status {
	case domain.RunCreated, domain.RunQuotaBlocked:
		if modeled.Transition(domain.RunAdmitted, q.at) != nil || modeled.Transition(domain.RunQueued, q.at) != nil {
			return q.budget.deny()
		}
	case domain.RunAdmitted:
		if modeled.Transition(domain.RunQueued, q.at) != nil {
			return q.budget.deny()
		}
	case domain.RunQueued:
	default:
		return q.budget.deny()
	}
	original, hasHold, err := readQuotaReservationStorageV1(ctx, tx, run, request.ReservationID)
	if err != nil || hasHold != (run.Status == domain.RunQueued) {
		return q.budget.deny() // queued state cannot silently be repaired
	}
	if !hasHold {
		original = domain.QuotaReservation{ID: request.ReservationID, TenantID: run.TenantID, RunID: run.ID, ManagedCapacityAssociation: modeled.ManagedCapacityAssociation,
			Status: domain.ReservationHeld, CapacityUnits: 1, HeldAt: q.at, UpdatedAt: q.at, ExpiresAt: request.HoldUntil.UTC().Truncate(time.Microsecond)}
	}
	hold, source, err := store.checkManagedDispatchCapacityV2(ctx, tx, modeled, attempt, outbox, original)
	if err != nil {
		return err
	}
	return finishManagedResourceDispatchV2(ctx, q, tx, request, modeled, attempt, outbox, hold, source, hasHold, result)
}

func finishManagedResourceDispatchV2(ctx context.Context, q *ownedAuthorityQuery, tx *stateTx, request ports.DispatchAdmissionRequest, run domain.Run,
	attempt domain.Attempt, outbox domain.DispatchOutbox, hold managedCapacityHoldV2, source domain.AttemptExecutionSourceV1, hasHold bool, result *ports.DispatchAdmissionResult) error {
	final, err := readOwnedAdmission(ctx, q, source.Scope)
	if err != nil {
		return err
	}
	previousJob, hasJob, err := readJSON[domain.WorkerJob](ctx, q,
		`SELECT payload FROM worker_jobs WHERE tenant_id=$1 AND run_id=$2`, run.TenantID, run.ID)
	if err != nil {
		return err
	}
	var indexedRun string
	err = q.scanMetadata(ctx, managedDispatchFinalIndexSQL, []any{run.TenantID, run.SessionID, attempt.ID}, &indexedRun)
	if (err != nil && !errors.Is(err, sql.ErrNoRows)) || hasHold != hasJob || hasHold != (final != nil) || hasHold != (err == nil) ||
		(hasHold && indexedRun != string(run.ID)) {
		return q.budget.deny() // partial or conflicting original is never repaired
	}
	manifest, found, err := readJSON[domain.ArtifactManifest](ctx, q,
		`SELECT payload FROM artifact_manifests WHERE tenant_id = $1 AND artifact_manifest_id = $2`, run.TenantID, outbox.InputManifestID)
	if err != nil || !found || manifest.ID != outbox.InputManifestID || manifest.ValidateForRun(run) != nil || manifest.CreatedAt.After(q.at) {
		return q.budget.deny()
	}
	queue, active, countersFound, err := readManagedDispatchCountersV2(ctx, q, run.TenantID)
	if err != nil {
		return err
	}
	if hasHold {
		// A queued managed job occupies at least one tenant queue unit. Do not
		// re-publish or repair a partial commit with no queue-counter row/unit.
		if !countersFound || queue == 0 || previousJob.ValidateForRun(run) != nil ||
			!ownedAdmissionMatches(final, source, outbox.OwnedExecutionSourceRecord, hold.original, previousJob) ||
			!managedDispatchContextMatches(outbox.ContextWindow, previousJob.ContextWindow) ||
			!reflect.DeepEqual(previousJob, managedDispatchWorkerJobV2(run, outbox, request, previousJob.ContextWindow, hold.original.HeldAt)) {
			return q.budget.deny()
		}
		replayed, err := hold.reserve(ctx)
		if err != nil {
			return err
		}
		if !replayed {
			return q.budget.deny()
		}
		result.Admitted, result.State, result.Code = true, domain.SchedulerPressured, "already_admitted"
		return nil
	}

	slot, slotFound, err := hold.readSlot(ctx)
	if err != nil {
		return err
	}
	if !slotFound {
		slot = domain.SubscriptionSchedulerSlot{TenantID: run.TenantID, ManagedCapacityAssociation: run.ManagedCapacityAssociation,
			State: domain.SchedulerReady, UpdatedAt: q.at}
	}
	decision, err := scheduler.Evaluate(q.at, request.Limits, request.Workload, scheduler.Snapshot{
		Slot: slot, ManagedSourceReady: true, QueueDepth: queue, ActiveRuns: active,
	})
	if err != nil {
		return q.budget.deny()
	}
	result.State, result.Code, result.RetryAt = decision.State, decision.Code, decision.RetryAt
	if !decision.Admit {
		return nil // pressure is not authority to replace any durable admission
	}
	window, err := selectAdmittedContextWindow(ctx, tx, run.SessionID, outbox.ContextWindow)
	if err != nil {
		return err
	}
	job := managedDispatchWorkerJobV2(run, outbox, request, window, q.at)
	jobPayload, err := marshal(job)
	if err != nil || len(jobPayload) > ownedCanonicalEnvelopeBytes || job.ValidateForRun(run) != nil {
		return q.budget.deny()
	}
	runPayload, err := marshalRunPayload(run)
	if err != nil {
		return q.budget.deny()
	}
	admission, err := domain.BuildAttemptExecutionAdmissionV1(source, hold.original.ID, q.at)
	if err != nil {
		return q.budget.deny()
	}
	replayed, err := hold.reserve(ctx)
	if err != nil {
		return err
	}
	if replayed {
		return q.budget.deny() // the held replay branch must have its job and final
	}
	if err := writeManagedResourceDispatchV2(ctx, q, tx, run, attempt, job, admission, runPayload, jobPayload, countersFound); err != nil {
		return err
	}
	result.Admitted = true
	return nil
}

func managedDispatchContextMatches(original, admitted *domain.SessionContextWindow) bool {
	if original == nil || admitted == nil {
		return original == nil && admitted == nil
	}
	return original.ThroughSequence == admitted.ThroughSequence
}

func managedDispatchWorkerJobV2(run domain.Run, outbox domain.DispatchOutbox, request ports.DispatchAdmissionRequest, window *domain.SessionContextWindow, at time.Time) domain.WorkerJob {
	job := domain.WorkerJob{
		TenantID: run.TenantID, RunID: run.ID, SessionID: run.SessionID, TriggerEventID: run.TriggerEventID,
		AttemptID: outbox.AttemptID, ReservationID: request.ReservationID, InputManifestID: outbox.InputManifestID,
		ContextSnapshot: outbox.ContextSnapshot, ContextWindow: window, WorkspaceSnapshot: outbox.WorkspaceSnapshot,
		SkillBundle: outbox.SkillBundle, AllowedMCPServers: outbox.AllowedMCPServers, CredentialOwnerUserID: outbox.CredentialOwnerUserID,
		ExecutionPlacementV2: outbox.ExecutionPlacementV2, HarnessBinding: outbox.HarnessBinding, SubstrateBinding: outbox.SubstrateBinding,
		AdmissionCostCeiling: outbox.AdmissionCostCeiling, ManagedCapacityAssociation: run.ManagedCapacityAssociation, ManagedDispatchOutboxID: outbox.ID,
		OwnedExecutionSourceRecord: outbox.OwnedExecutionSourceRecord, Limits: request.Limits, Origin: outbox.Origin, CreatedAt: at,
	}
	return job.Clone()
}

func readManagedDispatchCountersV2(ctx context.Context, q *ownedAuthorityQuery, tenant domain.TenantID) (queue, active uint32, found bool, err error) {
	var updated time.Time
	err = q.scanMetadata(ctx, managedDispatchCountersSQL, []any{tenant}, &queue, &active, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil || updated.IsZero() || updated.After(q.at) {
		return 0, 0, false, q.budget.deny()
	}
	return queue, active, true, nil
}

func writeManagedResourceDispatchV2(ctx context.Context, q *ownedAuthorityQuery, tx *stateTx, run domain.Run, attempt domain.Attempt,
	job domain.WorkerJob, admission domain.AttemptExecutionAdmissionV1, runPayload, jobPayload string, countersFound bool) error {
	if err := writeOwnedAdmission(ctx, q, admission); err != nil {
		return err
	}
	if _, err := q.ExecContext(ctx, managedDispatchJobInsertSQL,
		job.TenantID, job.RunID, job.AttemptID, job.ReservationID, job.CreatedAt, job.CreatedAt.Add(tx.store.operationalRetention), jobPayload); err != nil {
		return err
	}
	if err := invalidateRunExplanationTx(ctx, tx, run); err != nil {
		return err
	}
	if _, err := q.ExecContext(ctx, managedDispatchRunUpdateSQL, run.Status, run.UpdatedAt, runPayload, run.TenantID, run.ID); err != nil {
		return err
	}
	if _, err := q.ExecContext(ctx, managedDispatchRunBySessionUpdateSQL, run.Status, run.TenantID, run.SessionID, run.CreatedAt, run.ID); err != nil {
		return err
	}
	if countersFound {
		if _, err := q.ExecContext(ctx, managedDispatchQueueUpdateSQL, uint32(1), q.at, run.TenantID); err != nil {
			return err
		}
	} else if _, err := q.ExecContext(ctx, managedDispatchQueueInsertSQL, run.TenantID, uint32(1), uint32(0), q.at); err != nil {
		return err
	}
	if err := recordAdmissionExplanationTx(ctx, tx, run, attempt, job.ExecutionPlacementV2, "admitted", q.at); err != nil {
		return err
	}
	if err := q.flushAdmissionExplanation(ctx, run.ID, run.TenantID); err != nil {
		return err
	}
	return appendSchedulerAudit(ctx, tx, q.at, "scheduler.admitted", "run", string(run.ID), "held", map[string]any{"reservation_id": job.ReservationID})
}
