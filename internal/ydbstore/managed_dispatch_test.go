package ydbstore

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

type managedDispatchFixtureGraph struct {
	run            domain.Run
	attempt        domain.Attempt
	outbox         domain.DispatchOutbox
	reservationID  domain.QuotaReservationID
	rows, pending  map[string][]driver.Value
	snapshots      [][]driver.Value
	snapshotReads  int
	firstCommitACK func() error // first commit persists every row before returning this ACK
	leaseClaim     *LeaseClaim
}

type managedDispatchSnapshotRows struct {
	graph *managedDispatchFixtureGraph
	index int
}

func (*managedDispatchSnapshotRows) Columns() []string { return []string{"record"} }
func (*managedDispatchSnapshotRows) Close() error      { return nil }
func (r *managedDispatchSnapshotRows) Next(dest []driver.Value) error {
	if r.index == len(r.graph.snapshots) {
		return io.EOF
	}
	copy(dest, r.graph.snapshots[r.index])
	r.graph.snapshotReads++
	r.index++
	return nil
}

func (g *managedDispatchFixtureGraph) lookup(statement string) (managedHoldAuthorityRead, bool) {
	run, a, o := g.run, g.attempt, g.outbox
	query := func(key string, args ...driver.Value) (managedHoldAuthorityRead, bool) {
		return managedHoldAuthorityRead{args: args, row: g.pending[key]}, true
	}
	switch statement {
	case boundedRunPayloadSQL:
		return query("run", string(run.TenantID), string(run.ID))
	case managedDispatchRunIndexSQL:
		return query("run-index", string(run.TenantID), string(run.SessionID), run.CreatedAt, string(run.ID))
	case managedWorkerStartAttemptProjectionSQL:
		return query("attempt-index", string(run.TenantID), string(a.ID))
	case managedDispatchFinalIndexSQL:
		return query("final-index", string(run.TenantID), string(run.SessionID), string(a.ID))
	case managedDispatchCountersSQL:
		return query("counters", string(run.TenantID))
	case managedDispatchAckOutboxSQL:
		return query("outbox-physical", string(run.TenantID), string(o.ID))
	case managedDispatchAckReadySQL:
		return query("dispatch-ready", g.readyKey()...)
	case ownedAdmissionSQL:
		return query("final", string(run.TenantID), string(a.ID))
	case `SELECT SUBSTRING(CAST(record AS String), 0, 8193) FROM run_explanation_heads_v1 WHERE tenant_id=$1 AND run_id=$2`:
		return query("explanation", string(run.TenantID), string(run.ID))
	}
	if read, ok := g.lookupLease(statement); ok {
		return read, true
	}
	if read, ok := g.lookupManagedEffect(statement); ok {
		return read, true
	}
	for _, read := range []struct {
		query, key, id string
	}{
		{`SELECT payload FROM attempts WHERE tenant_id = $1 AND attempt_id = $2`, "attempt", string(a.ID)},
		{`SELECT payload FROM dispatch_outbox WHERE tenant_id = $1 AND dispatch_outbox_id = $2`, "outbox", string(o.ID)},
		{`SELECT payload FROM worker_jobs WHERE tenant_id=$1 AND run_id=$2`, "job", string(run.ID)},
		{`SELECT payload FROM artifact_manifests WHERE tenant_id = $1 AND artifact_manifest_id = $2`, "manifest", string(o.InputManifestID)},
		{`SELECT payload FROM artifact_manifests WHERE tenant_id=$1 AND artifact_manifest_id=$2`, "manifest", string(o.InputManifestID)},
	} {
		if bounded, _, ok := ownedCanonicalJSONSelect(read.query); ok && bounded == statement {
			return query(read.key, string(run.TenantID), read.id)
		}
	}
	return managedHoldAuthorityRead{}, false
}

func (g *managedDispatchFixtureGraph) write(statement string, v []driver.Value) (driver.Result, error) {
	run, attempt := g.run, g.attempt
	pending := g.pending
	if strings.HasPrefix(statement, "INSERT INTO attempt_execution_admissions_v1") {
		if len(v) != 9 || v[0] != string(run.TenantID) || v[1] != string(attempt.ID) || pending["final"] != nil {
			return nil, errManagedStorageFixture
		}
		pending["final"] = []driver.Value{v[7], v[8], v[2], v[3], v[4], v[5], v[6]}
		return driver.RowsAffected(1), nil
	}
	if strings.HasPrefix(statement, "INSERT INTO attempt_execution_admissions_by_session_v1") {
		if len(v) != 4 || v[0] != string(run.TenantID) || v[1] != string(run.SessionID) || v[2] != string(attempt.ID) || pending["final-index"] != nil {
			return nil, errManagedStorageFixture
		}
		pending["final-index"] = []driver.Value{v[3]}
		return driver.RowsAffected(1), nil
	}
	switch statement {
	case managedDispatchAckReadyDeleteSQL:
		if !reflect.DeepEqual(v, g.readyKey()) || pending["dispatch-ready"] == nil {
			return nil, errManagedStorageFixture
		}
		delete(pending, "dispatch-ready")
	case managedDispatchAckPublishSQL:
		if len(v) != 5 || v[0] != string(domain.DispatchPublished) || v[3] != string(run.TenantID) || v[4] != string(g.outbox.ID) || pending["outbox-physical"] == nil {
			return nil, errManagedStorageFixture
		}
		pending["outbox"] = []driver.Value{v[2]}
		pending["outbox-physical"][0], pending["outbox-physical"][3], pending["outbox-physical"][5] = v[2], v[0], v[1]
	case managedDispatchJobInsertSQL:
		if len(v) != 7 || v[0] != string(run.TenantID) || v[1] != string(run.ID) || v[2] != string(attempt.ID) || v[3] != string(g.reservationID) || pending["job"] != nil {
			return nil, errManagedStorageFixture
		}
		pending["job"] = []driver.Value{v[6]}
	case managedDispatchRunUpdateSQL:
		if len(v) != 5 || (v[0] != string(domain.RunQueued) && v[0] != string(domain.RunRunning)) || v[3] != string(run.TenantID) || v[4] != string(run.ID) {
			return nil, errManagedStorageFixture
		}
		pending["run"] = []driver.Value{v[2]}
	case managedDispatchRunBySessionUpdateSQL:
		if len(v) != 5 || (v[0] != string(domain.RunQueued) && v[0] != string(domain.RunRunning)) || v[1] != string(run.TenantID) || v[2] != string(run.SessionID) || v[3] != run.CreatedAt || v[4] != string(run.ID) {
			return nil, errManagedStorageFixture
		}
		pending["run-index"] = []driver.Value{string(run.TriggerEventID), v[0]}
	case managedDispatchQueueInsertSQL:
		if len(v) != 4 || v[0] != string(run.TenantID) || v[1] != int64(1) || v[2] != int64(0) || pending["counters"] != nil {
			return nil, errManagedStorageFixture
		}
		pending["counters"] = append([]driver.Value(nil), v[1:]...)
	case managedDispatchQueueUpdateSQL:
		if len(v) != 3 || v[0] != int64(1) || v[2] != string(run.TenantID) || len(pending["counters"]) != 3 {
			return nil, errManagedStorageFixture
		}
		old := pending["counters"]
		pending["counters"] = []driver.Value{old[0].(int64) + 1, old[1], v[1]}
	case managedWorkerStartAttemptUpdateSQL:
		if len(v) != 6 || v[0] != string(domain.AttemptRunning) || g.leaseClaim == nil || v[1] != g.leaseClaim.WorkerID ||
			v[4] != string(run.TenantID) || v[5] != string(attempt.ID) || pending["attempt-index"] == nil {
			return nil, errManagedStorageFixture
		}
		pending["attempt"] = []driver.Value{v[3]}
		pending["attempt-index"] = []driver.Value{string(run.ID), v[0], v[1], v[2]}
	case managedWorkerStartCountersSQL:
		old := pending["counters"]
		if len(v) != 4 || len(old) != 3 || v[0] != old[0].(int64)-1 || v[1] != old[1].(int64)+1 || v[3] != string(run.TenantID) {
			return nil, errManagedStorageFixture
		}
		pending["counters"] = append([]driver.Value(nil), v[:3]...)
	case ownedAttemptEffectParentInsertSQL, ownedAttemptPreparationBurnUpdateSQL, ownedOperationAccountingWriteSQL, ownedAllocationRegistrationCreateSQL:
		return g.writeManagedEffect(statement, v)
	default:
		switch {
		case strings.HasPrefix(statement, "UPSERT INTO run_explanation_heads_v1") && len(v) == 4 && v[0] == string(run.TenantID) && v[1] == string(run.ID):
			pending["explanation"] = []driver.Value{v[3]}
		case strings.HasPrefix(statement, "UPSERT INTO audit_events") && len(v) == 10 && v[0] == string(run.TenantID) && v[4] == "scheduler.admitted" && v[6] == string(run.ID):
			pending["audit"] = append([]driver.Value(nil), v...)
		default:
			return g.writeLease(statement, v)
		}
	}
	return driver.RowsAffected(1), nil
}

func newManagedDispatchFixture(t *testing.T) (*managedHoldSQLFixture, *Store, ports.DispatchAdmissionRequest) {
	t.Helper()
	f, store, attempt, outbox, hold, _ := signedManagedCapacityTestInputs(t)
	f.run.Status = domain.RunCreated
	manifest := domain.ArtifactManifest{ID: outbox.InputManifestID, TenantID: f.run.TenantID, RunID: f.run.ID,
		Artifacts: []domain.Artifact{}, CreatedAt: f.at}
	f.dispatch = &managedDispatchFixtureGraph{run: f.run.Clone(), attempt: attempt, outbox: outbox.Clone(), reservationID: hold.ID, rows: map[string][]driver.Value{
		"run":           {managedAdmissionTestJSON(t, f.run)},
		"run-index":     {string(f.run.TriggerEventID), string(f.run.Status)},
		"attempt":       {managedAdmissionTestJSON(t, attempt)},
		"attempt-index": {string(f.run.ID), string(attempt.Status), attempt.WorkerID, attempt.UpdatedAt},
		"outbox":        {managedAdmissionTestJSON(t, outbox)},
		"manifest":      {managedAdmissionTestJSON(t, manifest)},
	}}
	return f, store, ports.DispatchAdmissionRequest{
		TenantID: f.run.TenantID, OutboxID: outbox.ID, RunID: f.run.ID, AttemptID: attempt.ID, ReservationID: hold.ID, Now: f.at, HoldUntil: hold.ExpiresAt,
		Limits:   domain.ProductLimits{MaxTenantQueueDepth: 2, MaxActiveRuns: 1, MaxRuntime: time.Minute, MaxTurns: 1, MaxInputBytes: 1 << 20, MaxContextBytes: 1 << 20, MaxArtifacts: 1, MaxContextEvents: 100, MaxToolEvents: 8, MaxToolEventBytes: 1 << 18},
		Workload: domain.WorkloadShape{Runtime: time.Second, Turns: 1, InputBytes: 1, ContextBytes: 1},
	}
}

func TestManagedResourceDispatchCommitsOneGraphAndExactReadOnlyReplay(t *testing.T) {
	for _, mode := range []string{"new counters", "existing counters"} {
		t.Run(mode, func(t *testing.T) {
			f, store, request := newManagedDispatchFixture(t)
			wantDepth := int64(1)
			if mode == "existing counters" {
				f.dispatch.rows["counters"] = []driver.Value{int64(1), int64(0), f.at}
				wantDepth++
			}
			result, err := store.admitManagedResourceDispatchV2(t.Context(), request)
			if err != nil || !result.Admitted || result.Code != "admitted" || result.Delivery != ports.DispatchDeliveryManagedQueue ||
				f.writes != 11 || f.commits != 1 || f.queries+f.writes > ownedAuthorityMaxStatements {
				t.Fatalf("complete bounded admission: err=%v result=%+v queries=%d writes=%d commits=%d", err, result, f.queries, f.writes, f.commits)
			}
			g := f.dispatch
			var run domain.Run
			var job domain.WorkerJob
			if err := json.Unmarshal([]byte(g.rows["run"][0].(string)), &run); err != nil || run.Status != domain.RunQueued {
				t.Fatalf("run not queued atomically: %v", err)
			}
			if err := json.Unmarshal([]byte(g.rows["job"][0].(string)), &job); err != nil || job.ValidateForRun(run) != nil ||
				job.ReservationID != request.ReservationID || job.OwnedExecutionSourceRecord != g.outbox.OwnedExecutionSourceRecord {
				t.Fatalf("job did not preserve original authority: %v", err)
			}
			final, err := domain.DecodeAttemptExecutionAdmissionV1([]byte(g.rows["final"][0].(string)))
			if err != nil || final.ReservationID != job.ReservationID || g.rows["counters"][0] != wantDepth ||
				g.rows["run-index"][1] != string(domain.RunQueued) || len(f.expiry) != 1 ||
				f.slot[1] != string(run.ID) || f.quota[5] != string(domain.ReservationHeld) {
				t.Fatalf("partial graph committed: err=%v", err)
			}
			before, quota, slot, expiry := cloneLocalInstallationRows(g.rows), append([]driver.Value(nil), f.quota...),
				append([]driver.Value(nil), f.slot...), cloneLocalInstallationRows(f.expiry)
			f.at = f.at.Add(time.Second)
			result, err = store.admitManagedResourceDispatchV2(t.Context(), request)
			if err != nil || !result.Admitted || result.Code != "already_admitted" || f.writes != 11 || f.commits != 2 ||
				!reflect.DeepEqual(g.rows, before) || !reflect.DeepEqual(f.quota, quota) ||
				!reflect.DeepEqual(f.slot, slot) || !reflect.DeepEqual(f.expiry, expiry) {
				t.Fatalf("exact replay changed admission: err=%v result=%+v writes=%d commits=%d", err, result, f.writes, f.commits)
			}
		})
	}
}

func TestManagedResourceDispatchDeniesPressureOrPartialOriginalWithoutWrites(t *testing.T) {
	for _, fault := range []string{"queue full", "active limit", "orphan job", "orphan final index", "wrong run index", "published outbox"} {
		t.Run(fault, func(t *testing.T) {
			f, store, request := newManagedDispatchFixture(t)
			g := f.dispatch
			switch fault {
			case "queue full":
				g.rows["counters"] = []driver.Value{int64(request.Limits.MaxTenantQueueDepth), int64(0), f.at}
			case "active limit":
				g.rows["counters"] = []driver.Value{int64(0), int64(request.Limits.MaxActiveRuns), f.at}
			case "orphan job":
				g.rows["job"] = []driver.Value{`{}`}
			case "orphan final index":
				g.rows["final-index"] = []driver.Value{string(f.run.ID)}
			case "wrong run index":
				g.rows["run-index"][0] = "foreign-trigger"
			case "published outbox":
				outbox := g.outbox.Clone()
				outbox.Status = domain.DispatchPublished
				g.rows["outbox"] = []driver.Value{managedAdmissionTestJSON(t, outbox)}
			}
			before := cloneLocalInstallationRows(g.rows)
			result, err := store.admitManagedResourceDispatchV2(t.Context(), request)
			if fault == "queue full" || fault == "active limit" {
				if err != nil || !strings.HasPrefix(result.Code, "tenant_") {
					t.Fatalf("expected safe pressure code, got %q / %v", result.Code, err)
				}
			} else if !errors.Is(err, domain.ErrMembershipDenied) || result.Delivery != "" {
				t.Fatalf("partial original exposed authority: result=%+v err=%v", result, err)
			}
			if result.Admitted || f.writes != 0 || !reflect.DeepEqual(g.rows, before) || len(f.quota) != 0 || len(f.slot) != 0 || len(f.expiry) != 0 {
				t.Fatalf("denied admission changed state: result=%+v writes=%d", result, f.writes)
			}
		})
	}
}

func TestManagedResourceDispatchRecoversOnlyConfirmedOriginalAfterLostCommitACK(t *testing.T) {
	for _, mode := range []string{"sdk_retry", "membership_revoked", "unresolved_then_replay", "missing_counters", "zero_queue"} {
		t.Run(mode, func(t *testing.T) {
			f, store, request := newManagedDispatchFixture(t)
			g := f.dispatch
			originalTime := f.at
			var original, expiry map[string][]driver.Value
			var slot, reservation []driver.Value
			ackCalls, initialStatements := 0, 0
			g.firstCommitACK = func() error {
				ackCalls++
				initialStatements = f.queries + f.writes
				switch mode {
				case "missing_counters":
					delete(g.rows, "counters")
				case "zero_queue":
					g.rows["counters"][0] = int64(0)
				}
				original, expiry = cloneLocalInstallationRows(g.rows), cloneLocalInstallationRows(f.expiry)
				slot, reservation = append([]driver.Value(nil), f.slot...), append([]driver.Value(nil), f.quota...)
				f.at = f.at.Add(time.Second) // new callback sees a different database clock
				if mode == "membership_revoked" {
					read := f.authorityReads[ownedAdmissionPrincipalSQL]
					var member domain.TenantMembership
					if err := json.Unmarshal([]byte(read.row[5].(string)), &member); err != nil {
						t.Fatal(err)
					}
					member.Status, member.SecurityVersion, member.UpdatedAt = domain.TenantMembershipRevoked, member.SecurityVersion+1, f.at
					read.row[5], read.row[7], read.row[8] = managedAdmissionTestJSON(t, member), string(member.Status), int64(member.SecurityVersion)
					f.authorityReads[ownedAdmissionPrincipalSQL] = read
				}
				lost := errors.New("synthetic missing commit acknowledgement")
				if mode == "unresolved_then_replay" {
					return lost
				}
				return retry.RetryableError(lost, retry.WithBackoff(retry.TypeNoBackoff))
			}
			ctx, cancel := ownedAuthorityCallContext(t.Context())
			defer cancel()
			budget := ctx.Value(ownedAuthorityCallContextKey{}).(*ownedAuthorityBudget)
			got, err := store.admitManagedResourceDispatchV2(ctx, request)
			bare := ports.DispatchAdmissionResult{RunID: request.RunID, AttemptID: request.AttemptID}
			if mode == "sdk_retry" {
				if err != nil || !got.Admitted || got.Code != "already_admitted" || got.Delivery != ports.DispatchDeliveryManagedQueue || budget.callbacks != 2 || f.commits != 2 {
					t.Fatalf("SDK did not resolve with original: admitted=%t code=%q err=%v callbacks=%d commits=%d", got.Admitted, got.Code, err, budget.callbacks, f.commits)
				}
			} else {
				wantCallbacks := 2
				if mode == "unresolved_then_replay" {
					wantCallbacks = 1
				}
				if !errors.Is(err, domain.ErrMembershipDenied) || !reflect.DeepEqual(got, bare) || budget.callbacks != wantCallbacks || f.commits != 1 {
					t.Fatalf("unconfirmed/unauthorized outcome escaped: admitted=%t code=%q err=%v callbacks=%d commits=%d", got.Admitted, got.Code, err, budget.callbacks, f.commits)
				}
			}
			if ackCalls != 1 || initialStatements > ownedAuthorityMaxStatements || budget.statements != f.queries+f.writes || budget.statements > ownedAuthorityMaxTotalStatements || budget.bytes > ownedAuthorityMaxBytes || budget.writes != 11 {
				t.Fatalf("unexpected logical budget: ACKs=%d first=%d total=%d bytes=%d writes=%d", ackCalls, initialStatements, budget.statements, budget.bytes, budget.writes)
			}
			if mode == "unresolved_then_replay" {
				// A later explicit recovery may have a new requested hold horizon;
				// this does not extend or reissue the committed original reservation.
				request.Now, request.HoldUntil = f.at, request.HoldUntil.Add(time.Second)
				got, err := store.admitManagedResourceDispatchV2(t.Context(), request)
				if err != nil || !got.Admitted || got.Code != "already_admitted" || f.commits != 2 {
					t.Fatalf("explicit recovery did not confirm original: admitted=%t code=%q err=%v commits=%d", got.Admitted, got.Code, err, f.commits)
				}
			}
			if f.writes != 11 || len(expiry) != 1 || !reflect.DeepEqual(original, g.rows) || !reflect.DeepEqual(expiry, f.expiry) ||
				!reflect.DeepEqual(slot, f.slot) || !reflect.DeepEqual(reservation, f.quota) {
				t.Fatalf("commit recovery changed durable graph or duplicated capacity: writes=%d expiry-rows=%d", f.writes, len(f.expiry))
			}
			if mode != "missing_counters" && mode != "zero_queue" && g.rows["counters"][0] != int64(1) {
				t.Fatal("original queued unit missing")
			}
			var job domain.WorkerJob
			if err := json.Unmarshal([]byte(g.rows["job"][0].(string)), &job); err != nil || !job.CreatedAt.Equal(originalTime) || job.ReservationID != request.ReservationID {
				t.Fatalf("commit recovery lost original job timestamp/identity: %v", err)
			}
		})
	}
}

func TestManagedResourceDispatchLateFailureRollsBackWholeGraph(t *testing.T) {
	for _, index := range []int{6, 9, 11} { // job, queue counter, final audit
		t.Run(string(rune('a'+index)), func(t *testing.T) {
			f, store, request := newManagedDispatchFixture(t)
			before := cloneLocalInstallationRows(f.dispatch.rows)
			f.failWrite = index
			result, err := store.admitManagedResourceDispatchV2(t.Context(), request)
			if !errors.Is(err, domain.ErrMembershipDenied) || result.Admitted || result.Delivery != "" || f.writes != index ||
				f.commits != 0 || f.rollbacks != 1 || len(f.quota) != 0 || len(f.slot) != 0 || len(f.expiry) != 0 ||
				!reflect.DeepEqual(f.dispatch.rows, before) {
				t.Fatalf("late failure escaped atomic rollback: result=%+v err=%v writes=%d commits=%d rollbacks=%d", result, err, f.writes, f.commits, f.rollbacks)
			}
		})
	}
}

func TestManagedResourceDispatchChargesCompleteSnapshotSelection(t *testing.T) {
	for _, count := range []int{16, 17} {
		name := "bounded"
		if count == 17 {
			name = "over_queried_cap"
		}
		t.Run(name, func(t *testing.T) {
			f, store, request := newManagedDispatchFixture(t)
			g := f.dispatch
			g.outbox.ContextWindow = &domain.SessionContextWindow{ThroughSequence: 32}
			g.rows["outbox"] = []driver.Value{managedAdmissionTestJSON(t, g.outbox)}
			for i := 0; i < count; i++ {
				version := uint64(count - i)
				snapshot := domain.SessionSnapshot{ID: "snapshot-dispatch", TenantID: g.run.TenantID, SessionID: g.run.SessionID,
					Version: version, ThroughSequence: version, EventCount: version, UncompressedSize: 1, CreatedAt: f.at,
					FormatVersion: domain.SessionSnapshotFormatV1, Compression: domain.SessionSnapshotCompressionZstandard,
					Payload: domain.BlobRef{TenantID: g.run.TenantID, Size: 1, SHA256: strings.Repeat("a", 64),
						Key: domain.SessionSnapshotObjectKey(g.run.TenantID, g.run.SessionID, version)}}
				if err := snapshot.Validate(); err != nil {
					t.Fatal(err)
				}
				raw := managedAdmissionTestJSON(t, snapshot)
				g.snapshots = append(g.snapshots, []driver.Value{raw + strings.Repeat(" ", admittedSnapshotMetadataBytes-len(raw))})
			}
			result, err := store.admitManagedResourceDispatchV2(t.Context(), request)
			if g.snapshotReads != count {
				t.Fatalf("snapshot reads=%d want %d; err=%v", g.snapshotReads, count, err)
			}
			if count == 17 {
				if !errors.Is(err, domain.ErrMembershipDenied) || result.Admitted || f.writes != 0 || f.commits != 0 {
					t.Fatalf("unbounded snapshot response was accepted: admitted=%t err=%v writes=%d", result.Admitted, err, f.writes)
				}
				return
			}
			if err != nil || !result.Admitted || result.ThroughSequence != 32 || f.queries+f.writes > ownedAuthorityMaxStatements {
				t.Fatalf("bounded snapshot response missed admission: admitted=%t through=%d err=%v statements=%d", result.Admitted, result.ThroughSequence, err, f.queries+f.writes)
			}
			var job domain.WorkerJob
			if err := json.Unmarshal([]byte(g.rows["job"][0].(string)), &job); err != nil || job.ContextWindow == nil ||
				job.ContextWindow.SnapshotVersion == nil || *job.ContextWindow.SnapshotVersion != 16 ||
				job.ContextWindow.AfterSequence != 16 || job.ContextWindow.ThroughSequence != 32 {
				t.Fatalf("expected latest bounded snapshot to be pinned: %v", err)
			}
		})
	}
}
