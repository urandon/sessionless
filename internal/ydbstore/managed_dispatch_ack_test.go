package ydbstore

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/outboxwake"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/scheduler"
	"gitcode.com/urandon/sessionless/internal/testkit"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func (g *managedDispatchFixtureGraph) readyKey() []driver.Value {
	bucket, err := ydbpartition.BucketV1(string(g.outbox.ID))
	if err != nil {
		panic(err)
	}
	return []driver.Value{int64(bucket), g.outbox.CreatedAt, string(g.run.TenantID), string(g.outbox.ID)}
}

func newManagedDispatchAckFixture(t *testing.T) (*managedHoldSQLFixture, *Store, ports.DispatchAdmissionRequest) {
	t.Helper()
	f, store, request := newManagedDispatchFixture(t)
	g := f.dispatch
	o := g.outbox
	g.rows["outbox-physical"] = []driver.Value{g.rows["outbox"][0], string(o.RunID), string(o.AttemptID), string(o.Status), o.CreatedAt, o.UpdatedAt}
	g.rows["dispatch-ready"] = []driver.Value{string(o.RunID), string(o.AttemptID)}
	sum := sha256.Sum256([]byte(o.ID))
	request.ReservationID = domain.QuotaReservationID("qrs-" + hex.EncodeToString(sum[:16]))
	f.reservationID, g.reservationID = request.ReservationID, request.ReservationID
	bucket, err := ydbpartition.BucketV1(string(request.ReservationID))
	if err != nil {
		t.Fatal(err)
	}
	f.bucket = bucket
	return f, store, request
}

// Test composition only. Wake lookup remains the ordinary Store implementation
// and the production scheduler owns the dispatch/publish/ACK order and IDs.
type managedDispatchWakeFixtureStore struct{ *Store }

func (s managedDispatchWakeFixtureStore) AdmitDispatch(ctx context.Context, req ports.DispatchAdmissionRequest) (ports.DispatchAdmissionResult, error) {
	return s.admitManagedResourceDispatchV2(ctx, req)
}

func (s managedDispatchWakeFixtureStore) AcknowledgeDispatch(ctx context.Context, tenant domain.TenantID, id domain.DispatchOutboxID, _ time.Time) error {
	return s.acknowledgeManagedResourceDispatchV2(ctx, tenant, id)
}

type managedDispatchObserveQueue struct {
	*testkit.MemoryQueue
	published   []queuecontract.Envelope
	publishHook func() error
}

func (q *managedDispatchObserveQueue) Publish(ctx context.Context, e queuecontract.Envelope) error {
	if q.publishHook != nil {
		if err := q.publishHook(); err != nil {
			return err
		}
	}
	if err := q.MemoryQueue.Publish(ctx, e); err != nil {
		return err
	}
	q.published = append(q.published, e)
	return nil
}

func TestManagedResourceDispatchOrdinaryWakePublishAndAcknowledge(t *testing.T) {
	for _, mode := range []string{"confirmed", "admission_ack_unknown", "queue_publish_failed", "outbox_ack_write_failed", "outbox_ack_commit_lost"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f, store, req := newManagedDispatchAckFixture(t)
			g := f.dispatch
			wake := testkit.NewMemoryQueue()
			q := &managedDispatchObserveQueue{MemoryQueue: testkit.NewMemoryQueue()}
			pub, err := outboxwake.NewPublisher(wake)
			if err != nil {
				t.Fatal(err)
			}
			d, err := scheduler.NewDispatcher(scheduler.Config{Limits: req.Limits, DefaultWorkload: req.Workload,
				ReservationTTL: req.HoldUntil.Sub(req.Now)}, testkit.NewFakeClock(req.Now), managedDispatchWakeFixtureStore{store}, q)
			if err != nil {
				t.Fatal(err)
			}
			q.publishHook = func() error {
				if len(g.rows["job"]) == 0 || len(g.rows["final"]) == 0 || len(f.expiry) != 1 || g.rows["counters"][0] != int64(1) ||
					g.rows["outbox-physical"][3] != string(domain.DispatchPending) || g.rows["dispatch-ready"] == nil {
					t.Fatal("transport called before durable admission or after outbox acknowledgement")
				}
				if mode == "queue_publish_failed" {
					return errManagedStorageFixture
				}
				if mode == "outbox_ack_commit_lost" {
					g.firstCommitACK = func() error {
						return retry.RetryableError(errors.New("synthetic outbox ACK loss"), retry.WithBackoff(retry.TypeNoBackoff))
					}
				}
				return nil
			}
			switch mode {
			case "admission_ack_unknown":
				g.firstCommitACK = func() error { return errors.New("synthetic unresolved commit") }
			case "outbox_ack_write_failed":
				f.failWrite = 13 // after 11 admission writes and staged ready deletion
			}
			call := func() (scheduler.WakeResult, error) {
				if err := pub.PublishDispatchWake(ctx, req.TenantID, req.OutboxID, req.Now); err != nil {
					t.Fatal(err)
				}
				return d.RunWake(ctx, wake)
			}
			got, err := call()
			if mode != "confirmed" && mode != "outbox_ack_commit_lost" {
				wantPub := 0
				if mode == "outbox_ack_write_failed" {
					wantPub = 1
				}
				if err == nil || got.Outcome != "" || len(q.published) != wantPub || g.rows["outbox-physical"][3] != string(domain.DispatchPending) ||
					g.rows["dispatch-ready"] == nil || g.rows["counters"][0] != int64(1) || len(f.expiry) != 1 {
					t.Fatalf("failed first wake: outcome=%q err=%v publications=%d", got.Outcome, err, len(q.published))
				}
				q.publishHook = nil
				f.at = f.at.Add(time.Second)
				got, err = call()
				if got.Code != "already_admitted" || len(q.published) != wantPub+1 {
					t.Fatalf("recovery didn't publish confirmed original: outcome=%q code=%q err=%v publications=%d", got.Outcome, got.Code, err, len(q.published))
				}
			}
			if err != nil || got.Outcome != "published" || g.rows["dispatch-ready"] != nil || len(f.expiry) != 1 || g.rows["counters"][0] != int64(1) {
				t.Fatalf("confirmed wake didn't advance exactly one original: outcome=%q err=%v", got.Outcome, err)
			}
			if mode == "outbox_ack_commit_lost" && (len(q.published) != 1 || f.commits != 3 || f.writes != 13) {
				t.Fatalf("lost ACK did not read back the committed outbox: publications=%d commits=%d writes=%d", len(q.published), f.commits, f.writes)
			}
			var published domain.DispatchOutbox
			expected := g.outbox.Clone()
			if expected.Transition(domain.DispatchPublished, f.at) != nil || json.Unmarshal([]byte(g.rows["outbox"][0].(string)), &published) != nil || !reflect.DeepEqual(expected, published) {
				t.Fatal("ACK changed original outbox identity or content")
			}
			sum := sha256.Sum256([]byte(req.OutboxID))
			for _, msg := range q.published {
				if msg.MessageID != domain.MessageID("msg-"+hex.EncodeToString(sum[:16])) || msg.Kind != queuecontract.KindDispatchRun || msg.TenantID != req.TenantID || msg.SubjectID != string(req.RunID) {
					t.Fatal("dispatch envelope lost stable original identity")
				}
			}
			writes, messages, state := f.writes, len(q.published), cloneLocalInstallationRows(g.rows)
			if got, err := call(); err != nil || got.Outcome != "noop" || len(q.published) != messages {
				t.Fatalf("published wake was not a no-op: outcome=%q err=%v", got.Outcome, err)
			}
			if err := store.acknowledgeManagedResourceDispatchV2(ctx, req.TenantID, req.OutboxID); err != nil || f.writes != writes || !reflect.DeepEqual(state, g.rows) {
				t.Fatalf("acknowledgement replay changed durable state: %v", err)
			}
		})
	}
}

func TestManagedResourceDispatchAcknowledgesOnlyExactTransportProgress(t *testing.T) {
	for _, tc := range []string{"late_without_current_authority", "no_admission", "missing_final", "wrong_ready", "divergent_outbox_status", "unknown_outbox_field", "foreign_tenant"} {
		t.Run(tc, func(t *testing.T) {
			f, store, req := newManagedDispatchAckFixture(t)
			g := f.dispatch
			if tc != "no_admission" {
				if got, err := store.admitManagedResourceDispatchV2(t.Context(), req); err != nil || !got.Admitted {
					t.Fatalf("seed admission: %v", err)
				}
			}
			tenant := req.TenantID
			switch tc {
			case "late_without_current_authority":
				// Publication succeeded earlier. The ACK must not issue fresh
				// authority or touch the expired original quota/run/counters.
				var run domain.Run
				attempt := g.attempt
				started := req.Now.Add(time.Second)
				if json.Unmarshal([]byte(g.rows["run"][0].(string)), &run) != nil || run.Transition(domain.RunRunning, started) != nil ||
					attempt.Transition(domain.AttemptRunning, started) != nil {
					t.Fatal("could not model a job already taken by the worker")
				}
				attempt.WorkerID = "synthetic-worker"
				g.rows["run"] = []driver.Value{managedAdmissionTestJSON(t, run)}
				g.rows["run-index"][1] = string(run.Status)
				g.rows["attempt"] = []driver.Value{managedAdmissionTestJSON(t, attempt)}
				f.at = req.HoldUntil.Add(time.Second)
				f.authorityReads = nil
			case "missing_final":
				delete(g.rows, "final")
			case "wrong_ready":
				g.rows["dispatch-ready"][1] = "different-attempt"
			case "divergent_outbox_status":
				g.rows["outbox-physical"][3] = string(domain.DispatchPublished)
			case "unknown_outbox_field":
				raw := g.rows["outbox-physical"][0].(string)
				g.rows["outbox-physical"][0] = strings.TrimSuffix(raw, "}") + `,"unsupported":true}`
			case "foreign_tenant":
				tenant = "different-tenant"
			}
			before, writes := cloneLocalInstallationRows(g.rows), f.writes
			err := store.acknowledgeManagedResourceDispatchV2(t.Context(), tenant, req.OutboxID)
			if tc != "late_without_current_authority" {
				if !errors.Is(err, domain.ErrMembershipDenied) || f.writes != writes || !reflect.DeepEqual(before, g.rows) {
					t.Fatalf("invalid transport progress caused mutation: err=%v writes=%d", err, f.writes-writes)
				}
				return
			}
			if err != nil || f.writes-writes != 2 || g.rows["outbox-physical"][3] != string(domain.DispatchPublished) || g.rows["dispatch-ready"] != nil {
				t.Fatalf("late transport acknowledgement touched current authority: %v", err)
			}
			for k, row := range before {
				if k != "outbox" && k != "outbox-physical" && k != "dispatch-ready" && !reflect.DeepEqual(row, g.rows[k]) {
					t.Fatalf("transport acknowledgement rewrote %s", k)
				}
			}
		})
	}
}
