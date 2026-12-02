//go:build sessionless_search_offline

package ydbstore_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/operationbody"
	"gitcode.com/urandon/sessionless/internal/worker"
	"gitcode.com/urandon/sessionless/internal/ydbstore"
)

type citationOutcomeMode uint8

const (
	citationOutcomeOriginal citationOutcomeMode = iota
	citationOutcomeKnownEmpty
	citationOutcomeMalformedID
	citationOutcomeInventedID
)

// These names deliberately remain in the official additive SEARCH selection.
// HTTP/TLS and scripted SQL are controlled, never live provider or native proof.
func TestLocalSessionWebSearchOfflineCitationsKnownEmpty(t *testing.T) {
	runLocalSessionWebCitationOutcome(t, true, citationOutcomeKnownEmpty, citationIdentityV1)
}

func TestLocalSessionWebSearchOfflineCitationsMalformedSelectedID(t *testing.T) {
	runLocalSessionWebCitationOutcome(t, true, citationOutcomeMalformedID, citationIdentityV1)
}

func TestLocalSessionWebSearchOfflineCitationsInventedSelectedID(t *testing.T) {
	runLocalSessionWebCitationOutcome(t, true, citationOutcomeInventedID, citationIdentityV1)
}

// The fixed response handler, certificate and limits are installed BEFORE the
// server starts. Only the original overlay's closed DNS/dial/TLS seam is reused;
// no running handler, original grant, SQL response or operation is rewritten.
func newCitationOutcomeSearchPeer(t *testing.T, mode citationOutcomeMode) *searchLoopPeer {
	t.Helper()
	if mode < citationOutcomeKnownEmpty || mode > citationOutcomeInventedID {
		t.Fatal("closed citation SEARCH outcome")
	}
	p := &searchLoopPeer{}
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := p.calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (8<<10)+1))
		closeErr := r.Body.Close()
		defer clear(body)
		var request struct {
			Query      string `json:"query"`
			MaxResults uint8  `json:"max_results"`
		}
		if err != nil || closeErr != nil || len(body) > 8<<10 || n != 1 || r.Method != http.MethodPost || r.URL.Path != "/search" || r.Host != "api.tavily.com" || r.Header.Get("Authorization") != "Bearer "+searchLoopFixtureKey || json.Unmarshal(body, &request) != nil || request.Query != searchLoopQuery || request.MaxResults != 3 {
			p.mu.Lock()
			if len(p.failures) == 0 {
				p.failures = append(p.failures, "citation SEARCH rejected bounded exact original request")
			}
			p.mu.Unlock()
			http.Error(w, "closed citation SEARCH request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if mode == citationOutcomeKnownEmpty {
			_, _ = io.WriteString(w, `{"query":"public compiler documentation","results":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"query":"public compiler documentation","results":[{"url":"https://example.org/compiler","title":"Compiler <reference> & examples","content":"public compiler excerpt <>&"}]}`)
	}))
	t.Cleanup(func() {
		p.server.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, failure := range p.failures {
			t.Error(failure)
		}
	})
	p.server.Config.ReadHeaderTimeout, p.server.Config.ReadTimeout, p.server.Config.WriteTimeout = 5*time.Second, 5*time.Second, 5*time.Second
	p.server.Config.MaxHeaderBytes = 16 << 10
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := localManagerClock{}.Now()
	certificate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "controlled citation fixture CA"}, DNSNames: []string{"api.tavily.com"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	p.roots = x509.NewCertPool()
	p.roots.AddCert(parsed)
	p.server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, NextProtos: []string{"http/1.1"}, MinVersion: tls.VersionTLS12}
	p.server.StartTLS()
	return p
}

type citationOutcomeRun struct {
	mode         citationOutcomeMode
	answer       string
	candidate    any
	outcome      worker.Outcome
	err          error
	retry        *error
	runtime      *worker.LocalRuntime
	seed         *ydbstore.LocalSearchWebSeed
	manager      *ydbstore.LocalSearchManagerSeed
	blobs        *searchLoopBlobs
	secrets      *searchLoopSecrets
	queue, wakes *localManagerQueue
	models       *atomic.Uint32
	search       *searchLoopPeer
}

func assertLocalSessionWebCitationOutcome(t *testing.T, ctx context.Context, run citationOutcomeRun) {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatal("original cited outcome exhausted its scenario context", err)
	}
	reservations, observations := run.manager.OperationReadback(t)
	final := run.manager.TerminalSnapshot(t)
	if len(reservations) != 3 || len(observations) != 3 || run.models.Load() != 2 || run.search.calls.Load() != 1 || len(run.secrets.returned) != 1 {
		t.Fatalf("cited outcome %d incomplete original MODEL/SEARCH/MODEL: ops=%d observations=%d MODEL=%d SEARCH=%d borrows=%d SQL=%s trace=%s", run.mode, len(reservations), len(observations), run.models.Load(), run.search.calls.Load(), len(run.secrets.returned), run.seed.LastError(), run.manager.Trace())
	}
	for i, kind := range []domain.AttemptOperationKindV1{domain.AttemptOperationModelV1, domain.AttemptOperationWebSearchV1, domain.AttemptOperationModelV1} {
		r, o := reservations[i], observations[i]
		if r.Operation.Kind != kind || r.Operation.Sequence != uint64(i+1) || r.Operation.Scope != reservations[0].Operation.Scope || r.Operation.Scope.TenantID != run.seed.Tenant || r.Operation.Scope.OwnerUserID != run.seed.Owner || r.Operation.Scope.SessionID != run.seed.Session || r.Operation.Scope.RunID != run.manager.Loaded.Run.ID || r.Operation.Scope.AttemptID != run.manager.Loaded.Attempt.ID || r.RegisteredAllocationDigest != reservations[0].RegisteredAllocationDigest || o.ValidateForReservation(r) != nil || o.Outcome != domain.AttemptOperationCompletedV1 || o.Reason != domain.AttemptOperationReasonNoneV1 || i > 0 && r.Operation.ValidatePredecessor(reservations[i-1], observations[i-1]) != nil {
			t.Fatalf("cited outcome %d actual durable frontier row %d lost kind/scope/allocation/predecessor/completed correspondence", run.mode, i+1)
		}
	}
	for _, borrowed := range run.secrets.returned {
		for _, value := range borrowed {
			if value != 0 {
				t.Fatal("cited outcome retained borrowed credential bytes")
			}
		}
	}
	var normalized [][]byte
	defer func() {
		for _, body := range normalized {
			clear(body)
		}
	}()
	if run.mode == citationOutcomeKnownEmpty {
		if run.err != nil || *run.retry != nil || run.outcome != worker.OutcomeCompleted || run.queue.ack != 1 || run.queue.retry != 0 || run.queue.dead != 0 || final.Run.Status != domain.RunSucceeded || final.Attempt.Status != domain.AttemptSucceeded || final.Finalizations != 1 || len(final.Events) != 3 || !run.manager.StorageReleased() || final.Run.TerminalCustody == nil {
			t.Fatalf("known-empty SEARCH did not complete original cited output: outcome=%s err=%v retry=%v status=%s events=%d finals=%d SQL=%s", run.outcome, run.err, *run.retry, final.Run.Status, len(final.Events), final.Finalizations, run.seed.LastError())
		}
		body := readCitationOutcomeBlob(t, ctx, run.blobs, final.Run.TerminalCustody.Plan.Capsule, domain.MaxTerminalCapsuleBytesV1)
		defer clear(body)
		var retained struct {
			Schema     string `json:"schema"`
			Operations []struct {
				Reservation domain.AttemptOperationReservationV1 `json:"reservation"`
				Observation domain.AttemptOperationObservationV1 `json:"observation"`
				Normalized  json.RawMessage                      `json:"normalized_body"`
			} `json:"operations"`
		}
		if err := json.Unmarshal(body, &retained); err != nil || retained.Schema != "sessionless.terminal-custody.v3" || len(retained.Operations) != 3 {
			t.Fatal("actual original SEARCH capsule missing normalized frontier", err)
		}
		for i, item := range retained.Operations {
			if !reflect.DeepEqual(item.Reservation, reservations[i]) || !reflect.DeepEqual(item.Observation, observations[i]) {
				t.Fatalf("retained operation %d differs from actual durable readback", i+1)
			}
			normalized = append(normalized, item.Normalized)
		}
		assistant := final.Events[2]
		if final.Events[0].Kind != domain.SessionEventToolCall || final.Events[1].Kind != domain.SessionEventToolResult || assistant.Kind != domain.SessionEventAssistantMessage {
			t.Fatal("known-empty SEARCH lost ordered tool pair and assistant")
		}
		payload := readCitationOutcomeBlob(t, ctx, run.blobs, assistant.Payload, 256<<10)
		defer clear(payload)
		message, err := domain.DecodeCitedAssistantMessageV2(payload, domain.CitedAnswerBytesV1, 256<<10)
		if err != nil || message.Schema != domain.CitedAssistantMessageSchemaV2 || message.Summary != run.answer || message.Citations.RunID != run.manager.Loaded.Run.ID || message.Citations.AttemptID != run.manager.Loaded.Attempt.ID || message.Citations.Sources == nil || len(message.Citations.Sources) != 0 {
			t.Fatal("known-empty SEARCH did not publish exact whitespace and explicit same-Run/Attempt empty citations", err)
		}
	} else {
		if run.err != nil || *run.retry == nil || run.outcome != worker.OutcomeRetried || run.queue.ack != 0 || run.queue.retry != 1 || run.queue.dead != 0 || run.wakes.wake != 0 || final.Run.Status != domain.RunRunning || final.Attempt.Status != domain.AttemptRunning || final.Finalizations != 0 || len(final.Events) != 0 || final.Run.TerminalCustody != nil || final.Run.TerminalFailure != nil || run.blobs.deletes != 0 || run.blobs.absences != 0 {
			t.Fatalf("invalid cited final must remain reconciliation-only, never successful/ACKed/erased: mode=%d outcome=%s err=%v retry=%v status=%s events=%d finals=%d SQL=%s trace=%s", run.mode, run.outcome, run.err, *run.retry, final.Run.Status, len(final.Events), final.Finalizations, run.seed.LastError(), run.manager.Trace())
		}
		policy := run.manager.Loaded.Job.HarnessBinding.AgentLoopPolicy
		reader, err := operationbody.NewV1(reservations[0].Operation.Scope, run.seed.OriginalReceipt().Profile.Locator.Profile, policy.Limits, run.blobs)
		if err != nil {
			t.Fatal("read-only original retained operation bodies", err)
		}
		for _, observation := range observations {
			body, err := reader.ReadAttemptOperationBody(ctx, reservations[0].Operation.Scope, observation.ResponseRef, observation.ResponseBytes)
			if err != nil {
				t.Fatal("reconciliation lost actual completed normalized body", err)
			}
			normalized = append(normalized, body)
		}
	}
	for i, body := range normalized {
		sum := sha256.Sum256(body)
		if uint64(len(body)) != observations[i].ResponseBytes || hex.EncodeToString(sum[:]) != observations[i].ResponseDigest {
			t.Fatalf("actual normalized operation %d lost exact durable hash/length", i+1)
		}
	}
	search, err := domain.DecodeWebSearchResultV1(normalized[1])
	wantOutcome, wantSources := "known_results", 1
	if run.mode == citationOutcomeKnownEmpty {
		wantOutcome, wantSources = "known_empty", 0
	}
	if err != nil || search.ValidateForOperation(reservations[1].Operation) != nil || search.Outcome != wantOutcome || len(search.Sources) != wantSources || search.RetrievedAt.Before(reservations[1].ReservedAt) || search.RetrievedAt.After(observations[1].ObservedAt) {
		t.Fatalf("actual SEARCH was not completed %s with exact original scope/time/sources: err=%v outcome=%s sources=%d", wantOutcome, err, search.Outcome, len(search.Sources))
	}
	profileDigest, err := run.seed.Installation.Configuration.Digest()
	if err != nil {
		t.Fatal(err)
	}
	last, err := configuredinference.DecodeSealedRetainedResponseV2(profileDigest, reservations[2], observations[2], normalized[2])
	candidate, ok := run.candidate.(string)
	if err != nil || !ok || last.Stop != configuredinference.StopFinalV1 || last.Call != nil || last.Text != candidate {
		t.Fatal("original final MODEL did not retain exact candidate without a repair", err)
	}
	decoded, decodeErr := configuredinference.DecodeCitedAnswerV1([]byte(candidate), domain.CitedAnswerBytesV1)
	switch run.mode {
	case citationOutcomeKnownEmpty:
		if decodeErr != nil || decoded.Answer() != run.answer || len(decoded.SourceIDs()) != 0 {
			t.Fatal("known-empty MODEL final did not explicitly select zero references", decodeErr)
		}
	case citationOutcomeMalformedID:
		if decodeErr == nil || !strings.Contains(candidate, `"source_ids":["not-a-source-id"]`) {
			t.Fatal("malformed-ID negative did not exercise the strict cited decoder")
		}
	case citationOutcomeInventedID:
		if decodeErr != nil || len(decoded.SourceIDs()) != 1 || decoded.SourceIDs()[0] != "source-"+strings.Repeat("0", 64) || decoded.SourceIDs()[0] == search.Sources[0].SourceID {
			t.Fatal("invented-ID negative did not pass syntax while selecting a nonexistent actual source", decodeErr)
		}
	}
	if run.mode != citationOutcomeKnownEmpty {
		if search.Sources[0].SourceID != domain.WebSearchSourceIDV1(reservations[1].OperationDigest, search.Sources[0].Rank, search.Sources[0].URL) || search.Sources[0].URL != "https://example.org/compiler" || search.Sources[0].Title != "Compiler <reference> & examples" {
			t.Fatal("invalid-reference negative lacked the genuine known-results source prerequisite")
		}
		assertCitationOutcomeRedelivery(t, ctx, run, reservations, observations, final)
	}
}

func readCitationOutcomeBlob(t *testing.T, ctx context.Context, blobs *searchLoopBlobs, ref domain.BlobRef, limit uint64) []byte {
	t.Helper()
	if ref.Validate() != nil || ref.Size <= 0 || uint64(ref.Size) > limit {
		t.Fatal("bounded original citation blob reference")
	}
	r, err := blobs.Open(ctx, ref.TenantID, ref)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(io.LimitReader(r, ref.Size+1))
	closeErr := r.Close()
	sum := sha256.Sum256(body)
	if readErr != nil || closeErr != nil || ctx.Err() != nil || int64(len(body)) != ref.Size || hex.EncodeToString(sum[:]) != ref.SHA256 {
		clear(body)
		t.Fatal("original citation blob hash/length/read/close mismatch", readErr, closeErr)
	}
	return body
}

func assertCitationOutcomeRedelivery(t *testing.T, ctx context.Context, run citationOutcomeRun, reservations []domain.AttemptOperationReservationV1, observations []domain.AttemptOperationObservationV1, final ydbstore.LocalTerminalCompletionSnapshot) {
	t.Helper()
	stats, puts := run.manager.Stats(), run.blobs.putCalls.Load()
	reads, borrows := run.seed.CredentialReadCount(), len(run.secrets.returned)
	run.blobs.mu.Lock()
	objects := make(map[string][]byte, len(run.blobs.objects))
	for key, body := range run.blobs.objects {
		objects[key] = bytes.Clone(body)
		var envelope struct{ Schema string }
		if json.Unmarshal(body, &envelope) == nil && (envelope.Schema == domain.CitedAssistantMessageSchemaV2 || envelope.Schema == "sessionless.assistant-message.v1") {
			t.Error("invalid cited final wrote a canonical assistant blob")
		}
	}
	run.blobs.mu.Unlock()
	defer func() {
		for _, body := range objects {
			clear(body)
		}
	}()
	// Receive returns this SAME original message, not an empty receive, changed
	// Attempt, synthetic successful terminal or test-authored reconciliation.
	if err := ctx.Err(); err != nil {
		t.Fatal("same invalid-answer delivery started with an expired context", err)
	}
	redelivery := &localManagerQueue{message: run.queue.message}
	*run.retry = nil
	outcome, err := run.runtime.RunOnceSearchOffline(ctx, redelivery, run.search.lookup, run.search.dial, run.search.roots, nil)
	if ctx.Err() != nil || err != nil || outcome != worker.OutcomeRetried || *run.retry == nil || (*run.retry).Error() != "local worker effect requires original-owner reconciliation" || redelivery.ack != 0 || redelivery.retry != 1 || redelivery.dead != 0 || run.wakes.wake != 0 {
		t.Fatalf("same invalid-answer delivery must remain reconciliation-only: outcome=%s err=%v retry=%v ack=%d retry-count=%d dead=%d SQL=%s trace=%s", outcome, err, *run.retry, redelivery.ack, redelivery.retry, redelivery.dead, run.seed.LastError(), run.manager.Trace())
	}
	afterReservations, afterObservations := run.manager.OperationReadback(t)
	if run.manager.Stats() != stats || run.blobs.putCalls.Load() != puts || run.seed.CredentialReadCount() != reads || len(run.secrets.returned) != borrows || run.models.Load() != 2 || run.search.calls.Load() != 1 || !reflect.DeepEqual(reservations, afterReservations) || !reflect.DeepEqual(observations, afterObservations) || !reflect.DeepEqual(final, run.manager.TerminalSnapshot(t)) || run.blobs.deletes != 0 || run.blobs.absences != 0 {
		t.Fatal("same invalid-answer delivery replayed MODEL/SEARCH/credential/PUT, changed original frontier/state or invented cleanup")
	}
	run.blobs.mu.Lock()
	unchanged := reflect.DeepEqual(objects, run.blobs.objects)
	run.blobs.mu.Unlock()
	if !unchanged {
		t.Fatal("same invalid-answer delivery replaced or erased original retained bytes")
	}
}
