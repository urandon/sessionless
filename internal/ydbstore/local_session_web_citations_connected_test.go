//go:build sessionless_search_offline

package ydbstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/providercredential"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/worker"
	"gitcode.com/urandon/sessionless/internal/ydbstore"
)

type citationIdentityMode uint8

const (
	citationIdentityV1 citationIdentityMode = iota + 1
	citationIdentityYandexV2
	citationIdentityTelegramV2
)

// This uses the original Source, normal Web ingress and queued Manager, and the
// SAME private production Runtime constructor/run/close path. Only HTTP/TLS,
// credential storage and SQL are controlled; it is not native/live proof.
func TestLocalSessionWebSearchOfflineCitationsOriginalProducer(t *testing.T) {
	for _, useSearch := range []bool{false, true} {
		t.Run(fmt.Sprintf("search_%t", useSearch), func(t *testing.T) {
			runLocalSessionWebCitationOutcome(t, useSearch, citationOutcomeOriginal, citationIdentityV1)
		})
	}
}

// Current browser identity is controlled DATA, not a real provider-login proof.
// Both cases retain normal ingress, independent BFF consent and original
// Runtime/Store resolution, publication and physical cleanup.
func TestLocalSessionWebSearchOfflineCitationsCurrentIdentityV2(t *testing.T) {
	for _, scenario := range []struct {
		provider domain.IdentityProvider
		identity citationIdentityMode
	}{
		{domain.IdentityProviderYandex, citationIdentityYandexV2},
		{domain.IdentityProviderTelegram, citationIdentityTelegramV2},
	} {
		t.Run(string(scenario.provider), func(t *testing.T) {
			runLocalSessionWebCitationOutcome(t, true, citationOutcomeOriginal, scenario.identity)
		})
	}
}

func runLocalSessionWebCitationOutcome(t *testing.T, useSearch bool, mode citationOutcomeMode, identity citationIdentityMode) {
	t.Helper()
	if mode > citationOutcomeInventedID || mode != citationOutcomeOriginal && !useSearch {
		t.Fatal("closed original/empty/invalid/invented cited scenario")
	}
	var identityProvider domain.IdentityProvider
	switch identity {
	case citationIdentityV1:
	case citationIdentityYandexV2:
		identityProvider = domain.IdentityProviderYandex
	case citationIdentityTelegramV2:
		identityProvider = domain.IdentityProviderTelegram
	default:
		t.Fatal("explicit V1, Yandex V2 or Telegram V2 citation identity mode required")
	}
	if identity != citationIdentityV1 && (!useSearch || mode != citationOutcomeOriginal) {
		t.Fatal("current V2 citation increment admits only original known-results SEARCH")
	}
	const answer = "  Compiler <reference> & examples\nexact whitespace  "
	var calls atomic.Uint32
	var finalCandidate atomic.Value
	var modelID string
	sourceID := regexp.MustCompile(`source-[0-9a-f]{64}`)
	model := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		_ = r.Body.Close()
		defer clear(body)
		if err != nil || len(body) > 1<<20 || n > 2 || r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" || !strings.Contains(string(body), configuredinference.CitedAnswerSchemaV1) {
			http.Error(w, "bounded cited instruction/request absent", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if useSearch && n == 1 {
			_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"owned-search-call","type":"function","function":{"name":"web_search","arguments":"{\"query\":\"public compiler documentation\",\"max_results\":3}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, modelID)
			return
		}
		ids := []string{}
		if useSearch {
			id := sourceID.FindString(string(body))
			if mode == citationOutcomeKnownEmpty {
				if id != "" || !strings.Contains(string(body), "known_empty") {
					http.Error(w, "MODEL2 must consume actual known-empty SEARCH", http.StatusBadRequest)
					return
				}
			} else if id == "" {
				http.Error(w, "durable source missing from MODEL2", http.StatusBadRequest)
				return
			} else {
				ids = append(ids, id)
			}
			switch mode {
			case citationOutcomeMalformedID:
				ids = []string{"not-a-source-id"}
			case citationOutcomeInventedID:
				ids = []string{"source-" + strings.Repeat("0", 64)}
				if ids[0] == id {
					http.Error(w, "invented reference unexpectedly equals durable source", http.StatusBadRequest)
					return
				}
			}
		}
		candidate, _ := json.Marshal(struct {
			Schema string   `json:"schema"`
			Answer string   `json:"answer"`
			IDs    []string `json:"source_ids"`
		}{configuredinference.CitedAnswerSchemaV1, answer, ids})
		defer clear(candidate)
		if mode != citationOutcomeOriginal {
			finalCandidate.Store(string(candidate))
		}
		_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, modelID, candidate)
	}))
	model.Config.ReadHeaderTimeout, model.Config.ReadTimeout, model.Config.WriteTimeout = 5*time.Second, 5*time.Second, 5*time.Second
	model.Config.MaxHeaderBytes = 16 << 10
	model.Start()
	t.Cleanup(model.Close)
	var search *searchLoopPeer
	if mode == citationOutcomeOriginal {
		search = newSearchLoopPeer(t, false, 1, "")
	} else {
		search = newCitationOutcomeSearchPeer(t, mode)
	}
	var seed *ydbstore.LocalSearchWebSeed
	if identity == citationIdentityV1 {
		seed = ydbstore.NewLocalSearchWebSeed(t, model.URL+"/v1", time.Time{}, configuredinference.CitedAnswerInstructionVersionV1)
	} else {
		seed = ydbstore.NewLocalSearchWebSeedWithIdentityV2(t, model.URL+"/v1", time.Time{}, configuredinference.CitedAnswerInstructionVersionV1, identityProvider)
		receipt := seed.OriginalReceipt()
		if seed.Options.WebIdentityReadsV2 == nil || receipt.Profile.InstructionVersion != configuredinference.CitedAnswerInstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != compactioncontext.CitedCompactionPolicyDigestV1() {
			t.Fatal("V2 citation fixture lost explicit pre-intake cited instruction/bundle")
		}
	}
	modelID = seed.Installation.Configuration.ModelID
	if !seed.Empty() {
		t.Fatal("citation fixture seeded authority")
	}
	blobs := &searchLoopBlobs{sessionCompactionBlobs: newSessionCompactionBlobs()}
	auth := newTextWebAuth(seed.Tenant, seed.Owner)
	h := newSearchLoopWebHandler(t, seed, blobs, auth)
	cookie, csrf := localTextWebLogin(t, h)
	web := auth.sessions[domain.DigestSecret(cookie.Value)]
	if identity == citationIdentityV1 {
		seed.SetWebSessionData(t, web)
	} else {
		// Reuse the current V2 fake-browser setup, not another OAuth flow or
		// any mutation of the already sealed Source/profile/instructions.
		web.AuthenticatedSubject.Provider = identityProvider
		auth.sessions[web.SessionDigest] = web
		seed.SetWebIdentityV2Data(t, web)
	}
	ref, err := domain.NewCredentialSecretRef("synthetic-controlled-cited-search-reference")
	if err != nil {
		t.Fatal(err)
	}
	resource := seed.Installation.Declaration.Resource
	seed.SetCredentialBindingData(t, domain.ProviderCredentialBindingV1{Version: 1, TenantID: seed.Tenant, OwnerUserID: seed.Owner, ResourceKind: resource.Kind, ResourceID: resource.ResourceID, ResourceRevision: resource.Revision, CredentialGeneration: resource.CredentialGeneration, CandidateMutationID: "synthetic-cited-installation", State: domain.ProviderCredentialActiveV1, SecretRef: ref, SecretFingerprint: domain.FingerprintCredential([]byte(searchLoopFixtureKey)), UpdatedAt: localManagerClock{}.Now()})
	secrets := &searchLoopSecrets{connectedCredentialSecretStore: &connectedCredentialSecretStore{ref: ref, secret: []byte(searchLoopFixtureKey)}}
	credentials, err := providercredential.NewInvocationService(providercredential.InvocationConfig{Clock: localManagerClock{}, IDs: &connectedCredentialIDs{}}, connectedCredentialPlanner{}, seed.Store, secrets)
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/web/v1/sessions/" + string(seed.Session) + "/messages"
	posted := localTextWebRequest(h, http.MethodPost, path, `{"text":"use public compiler sources","idempotency_key":"original-cited-message"}`, cookie, csrf)
	if posted.Code != http.StatusCreated {
		t.Fatal("normal cited ingress", posted.Code, posted.Body.String(), seed.LastError())
	}
	if heads, audits := seed.FundingCounts(); heads != 4 || audits != 4 {
		t.Fatal("not four genuine Source heads", heads, audits)
	}
	m := seed.AdmitManager(t)
	blobs.event, blobs.attempt = m.Event, m.Loaded.Attempt.ID
	wakes := &localManagerQueue{}
	var retryErr error
	identityReadsBeforeRuntime := 0
	if identity != citationIdentityV1 {
		var advanced bool
		var identityErr error
		identityReadsBeforeRuntime, advanced, identityErr = seed.WebIdentityV2Readback()
		if advanced || identityErr != nil {
			t.Fatal("current V2 citation baseline already changed revision", identityErr)
		}
	}
	runtime, err := worker.NewLocalRuntime(worker.LocalRuntimeConfig{Source: seed.Source, Receipt: seed.OriginalReceipt(), DB: seed.DB, Blobs: blobs, SearchCredentials: credentials, WebIdentityReadsV2: seed.Options.WebIdentityReadsV2.Clone(), Worker: worker.Config{ScratchRoot: t.TempDir(), WorkerID: m.Claim.WorkerID, LeaseTTL: time.Hour, LeaseWatchdogInterval: 20 * time.Minute, ProjectionWakePublisher: wakes, DeliveryWakePublisher: wakes, RetryObserver: func(e error) { retryErr = e }}}, localManagerClock{})
	if err != nil {
		t.Fatal(err)
	}
	q := &localManagerQueue{message: ports.ReceivedMessage{Envelope: queuecontract.Envelope{Schema: queuecontract.SchemaV1, MessageID: "normal-cited-delivery", Kind: queuecontract.KindDispatchRun, TenantID: seed.Tenant, SubjectID: string(m.Loaded.Run.ID), EnqueuedAt: m.Loaded.Job.CreatedAt}}}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	type completion struct {
		outcome worker.Outcome
		err     error
	}
	done := make(chan completion, 1)
	pendingCtx, stopPending := context.WithCancel(ctx)
	defer stopPending()
	go func() {
		outcome, err := runtime.RunOnceSearchOffline(ctx, q, search.lookup, search.dial, search.roots, nil)
		done <- completion{outcome, err}
		stopPending()
	}()
	joined := false
	t.Cleanup(func() {
		cancel()
		if !joined {
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Error("original cited runtime did not join")
			}
		}
	})
	if useSearch {
		pending, err := seed.WaitPending(pendingCtx)
		if err != nil {
			t.Fatal("genuine cited MODEL did not create consent", err, seed.LastError(), m.Trace())
		}
		consentPath := fmt.Sprintf("/api/web/v1/sessions/%s/runs/%s/attempts/%s/search-consents/%s", seed.Session, pending.Scope.RunID, pending.Scope.AttemptID, pending.ID)
		decision := localTextWebRequest(h, http.MethodPost, consentPath, `{"expected_revision":1,"choice":"approve"}`, cookie, csrf)
		if decision.Code != http.StatusOK {
			t.Fatal("independent BFF decision", decision.Code, decision.Body.String())
		}
	}
	var completed completion
	select {
	case completed = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("cited Runtime did not finish", ctx.Err())
	}
	if mode != citationOutcomeOriginal {
		assertLocalSessionWebCitationOutcome(t, ctx, citationOutcomeRun{
			mode: mode, answer: answer, candidate: finalCandidate.Load(),
			outcome: completed.outcome, err: completed.err, retry: &retryErr,
			runtime: runtime, seed: seed, manager: m, blobs: blobs, secrets: secrets,
			queue: q, wakes: wakes, models: &calls, search: search,
		})
		return
	}
	if identity != citationIdentityV1 {
		reads, advanced, identityErr := seed.WebIdentityV2Readback()
		if ctx.Err() != nil || reads <= identityReadsBeforeRuntime || reads < 3 || advanced || identityErr != nil {
			t.Fatalf("cited V2 producer did not consume unchanged current identity: provider=%s before=%d after=%d advanced=%t identity-error=%v context=%v", identityProvider, identityReadsBeforeRuntime, reads, advanced, identityErr, ctx.Err())
		}
	}
	reservations, observations := m.OperationReadback(t)
	final := m.TerminalSnapshot(t)
	if completed.err != nil || retryErr != nil || completed.outcome != worker.OutcomeCompleted || q.ack != 1 || final.Run.Status != domain.RunSucceeded {
		t.Fatalf("actual cited producer outcome=%s err=%v retry=%v MODEL=%d SEARCH=%d ops=%d observations=%d events=%d SQL=%s trace=%s", completed.outcome, completed.err, retryErr, calls.Load(), search.calls.Load(), len(reservations), len(observations), len(final.Events), seed.LastError(), m.Trace())
	}
	if len(final.Events) == 0 || !m.StorageReleased() || final.Finalizations != 1 {
		t.Fatal("original terminal/release missing")
	}
	assistant := final.Events[len(final.Events)-1]
	r, err := blobs.Open(ctx, seed.Tenant, assistant.Payload)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(r, (256<<10)+1))
	closeErr := r.Close()
	defer clear(body)
	message, decodeErr := domain.DecodeCitedAssistantMessageV2(body, domain.CitedAnswerBytesV1, 256<<10)
	if err != nil || closeErr != nil || decodeErr != nil || message.Summary != answer || message.Citations.RunID != m.Loaded.Run.ID || message.Citations.AttemptID != m.Loaded.Attempt.ID || len(message.Citations.Sources) != int(search.calls.Load()) {
		t.Fatal("canonical cited answer/manifest not exact", err, closeErr, decodeErr)
	}
	if !useSearch && (len(reservations) != 1 || calls.Load() != 1 || search.calls.Load() != 0 || len(secrets.returned) != 0) {
		t.Fatal("first final invented tool work")
	}
	if useSearch && (len(reservations) != 3 || calls.Load() != 2 || search.calls.Load() != 1 || len(secrets.returned) != 1) {
		t.Fatal("not exact searched frontier")
	}
	if useSearch {
		if len(observations) != 3 || len(message.Citations.Sources) != 1 {
			t.Fatal("complete observed citation frontier missing")
		}
		searchReservation, searchObservation := reservations[1], observations[1]
		observationDigest, err := searchObservation.Digest()
		source := message.Citations.Sources[0]
		if err != nil || source.OperationDigest != searchReservation.OperationDigest || source.ObservationDigest != observationDigest || source.ResponseDigest != searchObservation.ResponseDigest || source.SourceID != domain.WebSearchSourceIDV1(searchReservation.OperationDigest, source.Rank, source.URL) || source.URL != "https://example.org/compiler" || source.Title != "Compiler <reference> & examples" || source.ContentKind != domain.AnswerCitationSearchExcerptV1 || source.RetrievedAt.Before(searchReservation.ReservedAt) || source.RetrievedAt.After(searchObservation.ObservedAt) {
			t.Fatal("published citation lost actual durable SEARCH lineage or exact metadata")
		}
	}
}
