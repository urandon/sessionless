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
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/operationbody"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/providercredential"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
	"gitcode.com/urandon/sessionless/internal/webcontract"
	"gitcode.com/urandon/sessionless/internal/worker"
	"gitcode.com/urandon/sessionless/internal/ydbstore"
)

const (
	twoSearchCitationQuery1 = "public compiler documentation"
	twoSearchCitationQuery2 = "public compiler language reference"
	twoSearchCitationCall1  = "cited-search-first"
	twoSearchCitationCall2  = "cited-search-second"
	twoSearchCitationTitle1 = "Compiler <reference> & first excerpt"
	twoSearchCitationTitle2 = "Compiler <reference> & second excerpt"
	twoSearchCitationAnswer = "  Two excerpts, not two fetched pages.\nexact whitespace  "
)

// Original Source, normal Web and the SAME queued Runtime execute five steps.
// HTTP/TLS, identity, credentials and SQL are controlled, not native/live proof.
// This new five-operation scenario has its own 60-second bound; no existing
// 30-second scenario, admitted ceiling or official binary timeout is changed.
func TestLocalSessionWebSearchOfflineCitationsTwoSearchOriginalProducer(t *testing.T) {
	model := newTwoSearchCitationModel(t)
	search := newTwoSearchCitationSearch(t)
	seed := ydbstore.NewLocalSearchWebSeed(t, model.server.URL+"/v1", time.Time{}, configuredinference.CitedAnswerInstructionVersionV1)
	receipt := seed.OriginalReceipt()
	if !seed.Empty() || receipt.Profile.InstructionVersion != configuredinference.CitedAnswerInstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != compactioncontext.CitedCompactionPolicyDigestV1() {
		t.Fatal("empty original Source with pre-intake cited instruction/bundle required")
	}
	model.mu.Lock()
	model.modelID = seed.Installation.Configuration.ModelID
	model.mu.Unlock()
	blobs := &searchLoopBlobs{sessionCompactionBlobs: newSessionCompactionBlobs()}
	auth := newTextWebAuth(seed.Tenant, seed.Owner)
	h := newSearchLoopWebHandler(t, seed, blobs, auth)
	cookie, csrf := localTextWebLogin(t, h)
	web := auth.sessions[domain.DigestSecret(cookie.Value)]
	seed.SetWebSessionData(t, web)
	ref, err := domain.NewCredentialSecretRef("synthetic-controlled-two-search-citation-reference")
	if err != nil {
		t.Fatal(err)
	}
	resource := seed.Installation.Declaration.Resource
	seed.SetCredentialBindingData(t, domain.ProviderCredentialBindingV1{Version: 1, TenantID: seed.Tenant, OwnerUserID: seed.Owner, ResourceKind: resource.Kind, ResourceID: resource.ResourceID, ResourceRevision: resource.Revision, CredentialGeneration: resource.CredentialGeneration, CandidateMutationID: "synthetic-two-search-cited-installation", State: domain.ProviderCredentialActiveV1, SecretRef: ref, SecretFingerprint: domain.FingerprintCredential([]byte(searchLoopFixtureKey)), UpdatedAt: localManagerClock{}.Now()})
	secrets := &searchLoopSecrets{connectedCredentialSecretStore: &connectedCredentialSecretStore{ref: ref, secret: []byte(searchLoopFixtureKey)}}
	credentials, err := providercredential.NewInvocationService(providercredential.InvocationConfig{Clock: localManagerClock{}, IDs: &connectedCredentialIDs{}}, connectedCredentialPlanner{}, seed.Store, secrets)
	if err != nil {
		t.Fatal(err)
	}
	posted := localTextWebRequest(h, http.MethodPost, "/api/web/v1/sessions/"+string(seed.Session)+"/messages", `{"text":"compare two public compiler sources","idempotency_key":"two-search-cited-message"}`, cookie, csrf)
	if posted.Code != http.StatusCreated {
		t.Fatal("normal two-search cited ingress", posted.Code, posted.Body.String(), seed.LastError())
	}
	if heads, audits := seed.FundingCounts(); heads != 4 || audits != 4 {
		t.Fatal("four genuine Source heads required", heads, audits)
	}
	m := seed.AdmitManager(t)
	blobs.event, blobs.attempt = m.Event, m.Loaded.Attempt.ID
	wakes := &localManagerQueue{}
	var retryErr error
	runtime, err := worker.NewLocalRuntime(worker.LocalRuntimeConfig{Source: seed.Source, Receipt: receipt, DB: seed.DB, Blobs: blobs, SearchCredentials: credentials, WebIdentityReadsV2: seed.Options.WebIdentityReadsV2.Clone(), Worker: worker.Config{ScratchRoot: t.TempDir(), WorkerID: m.Claim.WorkerID, LeaseTTL: time.Hour, LeaseWatchdogInterval: 20 * time.Minute, ProjectionWakePublisher: wakes, DeliveryWakePublisher: wakes, RetryObserver: func(e error) { retryErr = e }}}, localManagerClock{})
	if err != nil {
		t.Fatal(err)
	}
	q := &localManagerQueue{message: ports.ReceivedMessage{Envelope: queuecontract.Envelope{Schema: queuecontract.SchemaV1, MessageID: "normal-two-search-cited-delivery", Kind: queuecontract.KindDispatchRun, TenantID: seed.Tenant, SubjectID: string(m.Loaded.Run.ID), EnqueuedAt: m.Loaded.Job.CreatedAt}}}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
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
				select {
				case <-done:
				default:
					t.Error("original two-search cited Runtime did not join")
				}
			}
		}
	})
	var requests [2]domain.WebSearchConsentRequestV1
	for i, turn := range []struct{ query, callID string }{{twoSearchCitationQuery1, twoSearchCitationCall1}, {twoSearchCitationQuery2, twoSearchCitationCall2}} {
		pending, err := seed.WaitPending(pendingCtx)
		if err != nil {
			t.Fatalf("genuine cited MODEL%d did not create pending consent: %v SQL=%s trace=%s", i+1, err, seed.LastError(), m.Trace())
		}
		// The normalized MODEL codec canonically encodes its actual arguments.
		// Read that immutable original object, never guess its JSON field order.
		arguments := readCitationOutcomeBlob(t, ctx, blobs, pending.Arguments, domain.AttemptOperationConsentArgumentsMaxBytesV1)
		argumentsErr := pending.ValidateArguments(arguments)
		var decodedArguments struct {
			Query      string `json:"query"`
			MaxResults uint8  `json:"max_results"`
		}
		decodeErr := json.Unmarshal(arguments, &decodedArguments)
		clear(arguments)
		if argumentsErr != nil || decodeErr != nil || decodedArguments.Query != turn.query || decodedArguments.MaxResults != 3 || pending.Validate() != nil || pending.CallID != turn.callID || pending.InitiatingUserID != seed.Owner || pending.Scope.TenantID != seed.Tenant || pending.Scope.SessionID != seed.Session || pending.Scope.OwnerUserID != seed.Owner || pending.Scope.RunID != m.Loaded.Run.ID || pending.Scope.AttemptID != m.Loaded.Attempt.ID || i == 1 && (pending.Scope != requests[0].Scope || pending.ID == requests[0].ID || pending.ArgumentsDigest == requests[0].ArgumentsDigest || pending.QueryDigest == requests[0].QueryDigest) {
			t.Fatalf("pending %d lost distinct exact arguments/actor/same original claim: validate=%v decode=%v", i+1, argumentsErr, decodeErr)
		}
		requests[i] = pending
		path := fmt.Sprintf("/api/web/v1/sessions/%s/runs/%s/attempts/%s/search-consents/%s", seed.Session, pending.Scope.RunID, pending.Scope.AttemptID, pending.ID)
		view := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, path, "", cookie, csrf)
		var private webcontract.SearchConsentViewV1
		if view.Code != http.StatusOK || json.Unmarshal(view.Body.Bytes(), &private) != nil || private.RequestID != pending.ID || private.Revision != 1 || private.Status != domain.WebSearchConsentPendingV1 || private.Query != turn.query || private.MaxResults == nil || *private.MaxResults != 3 || !private.ExpiresAt.Equal(pending.ExpiresAt) {
			t.Fatalf("independent BFF GET %d: status=%d body=%s SQL=%s", i+1, view.Code, view.Body.String(), seed.LastError())
		}
		decision := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, path, `{"expected_revision":1,"choice":"approve"}`, cookie, csrf)
		var approved webcontract.SearchConsentSummaryV1
		if decision.Code != http.StatusOK || json.Unmarshal(decision.Body.Bytes(), &approved) != nil || approved.RequestID != pending.ID || approved.Revision != 2 || approved.Status != domain.WebSearchConsentApprovedV1 || !approved.ExpiresAt.Equal(pending.ExpiresAt) {
			t.Fatalf("independent BFF approval %d: status=%d body=%s SQL=%s", i+1, decision.Code, decision.Body.String(), seed.LastError())
		}
	}
	var completed completion
	select {
	case completed = <-done:
		joined = true
	case <-ctx.Done():
		select {
		case completed = <-done:
			joined = true
		default:
			t.Fatal("two-search cited Runtime exceeded scenario bound", ctx.Err(), seed.LastError(), m.Trace())
		}
	}
	reservations, observations := m.OperationReadback(t)
	final := m.TerminalSnapshot(t)
	if ctx.Err() != nil || completed.err != nil || retryErr != nil || completed.outcome != worker.OutcomeCompleted || q.ack != 1 || q.retry != 0 || q.dead != 0 || final.Run.Status != domain.RunSucceeded || final.Attempt.Status != domain.AttemptSucceeded || final.Finalizations != 1 || final.Run.TerminalCustody == nil || final.Run.TerminalFailure != nil || len(final.Events) != 5 || !m.StorageReleased() || model.calls.Load() != 3 || search.calls.Load() != 2 || len(secrets.returned) != 2 || len(reservations) != 5 || len(observations) != 5 {
		t.Fatalf("actual two-search cited producer: outcome=%s err=%v retry=%v context=%v MODEL=%d SEARCH=%d borrows=%d ops=%d observations=%d events=%d status=%s SQL=%s trace=%s", completed.outcome, completed.err, retryErr, ctx.Err(), model.calls.Load(), search.calls.Load(), len(secrets.returned), len(reservations), len(observations), len(final.Events), final.Run.Status, seed.LastError(), m.Trace())
	}
	for _, borrowed := range secrets.returned {
		for _, value := range borrowed {
			if value != 0 {
				t.Fatal("two-search completion retained borrowed credential bytes")
			}
		}
	}
	stats := m.Stats()
	if stats.Parents != 1 || stats.Burns != 1 || stats.Allocations != 2 {
		t.Fatal("two searches require one parent/burn and allocation create/retire", stats)
	}
	message := assertTwoSearchCitationFrontier(t, ctx, seed, m, blobs, model, search, requests, web, reservations, observations, final)
	assertTwoSearchCitationPublicHistory(t, ctx, h, seed, m, blobs, cookie, csrf, message, final)
	assertTwoSearchCitationRedelivery(t, ctx, runtime, seed, m, blobs, model, search, secrets, q, wakes, &retryErr, reservations, observations, final)
}

func assertTwoSearchCitationFrontier(t *testing.T, ctx context.Context, seed *ydbstore.LocalSearchWebSeed, m *ydbstore.LocalSearchManagerSeed, blobs *searchLoopBlobs, model *twoSearchCitationModelPeer, search *searchLoopPeer, requests [2]domain.WebSearchConsentRequestV1, web domain.WebSession, reservations []domain.AttemptOperationReservationV1, observations []domain.AttemptOperationObservationV1, final ydbstore.LocalTerminalCompletionSnapshot) domain.CitedAssistantMessageV2 {
	t.Helper()
	body := readCitationOutcomeBlob(t, ctx, blobs, final.Run.TerminalCustody.Plan.Capsule, domain.MaxTerminalCapsuleBytesV1)
	defer clear(body)
	var capsule struct {
		Schema         string                         `json:"schema"`
		CodecVersion   uint32                         `json:"codec_version"`
		Scope          domain.AttemptOperationScopeV1 `json:"scope"`
		ProfileDigest  string                         `json:"profile_digest"`
		FrontierDigest string                         `json:"frontier_digest"`
		DerivedContext *domain.RunDerivedContextV1    `json:"derived_context"`
		Operations     []struct {
			Reservation domain.AttemptOperationReservationV1 `json:"reservation"`
			Observation domain.AttemptOperationObservationV1 `json:"observation"`
			Normalized  json.RawMessage                      `json:"normalized_body"`
			Projection  string                               `json:"projection"`
			EventIDs    []domain.SessionEventID              `json:"event_ids"`
		} `json:"operations"`
		Accounting    ports.OwnedOperationAccountingDispositionV4 `json:"accounting_disposition"`
		Consents      []domain.WebSearchConsentStateV1            `json:"consents"`
		ModelCatalogs []compactioncontext.ModelCatalogV3          `json:"model_catalogs"`
		Events        []struct {
			ID             domain.SessionEventID   `json:"id"`
			Kind           domain.SessionEventKind `json:"kind"`
			Payload        domain.BlobRef          `json:"payload"`
			IdempotencyKey domain.IdempotencyKey   `json:"idempotency_key"`
		} `json:"events"`
		PublicManifest domain.ArtifactManifest `json:"public_manifest"`
	}
	profileDigest, err := seed.Installation.Configuration.Digest()
	if err != nil || json.Unmarshal(body, &capsule) != nil || capsule.Schema != "sessionless.terminal-custody.v3" || capsule.CodecVersion != 3 || capsule.Scope != reservations[0].Operation.Scope || capsule.Scope != final.Run.TerminalCustody.Plan.Scope || capsule.ProfileDigest != profileDigest || capsule.FrontierDigest != final.Run.TerminalCustody.Plan.FrontierDigest || capsule.DerivedContext != nil || len(capsule.Operations) != 5 || len(capsule.Consents) != 2 || len(capsule.ModelCatalogs) != 3 || len(capsule.Events) != 5 || !reflect.DeepEqual(capsule.PublicManifest, final.Manifest) {
		t.Fatal("original capsule lost complete five-operation/two-consent/canonical frontier", err)
	}
	expectedBodies := make(map[string]domain.BlobRef)
	remember := func(ref domain.BlobRef) {
		t.Helper()
		if ref.Validate() != nil || ref.TenantID != seed.Tenant || expectedBodies[ref.Key].Key != "" {
			t.Fatal("actual original five-operation/two-consent physical references must be valid and distinct")
		}
		expectedBodies[ref.Key] = ref
	}
	kinds := []domain.AttemptOperationKindV1{domain.AttemptOperationModelV1, domain.AttemptOperationWebSearchV1, domain.AttemptOperationModelV1, domain.AttemptOperationWebSearchV1, domain.AttemptOperationModelV1}
	projections := []string{"tool_call", "tool_result", "tool_call", "tool_result", "assistant"}
	eventKinds := []domain.SessionEventKind{domain.SessionEventToolCall, domain.SessionEventToolResult, domain.SessionEventToolCall, domain.SessionEventToolResult, domain.SessionEventAssistantMessage}
	for i, item := range capsule.Operations {
		r, o := reservations[i], observations[i]
		if r.Validate() != nil || o.ValidateForReservation(r) != nil || r.Operation.Kind != kinds[i] || r.Operation.Sequence != uint64(i+1) || r.Operation.Scope != capsule.Scope || r.RegisteredAllocationDigest != reservations[0].RegisteredAllocationDigest || o.Outcome != domain.AttemptOperationCompletedV1 || o.Reason != domain.AttemptOperationReasonNoneV1 || i > 0 && r.Operation.ValidatePredecessor(reservations[i-1], observations[i-1]) != nil || !reflect.DeepEqual(item.Reservation, r) || !reflect.DeepEqual(item.Observation, o) || item.Projection != projections[i] || !reflect.DeepEqual(item.EventIDs, []domain.SessionEventID{final.Events[i].ID}) {
			t.Fatalf("actual durable/capsule operation %d lost original ordered scope, predecessor or canonical projection", i+1)
		}
		sum := sha256.Sum256(item.Normalized)
		if uint64(len(item.Normalized)) != o.ResponseBytes || hex.EncodeToString(sum[:]) != o.ResponseDigest {
			t.Fatalf("normalized operation %d differs from actual complete observation", i+1)
		}
		requestRef, requestErr := operationbody.RetainedOperationBodyRefV1(capsule.Scope, r.Operation.RequestRef, r.Operation.RequestBytes, r.Operation.RequestDigest)
		responseRef, responseErr := operationbody.RetainedOperationBodyRefV1(capsule.Scope, o.ResponseRef, o.ResponseBytes, o.ResponseDigest)
		if requestErr != nil || responseErr != nil {
			t.Fatal("actual ordinary body reference correspondence", requestErr, responseErr)
		}
		remember(requestRef)
		remember(responseRef)
		event, retained := final.Events[i], capsule.Events[i]
		if event.Kind != eventKinds[i] || retained.ID != event.ID || retained.Kind != event.Kind || retained.Payload != event.Payload || retained.IdempotencyKey != event.IdempotencyKey {
			t.Fatalf("canonical event %d differs from original retained output", i+1)
		}
	}
	var expected [2]domain.AnswerCitationSourceV1
	var consentBytes uint64
	for i, index := range []int{1, 3} {
		r, o, state := reservations[index], observations[index], capsule.Consents[i]
		requestDigest, requestErr := state.Request.Digest()
		if state.Validate() != nil || state.Status != domain.WebSearchConsentApprovedV1 || state.Revision != 2 || !reflect.DeepEqual(state.Request, requests[i]) || state.Decision == nil || requestErr != nil || state.Decision.Choice != domain.WebSearchConsentApproveV1 || state.Decision.WebSessionDigest != web.SessionDigest || string(requestDigest) != r.Operation.ConsentRequestDigest || string(state.Request.ID) != r.Operation.ConsentDecisionRef || r.Operation.CallID != state.Request.CallID || r.Operation.QueryDigest != state.Request.QueryDigest || r.Operation.ArgumentsDigest != state.Request.ArgumentsDigest || r.Operation.ModelResponseDigest != observations[index-1].ResponseDigest || state.Request.ModelResponseDigest != r.Operation.ModelResponseDigest || state.Request.Scope.PhysicalInvocationClaimID != capsule.Scope.PhysicalInvocationClaimID || state.Decision.ObservedAt.After(r.ReservedAt) || !r.ReservedAt.Before(state.Request.ExpiresAt) || r.Operation.Deadline.After(state.Request.ExpiresAt) {
			t.Fatalf("SEARCH%d did not use independent approved receipt and original MODEL/claim", i+1)
		}
		decisionDigest, err := state.Decision.Digest()
		if err != nil || string(decisionDigest) != r.Operation.ConsentDecisionDigest || r.Operation.Debit.AmountMicrounits != 10000 || o.Usage.State != domain.AttemptOperationUsageUnknownV1 || r.Operation.SearchWire == nil || r.Operation.SearchWire.ArgumentsBytes != uint64(state.Request.Arguments.Size) {
			t.Fatalf("SEARCH%d lost receipt/wire/nonrefundable monetary correspondence", i+1)
		}
		remember(state.Request.Arguments)
		consentBytes += (64 << 10) + uint64(state.Request.Arguments.Size)
		result, err := domain.DecodeWebSearchResultV1(capsule.Operations[index].Normalized)
		if err != nil || result.ValidateForOperation(r.Operation) != nil || result.Outcome != "known_results" || len(result.Sources) != 1 || result.RetrievedAt.Before(r.ReservedAt) || result.RetrievedAt.After(o.ObservedAt) {
			t.Fatalf("SEARCH%d lacks genuine durable known-results: %v", i+1, err)
		}
		source := result.Sources[0]
		if source.URL != "https://example.org/compiler" || source.Title != []string{twoSearchCitationTitle1, twoSearchCitationTitle2}[i] || source.Rank != 1 || source.SourceID != domain.WebSearchSourceIDV1(r.OperationDigest, source.Rank, source.URL) {
			t.Fatalf("SEARCH%d source metadata/ID is not its exact original operation", i+1)
		}
		observationDigest, err := o.Digest()
		if err != nil {
			t.Fatal(err)
		}
		expected[i] = domain.AnswerCitationSourceV1{SourceID: source.SourceID, Rank: source.Rank, URL: source.URL, Title: source.Title, TitleTruncated: source.TitleTruncated, OperationDigest: r.OperationDigest, ObservationDigest: observationDigest, ResponseDigest: o.ResponseDigest, RetrievedAt: result.RetrievedAt, PublishedAt: source.PublishedAt, ContentKind: domain.AnswerCitationSearchExcerptV1}
	}
	accountingDigest, accountingErr := capsule.Accounting.Digest()
	consentDigest, consentErr := ports.OwnedSearchConsentStatesDigestV4(capsule.Consents)
	if accountingErr != nil || consentErr != nil || capsule.Accounting.Scope != capsule.Scope || capsule.Accounting.ConsentStatesDigest != consentDigest || capsule.Accounting.ConsentReservedBytes != consentBytes || capsule.Accounting.AggregateDebit != reservations[4].AggregateDebit || capsule.Accounting.AggregateDebit.Operations != 5 || capsule.Accounting.AggregateDebit.ModelCalls != 3 || capsule.Accounting.AggregateDebit.ToolDispatches != 2 || capsule.Accounting.AggregateDebit.WebSearches != 2 || capsule.Accounting.ComponentAmounts[3] != 20000 || len(capsule.Accounting.Operations) != 5 || expected[0].SourceID == expected[1].SourceID || expected[0].OperationDigest == expected[1].OperationDigest || expected[0].URL != expected[1].URL {
		t.Fatal("two-search capsule lost consent charges, debits or same-URL distinct provenance", accountingErr, consentErr)
	}
	for i, row := range capsule.Accounting.Operations {
		r, o := reservations[i], observations[i]
		reservationDigest, reservationErr := r.Digest()
		observationDigest, observationErr := o.Digest()
		one := uint64(1)
		usage := domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageProviderReportedV1, InputTokens: &one, OutputTokens: &one}
		disposition := ports.OwnedOperationProviderReportedReservedV4
		if kinds[i] == domain.AttemptOperationWebSearchV1 {
			usage = domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}
			disposition = ports.OwnedOperationUnknownReservedV4
			if domain.ValidateSHA256Digest("search.spending", row.ToolSpendingDigest) != nil || row.ToolSpendingDigest != capsule.Accounting.Operations[1].ToolSpendingDigest {
				t.Fatalf("SEARCH%d accounting lost the same original nonrefundable spending identity", (i+1)/2)
			}
		} else if row.ToolSpendingDigest != "" {
			t.Fatalf("MODEL%d accounting invented tool spending", i/2+1)
		}
		if reservationErr != nil || observationErr != nil || row.Sequence != r.Operation.Sequence || row.Kind != r.Operation.Kind || row.OperationDigest != r.OperationDigest || row.ReservationDigest != reservationDigest || row.ObservationDigest != observationDigest || row.Reserved != r.Operation.Debit || row.Disposition != disposition || !reflect.DeepEqual(row.Usage, o.Usage) || !reflect.DeepEqual(o.Usage, usage) {
			t.Fatalf("accounting row %d differs from its exact actual durable reservation/observation, full debit or reported/unknown usage", i+1)
		}
	}
	custody := final.Run.TerminalCustody
	if custody.ValidateForRun(final.Run) != nil || custody.Correspondence == nil || custody.LocalEvidence == nil || custody.Correspondence.AccountingDispositionDigest != accountingDigest || custody.LocalEvidence.AccountingDispositionDigest != accountingDigest || custody.LocalEvidence.ProfileDigest != profileDigest || custody.LocalEvidence.Scope != capsule.Scope || custody.LocalEvidence.Capsule != custody.Plan.Capsule || custody.LocalEvidence.FrontierDigest != capsule.FrontierDigest || custody.Correspondence.CapsuleDigest != custody.Plan.Capsule.SHA256 || custody.Correspondence.TerminalAssistantEventID != final.Events[4].ID {
		t.Fatal("actual successful terminal custody/correspondence/local evidence did not bind the exact computed five-operation accounting disposition")
	}
	model.mu.Lock()
	selected, candidate := model.selected, model.candidate
	for i, index := range []int{0, 2, 4} {
		if len(model.bodies) != 3 {
			model.mu.Unlock()
			t.Fatal("not exactly three original model request bodies")
		}
		body := model.bodies[i]
		sum := sha256.Sum256(body)
		catalog, err := compactioncontext.ReadModelCatalogV3(uint64(index+1), body)
		if err != nil || uint64(len(body)) != reservations[index].Operation.RequestBytes || hex.EncodeToString(sum[:]) != reservations[index].Operation.RequestDigest || !reflect.DeepEqual(catalog, capsule.ModelCatalogs[i]) {
			clear(catalog.Tools)
			model.mu.Unlock()
			t.Fatalf("MODEL%d request/catalog differs from genuine reservation/capsule: %v", i+1, err)
		}
		clear(catalog.Tools)
	}
	model.mu.Unlock()
	search.mu.Lock()
	for i, index := range []int{1, 3} {
		if len(search.bodies) != 2 {
			search.mu.Unlock()
			t.Fatal("not exactly two original physical SEARCH requests")
		}
		sum := sha256.Sum256(search.bodies[i])
		if uint64(len(search.bodies[i])) != reservations[index].Operation.RequestBytes || hex.EncodeToString(sum[:]) != reservations[index].Operation.RequestDigest {
			search.mu.Unlock()
			t.Fatalf("SEARCH%d wire differs from original reservation", i+1)
		}
	}
	search.mu.Unlock()
	last, err := configuredinference.DecodeSealedRetainedResponseV2(profileDigest, reservations[4], observations[4], capsule.Operations[4].Normalized)
	if err != nil || last.Stop != configuredinference.StopFinalV1 || last.Call != nil || last.Text != candidate || selected != [2]string{expected[1].SourceID, expected[0].SourceID} {
		t.Fatal("MODEL3 did not retain exact reversed actual source selection without repair", err)
	}
	// These are read-only physical DATA references derived from actual durable
	// rows, not a reconstructed cleanup owner or an erasure receipt. Distinct
	// request/result bodies plus both original argument keys yield the count.
	if len(expectedBodies) != 2*len(reservations)+len(capsule.Consents) || blobs.deletes != len(expectedBodies) || blobs.absences != len(expectedBodies) {
		t.Fatalf("mixed cleanup differs from actual inventory: unique=%d operations=%d consents=%d deletes=%d absences=%d", len(expectedBodies), len(reservations), len(capsule.Consents), blobs.deletes, blobs.absences)
	}
	blobs.mu.Lock()
	for key := range expectedBodies {
		if _, present := blobs.objects[string(seed.Tenant)+"\x00"+key]; present {
			blobs.mu.Unlock()
			t.Fatal("actual original operation/consent body survived physical cleanup")
		}
	}
	blobs.mu.Unlock()
	body = readCitationOutcomeBlob(t, ctx, blobs, final.Events[4].Payload, 256<<10)
	defer clear(body)
	message, err := domain.DecodeCitedAssistantMessageV2(body, domain.CitedAnswerBytesV1, 256<<10)
	if err != nil || message.Schema != domain.CitedAssistantMessageSchemaV2 || message.Summary != twoSearchCitationAnswer || message.Citations.RunID != capsule.Scope.RunID || message.Citations.AttemptID != capsule.Scope.AttemptID || !reflect.DeepEqual(message.Citations.Sources, []domain.AnswerCitationSourceV1{expected[1], expected[0]}) {
		t.Fatal("canonical v2 answer trimmed text, deduplicated equal URLs, reordered references or changed actual lineage", err)
	}
	return message
}

func assertTwoSearchCitationPublicHistory(t *testing.T, ctx context.Context, h http.Handler, seed *ydbstore.LocalSearchWebSeed, m *ydbstore.LocalSearchManagerSeed, blobs *searchLoopBlobs, cookie, csrf *http.Cookie, message domain.CitedAssistantMessageV2, final ydbstore.LocalTerminalCompletionSnapshot) {
	t.Helper()
	stats, puts, deletes, absences := m.Stats(), blobs.putCalls.Load(), blobs.deletes, blobs.absences
	path := "/api/web/v1/sessions/" + string(seed.Session) + "/events?limit=100"
	history := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, path, "", cookie, csrf)
	var page webcontract.Page[webcontract.SessionEvent]
	if history.Code != http.StatusOK || json.Unmarshal(history.Body.Bytes(), &page) != nil || len(page.Items) != 6 || page.NextCursor != "" {
		t.Fatalf("normal public cited history status=%d body=%s SQL=%s", history.Code, history.Body.String(), seed.LastError())
	}
	for i, event := range page.Items {
		if event.Sequence != uint64(i+1) || event.RunID == nil || *event.RunID != m.Loaded.Run.ID {
			t.Fatalf("public event %d lost actual canonical sequence/Run", i+1)
		}
		if i == 0 {
			if event.EventID != m.Event.ID || event.Kind != domain.SessionEventUserMessage || event.Content.Text != "compare two public compiler sources" {
				t.Fatal("public original Web message changed")
			}
			continue
		}
		if event.EventID != final.Events[i-1].ID || event.Kind != final.Events[i-1].Kind {
			t.Fatalf("public terminal event %d changed canonical identity/kind", i)
		}
		if i == 5 {
			canonical, canonicalErr := json.Marshal(message.Citations)
			public, publicErr := json.Marshal(event.Content.Citations)
			if canonicalErr != nil || publicErr != nil || event.Content.Text != message.Summary || event.Content.Citations == nil || !bytes.Equal(canonical, public) {
				t.Fatal("normal public projection changed exact whitespace/ordered canonical citation bytes", canonicalErr, publicErr)
			}
		} else {
			body := readCitationOutcomeBlob(t, ctx, blobs, final.Events[i-1].Payload, 256<<10)
			matches := bytes.Equal(body, event.Content.Data)
			clear(body)
			if !matches || event.Content.Citations != nil {
				t.Fatalf("public tool event %d changed original canonical data or invented citations", i)
			}
		}
	}
	for _, forbidden := range []string{twoSearchCitationQuery1, twoSearchCitationQuery2, searchLoopFixtureKey, cookie.Value, "consent_request_digest", "consent_decision_digest"} {
		if bytes.Contains(history.Body.Bytes(), []byte(forbidden)) {
			t.Fatal("public history exposed raw query, credential or private receipt")
		}
	}
	repeated := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, path, "", cookie, csrf)
	if repeated.Code != http.StatusOK || !bytes.Equal(history.Body.Bytes(), repeated.Body.Bytes()) {
		t.Fatal("repeat public GET changed durable cited output", repeated.Code)
	}
	logout := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, webcontract.RouteLogout, "", cookie, csrf)
	if logout.Code != http.StatusNoContent {
		t.Fatal("synthetic browser logout", logout.Code)
	}
	stale := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, path+"&after_sequence=6", "", cookie, csrf)
	if stale.Code != http.StatusUnauthorized {
		t.Fatal("revoked browser session read produced citation history", stale.Code)
	}
	relogin, recsrf := localTextWebLogin(t, h)
	if relogin.Value == cookie.Value || recsrf.Value == csrf.Value {
		t.Fatal("synthetic re-login did not rotate browser secrets")
	}
	refreshed := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, path, "", relogin, recsrf)
	if refreshed.Code != http.StatusOK || !bytes.Equal(history.Body.Bytes(), refreshed.Body.Bytes()) {
		t.Fatal("normal refresh/re-login changed actual canonical answer/citation bytes", refreshed.Code, seed.LastError())
	}
	if ctx.Err() != nil || m.Stats() != stats || blobs.putCalls.Load() != puts || blobs.deletes != deletes || blobs.absences != absences || !reflect.DeepEqual(final, m.TerminalSnapshot(t)) {
		t.Fatal("public read/refresh/re-login changed execution/canonical state or exhausted scenario", ctx.Err())
	}
	exportProducedCitationBrowserBundle(t, history, refreshed, stale)
}

func assertTwoSearchCitationRedelivery(t *testing.T, ctx context.Context, runtime *worker.LocalRuntime, seed *ydbstore.LocalSearchWebSeed, m *ydbstore.LocalSearchManagerSeed, blobs *searchLoopBlobs, model *twoSearchCitationModelPeer, search *searchLoopPeer, secrets *searchLoopSecrets, q, wakes *localManagerQueue, retry *error, reservations []domain.AttemptOperationReservationV1, observations []domain.AttemptOperationObservationV1, final ydbstore.LocalTerminalCompletionSnapshot) {
	t.Helper()
	stats, puts := m.Stats(), blobs.putCalls.Load()
	reads, borrows, priorWakes := seed.CredentialReadCount(), len(secrets.returned), wakes.wake
	deletes, absences := blobs.deletes, blobs.absences
	blobs.mu.Lock()
	objects := make(map[string][]byte, len(blobs.objects))
	for key, body := range blobs.objects {
		objects[key] = bytes.Clone(body)
	}
	blobs.mu.Unlock()
	defer func() {
		for _, body := range objects {
			clear(body)
		}
	}()
	if ctx.Err() != nil {
		t.Fatal("same terminal delivery began with expired scenario context", ctx.Err())
	}
	// Receive returns this SAME original message, not an empty receive, new
	// Attempt, reconstructed prepared frontier or a test-authored success.
	redelivery := &localManagerQueue{message: q.message}
	duplicate, err := runtime.RunOnceSearchOffline(ctx, redelivery, search.lookup, search.dial, search.roots, nil)
	if ctx.Err() != nil || err != nil || *retry != nil || duplicate != worker.OutcomeDuplicate || redelivery.ack != 1 || redelivery.retry != 0 || redelivery.dead != 0 || wakes.wake != priorWakes+1 {
		t.Fatalf("same terminal delivery missed original duplicate/ACK branch: outcome=%s err=%v retry=%v context=%v", duplicate, err, *retry, ctx.Err())
	}
	afterReservations, afterObservations := m.OperationReadback(t)
	if m.Stats() != stats || blobs.putCalls.Load() != puts || seed.CredentialReadCount() != reads || len(secrets.returned) != borrows || model.calls.Load() != 3 || search.calls.Load() != 2 || !reflect.DeepEqual(reservations, afterReservations) || !reflect.DeepEqual(observations, afterObservations) || !reflect.DeepEqual(final, m.TerminalSnapshot(t)) || !m.StorageReleased() || blobs.deletes != deletes || blobs.absences != absences {
		t.Fatal("terminal duplicate repeated MODEL/SEARCH/credential/PUT/debit/finalization or changed original lineage/cleanup")
	}
	blobs.mu.Lock()
	unchanged := reflect.DeepEqual(objects, blobs.objects)
	blobs.mu.Unlock()
	if !unchanged {
		t.Fatal("terminal duplicate replaced or erased original retained/public bytes")
	}
	if heads, audits := seed.FundingCounts(); heads != 4 || audits != 4 {
		t.Fatal("two-search execution/readback/redelivery created another Source publication", heads, audits)
	}
}

func twoSearchCitationBFFRequest(ctx context.Context, h http.Handler, method, path, body string, session, csrf *http.Cookie) *httptest.ResponseRecorder {
	var reader io.Reader = strings.NewReader(body)
	if method == http.MethodGet && body == "" {
		// The private consent GET deliberately rejects even a zero-length
		// non-nil Body. Match the original browser request's absent body.
		reader = nil
	}
	r := httptest.NewRequest(method, localTextWebOrigin+path, reader).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", localTextWebOrigin)
	r.Header.Set(webcontract.CSRFHeaderName, csrf.Value)
	r.AddCookie(session)
	r.AddCookie(csrf)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

type twoSearchCitationModelPeer struct {
	*searchLoopPeer
	selected  [2]string
	candidate string
}

func newTwoSearchCitationModel(t *testing.T) *twoSearchCitationModelPeer {
	t.Helper()
	p := &twoSearchCitationModelPeer{searchLoopPeer: &searchLoopPeer{model: true}}
	ids := regexp.MustCompile(`source-[0-9a-f]{64}`)
	var first string
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := p.calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		closeErr := r.Body.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		deny := func(reason string) {
			if len(p.failures) == 0 {
				p.failures = append(p.failures, reason)
			}
			clear(body)
			http.Error(w, "closed two-search cited MODEL request", http.StatusBadRequest)
		}
		if err != nil || closeErr != nil || len(body) > 1<<20 || n > 3 || r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" || !bytes.Contains(body, []byte(configuredinference.CitedAnswerSchemaV1)) {
			deny("two-search MODEL rejected bounded exact request/instruction/count")
			return
		}
		unique := make([]string, 0, 2)
		for _, id := range ids.FindAllString(string(body), -1) {
			found := false
			for _, previous := range unique {
				found = found || id == previous
			}
			if !found {
				unique = append(unique, id)
			}
		}
		if len(unique) != int(n-1) || n > 1 && !bytes.Contains(body, []byte("first excerpt")) || n == 3 && !bytes.Contains(body, []byte("second excerpt")) {
			deny("MODEL successor did not contain exactly the preceding one/two actual SEARCH sources")
			return
		}
		if n == 2 {
			first = unique[0]
		}
		w.Header().Set("Content-Type", "application/json")
		if n < 3 {
			p.bodies = append(p.bodies, body)
			query, callID := twoSearchCitationQuery1, twoSearchCitationCall1
			if n == 2 {
				query, callID = twoSearchCitationQuery2, twoSearchCitationCall2
			}
			arguments := fmt.Sprintf(`{"query":%q,"max_results":3}`, query)
			_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":%q,"type":"function","function":{"name":"web_search","arguments":%q}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID, callID, arguments)
			return
		}
		second := ""
		for _, id := range unique {
			if id != first {
				second = id
			}
		}
		if first == "" || second == "" || unique[0] != first && unique[1] != first {
			deny("MODEL3 omitted the original first source")
			return
		}
		p.selected = [2]string{second, first}
		candidate, err := json.Marshal(struct {
			Schema string   `json:"schema"`
			Answer string   `json:"answer"`
			IDs    []string `json:"source_ids"`
		}{configuredinference.CitedAnswerSchemaV1, twoSearchCitationAnswer, p.selected[:]})
		if err != nil {
			deny("bounded final cited candidate encoding failed")
			return
		}
		p.candidate = string(candidate)
		clear(candidate)
		p.bodies = append(p.bodies, body)
		_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID, p.candidate)
	}))
	registerTwoSearchCitationPeer(t, p.searchLoopPeer)
	p.server.Start()
	return p
}

func newTwoSearchCitationSearch(t *testing.T) *searchLoopPeer {
	t.Helper()
	p := &searchLoopPeer{}
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := p.calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (8<<10)+1))
		closeErr := r.Body.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		var request struct {
			Query      string `json:"query"`
			MaxResults uint8  `json:"max_results"`
		}
		query, title := twoSearchCitationQuery1, twoSearchCitationTitle1
		if n == 2 {
			query, title = twoSearchCitationQuery2, twoSearchCitationTitle2
		}
		if err != nil || closeErr != nil || len(body) > 8<<10 || n > 2 || r.Method != http.MethodPost || r.URL.Path != "/search" || r.Host != "api.tavily.com" || r.Header.Get("Authorization") != "Bearer "+searchLoopFixtureKey || json.Unmarshal(body, &request) != nil || request.Query != query || request.MaxResults != 3 {
			if len(p.failures) == 0 {
				p.failures = append(p.failures, "two-search HTTPS rejected exact bounded consent arguments/header/count")
			}
			clear(body)
			http.Error(w, "closed two-search cited request", http.StatusBadRequest)
			return
		}
		p.bodies = append(p.bodies, body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"query":%q,"results":[{"url":"https://example.org/compiler","title":%q,"content":"bounded public compiler excerpt"}]}`, query, title)
	}))
	registerTwoSearchCitationPeer(t, p)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := localManagerClock{}.Now()
	certificate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "controlled two-search citation CA"}, DNSNames: []string{"api.tavily.com"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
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

func registerTwoSearchCitationPeer(t *testing.T, p *searchLoopPeer) {
	t.Helper()
	p.server.Config.ReadHeaderTimeout, p.server.Config.ReadTimeout, p.server.Config.WriteTimeout = 5*time.Second, 5*time.Second, 5*time.Second
	p.server.Config.MaxHeaderBytes = 16 << 10
	t.Cleanup(func() {
		p.server.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, failure := range p.failures {
			t.Error(failure)
		}
		for _, body := range p.bodies {
			clear(body)
		}
	})
}
