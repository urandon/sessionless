//go:build sessionless_search_offline

package ydbstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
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

// Separate original Source/Store/Runtime/blob/auth peers produce B and A. Only
// B's verified canonical source-ID string enters A's controlled final response;
// A imports no B history, receipt, artifact or blob reader. This is same-tenant
// cross-owner resolution proof, not shared-login-realm or live-provider proof.
// Each actual invocation keeps the existing 30-second bound.
func TestLocalSessionWebSearchOfflineCitationsCrossOwnerSelectedSourceID(t *testing.T) {
	b := runOwnerCitation(t, ydbstore.LocalSearchFixtureOwnerOther, crossRunCitationCurrent, "")
	configuration, configErr := b.seed.Source.Configuration() // original Source returns an independent clone
	lifetime, lifeErr := b.seed.Source.ExecutionLifetime()
	if configErr != nil || lifeErr != nil || lifetime == nil || lifetime.Err() != nil {
		t.Fatal("B must retain its healthy original borrowed Source before A", configErr, lifeErr)
	}
	foreign := b.message.Citations.Sources[0]
	for _, scenario := range []struct {
		name      string
		selection crossRunCitationSelection
	}{
		{"current_source_succeeds", crossRunCitationCurrent},
		{"foreign_owner_source_rejected", crossRunCitationForeign},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			assertOwnerCitationSource(t, b, configuration, lifetime)
			selected := ""
			if scenario.selection == crossRunCitationForeign {
				selected = foreign.SourceID
			}
			a := runOwnerCitation(t, ydbstore.LocalSearchFixtureOwnerOriginal, scenario.selection, selected)
			if a.seed.Tenant != b.seed.Tenant || a.seed.Owner == b.seed.Owner || a.seed.Session == b.seed.Session || a.scope.OwnerUserID != a.seed.Owner || b.scope.OwnerUserID != b.seed.Owner || a.scope == b.scope || a.current.SourceID == foreign.SourceID || a.current.URL != foreign.URL || a.seed.Source == b.seed.Source || a.seed.Store == b.seed.Store || a.runtime == b.runtime || a.blobs == b.blobs || a.model == b.model || a.search == b.search || a.auth == b.auth {
				t.Fatal("matched controls require independent genuine owners and Sessions, same tenant/URL and distinct scoped source IDs")
			}
			assertOwnerCitationPreserved(t, b, configuration, lifetime)
		})
	}
}

type ownerCitationRun struct {
	citationOutcomeRun
	model           *ownerCitationModel
	auth            *localTextWebAuth
	handler         http.Handler
	cookie, csrf    *http.Cookie
	scope           domain.AttemptOperationScopeV1
	current         domain.WebSearchSourceV1
	message         domain.CitedAssistantMessageV2
	final           ydbstore.LocalTerminalCompletionSnapshot
	objects         map[string][]byte
	public          []byte
	stats           ydbstore.LocalCanonicalSessionStats
	credentialReads int
	puts            uint64
}

func runOwnerCitation(t *testing.T, owner ydbstore.LocalSearchFixtureOwner, selection crossRunCitationSelection, foreign string) *ownerCitationRun {
	t.Helper()
	model := newOwnerCitationModel(t, selection, foreign)
	search := newCitationOutcomeSearchPeer(t, citationOutcomeInventedID) // genuine known_results, exactly one request
	seed := ydbstore.NewLocalSearchWebSeedForOwner(t, model.server.URL+"/v1", time.Time{}, configuredinference.CitedAnswerInstructionVersionV1, owner)
	receipt := seed.OriginalReceipt()
	if !seed.Empty() || receipt.Profile.Locator.OwnerUserID != seed.Owner || receipt.Profile.BillingOwnerUserID != seed.Owner || receipt.Profile.InstructionVersion != configuredinference.CitedAnswerInstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != compactioncontext.CitedCompactionPolicyDigestV1() || seed.Installation.Configuration.OwnerUserID != seed.Owner || seed.Installation.GrantV2.OwnerUserID != seed.Owner || seed.Installation.GrantV2.BillingOwnerUserID != seed.Owner {
		t.Fatal("owner/profile/grants and cited instruction must be coherent before empty Web intake")
	}
	model.mu.Lock()
	model.modelID = seed.Installation.Configuration.ModelID
	model.mu.Unlock()
	blobs := &searchLoopBlobs{sessionCompactionBlobs: newSessionCompactionBlobs()}
	auth := newTextWebAuth(seed.Tenant, seed.Owner)
	h := newSearchLoopWebHandler(t, seed, blobs, auth)
	cookie, csrf := localTextWebLogin(t, h)
	web := auth.sessions[domain.DigestSecret(cookie.Value)]
	if web.UserID != seed.Owner || web.ActiveTenantID != seed.Tenant {
		t.Fatal("independent controlled login did not authenticate this original owner")
	}
	seed.SetWebSessionData(t, web)
	ref, err := domain.NewCredentialSecretRef("synthetic-cross-owner-citation-reference")
	if err != nil {
		t.Fatal(err)
	}
	resource := seed.Installation.Declaration.Resource
	seed.SetCredentialBindingData(t, domain.ProviderCredentialBindingV1{Version: 1, TenantID: seed.Tenant, OwnerUserID: seed.Owner, ResourceKind: resource.Kind, ResourceID: resource.ResourceID, ResourceRevision: resource.Revision, CredentialGeneration: resource.CredentialGeneration, CandidateMutationID: "synthetic-cross-owner-citation-installation", State: domain.ProviderCredentialActiveV1, SecretRef: ref, SecretFingerprint: domain.FingerprintCredential([]byte(searchLoopFixtureKey)), UpdatedAt: localManagerClock{}.Now()})
	secrets := &searchLoopSecrets{connectedCredentialSecretStore: &connectedCredentialSecretStore{ref: ref, secret: []byte(searchLoopFixtureKey)}}
	credentials, err := providercredential.NewInvocationService(providercredential.InvocationConfig{Clock: localManagerClock{}, IDs: &connectedCredentialIDs{}}, connectedCredentialPlanner{}, seed.Store, secrets)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	posted := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, "/api/web/v1/sessions/"+string(seed.Session)+"/messages", `{"text":"use public compiler sources","idempotency_key":"owner-cited-message"}`, cookie, csrf)
	if posted.Code != http.StatusCreated {
		t.Fatal("normal authenticated owner Web message", posted.Code, seed.LastError())
	}
	if heads, audits := seed.FundingCounts(); heads != 4 || audits != 4 {
		t.Fatal("original owner must publish exactly four Source components", heads, audits)
	}
	m := seed.AdmitManager(t)
	blobs.event, blobs.attempt = m.Event, m.Loaded.Attempt.ID
	original, err := domain.DecodeAttemptExecutionSourceV1([]byte(m.Loaded.Job.OwnedExecutionSourceRecord))
	if err != nil || m.Source != seed.Source || original.Profile.Digest != receipt.Digest || original.Profile.Locator != receipt.Profile.Locator || len(original.Spending) != 4 {
		t.Fatal("normal Manager lost this owner's original Source/profile", err)
	}
	model.mu.Lock()
	model.currentRun = m.Loaded.Run.ID // peer DATA only; never used to mint authority
	model.mu.Unlock()
	wakes := &localManagerQueue{}
	var retry error
	runtime, err := worker.NewLocalRuntime(worker.LocalRuntimeConfig{Source: seed.Source, Receipt: receipt, DB: seed.DB, Blobs: blobs, SearchCredentials: credentials, WebIdentityReadsV2: seed.Options.WebIdentityReadsV2.Clone(), Worker: worker.Config{ScratchRoot: t.TempDir(), WorkerID: m.Claim.WorkerID, LeaseTTL: time.Hour, LeaseWatchdogInterval: 20 * time.Minute, ProjectionWakePublisher: wakes, DeliveryWakePublisher: wakes, RetryObserver: func(err error) { retry = err }}}, localManagerClock{})
	if err != nil {
		t.Fatal(err)
	}
	q := &localManagerQueue{message: ports.ReceivedMessage{Envelope: queuecontract.Envelope{Schema: queuecontract.SchemaV1, MessageID: "owner-cited-delivery", Kind: queuecontract.KindDispatchRun, TenantID: seed.Tenant, SubjectID: string(m.Loaded.Run.ID), EnqueuedAt: m.Loaded.Job.CreatedAt}}}
	ackAttempts := 0
	q.onAck = func() error {
		ackAttempts++
		state := m.TerminalSnapshot(t)
		if selection != crossRunCitationCurrent || state.Run.Status != domain.RunSucceeded || state.Finalizations != 1 || !m.StorageReleased() || blobs.deletes != 7 || blobs.absences != 7 {
			return fmt.Errorf("ACK preceded original successful owner custody/release/cleanup")
		}
		return nil
	}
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
				t.Error("original owner invocation did not join")
			}
		}
	})
	pending, err := seed.WaitPending(pendingCtx)
	if err != nil || pending.Scope.TenantID != seed.Tenant || pending.Scope.OwnerUserID != seed.Owner || pending.Scope.SessionID != seed.Session || pending.Scope.RunID != m.Loaded.Run.ID || pending.Scope.AttemptID != m.Loaded.Attempt.ID {
		t.Fatal("current original owner consent missing", err)
	}
	args := readCitationOutcomeBlob(t, ctx, blobs, pending.Arguments, 4<<10)
	var arguments struct {
		Query      string `json:"query"`
		MaxResults uint8  `json:"max_results"`
	}
	argsErr := pending.ValidateArguments(args)
	decodeErr := json.Unmarshal(args, &arguments)
	clear(args)
	if argsErr != nil || decodeErr != nil || arguments.Query != searchLoopQuery || arguments.MaxResults != 3 {
		t.Fatal("exact immutable current-owner consent arguments", argsErr, decodeErr)
	}
	path := fmt.Sprintf("/api/web/v1/sessions/%s/runs/%s/attempts/%s/search-consents/%s", seed.Session, pending.Scope.RunID, pending.Scope.AttemptID, pending.ID)
	decision := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, path, `{"expected_revision":1,"choice":"approve"}`, cookie, csrf)
	if decision.Code != http.StatusOK {
		t.Fatal("independent authenticated owner BFF approval", decision.Code)
	}
	var result completion
	select {
	case result = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("bounded original owner producer", ctx.Err())
	}
	if ctx.Err() != nil || result.err != nil || model.calls.Load() != 2 || search.calls.Load() != 1 || len(secrets.returned) != 1 {
		t.Fatal("owner producer did not complete exact MODEL/SEARCH/MODEL", result.outcome, result.err, retry, seed.LastError(), m.Trace())
	}
	r := &ownerCitationRun{citationOutcomeRun: citationOutcomeRun{answer: crossRunCitationAnswer, outcome: result.outcome, err: result.err, retry: &retry, runtime: runtime, seed: seed, manager: m, blobs: blobs, secrets: secrets, queue: q, wakes: wakes, models: &model.calls, search: search}, model: model, auth: auth, handler: h, cookie: cookie, csrf: csrf}
	reservations, observations := m.OperationReadback(t)
	r.final = m.TerminalSnapshot(t)
	if len(reservations) != 3 || len(observations) != 3 {
		t.Fatal("owner frontier must contain three durable operations")
	}
	r.scope = reservations[0].Operation.Scope
	for i, kind := range []domain.AttemptOperationKindV1{domain.AttemptOperationModelV1, domain.AttemptOperationWebSearchV1, domain.AttemptOperationModelV1} {
		a, o := reservations[i], observations[i]
		if a.Validate() != nil || o.ValidateForReservation(a) != nil || a.Operation.Kind != kind || a.Operation.Scope != r.scope || a.Operation.Sequence != uint64(i+1) || a.RegisteredAllocationDigest != reservations[0].RegisteredAllocationDigest || o.Outcome != domain.AttemptOperationCompletedV1 || o.Reason != domain.AttemptOperationReasonNoneV1 || i > 0 && a.Operation.ValidatePredecessor(reservations[i-1], observations[i-1]) != nil {
			t.Fatal("owner frontier lost exact completed scope/allocation/predecessor", i)
		}
	}
	pd, err := pending.Digest()
	debit := reservations[2].AggregateDebit
	expectedConsent := domain.WebSearchConsentScopeV1{TenantID: r.scope.TenantID, SessionID: r.scope.SessionID, OwnerUserID: r.scope.OwnerUserID, RunID: r.scope.RunID, AttemptID: r.scope.AttemptID, LeaseID: r.scope.LeaseID, FenceToken: r.scope.FenceToken, PhysicalInvocationClaimID: r.scope.PhysicalInvocationClaimID, EffectReservationDigest: string(r.scope.EffectReservationDigest), InvocationAuthorityDigest: string(r.scope.InvocationAuthorityDigest), HarnessBindingDigest: string(r.scope.HarnessBindingDigest), PolicyDigest: string(r.scope.AgentLoopPolicyDigest)}
	if err != nil || expectedConsent != pending.Scope || reservations[1].Operation.ConsentRequestDigest != string(pd) || reservations[1].Operation.ConsentDecisionRef != string(pending.ID) || reservations[1].Operation.ConsentDecisionDigest == "" || reservations[1].Operation.CallID != pending.CallID || reservations[1].Operation.QueryDigest != pending.QueryDigest || reservations[1].Operation.ArgumentsDigest != pending.ArgumentsDigest || reservations[1].Operation.ModelResponseDigest != observations[0].ResponseDigest || debit.Operations != 3 || debit.ModelCalls != 2 || debit.ToolDispatches != 1 || debit.WebSearches != 1 || reservations[1].Operation.Debit.AmountMicrounits != 10000 || !reflect.DeepEqual(observations[1].Usage, domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}) {
		t.Fatal("original current owner consent/accounting correspondence", err)
	}
	var normalized [][]byte
	defer func() {
		for _, body := range normalized {
			clear(body)
		}
	}()
	if selection == crossRunCitationCurrent {
		if retry != nil || result.outcome != worker.OutcomeCompleted || ackAttempts != 1 || q.ack != 1 || q.retry != 0 || q.dead != 0 || wakes.wake != 1 || r.final.Run.Status != domain.RunSucceeded || r.final.Attempt.Status != domain.AttemptSucceeded || r.final.Finalizations != 1 || len(r.final.Events) != 3 || !m.StorageReleased() || r.final.Run.TerminalCustody == nil {
			t.Fatal("current-owner control did not actually complete/ACK/release")
		}
		normalized = assertOwnerCitationCapsule(t, ctx, r, pending, web, reservations, observations)
	} else {
		if retry == nil || result.outcome != worker.OutcomeRetried || ackAttempts != 0 || q.ack != 0 || q.retry != 1 || q.dead != 0 || wakes.wake != 0 || r.final.Run.Status != domain.RunRunning || r.final.Attempt.Status != domain.AttemptRunning || r.final.Finalizations != 0 || len(r.final.Events) != 0 || r.final.Run.TerminalCustody != nil || r.final.Run.TerminalFailure != nil || blobs.deletes != 0 || blobs.absences != 0 {
			t.Fatal("foreign-owner final must remain reconciliation-only, never successful/ACKed/erased")
		}
		reader, err := operationbody.NewV1(r.scope, receipt.Profile.Locator.Profile, m.Loaded.Job.HarnessBinding.AgentLoopPolicy.Limits, blobs)
		if err != nil {
			t.Fatal(err)
		}
		for i, o := range observations {
			request, err := reader.ReadAttemptOperationBody(ctx, r.scope, reservations[i].Operation.RequestRef, reservations[i].Operation.RequestBytes)
			if err != nil {
				t.Fatal("refused owner lost retained request", err)
			}
			clear(request)
			body, err := reader.ReadAttemptOperationBody(ctx, r.scope, o.ResponseRef, o.ResponseBytes)
			if err != nil {
				t.Fatal("refused owner lost completed normalized body", err)
			}
			normalized = append(normalized, body)
		}
	}
	for i, body := range normalized {
		sum := sha256.Sum256(body)
		if uint64(len(body)) != observations[i].ResponseBytes || hex.EncodeToString(sum[:]) != observations[i].ResponseDigest {
			t.Fatal("actual normalized owner response hash/length changed")
		}
	}
	searchResult, err := domain.DecodeWebSearchResultV1(normalized[1])
	if err != nil || searchResult.ValidateForOperation(reservations[1].Operation) != nil || searchResult.Outcome != "known_results" || len(searchResult.Sources) != 1 || searchResult.RetrievedAt.Before(reservations[1].ReservedAt) || searchResult.RetrievedAt.After(observations[1].ObservedAt) {
		t.Fatal("foreign-owner refusal needs a genuine successful current SEARCH", err)
	}
	r.current = searchResult.Sources[0]
	if r.current.SourceID != domain.WebSearchSourceIDV1(reservations[1].OperationDigest, r.current.Rank, r.current.URL) || r.current.URL != "https://example.org/compiler" || r.current.Title != "Compiler <reference> & examples" {
		t.Fatal("current owner source lost its actual operation identity")
	}
	profileDigest, err := seed.Installation.Configuration.Digest()
	if err != nil {
		t.Fatal(err)
	}
	last, err := configuredinference.DecodeSealedRetainedResponseV2(profileDigest, reservations[2], observations[2], normalized[2])
	candidate, candidateErr := configuredinference.DecodeCitedAnswerV1([]byte(last.Text), domain.CitedAnswerBytesV1)
	if err != nil || last.Stop != configuredinference.StopFinalV1 || last.Call != nil || candidateErr != nil || candidate.Answer() != crossRunCitationAnswer || len(candidate.SourceIDs()) != 1 {
		t.Fatal("actual final must be completed and strict-valid before owner resolution", err, candidateErr)
	}
	model.mu.Lock()
	wires := append([][]byte(nil), model.bodies...)
	model.mu.Unlock()
	for i, index := range []int{0, 2} {
		body := wires[i]
		sum := sha256.Sum256(body)
		if uint64(len(body)) != reservations[index].Operation.RequestBytes || hex.EncodeToString(sum[:]) != reservations[index].Operation.RequestDigest {
			t.Fatal("actual MODEL wire differs from its durable original reservation")
		}
		crossRunCitationHistory(t, body)
		if foreign != "" && bytes.Contains(body, []byte(foreign)) {
			t.Fatal("A imported B source history instead of only simulating a final selection")
		}
	}
	wireSource, wireOperation, err := crossRunCitationCurrentSource(wires[1], r.scope.RunID)
	if err != nil || wireOperation != reservations[1].OperationDigest || !reflect.DeepEqual(wireSource, r.current) {
		t.Fatal("actual current MODEL tool DATA differs from durable SEARCH", err)
	}
	if selection == crossRunCitationCurrent {
		od, err := observations[1].Digest()
		expected := domain.AnswerCitationSourceV1{SourceID: r.current.SourceID, Rank: r.current.Rank, URL: r.current.URL, Title: r.current.Title, TitleTruncated: r.current.TitleTruncated, OperationDigest: reservations[1].OperationDigest, ObservationDigest: od, ResponseDigest: observations[1].ResponseDigest, RetrievedAt: searchResult.RetrievedAt, PublishedAt: r.current.PublishedAt, ContentKind: domain.AnswerCitationSearchExcerptV1}
		if err != nil || candidate.SourceIDs()[0] != r.current.SourceID || !reflect.DeepEqual(r.message.Citations.Sources[0], expected) {
			t.Fatal("current control canonical lineage differs from its original SEARCH", err)
		}
		physical := map[string]bool{pending.Arguments.Key: true}
		for i, a := range reservations {
			request, re := operationbody.RetainedOperationBodyRefV1(r.scope, a.Operation.RequestRef, a.Operation.RequestBytes, a.Operation.RequestDigest)
			response, oe := operationbody.RetainedOperationBodyRefV1(r.scope, observations[i].ResponseRef, observations[i].ResponseBytes, observations[i].ResponseDigest)
			if re != nil || oe != nil || request.Key == response.Key || physical[request.Key] || physical[response.Key] {
				t.Fatal("original cleanup references lost distinctness", re, oe)
			}
			physical[request.Key], physical[response.Key] = true, true
		}
		if len(physical) != 7 || blobs.deletes != len(physical) || blobs.absences != len(physical) {
			t.Fatal("successful owner cleanup differs from actual reference inventory")
		}
		blobs.mu.Lock()
		for key := range physical {
			if _, exists := blobs.objects[string(seed.Tenant)+"\x00"+key]; exists {
				t.Error("successful owner retained an erased ordinary/consent body")
			}
		}
		blobs.mu.Unlock()
	} else {
		if candidate.SourceIDs()[0] != foreign || foreign == r.current.SourceID {
			t.Fatal("negative did not select the actual distinct B canonical ID")
		}
		assertCitationOutcomeRedelivery(t, ctx, r.citationOutcomeRun, reservations, observations, r.final)
	}
	for _, borrowed := range secrets.returned {
		for _, value := range borrowed {
			if value != 0 {
				t.Fatal("borrowed owner credential bytes not cleared")
			}
		}
	}
	r.public = ownerCitationPublic(t, ctx, r)
	r.stats, r.credentialReads, r.puts = m.Stats(), seed.CredentialReadCount(), blobs.putCalls.Load()
	r.objects = make(map[string][]byte)
	blobs.mu.Lock()
	for key, body := range blobs.objects {
		r.objects[key] = bytes.Clone(body)
	}
	blobs.mu.Unlock()
	t.Cleanup(func() {
		for _, body := range r.objects {
			clear(body)
		}
		clear(r.public)
	})
	if ctx.Err() != nil {
		t.Fatal("owner scenario exhausted its unchanged context", ctx.Err())
	}
	return r
}

func assertOwnerCitationCapsule(t *testing.T, ctx context.Context, r *ownerCitationRun, pending domain.WebSearchConsentRequestV1, web domain.WebSession, reservations []domain.AttemptOperationReservationV1, observations []domain.AttemptOperationObservationV1) [][]byte {
	t.Helper()
	custody := r.final.Run.TerminalCustody
	body := readCitationOutcomeBlob(t, ctx, r.blobs, custody.Plan.Capsule, domain.MaxTerminalCapsuleBytesV1)
	defer clear(body)
	var capsule struct {
		Schema     string                         `json:"schema"`
		Scope      domain.AttemptOperationScopeV1 `json:"scope"`
		Operations []struct {
			Reservation domain.AttemptOperationReservationV1 `json:"reservation"`
			Observation domain.AttemptOperationObservationV1 `json:"observation"`
			Normalized  json.RawMessage                      `json:"normalized_body"`
		} `json:"operations"`
		Accounting ports.OwnedOperationAccountingDispositionV4 `json:"accounting_disposition"`
		Consents   []domain.WebSearchConsentStateV1            `json:"consents"`
	}
	if json.Unmarshal(body, &capsule) != nil || capsule.Schema != "sessionless.terminal-custody.v3" || capsule.Scope != r.scope || capsule.Accounting.Scope != r.scope || capsule.Accounting.AggregateDebit != reservations[2].AggregateDebit || len(capsule.Operations) != 3 || len(capsule.Accounting.Operations) != 3 || len(capsule.Consents) != 1 || capsule.Consents[0].Validate() != nil || !reflect.DeepEqual(capsule.Consents[0].Request, pending) || capsule.Consents[0].Status != domain.WebSearchConsentApprovedV1 || capsule.Consents[0].Decision == nil || capsule.Consents[0].Decision.WebSessionDigest != web.SessionDigest {
		t.Fatal("successful owner capsule lost complete original frontier/consent/accounting")
	}
	consentDigest, consentErr := ports.OwnedSearchConsentStatesDigestV4(capsule.Consents)
	decisionDigest, decisionErr := capsule.Consents[0].Decision.Digest()
	if consentErr != nil || decisionErr != nil || capsule.Accounting.ConsentStatesDigest != consentDigest || capsule.Accounting.ConsentReservedBytes != (64<<10)+uint64(pending.Arguments.Size) || capsule.Accounting.ComponentAmounts != reservations[2].ComponentAmounts || string(decisionDigest) != reservations[1].Operation.ConsentDecisionDigest {
		t.Fatal("owner accounting lost actual consent/disposition binding", consentErr, decisionErr)
	}
	var normalized [][]byte
	for i, item := range capsule.Operations {
		a, o := reservations[i], observations[i]
		rd, re := a.Digest()
		od, oe := o.Digest()
		row := capsule.Accounting.Operations[i]
		if re != nil || oe != nil || !reflect.DeepEqual(item.Reservation, a) || !reflect.DeepEqual(item.Observation, o) || row.Sequence != uint64(i+1) || row.Kind != a.Operation.Kind || row.OperationDigest != a.OperationDigest || row.ReservationDigest != rd || row.ObservationDigest != od || row.Reserved != a.Operation.Debit || !reflect.DeepEqual(row.Usage, o.Usage) {
			t.Fatal("actual successful owner capsule/accounting differs from durable rows")
		}
		normalized = append(normalized, item.Normalized)
	}
	digest, err := capsule.Accounting.Digest()
	if err != nil || custody.ValidateForRun(r.final.Run) != nil || custody.Correspondence == nil || custody.LocalEvidence == nil || custody.Correspondence.AccountingDispositionDigest != digest || custody.LocalEvidence.AccountingDispositionDigest != digest || custody.Correspondence.TerminalAssistantEventID != r.final.Events[2].ID {
		t.Fatal("successful owner terminal custody/evidence lost accounting binding", err)
	}
	if r.final.Events[0].Kind != domain.SessionEventToolCall || r.final.Events[1].Kind != domain.SessionEventToolResult || r.final.Events[2].Kind != domain.SessionEventAssistantMessage {
		t.Fatal("successful owner canonical event order changed")
	}
	assistant := readCitationOutcomeBlob(t, ctx, r.blobs, r.final.Events[2].Payload, 256<<10)
	defer clear(assistant)
	r.message, err = domain.DecodeCitedAssistantMessageV2(assistant, domain.CitedAnswerBytesV1, 256<<10)
	if err != nil || r.message.Summary != crossRunCitationAnswer || r.message.ArtifactManifestID != r.final.Manifest.ID || r.message.Citations.RunID != r.scope.RunID || r.message.Citations.AttemptID != r.scope.AttemptID || len(r.message.Citations.Sources) != 1 {
		t.Fatal("successful owner canonical cited message lost exact output/scope", err)
	}
	return normalized
}

func ownerCitationPublic(t *testing.T, ctx context.Context, r *ownerCitationRun) []byte {
	t.Helper()
	stats, puts := r.manager.Stats(), r.blobs.putCalls.Load()
	history := twoSearchCitationBFFRequest(ctx, r.handler, http.MethodGet, "/api/web/v1/sessions/"+string(r.seed.Session)+"/events?limit=10", "", r.cookie, r.csrf)
	var page webcontract.Page[webcontract.SessionEvent]
	if history.Code != http.StatusOK || json.Unmarshal(history.Body.Bytes(), &page) != nil || len(page.Items) != 1+len(r.final.Events) || page.NextCursor != "" {
		t.Fatal("owner's authenticated public history lost actual terminal outcome", history.Code, r.seed.LastError())
	}
	for i, event := range page.Items {
		if event.Sequence != uint64(i+1) || event.RunID == nil || *event.RunID != r.scope.RunID {
			t.Fatal("owner public history lost canonical sequence/Run")
		}
		if i == 0 {
			if event.EventID != r.manager.Event.ID || event.Kind != domain.SessionEventUserMessage || event.Content.Text != "use public compiler sources" {
				t.Fatal("owner public ingress event changed")
			}
		} else if event.EventID != r.final.Events[i-1].ID || event.Kind != r.final.Events[i-1].Kind {
			t.Fatal("owner public terminal event changed canonical identity/kind")
		} else if event.Kind == domain.SessionEventAssistantMessage {
			canonical, _ := json.Marshal(r.message.Citations)
			public, err := json.Marshal(event.Content.Citations)
			if err != nil || event.Content.Text != r.message.Summary || event.Content.Citations == nil || !bytes.Equal(canonical, public) {
				t.Fatal("owner public assistant changed exact canonical citation bytes", err)
			}
		} else {
			body := readCitationOutcomeBlob(t, ctx, r.blobs, r.final.Events[i-1].Payload, 256<<10)
			equal := bytes.Equal(body, event.Content.Data)
			clear(body)
			if !equal || event.Content.Citations != nil {
				t.Fatal("owner public tool data differs from canonical")
			}
		}
	}
	for _, forbidden := range []string{searchLoopQuery, searchLoopFixtureKey, r.cookie.Value, "consent_request_digest", "consent_decision_digest"} {
		if bytes.Contains(history.Body.Bytes(), []byte(forbidden)) {
			t.Fatal("owner public history exposed raw query/credential/private receipt")
		}
	}
	if ctx.Err() != nil || r.manager.Stats() != stats || r.blobs.putCalls.Load() != puts || !reflect.DeepEqual(r.final, r.manager.TerminalSnapshot(t)) {
		t.Fatal("owner public read caused execution/state effects or exhausted context")
	}
	return bytes.Clone(history.Body.Bytes())
}

func assertOwnerCitationSource(t *testing.T, b *ownerCitationRun, configuration domain.ConfiguredInferenceProfileV1, lifetime context.Context) {
	t.Helper()
	current, configErr := b.seed.Source.Configuration()
	currentLifetime, lifeErr := b.seed.Source.ExecutionLifetime()
	if configErr != nil || lifeErr != nil || lifetime.Err() != nil || currentLifetime == nil || currentLifetime != lifetime || currentLifetime.Err() != nil || !reflect.DeepEqual(current, configuration) {
		t.Fatal("A or preservation read changed B's original Source configuration/lifetime", configErr, lifeErr)
	}
}

func assertOwnerCitationPreserved(t *testing.T, b *ownerCitationRun, configuration domain.ConfiguredInferenceProfileV1, lifetime context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	assertOwnerCitationSource(t, b, configuration, lifetime)
	public := ownerCitationPublic(t, ctx, b) // B's own auth/Store only; never A's reader
	defer clear(public)
	b.blobs.mu.Lock()
	unchanged := reflect.DeepEqual(b.objects, b.blobs.objects)
	b.blobs.mu.Unlock()
	if !unchanged || !bytes.Equal(public, b.public) || !reflect.DeepEqual(b.final, b.manager.TerminalSnapshot(t)) || b.manager.Stats() != b.stats || b.seed.CredentialReadCount() != b.credentialReads || b.blobs.putCalls.Load() != b.puts || b.model.calls.Load() != 2 || b.search.calls.Load() != 1 || len(b.secrets.returned) != 1 || b.queue.ack != 1 || b.queue.retry != 0 || b.wakes.wake != 1 || b.blobs.deletes != 7 || b.blobs.absences != 7 || !b.manager.StorageReleased() {
		t.Fatal("A changed B's independent succeeded canonical/custody/public bytes or caused B effects")
	}
	if heads, audits := b.seed.FundingCounts(); heads != 4 || audits != 4 {
		t.Fatal("A republished B funding")
	}
	assertOwnerCitationSource(t, b, configuration, lifetime)
}

type ownerCitationModel struct {
	*searchLoopPeer
	currentRun domain.RunID
}

func newOwnerCitationModel(t *testing.T, selection crossRunCitationSelection, foreign string) *ownerCitationModel {
	t.Helper()
	if selection != crossRunCitationCurrent && selection != crossRunCitationForeign || selection == crossRunCitationCurrent && foreign != "" || selection == crossRunCitationForeign && foreign == "" {
		t.Fatal("explicit bounded current/foreign-owner peer selection required")
	}
	p := &ownerCitationModel{searchLoopPeer: &searchLoopPeer{model: true}}
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := p.calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		closeErr := r.Body.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		fail := func() {
			if len(p.failures) == 0 {
				p.failures = append(p.failures, "bounded original owner MODEL request rejected")
			}
			http.Error(w, "closed owner fixture", http.StatusBadRequest)
		}
		if err != nil || closeErr != nil || len(body) > 1<<20 || n > 2 || r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			clear(body)
			fail()
			return
		}
		p.bodies = append(p.bodies, body)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"owner-search-1","type":"function","function":{"name":"web_search","arguments":"{\"query\":\"public compiler documentation\",\"max_results\":3}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID)
			return
		}
		current, _, err := crossRunCitationCurrentSource(body, p.currentRun)
		if err != nil {
			fail()
			return
		}
		selected := current.SourceID
		if selection == crossRunCitationForeign {
			if foreign == selected {
				fail()
				return
			}
			selected = foreign
		}
		candidate, err := json.Marshal(struct {
			Schema string   `json:"schema"`
			Answer string   `json:"answer"`
			IDs    []string `json:"source_ids"`
		}{configuredinference.CitedAnswerSchemaV1, crossRunCitationAnswer, []string{selected}})
		if err != nil {
			fail()
			return
		}
		defer clear(candidate)
		_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID, candidate)
	}))
	registerTwoSearchCitationPeer(t, p.searchLoopPeer)
	p.server.Start()
	return p
}
