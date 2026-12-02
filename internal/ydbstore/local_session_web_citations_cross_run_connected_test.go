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

const crossRunCitationAnswer = "  Original compiler excerpt, not a fetched page.\nexact whitespace  "

// Two real Web Runs/Attempts use the SAME Source, Runtime and authenticated
// browser. Only peers/identity/credentials/SQL/storage are controlled. This is
// a same-owner cross-Run+Attempt case, NOT cross-owner or isolated same-Run/
// other-Attempt proof. Each invocation retains the existing 30-second bound.
func TestLocalSessionWebSearchOfflineCitationsCrossRunSelectedSourceID(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		selection crossRunCitationSelection
	}{
		{"current_source_succeeds", crossRunCitationCurrent},
		{"foreign_source_rejected", crossRunCitationForeign},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			runCrossRunCitationSelection(t, scenario.selection)
		})
	}
}

type crossRunCitationSelection uint8

const (
	crossRunCitationCurrent crossRunCitationSelection = iota + 1
	crossRunCitationForeign
)

func runCrossRunCitationSelection(t *testing.T, selection crossRunCitationSelection) {
	t.Helper()
	if selection != crossRunCitationCurrent && selection != crossRunCitationForeign {
		t.Fatal("explicit current or historical source selection required")
	}
	model := newCrossRunCitationModel(t, selection)
	search := newSearchLoopPeer(t, false, 2, "")
	seed := ydbstore.NewLocalSearchWebSeed(t, model.server.URL+"/v1", time.Time{}, configuredinference.CitedAnswerInstructionVersionV1)
	receipt := seed.OriginalReceipt()
	if !seed.Empty() || receipt.Profile.InstructionVersion != configuredinference.CitedAnswerInstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != compactioncontext.CitedCompactionPolicyDigestV1() {
		t.Fatal("original empty Source must seal the explicit cited instruction before Web intake")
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
	ref, err := domain.NewCredentialSecretRef("synthetic-cross-run-citation-reference")
	if err != nil {
		t.Fatal(err)
	}
	resource := seed.Installation.Declaration.Resource
	seed.SetCredentialBindingData(t, domain.ProviderCredentialBindingV1{Version: 1, TenantID: seed.Tenant, OwnerUserID: seed.Owner, ResourceKind: resource.Kind, ResourceID: resource.ResourceID, ResourceRevision: resource.Revision, CredentialGeneration: resource.CredentialGeneration, CandidateMutationID: "synthetic-cross-run-citation-installation", State: domain.ProviderCredentialActiveV1, SecretRef: ref, SecretFingerprint: domain.FingerprintCredential([]byte(searchLoopFixtureKey)), UpdatedAt: localManagerClock{}.Now()})
	secrets := &searchLoopSecrets{connectedCredentialSecretStore: &connectedCredentialSecretStore{ref: ref, secret: []byte(searchLoopFixtureKey)}}
	credentials, err := providercredential.NewInvocationService(providercredential.InvocationConfig{Clock: localManagerClock{}, IDs: &connectedCredentialIDs{}}, connectedCredentialPlanner{}, seed.Store, secrets)
	if err != nil {
		t.Fatal(err)
	}
	wakes := &localManagerQueue{}
	var runtime *worker.LocalRuntime
	var retryError error
	var oldScope domain.AttemptOperationScopeV1
	var oldMessage domain.CitedAssistantMessageV2
	var oldCapsule, oldAssistant domain.BlobRef
	var oldAssistantEvent domain.SessionEventID
	var oldCapsuleBytes, oldAssistantBytes []byte
	defer func() { clear(oldCapsuleBytes); clear(oldAssistantBytes) }()
	var originalDeletes, originalAbsences int
	var originalWakes int
	for phase := 1; phase <= 2; phase++ {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		posted := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, "/api/web/v1/sessions/"+string(seed.Session)+"/messages", fmt.Sprintf(`{"text":"use public compiler sources %d","idempotency_key":"cross-run-cited-%d"}`, phase, phase), cookie, csrf)
		if posted.Code != http.StatusCreated {
			t.Fatal("normal authenticated cross-Run Web message", phase, posted.Code, seed.LastError())
		}
		if heads, audits := seed.FundingCounts(); heads != phase*4 || audits != phase*4 {
			t.Fatal("each actual new Run must receive exactly four genuine Source publications", heads, audits)
		}
		m := seed.AdmitManager(t)
		blobs.event, blobs.attempt = m.Event, m.Loaded.Attempt.ID
		// Actual loaded Run ID is peer DATA only. It cannot change Source,
		// grants, the request frontier or which result the original owner admits.
		model.mu.Lock()
		model.currentRun = m.Loaded.Run.ID
		model.mu.Unlock()
		succeeds := phase == 1 || selection == crossRunCitationCurrent
		original, originalErr := domain.DecodeAttemptExecutionSourceV1([]byte(m.Loaded.Job.OwnedExecutionSourceRecord))
		if originalErr != nil || m.Source != seed.Source || original.Profile.Digest != receipt.Digest || original.Profile.Locator != receipt.Profile.Locator || len(original.Spending) != 4 {
			t.Fatal("both genuine Runs must retain the SAME original installed Source/profile/four components", originalErr)
		}
		if phase == 2 && (m.Loaded.Run.ID == oldScope.RunID || m.Loaded.Attempt.ID == oldScope.AttemptID) {
			t.Fatal("second message must create a genuinely distinct Run AND Attempt")
		}
		if runtime == nil {
			runtime, err = worker.NewLocalRuntime(worker.LocalRuntimeConfig{Source: seed.Source, Receipt: receipt, DB: seed.DB, Blobs: blobs, SearchCredentials: credentials, WebIdentityReadsV2: seed.Options.WebIdentityReadsV2.Clone(), Worker: worker.Config{ScratchRoot: t.TempDir(), WorkerID: m.Claim.WorkerID, LeaseTTL: time.Hour, LeaseWatchdogInterval: 20 * time.Minute, ProjectionWakePublisher: wakes, DeliveryWakePublisher: wakes, RetryObserver: func(err error) { retryError = err }}}, localManagerClock{})
			if err != nil {
				t.Fatal(err)
			}
		}
		q := &localManagerQueue{message: ports.ReceivedMessage{Envelope: queuecontract.Envelope{Schema: queuecontract.SchemaV1, MessageID: domain.MessageID(fmt.Sprintf("cross-run-cited-delivery-%d", phase)), Kind: queuecontract.KindDispatchRun, TenantID: seed.Tenant, SubjectID: string(m.Loaded.Run.ID), EnqueuedAt: m.Loaded.Job.CreatedAt}}}
		ackAttempts := 0
		q.onAck = func() error {
			ackAttempts++
			if succeeds {
				state := m.TerminalSnapshot(t)
				if state.Run.Status != domain.RunSucceeded || state.Finalizations != 1 || !m.StorageReleased() || blobs.deletes != phase*7 || blobs.absences != phase*7 {
					return fmt.Errorf("ACK preceded actual original terminal/release/physical cleanup")
				}
			}
			return nil // observation only: an erroneous second ACK is not suppressed
		}
		retryError = nil
		type completion struct {
			outcome worker.Outcome
			err     error
		}
		done := make(chan completion, 1)
		pendingContext, stopPending := context.WithCancel(ctx)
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
					t.Error("cross-Run original invocation failed to join")
				}
			}
		})
		pending, pendingErr := seed.WaitPending(pendingContext)
		if pendingErr != nil || pending.Scope.RunID != m.Loaded.Run.ID || pending.Scope.AttemptID != m.Loaded.Attempt.ID || pending.Scope.OwnerUserID != seed.Owner {
			t.Fatal("actual current MODEL did not create its own durable consent", pendingErr)
		}
		consentPath := fmt.Sprintf("/api/web/v1/sessions/%s/runs/%s/attempts/%s/search-consents/%s", seed.Session, pending.Scope.RunID, pending.Scope.AttemptID, pending.ID)
		decision := twoSearchCitationBFFRequest(ctx, h, http.MethodPost, consentPath, `{"expected_revision":1,"choice":"approve"}`, cookie, csrf)
		if decision.Code != http.StatusOK {
			t.Fatal("independent authenticated current BFF approval", phase, decision.Code)
		}
		var result completion
		select {
		case result = <-done:
			joined = true
		case <-ctx.Done():
			t.Fatal("bounded cross-Run producer", ctx.Err())
		}
		if ctx.Err() != nil || result.err != nil || model.calls.Load() != uint32(phase*2) || search.calls.Load() != uint32(phase) || len(secrets.returned) != phase {
			t.Fatal("cross-Run producer did not complete its exact MODEL/SEARCH/MODEL frontier", phase, result.outcome, result.err, retryError)
		}
		reservations, observations := m.OperationReadback(t)
		final := m.TerminalSnapshot(t)
		if len(reservations) != 3 || len(observations) != 3 {
			t.Fatal("each original Run must have exactly three durable operations")
		}
		scope := reservations[0].Operation.Scope
		for i, kind := range []domain.AttemptOperationKindV1{domain.AttemptOperationModelV1, domain.AttemptOperationWebSearchV1, domain.AttemptOperationModelV1} {
			r, o := reservations[i], observations[i]
			if r.Validate() != nil || o.ValidateForReservation(r) != nil || r.Operation.Kind != kind || r.Operation.Sequence != uint64(i+1) || r.Operation.Scope != scope || r.RegisteredAllocationDigest != reservations[0].RegisteredAllocationDigest || o.Outcome != domain.AttemptOperationCompletedV1 || o.Reason != domain.AttemptOperationReasonNoneV1 || i > 0 && r.Operation.ValidatePredecessor(reservations[i-1], observations[i-1]) != nil {
				t.Fatal("original ordered completed same-scope durable frontier", phase, i)
			}
		}
		pendingDigest, digestErr := pending.Digest()
		if digestErr != nil || reservations[1].Operation.ConsentRequestDigest != string(pendingDigest) || reservations[1].Operation.ConsentDecisionRef != string(pending.ID) || reservations[1].Operation.ConsentDecisionDigest == "" || scope.RunID != m.Loaded.Run.ID || scope.AttemptID != m.Loaded.Attempt.ID || scope.OwnerUserID != seed.Owner || scope.TenantID != seed.Tenant || scope.SessionID != seed.Session {
			t.Fatal("actual SEARCH was not bound to its independent current BFF consent/scope", digestErr)
		}
		debit := reservations[2].AggregateDebit
		if debit.Operations != 3 || debit.ModelCalls != 2 || debit.ToolDispatches != 1 || debit.WebSearches != 1 || reservations[1].Operation.Debit.AmountMicrounits != 10000 || !reflect.DeepEqual(observations[1].Usage, domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}) {
			t.Fatal("each genuine productive SEARCH must retain exact operations and unknown/full reserved service usage")
		}
		var normalized [][]byte
		var message domain.CitedAssistantMessageV2
		if succeeds {
			if result.outcome != worker.OutcomeCompleted || retryError != nil || ackAttempts != 1 || q.ack != 1 || q.retry != 0 || q.dead != 0 || final.Run.Status != domain.RunSucceeded || final.Attempt.Status != domain.AttemptSucceeded || final.Finalizations != 1 || len(final.Events) != 3 || !m.StorageReleased() || final.Run.TerminalCustody == nil {
				t.Fatal("matched original cited producer must actually succeed/ACK/release", phase)
			}
			capsuleRef, assistantRef := final.Run.TerminalCustody.Plan.Capsule, final.Events[2].Payload
			capsuleBytes := readCitationOutcomeBlob(t, ctx, blobs, capsuleRef, domain.MaxTerminalCapsuleBytesV1)
			assistantBytes := readCitationOutcomeBlob(t, ctx, blobs, assistantRef, 256<<10)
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
			if json.Unmarshal(capsuleBytes, &capsule) != nil || capsule.Schema != "sessionless.terminal-custody.v3" || capsule.Scope != scope || capsule.Accounting.Scope != scope || capsule.Accounting.AggregateDebit != debit || len(capsule.Operations) != 3 || len(capsule.Accounting.Operations) != 3 || len(capsule.Consents) != 1 || capsule.Consents[0].Validate() != nil || !reflect.DeepEqual(capsule.Consents[0].Request, pending) || capsule.Consents[0].Status != domain.WebSearchConsentApprovedV1 || capsule.Consents[0].Decision == nil || capsule.Consents[0].Decision.WebSessionDigest != web.SessionDigest {
				t.Fatal("actual successful terminal capsule lost the complete original frontier", phase)
			}
			for i, item := range capsule.Operations {
				rd, re := reservations[i].Digest()
				od, oe := observations[i].Digest()
				row := capsule.Accounting.Operations[i]
				if re != nil || oe != nil || !reflect.DeepEqual(item.Reservation, reservations[i]) || !reflect.DeepEqual(item.Observation, observations[i]) || row.Sequence != uint64(i+1) || row.Kind != reservations[i].Operation.Kind || row.OperationDigest != reservations[i].OperationDigest || row.ReservationDigest != rd || row.ObservationDigest != od || row.Reserved != reservations[i].Operation.Debit || !reflect.DeepEqual(row.Usage, observations[i].Usage) {
					t.Fatal("successful capsule/accounting differs from actual durable reservations/observations", phase)
				}
				normalized = append(normalized, item.Normalized)
			}
			accountingDigest, accountingErr := capsule.Accounting.Digest()
			custody := final.Run.TerminalCustody
			if accountingErr != nil || custody.ValidateForRun(final.Run) != nil || custody.Correspondence == nil || custody.LocalEvidence == nil || custody.Correspondence.AccountingDispositionDigest != accountingDigest || custody.LocalEvidence.AccountingDispositionDigest != accountingDigest || custody.Correspondence.TerminalAssistantEventID != final.Events[2].ID {
				t.Fatal("actual successful terminal custody/evidence did not bind complete accounting", accountingErr)
			}
			message, err = domain.DecodeCitedAssistantMessageV2(assistantBytes, domain.CitedAnswerBytesV1, 256<<10)
			if err != nil || message.Summary != crossRunCitationAnswer || message.ArtifactManifestID != final.Manifest.ID || message.Citations.RunID != scope.RunID || message.Citations.AttemptID != scope.AttemptID || len(message.Citations.Sources) != 1 {
				t.Fatal("durable canonical cited answer missing exact same-Run/Attempt source", phase, err)
			}
			if phase == 1 {
				oldCapsule, oldAssistant, oldAssistantEvent = capsuleRef, assistantRef, final.Events[2].ID
				oldCapsuleBytes, oldAssistantBytes = bytes.Clone(capsuleBytes), bytes.Clone(assistantBytes)
				oldMessage = message.Clone()
			}
			clear(capsuleBytes)
			clear(assistantBytes)
		} else {
			if result.outcome != worker.OutcomeRetried || retryError == nil || ackAttempts != 0 || q.ack != 0 || q.retry != 1 || q.dead != 0 || wakes.wake != originalWakes || final.Run.Status != domain.RunRunning || final.Attempt.Status != domain.AttemptRunning || final.Finalizations != 0 || len(final.Events) != 0 || final.Run.TerminalCustody != nil || final.Run.TerminalFailure != nil || blobs.deletes != originalDeletes || blobs.absences != originalAbsences {
				t.Fatal("foreign Run/Attempt selection must remain reconciliation-only, not success/ACK/cleanup")
			}
			reader, readerErr := operationbody.NewV1(scope, receipt.Profile.Locator.Profile, m.Loaded.Job.HarnessBinding.AgentLoopPolicy.Limits, blobs)
			if readerErr != nil {
				t.Fatal(readerErr)
			}
			for _, o := range observations {
				body, err := reader.ReadAttemptOperationBody(ctx, scope, o.ResponseRef, o.ResponseBytes)
				if err != nil {
					t.Fatal("second original completed body retained for reconciliation", err)
				}
				normalized = append(normalized, body)
			}
		}
		for i, body := range normalized {
			sum := sha256.Sum256(body)
			if uint64(len(body)) != observations[i].ResponseBytes || hex.EncodeToString(sum[:]) != observations[i].ResponseDigest {
				t.Fatal("actual complete normalized response length/hash changed")
			}
		}
		searchResult, searchErr := domain.DecodeWebSearchResultV1(normalized[1])
		if searchErr != nil || searchResult.ValidateForOperation(reservations[1].Operation) != nil || searchResult.Outcome != "known_results" || len(searchResult.Sources) != 1 || searchResult.Sources[0].URL != "https://example.org/compiler" || searchResult.RetrievedAt.Before(reservations[1].ReservedAt) || searchResult.RetrievedAt.After(observations[1].ObservedAt) {
			t.Fatal("both Runs need actual current durable known-results, not an empty/error prerequisite", searchErr)
		}
		current := searchResult.Sources[0]
		if current.SourceID != domain.WebSearchSourceIDV1(reservations[1].OperationDigest, current.Rank, current.URL) {
			t.Fatal("actual source ID lost its own scoped operation")
		}
		profileDigest, err := seed.Installation.Configuration.Digest()
		if err != nil {
			t.Fatal(err)
		}
		last, lastErr := configuredinference.DecodeSealedRetainedResponseV2(profileDigest, reservations[2], observations[2], normalized[2])
		candidate, candidateErr := configuredinference.DecodeCitedAnswerV1([]byte(last.Text), domain.CitedAnswerBytesV1)
		if lastErr != nil || last.Stop != configuredinference.StopFinalV1 || last.Call != nil || candidateErr != nil || candidate.Answer() != crossRunCitationAnswer || len(candidate.SourceIDs()) != 1 {
			t.Fatal("final candidate must pass strict syntax without repair", lastErr, candidateErr)
		}
		model.mu.Lock()
		wires := append([][]byte(nil), model.bodies...)
		model.mu.Unlock()
		for i, index := range []int{0, 2} {
			body := wires[(phase-1)*2+i]
			sum := sha256.Sum256(body)
			if uint64(len(body)) != reservations[index].Operation.RequestBytes || hex.EncodeToString(sum[:]) != reservations[index].Operation.RequestDigest {
				t.Fatal("actual MODEL wire differs from its original reservation")
			}
			crossRunCitationHistory(t, body)
		}
		wireCurrent, wireOperation, wireErr := crossRunCitationCurrentSource(wires[(phase-1)*2+1], scope.RunID)
		if wireErr != nil || wireOperation != reservations[1].OperationDigest || !reflect.DeepEqual(wireCurrent, current) {
			t.Fatal("selected current tool_result DATA differs from actual durable SEARCH reservation/observation", wireErr)
		}
		observationDigest, err := observations[1].Digest()
		expected := domain.AnswerCitationSourceV1{SourceID: current.SourceID, Rank: current.Rank, URL: current.URL, Title: current.Title, TitleTruncated: current.TitleTruncated, OperationDigest: reservations[1].OperationDigest, ObservationDigest: observationDigest, ResponseDigest: observations[1].ResponseDigest, RetrievedAt: searchResult.RetrievedAt, PublishedAt: current.PublishedAt, ContentKind: domain.AnswerCitationSearchExcerptV1}
		if err != nil {
			t.Fatal(err)
		}
		if succeeds {
			if candidate.SourceIDs()[0] != current.SourceID || !reflect.DeepEqual(message.Citations.Sources[0], expected) {
				t.Fatal("successful canonical source differs from its actual current Run capsule/reservation/observation", phase)
			}
			physical := make(map[string]bool, 7)
			for i, r := range reservations {
				request, requestErr := operationbody.RetainedOperationBodyRefV1(scope, r.Operation.RequestRef, r.Operation.RequestBytes, r.Operation.RequestDigest)
				response, responseErr := operationbody.RetainedOperationBodyRefV1(scope, observations[i].ResponseRef, observations[i].ResponseBytes, observations[i].ResponseDigest)
				if requestErr != nil || responseErr != nil || request.Key == response.Key || physical[request.Key] || physical[response.Key] {
					t.Fatal("actual original physical request/response references lost distinctness", requestErr, responseErr)
				}
				physical[request.Key], physical[response.Key] = true, true
			}
			if pending.Arguments.Validate() != nil || physical[pending.Arguments.Key] {
				t.Fatal("actual consent argument reference is not independently retained")
			}
			physical[pending.Arguments.Key] = true
			priorDeletes, priorAbsences := 0, 0
			if phase == 2 {
				priorDeletes, priorAbsences = originalDeletes, originalAbsences
			}
			if len(physical) != 7 || blobs.deletes != priorDeletes+len(physical) || blobs.absences != priorAbsences+len(physical) {
				t.Fatal("successful current Run did not complete its exact reference-derived cleanup", phase)
			}
			blobs.mu.Lock()
			for key := range physical {
				if _, present := blobs.objects[string(scope.TenantID)+"\x00"+key]; present {
					blobs.mu.Unlock()
					t.Fatal("successful Run retained an actual ordinary/consent argument body", phase)
				}
			}
			blobs.mu.Unlock()
		}
		if phase == 1 {
			oldScope = scope
			model.mu.Lock()
			if model.foreign != "" || model.calls.Load() != 2 {
				model.mu.Unlock()
				t.Fatal("old-ID capture must happen once after first original success")
			}
			model.foreign = oldMessage.Citations.Sources[0].SourceID
			model.mu.Unlock()
			originalDeletes, originalAbsences, originalWakes = blobs.deletes, blobs.absences, wakes.wake
			if originalWakes != 1 {
				t.Fatal("first successful Run did not publish its canonical wake exactly once")
			}
			for _, body := range normalized {
				clear(body)
			}
			cancel()
			seed.BeginNextAfterSuccess(t, m)
			continue
		}
		oldID := oldMessage.Citations.Sources[0].SourceID
		if scope.TenantID != oldScope.TenantID || scope.OwnerUserID != oldScope.OwnerUserID || scope.SessionID != oldScope.SessionID || scope.RunID == oldScope.RunID || scope.AttemptID == oldScope.AttemptID || current.SourceID == oldID || current.URL != oldMessage.Citations.Sources[0].URL || seed.PriorHistoryReads() == 0 || !crossRunCitationFrameContains(crossRunCitationHistory(t, wires[2]), oldScope.RunID, "assistant_message", oldID) || !crossRunCitationFrameContains(crossRunCitationHistory(t, wires[3]), scope.RunID, "tool_result", current.SourceID) {
			t.Fatal("both cases require genuine historical old DATA and a distinct current source with the same URL")
		}
		if selection == crossRunCitationCurrent {
			if candidate.SourceIDs()[0] != current.SourceID || wakes.wake != originalWakes+1 {
				t.Fatal("matched second Run did not select/publish its actual current source")
			}
		} else if candidate.SourceIDs()[0] != oldID {
			t.Fatal("foreign negative must select the captured first canonical ID, not an invented reference")
		}
		for _, body := range normalized {
			clear(body)
		}
		for _, borrowed := range secrets.returned {
			for _, b := range borrowed {
				if b != 0 {
					t.Fatal("borrowed search credential not cleared")
				}
			}
		}
		stats, puts, reads, borrows := m.Stats(), blobs.putCalls.Load(), seed.CredentialReadCount(), len(secrets.returned)
		if selection == crossRunCitationForeign {
			blobs.mu.Lock()
			objects := make(map[string][]byte, len(blobs.objects))
			for key, body := range blobs.objects {
				objects[key] = bytes.Clone(body)
				var envelope struct{ Schema string }
				if strings.Contains(key, domain.SessionRunObjectPrefix(scope.TenantID, scope.SessionID, scope.RunID)) && json.Unmarshal(body, &envelope) == nil && (envelope.Schema == domain.CitedAssistantMessageSchemaV2 || envelope.Schema == "sessionless.assistant-message.v1") {
					t.Error("rejected second Run wrote an assistant blob")
				}
			}
			blobs.mu.Unlock()
			defer func() {
				for _, body := range objects {
					clear(body)
				}
			}()
			if ctx.Err() != nil {
				t.Fatal("same-message replay requires healthy original scenario context", ctx.Err())
			}
			retryError = nil
			redelivery := &localManagerQueue{message: q.message}
			replayed, replayErr := runtime.RunOnceSearchOffline(ctx, redelivery, search.lookup, search.dial, search.roots, nil)
			afterReservations, afterObservations := m.OperationReadback(t)
			if ctx.Err() != nil || replayErr != nil || replayed != worker.OutcomeRetried || retryError == nil || retryError.Error() != "local worker effect requires original-owner reconciliation" || redelivery.ack != 0 || redelivery.retry != 1 || redelivery.dead != 0 || model.calls.Load() != 4 || search.calls.Load() != 2 || seed.CredentialReadCount() != reads || len(secrets.returned) != borrows || m.Stats() != stats || blobs.putCalls.Load() != puts || blobs.deletes != originalDeletes || blobs.absences != originalAbsences || wakes.wake != originalWakes || !reflect.DeepEqual(reservations, afterReservations) || !reflect.DeepEqual(observations, afterObservations) || !reflect.DeepEqual(final, m.TerminalSnapshot(t)) {
				t.Fatal("exact rejected second message replay caused another effect/publication/cleanup or skipped genuine reconciliation", replayed, replayErr)
			}
			blobs.mu.Lock()
			unchanged := reflect.DeepEqual(objects, blobs.objects)
			blobs.mu.Unlock()
			if !unchanged {
				t.Fatal("second reconciliation changed any retained first/second original bytes")
			}
		}
		for _, saved := range []struct {
			ref   domain.BlobRef
			body  []byte
			limit uint64
		}{{oldCapsule, oldCapsuleBytes, domain.MaxTerminalCapsuleBytesV1}, {oldAssistant, oldAssistantBytes, 256 << 10}} {
			body := readCitationOutcomeBlob(t, ctx, blobs, saved.ref, saved.limit)
			equal := bytes.Equal(body, saved.body)
			clear(body)
			if !equal {
				t.Fatal("failed second Run changed first succeeded canonical/custody bytes")
			}
		}
		history := twoSearchCitationBFFRequest(ctx, h, http.MethodGet, "/api/web/v1/sessions/"+string(seed.Session)+"/events?limit=10", "", cookie, csrf)
		var page webcontract.Page[webcontract.SessionEvent]
		wantItems, wantAnswers := 5, 1
		if selection == crossRunCitationCurrent {
			wantItems, wantAnswers = 8, 2
		}
		if history.Code != http.StatusOK || json.Unmarshal(history.Body.Bytes(), &page) != nil || len(page.Items) != wantItems {
			t.Fatal("normal authorized history lost first succeeded output or changed second terminal outcome")
		}
		oldAnswers, currentAnswers := 0, 0
		for _, event := range page.Items {
			if event.Kind != domain.SessionEventAssistantMessage {
				continue
			}
			if event.RunID == nil {
				t.Fatal("public assistant lost its actual Run identity")
			}
			switch *event.RunID {
			case oldScope.RunID:
				oldAnswers++
				if event.EventID != oldAssistantEvent || event.Content.Text != oldMessage.Summary || event.Content.Citations == nil || !reflect.DeepEqual(*event.Content.Citations, oldMessage.Citations) {
					t.Fatal("second Run replaced first durable public citation manifest")
				}
			case scope.RunID:
				currentAnswers++
				if selection != crossRunCitationCurrent || event.EventID != final.Events[2].ID || event.Content.Text != message.Summary || event.Content.Citations == nil || !reflect.DeepEqual(*event.Content.Citations, message.Citations) {
					t.Fatal("public second assistant differs from actual current canonical success")
				}
			default:
				t.Fatal("public assistant belongs to neither original Run")
			}
		}
		if oldAnswers != 1 || oldAnswers+currentAnswers != wantAnswers || m.Stats() != stats || blobs.putCalls.Load() != puts || seed.CredentialReadCount() != reads || model.calls.Load() != 4 || search.calls.Load() != 2 || !reflect.DeepEqual(final, m.TerminalSnapshot(t)) {
			t.Fatal("public history changed original success/refusal or caused execution/state effects")
		}
		if heads, audits := seed.FundingCounts(); heads != 8 || audits != 8 {
			t.Fatal("reconciliation republished Source funding", heads, audits)
		}
	}
}

type crossRunCitationFrame struct {
	Role     string       `json:"original_role"`
	Run      domain.RunID `json:"run_id"`
	Sequence uint64       `json:"sequence"`
	Payload  string       `json:"original_payload"`
}

func crossRunCitationHistory(t *testing.T, body []byte) []crossRunCitationFrame {
	t.Helper()
	frames, err := decodeCrossRunCitationHistory(body)
	if err != nil {
		t.Fatal(err)
	}
	return frames
}

func decodeCrossRunCitationHistory(body []byte) ([]crossRunCitationFrame, error) {
	var request struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if len(body) > 1<<20 || json.Unmarshal(body, &request) != nil || len(request.Messages) != 2 || request.Messages[0].Role != "system" || request.Messages[1].Role != "user" || !strings.Contains(request.Messages[0].Content, `schema "`+configuredinference.CitedAnswerSchemaV1+`", answer, and source_ids`) || !strings.Contains(request.Messages[0].Content, "source_ids is an ordered array") || !strings.Contains(request.Messages[0].Content, "Use an empty array when no eligible result is used") {
		return nil, fmt.Errorf("actual MODEL did not send the explicit cited SYSTEM instruction/history shape")
	}
	var history struct {
		Protected []crossRunCitationFrame `json:"protected_originals"`
		Units     []crossRunCitationFrame `json:"original_units"`
	}
	if json.Unmarshal([]byte(request.Messages[1].Content), &history) != nil {
		return nil, fmt.Errorf("actual frozen historical DATA frame grammar")
	}
	return append(history.Protected, history.Units...), nil
}

// Select DATA only from exactly one CURRENT Run tool_result frame, never from
// old assistant/tool history or a first regex match in the entire request.
// The six-field payload and its canonical encoding are searchCanonicalPairV3's
// actual sessionless.search-result.v4 shape. Actual durable correspondence is
// independently checked after the original producer finishes.
func crossRunCitationCurrentSource(body []byte, run domain.RunID) (domain.WebSearchSourceV1, domain.AttemptOperationDigestV1, error) {
	deny := func() (domain.WebSearchSourceV1, domain.AttemptOperationDigestV1, error) {
		return domain.WebSearchSourceV1{}, "", fmt.Errorf("one exact current Run known-results tool_result source required")
	}
	frames, err := decodeCrossRunCitationHistory(body)
	if err != nil || run == "" {
		return deny()
	}
	matches := 0
	var selected domain.WebSearchSourceV1
	var operation domain.AttemptOperationDigestV1
	for _, frame := range frames {
		if frame.Run != run || frame.Role != "tool_result" {
			continue
		}
		matches++
		var payload struct {
			Schema    string                          `json:"schema"`
			Outcome   string                          `json:"outcome"`
			Operation domain.AttemptOperationDigestV1 `json:"operation_digest"`
			Sources   []domain.WebSearchSourceV1      `json:"sources"`
			Usage     domain.WebSearchUsageV1         `json:"usage"`
			Warnings  []domain.WebSearchWarningV1     `json:"warnings"`
		}
		decoder := json.NewDecoder(strings.NewReader(frame.Payload))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&payload) != nil || frame.Sequence != 2 || payload.Schema != "sessionless.search-result.v4" || payload.Outcome != "known_results" || payload.Operation.Validate() != nil || len(payload.Sources) != 1 {
			return deny()
		}
		canonical, err := json.Marshal(payload)
		if err != nil || !bytes.Equal(canonical, []byte(frame.Payload)) {
			return deny()
		}
		selected, operation = payload.Sources[0], payload.Operation
		if selected.Rank != 1 || selected.SourceID != domain.WebSearchSourceIDV1(operation, selected.Rank, selected.URL) {
			return deny()
		}
	}
	if matches != 1 {
		return deny()
	}
	return selected, operation, nil
}

func crossRunCitationFrameContains(frames []crossRunCitationFrame, run domain.RunID, role, text string) bool {
	for _, frame := range frames {
		if frame.Run == run && frame.Role == role && strings.Contains(frame.Payload, text) {
			return true
		}
	}
	return false
}

type crossRunCitationModel struct {
	*searchLoopPeer
	selection  crossRunCitationSelection
	currentRun domain.RunID
	foreign    string
}

func newCrossRunCitationModel(t *testing.T, selection crossRunCitationSelection) *crossRunCitationModel {
	t.Helper()
	if selection != crossRunCitationCurrent && selection != crossRunCitationForeign {
		t.Fatal("closed cross-Run peer source selection")
	}
	p := &crossRunCitationModel{searchLoopPeer: &searchLoopPeer{model: true}, selection: selection}
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := p.calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		closeErr := r.Body.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		fail := func(reason string) {
			if len(p.failures) == 0 {
				p.failures = append(p.failures, reason)
			}
			http.Error(w, "closed cross-Run fixture", http.StatusBadRequest)
		}
		if err != nil || closeErr != nil || len(body) > 1<<20 || n > 4 || r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			clear(body)
			fail("bounded four-MODEL cross-Run request rejected")
			return
		}
		p.bodies = append(p.bodies, body)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 || n == 3 {
			_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"cross-run-search-%d","type":"function","function":{"name":"web_search","arguments":"{\"query\":\"public compiler documentation\",\"max_results\":3}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID, n)
			return
		}
		current, _, currentErr := crossRunCitationCurrentSource(body, p.currentRun)
		if currentErr != nil {
			fail("exact current Run tool_result source missing")
			return
		}
		selected := current.SourceID
		if n == 4 && p.selection == crossRunCitationForeign {
			if p.foreign == "" || p.foreign == current.SourceID {
				fail("verified foreign source is absent or not distinct")
				return
			}
			selected = p.foreign
		}
		if selected == "" {
			fail("actual source selection missing")
			return
		}
		candidate, err := json.Marshal(struct {
			Schema string   `json:"schema"`
			Answer string   `json:"answer"`
			IDs    []string `json:"source_ids"`
		}{configuredinference.CitedAnswerSchemaV1, crossRunCitationAnswer, []string{selected}})
		if err != nil {
			fail("fixed cited candidate encode")
			return
		}
		defer clear(candidate)
		_, _ = fmt.Fprintf(w, `{"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, p.modelID, candidate)
	}))
	p.server.Config.ReadHeaderTimeout, p.server.Config.ReadTimeout, p.server.Config.WriteTimeout = 5*time.Second, 5*time.Second, 5*time.Second
	p.server.Config.MaxHeaderBytes = 16 << 10
	p.server.Start()
	t.Cleanup(func() {
		p.server.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, body := range p.bodies {
			clear(body)
		}
		for _, failure := range p.failures {
			t.Error(failure)
		}
	})
	return p
}
