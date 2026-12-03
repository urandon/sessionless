package compactioncontext_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image/color"
	"io"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/operationbody"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/serverlessharness"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

func TestManagedHistoryFixtureFreshRunKeepsProtectedOriginals(t *testing.T) {
	const originalFile = "synthetic protected attachment"
	originalPixel := color.NRGBA{B: 183, A: 255}
	for _, c := range []struct {
		name, file string
		pixel      color.NRGBA
	}{
		{"original", originalFile, originalPixel},
		{"changed-file", "alternate synthetic protected attachment", originalPixel},
		{"changed-pixels", originalFile, color.NRGBA{R: 183, A: 255}},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkManagedHistoryFixtureFreshRun(t, c.file, c.pixel)
		})
	}
}

func checkManagedHistoryFixtureFreshRun(t *testing.T, file string, pixel color.NRGBA) {
	t.Helper()
	const noticeText = "protected_notice"
	picture := fixtureImage(t, "image/png", 2, pixel)
	first, job, refs := managedMediaFixture(t, []mediaFixtureFile{
		{"text/plain", []byte(file)}, {"image/png", picture},
	})
	template, request := fixtureManagedRequest(t, file, pixel)
	template.Release()
	request.Messages = request.Messages[:1]
	firstRecord := first.Records()[0]
	assistant := assistantRecord(t, 2, string(job.RunID))
	notice := canonicalRecord(t, 3, domain.SessionEventSystemNotice, "", `{"schema":"sessionless.run-terminal-notice.v1","code":"protected_notice","cancelled":false}`)
	trigger := canonicalRecord(t, 4, domain.SessionEventUserMessage, "run-current", `{"version":1,"text":"current turn"}`)
	records := []sessioncontext.EventPayload{firstRecord, assistant, notice, trigger}
	capture := func(records []sessioncontext.EventPayload, attempt domain.AttemptID) (*compactioncontext.ManagedOriginalsV1, *compactioncontext.ViewV1, compactioncontext.ManagedMediaFixtureRequestV1) {
		t.Helper()
		latest := records[len(records)-1].Event
		j := job
		j.RunID, j.AttemptID, j.TriggerEventID = *latest.RunID, attempt, latest.ID
		j.ContextWindow = &domain.SessionContextWindow{ThroughSequence: latest.Sequence}
		j.Limits.MaxContextEvents = 8
		policy := *j.HarnessBinding.AgentLoopPolicy
		policy.RunID, policy.AttemptID = j.RunID, attempt
		j.HarnessBinding.AgentLoopPolicy = &policy
		ctx, _ := managedMediaContext(t)
		input := domain.SessionContextInput{TenantID: j.TenantID, SessionID: j.SessionID}
		for _, record := range records {
			input.Events = append(input.Events, record.Event)
		}
		read := func(_ context.Context, ref domain.BlobRef, cap uint64) ([]byte, error) {
			for _, record := range records {
				if record.Event.Payload == ref && uint64(len(record.Payload)) == cap {
					return bytes.Clone(record.Payload), nil
				}
			}
			return nil, errors.New("unexpected canonical source")
		}
		view, got, err := compactioncontext.CaptureManagedCanonicalInputV1(ctx, j, input, managedMediaBudget(), read, func(_ context.Context, tenant domain.TenantID, ref domain.BlobRef) (io.ReadCloser, error) {
			switch {
			case tenant == j.TenantID && ref == refs[0].Blob:
				return io.NopCloser(bytes.NewBufferString(file)), nil
			case tenant == j.TenantID && ref == refs[1].Blob:
				return io.NopCloser(bytes.NewReader(picture)), nil
			default:
				return nil, errors.New("unexpected source")
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(view.Clear)
		t.Cleanup(got.Release)
		req := request
		req.Scope.RunID, req.Scope.AttemptID = j.RunID, j.AttemptID
		return got, view, req
	}

	orig, view, req := capture(records, "attempt-current")
	digest := view.Digest()
	plan, err := compactioncontext.PlanManagedMediaCompactionFixtureV1(orig)
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Release()
	input := plan.Input()
	defer clear(input)
	if !bytes.Contains(input, []byte("private answer")) || bytes.Contains(input, []byte(file)) ||
		bytes.Contains(input, []byte(noticeText)) || bytes.Contains(input, []byte("fixture task")) ||
		bytes.Contains(input, []byte(refs[0].Blob.Key)) {
		t.Fatal("summary input does not isolate eligible assistant history")
	}
	summary := func(record sessioncontext.EventPayload) []byte {
		t.Helper()
		key, keyErr := compactioncontext.CanonicalSourceKeyV1(record.Event)
		if keyErr != nil {
			t.Fatal(keyErr)
		}
		return []byte(`{"schema":"sessionless.compaction-summary.v1","task":[],"constraints":[],"facts":[{"text":"compacted observation","source_ids":["` + key + `"]}],"unresolved":[],"artifacts":[],"omissions":[]}`)
	}
	if rejected, err := plan.Accept(summary(firstRecord)); rejected != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("accepted a summary reference to protected media history")
	}
	history, err := plan.Accept(summary(assistant))
	if err != nil {
		t.Fatal(err)
	}
	defer history.Release()
	checkBody := func(originals *compactioncontext.ManagedOriginalsV1, latest *compactioncontext.ManagedMediaHistoryFixtureV1, r compactioncontext.ManagedMediaFixtureRequestV1, tail, summaryText string) {
		t.Helper()
		bound, bindErr := compactioncontext.BindManagedMediaHistoryFixtureV1(originals, latest, r)
		if bindErr != nil {
			t.Fatal(bindErr)
		}
		frozen, _, body := freezeMedia(t, originals, bound)
		defer frozen.Release()
		defer clear(body)
		if !bytes.Contains(body, []byte(summaryText)) || !bytes.Contains(body, []byte(noticeText)) ||
			bytes.Contains(body, []byte("private answer")) {
			t.Fatal("retained history and derived summary were not projected separately")
		}
		var wire struct{ Messages []json.RawMessage }
		if err := json.Unmarshal(body, &wire); err != nil || len(wire.Messages) < 5 ||
			!bytes.Contains(wire.Messages[len(wire.Messages)-1], []byte(tail)) {
			t.Fatal("incomplete ordered projection")
		}
		// Verify the summary/notice at their projected slots; then pass the
		// exact same wire bytes to the byte-level media probe.
		var summaryMsg struct{ Role string }
		if err := json.Unmarshal(wire.Messages[1], &summaryMsg); err != nil || summaryMsg.Role != string(configuredinference.RoleUserV1) ||
			!bytes.Contains(wire.Messages[1], []byte(summaryText)) ||
			!bytes.Contains(wire.Messages[3], []byte(noticeText)) {
			t.Fatal("derived/history data was misplaced or promoted to an instruction")
		}
		if gotFile, gotPixel := probeManagedBodyAt(t, body, 2); gotFile != file || gotPixel != pixel {
			t.Fatal("original file or image bytes changed")
		}
		bound.Scope.FenceToken++
		if got, err := compactioncontext.FreezeManagedMediaFixtureV1(originals, bound); got != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
			t.Fatal("accepted an already-bound projection under a different physical scope")
		}
	}
	checkBody(orig, history, req, "current turn", "compacted observation")
	recompacted, after := runManagedHistoryRecompactionFixture(t, orig, req, input, history, summary(assistant), file, pixel)
	defer recompacted.Release()
	byteProof := "composed step from exact tool observation " + historyFixtureByteProof(file, pixel)
	checkBody(orig, recompacted, after, "current turn", byteProof)
	broken := after
	broken.Predecessor = domain.AttemptOperationObservationDigestV1(req.Scope.EffectReservationDigest)
	if _, err := compactioncontext.BindManagedMediaHistoryFixtureV1(orig, recompacted, broken); !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("second compaction accepted a different observed predecessor")
	}
	if digest != view.Digest() {
		t.Fatal("compaction changed the canonical view")
	}
	orig.Release()
	view.Clear()

	next := append(append([]sessioncontext.EventPayload(nil), records...),
		canonicalRecord(t, 5, domain.SessionEventUserMessage, "run-fresh", `{"version":1,"text":"fresh run"}`))
	fresh, _, freshReq := capture(next, "attempt-fresh")
	checkBody(fresh, recompacted, freshReq, "fresh run", byteProof)
	next[1] = assistantRecord(t, 2, "substituted-run")
	changed, _, changedReq := capture(next, "attempt-fresh")
	if _, err := compactioncontext.BindManagedMediaHistoryFixtureV1(changed, recompacted, changedReq); !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("accepted a fresh view with a different canonical prefix")
	}
}

func historyFixtureByteProof(file string, pixel color.NRGBA) string {
	return fmt.Sprintf("%s-%02x%02x%02x%02x", mediaSum([]byte(file))[:8], pixel.R, pixel.G, pixel.B, pixel.A)
}

func runManagedHistoryRecompactionFixture(t *testing.T, originals *compactioncontext.ManagedOriginalsV1,
	req compactioncontext.ManagedMediaFixtureRequestV1, firstInput []byte, first *compactioncontext.ManagedMediaHistoryFixtureV1,
	firstSummary []byte, file string, pixel color.NRGBA,
) (*compactioncontext.ManagedMediaHistoryFixtureV1, compactioncontext.ManagedMediaFixtureRequestV1) {
	t.Helper()
	_, policy := generationFixture(t)
	blobs := make(fixtureMediaBlobs)
	t.Cleanup(func() {
		for _, body := range blobs {
			clear(body)
		}
	})
	store, err := operationbody.NewV1(req.Scope, domain.AgentLoopOwnedPublicV1, policy.Limits, blobs)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 10, 18, 0, 0, 0, 0, time.UTC)
	issuer, err := serverlessharness.NewOperationCapabilityIssuer(func() time.Time { return at }, bytes.NewReader(bytes.Repeat([]byte{9}, 32)), 8)
	if err != nil {
		t.Fatal(err)
	}
	const resultReserve = 4096
	h := strings.Repeat("b", 64)
	var proofs []ports.AuthenticatedAttemptOperationObservationV1
	complete := func(kind domain.AttemptOperationKindV1, body []byte, ev compactioncontext.ManagedMediaFixtureReceiptV1,
		frozen *compactioncontext.FrozenManagedMediaFixtureV1, peer func([]byte) []byte,
	) {
		t.Helper()
		exact, err := store.Write(t.Context(), body)
		if err != nil {
			t.Fatal(err)
		}
		op := domain.AttemptOperationV1{
			Version: 1, Scope: req.Scope, Sequence: req.OperationSequence, Kind: kind, CallID: "managed-fixture",
			RequestRef: exact.Ref, RequestDigest: exact.Digest, RequestBytes: exact.Bytes, ResultBytes: resultReserve,
			PredecessorObservationDigest: req.Predecessor, Deadline: at.Add(time.Second), CleanupDuration: 10 * time.Second,
			Currency: "USD", PriceRevision: "fixture", AdmissionCostCeilingDigest: domain.AdmissionCostCeilingDigestV2(h),
			Debit: domain.AttemptOperationDebitV1{Operations: 1, BodyBytes: exact.Bytes + resultReserve, ResponseBytes: resultReserve, ActiveDuration: time.Second},
		}
		switch kind {
		case domain.AttemptOperationCompactionV1:
			op.ContextBytes, op.SummaryBytes = exact.Bytes, resultReserve
			op.Debit.ModelCalls, op.Debit.CompactionCalls, op.Debit.InputTokens, op.Debit.OutputTokens = 1, 1, exact.Bytes, 128
		case domain.AttemptOperationModelV1:
			op.ContextBytes = exact.Bytes
			op.Debit.ModelCalls, op.Debit.InputTokens, op.Debit.OutputTokens = 1, ev.InputTokens, ev.OutputTokens
		case domain.AttemptOperationMCPToolV1:
			op.CallID = "known-call"
			op.ModelResponseDigest = proofs[len(proofs)-1].Observation.ResponseDigest
			op.ArgumentsDigest, op.ToolGrantDigest, op.ExternalChargeEvidenceDigest = exact.Digest, h, h
			op.Debit.ToolDispatches, op.Debit.MCPOutboundMessages, op.Debit.MCPInboundFrames, op.Debit.MCPInboundBytes = 1, 1, 1, resultReserve
		}
		aggregate, err := req.Budget.Spent.Add(op.Debit)
		if err != nil {
			t.Fatal(err)
		}
		opDigest, err := op.Digest()
		if err != nil {
			t.Fatalf("registry op %s/%d: %v", kind, op.Sequence, err)
		}
		r := domain.AttemptOperationReservationV1{Version: 1, Operation: op, OperationDigest: opDigest, AggregateDebit: aggregate, ReservedAt: at,
			RegisteredAllocationDigest: domain.RegisteredAllocationDigestV2(h), RegisteredProxyDigest: domain.RegisteredProxyAttestationDigestV2(h)}
		cap, err := issuer.MintAttemptOperationCapability(r, at, at.Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer clear(cap.Authenticator)
		grant, err := issuer.MintAttemptOperationObservationGrant(r, at, at.Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer clear(grant.Authenticator)
		sent, err := store.ReadAttemptOperationBody(t.Context(), op.Scope, op.RequestRef, op.RequestBytes)
		if err != nil {
			t.Fatal(err)
		}
		defer clear(sent)
		if frozen != nil {
			_, decoded, err := frozen.CopyForFixtureOperation(cap.Reservation.Operation)
			if err != nil || !bytes.Equal(sent, decoded) {
				t.Fatalf("actual frozen media operation: %v", err)
			}
			clear(decoded)
		}
		if err := issuer.ConsumeAttemptOperationCapability(cap); err != nil {
			t.Fatal(err)
		}
		returned := peer(sent)
		defer clear(returned)
		result, err := store.Write(t.Context(), returned)
		if err != nil {
			t.Fatal(err)
		}
		rd, err := r.Digest()
		if err != nil {
			t.Fatal(err)
		}
		at = at.Add(time.Millisecond)
		o := domain.AttemptOperationObservationV1{Version: 1, OperationDigest: opDigest, ReservationDigest: rd, Outcome: domain.AttemptOperationCompletedV1,
			Reason: domain.AttemptOperationReasonNoneV1, ResponseRef: result.Ref, ResponseBytes: result.Bytes, ResponseDigest: result.Digest,
			ObservedAt: at, Usage: domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}}
		proof, err := issuer.AuthenticateAttemptOperationObservation(grant, o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { clear(proof.Authenticator) })
		proofs = append(proofs, proof)
		req.Predecessor, err = o.Digest()
		if err != nil {
			t.Fatal(err)
		}
		req.OperationSequence, req.Budget.Spent = req.OperationSequence+1, aggregate
	}
	complete(domain.AttemptOperationCompactionV1, firstInput, compactioncontext.ManagedMediaFixtureReceiptV1{}, nil, func(in []byte) []byte {
		if !bytes.Contains(in, []byte("private answer")) || bytes.Contains(in, []byte(file)) {
			t.Fatal("first compaction received the wrong protected split")
		}
		return bytes.Clone(firstSummary)
	})
	bound, err := compactioncontext.BindManagedMediaHistoryFixtureV1(originals, first, req)
	if err != nil {
		t.Fatal(err)
	}
	frozen, receipt, body := freezeMedia(t, originals, bound)
	defer frozen.Release()
	defer clear(body)
	complete(domain.AttemptOperationModelV1, body, receipt, frozen, func(in []byte) []byte {
		got, pic := probeManagedBodyAt(t, in, 2)
		return []byte(fmt.Sprintf(`{"id":"known-call","name":"compare","arguments":{"value":%q}}`, historyFixtureByteProof(got, pic)))
	})
	if next, err := compactioncontext.PlanManagedMediaRecompactionFixtureV1(t.Context(), originals, first, frozen, req.Scope, proofs, issuer, store); next != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("advanced without a completed new tool unit")
	}
	observedModel := proofs[1].Observation
	rawCall, err := store.ReadAttemptOperationBody(t.Context(), req.Scope, observedModel.ResponseRef, observedModel.ResponseBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(rawCall)
	var call struct{ Arguments json.RawMessage }
	if err := json.Unmarshal(rawCall, &call); err != nil {
		t.Fatal(err)
	}
	defer clear(call.Arguments)
	complete(domain.AttemptOperationMCPToolV1, call.Arguments, compactioncontext.ManagedMediaFixtureReceiptV1{}, nil, func(in []byte) []byte {
		var actual struct{ Value string }
		if err := json.Unmarshal(in, &actual); err != nil || actual.Value != historyFixtureByteProof(file, pixel) {
			t.Fatalf("tool peer lost the value computed from original media: %v", err)
		}
		return []byte(fmt.Sprintf(`{"text":%q}`, actual.Value))
	})
	second, err := compactioncontext.PlanManagedMediaRecompactionFixtureV1(t.Context(), originals, first, frozen, req.Scope, proofs, issuer, store)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()
	nextInput := second.Input()
	defer clear(nextInput)
	if history, err := second.Accept(firstSummary); history != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("accepted naked summary bytes without the actual second observation")
	}
	complete(domain.AttemptOperationCompactionV1, nextInput, compactioncontext.ManagedMediaFixtureReceiptV1{}, nil, func(in []byte) []byte {
		var input struct {
			Previous json.RawMessage
			Eligible []struct {
				SourceID string `json:"source_id"`
				Kind     domain.SessionEventKind
				Original struct{ Text string }
			}
		}
		if err := json.Unmarshal(in, &input); err != nil || len(input.Eligible) != 2 || !bytes.Equal(input.Previous, firstSummary) ||
			input.Eligible[0].Kind != domain.SessionEventToolCall || input.Eligible[1].Kind != domain.SessionEventToolResult ||
			input.Eligible[1].Original.Text != historyFixtureByteProof(file, pixel) ||
			bytes.Contains(in, []byte(file)) || bytes.Contains(in, []byte("private answer")) {
			t.Fatal("second compaction failed to advance exactly one complete operation unit")
		}
		return []byte(fmt.Sprintf(`{"schema":"sessionless.compaction-summary.v1","task":[],"constraints":[],"facts":[{"text":%q,"source_ids":[%q]}],"unresolved":[],"artifacts":[],"omissions":[]}`,
			"composed step from exact tool observation "+input.Eligible[1].Original.Text, input.Eligible[1].SourceID))
	})
	recompacted, err := second.AcceptCompletedSuccessor(t.Context(), proofs, issuer, store)
	if err != nil || req.Budget.Spent.CompactionCalls != 2 || req.Budget.Spent.Operations != 4 {
		t.Fatalf("second observed summary or actual reservations missing: %v", err)
	}
	if third, err := compactioncontext.PlanManagedMediaRecompactionFixtureV1(t.Context(), originals, recompacted, frozen, req.Scope, proofs, issuer, store); third != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("compiled a third generation from the verified second generation")
	}
	return recompacted, req
}
