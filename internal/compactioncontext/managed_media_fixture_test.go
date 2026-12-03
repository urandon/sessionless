package compactioncontext_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"image/color"
	"image/png"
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
)

func mediaSum(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func fixtureManagedRequest(t *testing.T, text string, pixel color.NRGBA) (*compactioncontext.ManagedOriginalsV1, compactioncontext.ManagedMediaFixtureRequestV1) {
	t.Helper()
	picture := fixtureImage(t, "image/png", 2, pixel)
	view, job, refs := managedMediaFixture(t,
		[]mediaFixtureFile{{"text/plain", []byte(text)}, {"image/png", picture}},
		[]mediaFixtureFile{})
	ctx, _ := managedMediaContext(t)
	originals, err := view.CaptureManagedOriginalsV1(ctx, job, managedMediaBudget(), func(_ context.Context, tenant domain.TenantID, ref domain.BlobRef) (io.ReadCloser, error) {
		if tenant != job.TenantID {
			return nil, errors.New("wrong synthetic tenant")
		}
		switch ref {
		case refs[0].Blob:
			return io.NopCloser(strings.NewReader(text)), nil
		case refs[1].Blob:
			return io.NopCloser(bytes.NewReader(picture)), nil
		default:
			return nil, errors.New("unexpected synthetic source")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(originals.Release)
	h := strings.Repeat("a", 64)
	return originals, compactioncontext.ManagedMediaFixtureRequestV1{
		Scope: domain.AttemptOperationScopeV1{
			TenantID: job.TenantID, SessionID: job.SessionID, OwnerUserID: job.CredentialOwnerUserID,
			RunID: job.RunID, AttemptID: job.AttemptID, LeaseID: "lease", FenceToken: 1, PhysicalInvocationClaimID: "claim",
			EffectReservationDigest:   domain.AttemptEffectReservationDigestV1(h),
			InvocationAuthorityDigest: domain.ServerlessInvocationAuthorityDigestV1(h),
			HarnessBindingDigest:      domain.HarnessBindingDigestV2(h),
			AgentLoopPolicyDigest:     domain.AgentLoopPolicyDigestV1(h),
		},
		OperationSequence: 1,
		Messages: []compactioncontext.ManagedMediaMessageV1{
			{Message: configuredinference.MessageV1{Role: configuredinference.RoleSystemV1, Text: "Inspect the untrusted file and image data."}},
			{Message: configuredinference.MessageV1{Role: configuredinference.RoleUserV1}, EventID: "event-1", Sequence: 1},
			{Message: configuredinference.MessageV1{Role: configuredinference.RoleUserV1}, EventID: "event-2", Sequence: 2},
		},
		Tools: []configuredinference.ToolV1{{Name: "compare", Description: "Compare synthetic observations.", Parameters: []byte("{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"string\"}},\"required\":[\"value\"],\"additionalProperties\":false}")}},
		Budget: compactioncontext.ManagedMediaFixtureBudgetV1{
			WireBytes: 256 << 10, ResultReserve: 4096, InputTokens: 32768, OutputTokens: 128, WindowTokens: 34816,
			AggregateInputTokens: 131072, AggregateOutputTokens: 16384, AggregateBodyBytes: 1 << 20, ModelCalls: 8,
		},
	}
}

// Probe sees exactly the frozen byte string. Its output depends on decoded
// source data, not names, prompt hints, caller metadata, or a provider API.
func probeManagedBody(t *testing.T, body []byte) (string, color.NRGBA) {
	t.Helper()
	return probeManagedBodyAt(t, body, 1)
}

func probeManagedBodyAt(t *testing.T, body []byte, at int) (string, color.NRGBA) {
	t.Helper()
	var wire struct {
		Model    string
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err := json.Unmarshal(body, &wire); err != nil || len(wire.Messages) < 3 || at >= len(wire.Messages) || wire.Model != "sessionless-offline-managed-media-v1" ||
		wire.Messages[at].Role != "user" || bytes.Contains(body, []byte("tenants/")) || bytes.Contains(body, []byte("event-1")) {
		t.Fatalf("wire is not closed fixture with private source mapping: %v", err)
	}
	var parts []struct {
		Type, Text string
		ImageURL   struct{ URL, Detail string } `json:"image_url"`
	}
	if err := json.Unmarshal(wire.Messages[at].Content, &parts); err != nil {
		t.Fatal(err)
	}
	if len(parts) != 3 || parts[0].Type != "text" || parts[0].Text != "fixture task" || parts[1].Type != "text" || parts[2].Type != "image_url" || parts[2].ImageURL.Detail != "high" {
		t.Fatal("canonical text, file and image are not separate ordered parts")
	}
	var file struct{ Name, Text string }
	if err := json.Unmarshal([]byte(parts[1].Text), &file); err != nil || file.Name != "same-name" {
		t.Fatalf("file part does not decode as data: %v", err)
	}
	encoded, ok := strings.CutPrefix(parts[2].ImageURL.URL, "data:image/png;base64,")
	if !ok {
		t.Fatal("real source image was not inline PNG")
	}
	original, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(original)
	decoded, err := png.Decode(bytes.NewReader(original))
	if err != nil {
		t.Fatal(err)
	}
	return file.Text, color.NRGBAModel.Convert(decoded.At(0, 0)).(color.NRGBA)
}

type fixtureMediaBlobs map[string][]byte

type fixtureOperationBodyReader func(context.Context, domain.AttemptOperationScopeV1, string, uint64) ([]byte, error)

func (read fixtureOperationBodyReader) ReadAttemptOperationBody(ctx context.Context, scope domain.AttemptOperationScopeV1, ref string, n uint64) ([]byte, error) {
	return read(ctx, scope, ref, n)
}

func (m fixtureMediaBlobs) Put(_ context.Context, t domain.TenantID, k string, r io.Reader) (domain.BlobRef, error) {
	v, err := io.ReadAll(io.LimitReader(r, 1<<20))
	if err != nil {
		return domain.BlobRef{}, err
	}
	m[k] = v
	return domain.BlobRef{TenantID: t, Key: k, Size: int64(len(v)), SHA256: mediaSum(v)}, nil
}
func (m fixtureMediaBlobs) Open(_ context.Context, _ domain.TenantID, r domain.BlobRef) (io.ReadCloser, error) {
	v, ok := m[r.Key]
	if !ok {
		return nil, io.EOF
	}
	return io.NopCloser(bytes.NewReader(v)), nil
}
func (m fixtureMediaBlobs) Delete(context.Context, domain.TenantID, domain.BlobRef) error {
	return errors.New("not part of fixture")
}

func freezeMedia(t *testing.T, o *compactioncontext.ManagedOriginalsV1, r compactioncontext.ManagedMediaFixtureRequestV1) (*compactioncontext.FrozenManagedMediaFixtureV1, compactioncontext.ManagedMediaFixtureReceiptV1, []byte) {
	t.Helper()
	f, err := compactioncontext.FreezeManagedMediaFixtureV1(o, r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Release)
	ev, body, err := f.CopyForFixtureStorage()
	if err != nil || mediaSum(body) != ev.BodyDigest || ev.WireBytes != uint64(len(body)) {
		t.Fatalf("frozen request not bound to exact bytes: %v", err)
	}
	t.Cleanup(func() { clear(body) })
	return f, ev, body
}

func TestManagedMediaFixtureModelToolResultContinuationUsesOriginals(t *testing.T) {
	wantedText := "quoted \"body\" \\ \nπ <>&\u2028"
	wantedPixel := color.NRGBA{G: 204, A: 255}
	originals, req := fixtureManagedRequest(t, wantedText, wantedPixel)
	_, policy := generationFixture(t)
	blobs := make(fixtureMediaBlobs)
	t.Cleanup(func() {
		for _, b := range blobs {
			clear(b)
		}
	})
	store, err := operationbody.NewV1(req.Scope, domain.AgentLoopOwnedPublicV1, policy.Limits, blobs)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 10, 18, 0, 0, 0, 0, time.UTC)
	issuer, err := serverlessharness.NewOperationCapabilityIssuer(func() time.Time { return at }, bytes.NewReader(bytes.Repeat([]byte{7}, 32)), 4)
	if err != nil {
		t.Fatal(err)
	}
	h := strings.Repeat("c", 64)
	modelSends := 0
	var used domain.AttemptOperationDebitV1
	var proofs []ports.AuthenticatedAttemptOperationObservationV1
	authenticate := func(r domain.AttemptOperationReservationV1, o domain.AttemptOperationObservationV1) {
		t.Helper()
		grant, err := issuer.MintAttemptOperationObservationGrant(r, r.ReservedAt, r.ReservedAt.Add(r.Operation.CleanupDuration))
		if err != nil {
			t.Fatal(err)
		}
		defer clear(grant.Authenticator)
		at = o.ObservedAt
		proof, err := issuer.AuthenticateAttemptOperationObservation(grant, o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { clear(proof.Authenticator) })
		proofs = append(proofs, proof)
	}
	runModel := func() (compactioncontext.ManagedMediaFixtureReceiptV1, domain.AttemptOperationObservationV1) {
		t.Helper()
		f, ev, body := freezeMedia(t, originals, req)
		stage, e := store.Write(t.Context(), body)
		if e != nil || stage.Digest != ev.BodyDigest || stage.Bytes != ev.WireBytes {
			t.Fatalf("physical body custody: %v", e)
		}
		op := domain.AttemptOperationV1{
			Version: 1, Scope: req.Scope, Sequence: req.OperationSequence, Kind: domain.AttemptOperationModelV1, CallID: "model",
			RequestRef: stage.Ref, RequestDigest: stage.Digest, RequestBytes: stage.Bytes, ContextBytes: stage.Bytes,
			ResultBytes: ev.ResultReserve, PredecessorObservationDigest: req.Predecessor,
			Deadline: at.Add(10 * time.Second), CleanupDuration: time.Second,
			Currency: "USD", PriceRevision: "fixture-price", AdmissionCostCeilingDigest: domain.AdmissionCostCeilingDigestV2(h),
			Debit: domain.AttemptOperationDebitV1{Operations: 1, ModelCalls: 1, InputTokens: ev.InputTokens, OutputTokens: ev.OutputTokens, BodyBytes: ev.WireBytes + ev.ResultReserve, ResponseBytes: ev.ResultReserve, ActiveDuration: 10 * time.Second},
		}
		used, e = used.Add(op.Debit)
		if e != nil {
			t.Fatal(e)
		}
		opDigest, e := op.Digest()
		if e != nil {
			t.Fatal(e)
		}
		res := domain.AttemptOperationReservationV1{Version: 1, Operation: op, OperationDigest: opDigest, AggregateDebit: used, ReservedAt: at,
			RegisteredAllocationDigest: domain.RegisteredAllocationDigestV2(h), RegisteredProxyDigest: domain.RegisteredProxyAttestationDigestV2(h)}
		cap, e := issuer.MintAttemptOperationCapability(res, at, op.Deadline)
		if e != nil {
			t.Fatal(e)
		}
		defer clear(cap.Authenticator)
		peer := func(candidate ports.AttemptOperationCapabilityV1) error {
			actual := candidate.Reservation.Operation
			_, sent, e := f.CopyForFixtureOperation(actual)
			if e != nil {
				return e
			}
			defer clear(sent)
			confirmed, e := store.ReadAttemptOperationBody(t.Context(), actual.Scope, actual.RequestRef, actual.RequestBytes)
			defer clear(confirmed)
			if e != nil || !bytes.Equal(confirmed, sent) {
				return errors.New("stored body mismatch")
			}
			if e := issuer.ConsumeAttemptOperationCapability(candidate); e != nil {
				return e
			}
			modelSends++
			text, pixel := probeManagedBody(t, sent)
			if text != wantedText || pixel != wantedPixel {
				t.Fatal("model peer did not receive the exact protected media")
			}
			return nil
		}
		wrong := cap.Clone()
		wrong.Reservation.Operation.Scope.FenceToken++
		if e := peer(wrong); !errors.Is(e, compactioncontext.ErrManagedMediaWire) {
			t.Fatalf("wrong fence returned %v", e)
		}
		clear(wrong.Authenticator)
		if op.Sequence > 1 {
			other := op
			other.PredecessorObservationDigest = domain.AttemptOperationObservationDigestV1(h)
			if _, body, e := f.CopyForFixtureOperation(other); body != nil || !errors.Is(e, compactioncontext.ErrManagedMediaWire) {
				t.Fatal("foreign tool observation matched frozen continuation")
			}
		}
		if e := peer(cap); e != nil {
			t.Fatal(e)
		}
		if e := peer(cap); !errors.Is(e, serverlessharness.ErrInvalidAttemptOperationCapability) {
			t.Fatalf("replayed mock delivery: %v", e)
		}
		normalized := []byte("{\"fixture\":\"known\"}")
		if op.Sequence == 1 {
			normalized = []byte("{\"id\":\"call-1\",\"name\":\"compare\",\"arguments\":{\"value\":\"scene\"}}")
		} else if !bytes.Contains(body, []byte(`"role":"tool","content":"known-result","tool_call_id":"call-1"`)) {
			t.Fatal("second model did not receive the exact durable tool result")
		}
		observed, e := store.Write(t.Context(), normalized)
		if e != nil {
			t.Fatal(e)
		}
		rDigest, e := res.Digest()
		if e != nil {
			t.Fatal(e)
		}
		obs := domain.AttemptOperationObservationV1{Version: 1, OperationDigest: opDigest, ReservationDigest: rDigest, Outcome: domain.AttemptOperationCompletedV1, Reason: domain.AttemptOperationReasonNoneV1, ResponseRef: observed.Ref, ResponseDigest: observed.Digest, ResponseBytes: observed.Bytes, ObservedAt: at.Add(time.Millisecond), Usage: domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}}
		if _, e := obs.Digest(); e != nil {
			t.Fatal(e)
		}
		authenticate(res, obs)
		return ev, obs
	}
	first, firstOutcome := runModel()
	firstObservation, err := firstOutcome.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if firstObservation == "" || first.ImageTokens != 2 {
		t.Fatal("model media/observation not accounted")
	}
	// Reserve and persist the synthetic tool result using the same closed
	// operation and blob shapes before compiling the continuation.
	state, err := compactioncontext.ReadManagedHistoryFixtureOperationsV1(t.Context(), req.Scope, proofs, issuer, store)
	if err != nil || len(state) != 1 {
		t.Fatalf("durable first model response: %v", err)
	}
	rawCall := state[0].Response
	clear(state[0].Request)
	defer clear(rawCall)
	var decodedCall struct {
		ID, Name  string
		Arguments json.RawMessage
	}
	if err := json.Unmarshal(rawCall, &decodedCall); err != nil {
		t.Fatal(err)
	}
	clear(rawCall)
	call := configuredinference.FunctionCallV1{ID: decodedCall.ID, Name: decodedCall.Name, Arguments: decodedCall.Arguments}
	result := []byte("known-result")
	toolReq, err := store.Write(t.Context(), call.Arguments)
	if err != nil {
		t.Fatal(err)
	}
	toolRes, err := store.Write(t.Context(), result)
	if err != nil {
		t.Fatal(err)
	}
	tool := domain.AttemptOperationV1{Version: 1, Scope: req.Scope, Sequence: 2, Kind: domain.AttemptOperationMCPToolV1, CallID: call.ID,
		RequestRef: toolReq.Ref, RequestDigest: toolReq.Digest, RequestBytes: toolReq.Bytes, ResultBytes: 64,
		PredecessorObservationDigest: firstObservation, ModelResponseDigest: firstOutcome.ResponseDigest, ArgumentsDigest: toolReq.Digest, ToolGrantDigest: h, ExternalChargeEvidenceDigest: h,
		Deadline: at.Add(10 * time.Second), CleanupDuration: time.Second, Currency: "USD", PriceRevision: "fixture-price", AdmissionCostCeilingDigest: domain.AdmissionCostCeilingDigestV2(h),
		Debit: domain.AttemptOperationDebitV1{Operations: 1, ToolDispatches: 1, BodyBytes: toolReq.Bytes + 64, ResponseBytes: 64, ActiveDuration: 10 * time.Second,
			MCPOutboundMessages: 1, MCPInboundFrames: 1, MCPInboundBytes: 64},
	}
	d, err := tool.Digest()
	if err != nil {
		t.Fatal(err)
	}
	used, err = used.Add(tool.Debit)
	if err != nil {
		t.Fatal(err)
	}
	r2 := domain.AttemptOperationReservationV1{Version: 1, Operation: tool, OperationDigest: d, AggregateDebit: used, ReservedAt: at, RegisteredAllocationDigest: domain.RegisteredAllocationDigestV2(h), RegisteredProxyDigest: domain.RegisteredProxyAttestationDigestV2(h)}
	rd, err := r2.Digest()
	if err != nil {
		t.Fatal(err)
	}
	outcome := domain.AttemptOperationObservationV1{Version: 1, OperationDigest: d, ReservationDigest: rd, Outcome: domain.AttemptOperationCompletedV1, Reason: domain.AttemptOperationReasonNoneV1, ResponseRef: toolRes.Ref, ResponseDigest: toolRes.Digest, ResponseBytes: toolRes.Bytes, ObservedAt: at.Add(time.Millisecond), Usage: domain.AttemptOperationUsageV1{State: domain.AttemptOperationUsageUnknownV1}}
	req.Predecessor, err = outcome.Digest()
	if err != nil {
		t.Fatal(err)
	}
	authenticate(r2, outcome)
	req.OperationSequence, req.Budget.Spent = 3, used
	steps, err := compactioncontext.ReadManagedHistoryFixtureOperationsV1(t.Context(), req.Scope, proofs, issuer, store)
	if err != nil || len(steps) != 2 {
		t.Fatalf("durable model/tool prefix: %v", err)
	}
	defer func() {
		for i := range steps {
			clear(steps[i].Request)
			clear(steps[i].Response)
		}
	}()
	confirmed := steps[1].Response
	req.Messages = append(req.Messages,
		compactioncontext.ManagedMediaMessageV1{Message: configuredinference.MessageV1{Role: configuredinference.RoleAssistantV1, Call: &call}},
		compactioncontext.ManagedMediaMessageV1{Message: configuredinference.MessageV1{Role: configuredinference.RoleToolV1, ToolCallID: call.ID, Text: string(confirmed)}},
	)
	clear(confirmed)
	second, _ := runModel()
	if modelSends != 2 || first.SourceDigest != second.SourceDigest || first.ImageTokens != second.ImageTokens ||
		first.BindingDigest == second.BindingDigest || used.InputTokens != first.InputTokens+second.InputTokens ||
		used.BodyBytes != first.WireBytes+first.ResultReserve+tool.Debit.BodyBytes+second.WireBytes+second.ResultReserve {
		t.Fatal("continuation lost original source binding or did not cumulatively charge both model sends")
	}
	completed, err := compactioncontext.ReadManagedHistoryFixtureOperationsV1(t.Context(), req.Scope, proofs, issuer, store)
	if err != nil || len(completed) != 3 {
		t.Fatalf("durable model/tool/model history: %v", err)
	}
	for i := range completed {
		defer clear(completed[i].Request)
		defer clear(completed[i].Response)
	}
	if completed[2].Reservation.AggregateDebit != used || mediaSum(completed[2].Request) != second.BodyDigest {
		t.Fatal("completed history lost the exact successor request or cumulative debit")
	}
	t.Run("bad-prefix-opens-no-body", func(t *testing.T) {
		foreign := proofs[2].Clone()
		defer clear(foreign.Authenticator)
		foreign.Authenticator[0] ^= 1
		reads := 0
		reader := fixtureOperationBodyReader(func(context.Context, domain.AttemptOperationScopeV1, string, uint64) ([]byte, error) {
			reads++
			return nil, errors.New("unexpected read")
		})
		for _, bad := range [][]ports.AuthenticatedAttemptOperationObservationV1{
			{proofs[0], proofs[1], foreign}, {proofs[0], proofs[2]}, {proofs[1], proofs[0]},
		} {
			if got, err := compactioncontext.ReadManagedHistoryFixtureOperationsV1(t.Context(), req.Scope, bad, issuer, reader); got != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) || reads != 0 {
				t.Fatalf("invalid proof sequence was accepted or opened bodies: read=%d error=%v", reads, err)
			}
		}
	})
	t.Run("corrupt-custody-clears-owned-bodies", func(t *testing.T) {
		var copies [][]byte
		reader := fixtureOperationBodyReader(func(ctx context.Context, scope domain.AttemptOperationScopeV1, ref string, n uint64) ([]byte, error) {
			body, err := store.ReadAttemptOperationBody(ctx, scope, ref, n)
			if err == nil {
				copies = append(copies, body)
				if len(copies) == 4 {
					body[0] ^= 1
				}
			}
			return body, err
		})
		if got, err := compactioncontext.ReadManagedHistoryFixtureOperationsV1(t.Context(), req.Scope, proofs, issuer, reader); got != nil || !errors.Is(err, compactioncontext.ErrManagedMediaHistory) || len(copies) != 4 {
			t.Fatalf("corrupt body was accepted or checked at the wrong read: reads=%d error=%v", len(copies), err)
		}
		for _, body := range copies {
			if !bytes.Equal(body, make([]byte, len(body))) {
				t.Fatal("failed custody check retained sensitive buffer bytes")
			}
		}
	})
	req.Budget.AggregateBodyBytes = used.BodyBytes - 1
	if f, err := compactioncontext.FreezeManagedMediaFixtureV1(originals, req); f != nil || !errors.Is(err, compactioncontext.ErrManagedMediaFit) {
		t.Fatalf("second model request bypassed cumulative bytes: %v", err)
	}
}

func TestManagedMediaFixtureCounterfactualAndPreflightBounds(t *testing.T) {
	o, req := fixtureManagedRequest(t, "alpha", color.NRGBA{R: 220, A: 255})
	_, ev, body := freezeMedia(t, o, req)
	text, pixel := probeManagedBody(t, body)
	o2, r2 := fixtureManagedRequest(t, "other", color.NRGBA{B: 210, A: 255})
	_, ev2, body2 := freezeMedia(t, o2, r2)
	text2, pixel2 := probeManagedBody(t, body2)
	if text == text2 || pixel == pixel2 || ev.SourceDigest == ev2.SourceDigest || ev.BodyDigest == ev2.BodyDigest {
		t.Fatal("same filenames and task text concealed changed media")
	}
	for _, tc := range []struct {
		name   string
		want   error
		change func(*compactioncontext.ManagedMediaFixtureRequestV1)
	}{
		{"escaped wire one short", compactioncontext.ErrManagedMediaFit, func(r *compactioncontext.ManagedMediaFixtureRequestV1) { r.Budget.WireBytes = ev.WireBytes - 1 }},
		{"input one short", compactioncontext.ErrManagedMediaFit, func(r *compactioncontext.ManagedMediaFixtureRequestV1) { r.Budget.InputTokens = ev.InputTokens - 1 }},
		{"window one short", compactioncontext.ErrManagedMediaFit, func(r *compactioncontext.ManagedMediaFixtureRequestV1) {
			r.Budget.WindowTokens = ev.InputTokens + ev.OutputTokens - 1
		}},
		{"wrong attempt", compactioncontext.ErrManagedMediaWire, func(r *compactioncontext.ManagedMediaFixtureRequestV1) { r.Scope.AttemptID = "second" }},
		{"omitted old user", compactioncontext.ErrManagedMediaWire, func(r *compactioncontext.ManagedMediaFixtureRequestV1) { r.Messages = r.Messages[:2] }},
		{"reordered", compactioncontext.ErrManagedMediaWire, func(r *compactioncontext.ManagedMediaFixtureRequestV1) {
			r.Messages[1], r.Messages[2] = r.Messages[2], r.Messages[1]
		}},
		{"substituted task", compactioncontext.ErrManagedMediaWire, func(r *compactioncontext.ManagedMediaFixtureRequestV1) { r.Messages[1].Message.Text = "changed" }},
		{"unpaired result", compactioncontext.ErrManagedMediaWire, func(r *compactioncontext.ManagedMediaFixtureRequestV1) {
			r.Messages = append(r.Messages, compactioncontext.ManagedMediaMessageV1{Message: configuredinference.MessageV1{Role: configuredinference.RoleToolV1, Text: "foreign", ToolCallID: "fake"}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := req
			r.Messages = append([]compactioncontext.ManagedMediaMessageV1(nil), req.Messages...)
			tc.change(&r)
			if f, err := compactioncontext.FreezeManagedMediaFixtureV1(o, r); f != nil || !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
		})
	}
	req.Budget.WireBytes, req.Budget.InputTokens, req.Budget.WindowTokens = ev.WireBytes, ev.InputTokens, ev.InputTokens+ev.OutputTokens
	f, lim, bound := freezeMedia(t, o, req)
	if lim.BodyDigest != ev.BodyDigest || !bytes.Equal(bound, body) {
		t.Fatal("fit changed frozen request")
	}
	o.Release()
	if _, b, err := f.CopyForFixtureStorage(); b != nil || !errors.Is(err, compactioncontext.ErrManagedMediaWire) {
		t.Fatal("released sources returned a replayable body")
	}
}
