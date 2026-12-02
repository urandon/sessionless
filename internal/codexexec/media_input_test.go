package codexexec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/attachedworkerdaemon"
	"gitcode.com/urandon/sessionless/internal/canonicaloutput"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

const citedMediaAnswer = "  exact λ <answer> & Unicode\ntrailing whitespace  "

// The actual canonical encoder and prepared material feed the original reader.
// This is bounded input/correspondence proof, NOT a durable SEARCH producer,
// current execution permission, native codec or credential/process attestation.
func citedMediaReaderFixture(t *testing.T, media, cited bool) *attachedworkerdaemon.VerifiedAttachedInputV1 {
	t.Helper()
	request, authority := validDriverRequest(t)
	input := preparedOwnerTypedInput(t, request, authority)
	job := input.Job
	job.ContextWindow = &domain.SessionContextWindow{ThroughSequence: 3}
	job.TriggerEventID = "cited-media-current-user"
	priorRun := domain.Run{ID: "prior-cited-media-run", TenantID: job.TenantID, SessionID: job.SessionID, TriggerEventID: request.TriggerEventID, SubscriptionConnectionID: "prior-subscription", Status: domain.RunSucceeded, IdempotencyKey: "prior-cited-media", CreatedAt: driverNow.Add(-time.Minute), UpdatedAt: driverNow, FinishedAt: &driverNow}
	if priorRun.Validate() != nil {
		t.Fatal("valid prior Run DATA")
	}
	manifest := domain.AnswerCitationManifestV1{Schema: domain.AnswerCitationManifestSchemaV1, RunID: priorRun.ID, AttemptID: "prior-cited-media-attempt", Sources: []domain.AnswerCitationSourceV1{}}
	var plan *canonicaloutput.PlanV1
	var err error
	if cited {
		plan, err = canonicaloutput.EncodeCitedCompletionV2(priorRun.ID, job.Limits, ports.ExecutionResult{Summary: citedMediaAnswer}, canonicaloutput.ManifestIDV1(priorRun.ID), manifest, 4096, 256<<10)
	} else {
		plan, err = canonicaloutput.EncodeCompletionV1(priorRun.ID, job.Limits, ports.ExecutionResult{Summary: "legacy exact answer"}, canonicaloutput.ManifestIDV1(priorRun.ID))
	}
	if err != nil {
		t.Fatal("actual canonical producer encoder", err)
	}
	defer plan.Release()
	encoded := plan.Events()[0]
	draft, err := canonicaloutput.PlanEventDraftV1(priorRun, encoded.ID, encoded.Kind, encoded.Payload, driverNow)
	if err != nil {
		t.Fatal(err)
	}
	assistant := domain.SessionEvent{ID: draft.ID, TenantID: priorRun.TenantID, SessionID: priorRun.SessionID, Sequence: 2, Kind: draft.Kind, RunID: &priorRun.ID, IdempotencyKey: draft.IdempotencyKey, Payload: draft.Payload, CreatedAt: draft.CreatedAt}
	prepared := ports.PrepareCanonicalDraftV1(priorRun, draft, encoded.Payload)
	if prepared == nil {
		t.Fatal("canonical producer material was not prepared")
	}
	body, _, err := prepared.CopyForFinalV1(assistant)
	prepared.Release()
	if err != nil {
		t.Fatal("exact immutable canonical material", err)
	}
	proof := &sessioncontext.CanonicalProof{Input: domain.SessionContextInput{TenantID: job.TenantID, SessionID: job.SessionID}}
	first := input.CanonicalContext.Input.Events[0]
	first.RunID = &priorRun.ID
	proof.Input.Events = append(proof.Input.Events, first, assistant)
	proof.EventBodies = append(proof.EventBodies, bytes.Clone(input.CanonicalContext.EventBodies[0]), body)
	current := domain.SessionEvent{ID: job.TriggerEventID, TenantID: job.TenantID, SessionID: job.SessionID, Sequence: 3, Kind: domain.SessionEventUserMessage, AuthorUserID: &job.CredentialOwnerUserID, RunID: &job.RunID, IdempotencyKey: "cited-media-current-key", CreatedAt: driverNow}
	var attachments []sessioncontext.AttachmentRef
	if media {
		for i, item := range []struct {
			name, kind string
			body       []byte
		}{{"source.txt", "text/plain", []byte("original file λ\n")}, {"source.png", "image/png", mediaImageFixture(t, "image/png", 2, 2)}} {
			digest := sha256.Sum256(item.body)
			ref := sessioncontext.AttachmentRef{Name: item.name, MediaType: item.kind, Blob: domain.BlobRef{TenantID: job.TenantID, Key: domain.SessionEventObjectPrefix(job.TenantID, job.SessionID, current.ID) + fmt.Sprintf("attachment-%d", i), Size: int64(len(item.body)), SHA256: hex.EncodeToString(digest[:])}}
			attachments = append(attachments, ref)
			qualified := ref
			qualified.Name = fmt.Sprintf("%020d-%02d-%s", current.Sequence, i+1, ref.Name)
			proof.Attachments = append(proof.Attachments, sessioncontext.AttachmentPayload{AttachmentRef: qualified, Body: item.body})
		}
	}
	userBody, err := json.Marshal(struct {
		Version     uint32                         `json:"version"`
		Text        string                         `json:"text"`
		Attachments []sessioncontext.AttachmentRef `json:"attachments,omitempty"`
	}{1, "current task", attachments})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(userBody)
	current.Payload = domain.BlobRef{TenantID: job.TenantID, Key: domain.SessionEventObjectPrefix(job.TenantID, job.SessionID, current.ID) + "message.json", Size: int64(len(userBody)), SHA256: hex.EncodeToString(digest[:])}
	proof.Input.Events = append(proof.Input.Events, current)
	proof.EventBodies = append(proof.EventBodies, userBody)
	input.CanonicalContext.Clear()
	clear(input.Context)
	input.Job, input.CanonicalContext = job, proof
	refreshCitedMediaContext(t, input)
	a := input.AcceptedAttempt
	identity := attachedworkerdaemon.InvocationIdentity{TenantID: a.TenantID, OwnerUserID: a.OwnerUserID, WorkerID: a.WorkerID, RunID: a.RunID, AttemptID: a.AttemptID, LeaseID: a.LeaseID, FenceToken: a.LeaseGeneration}
	if err := input.ValidateFor(identity); err != nil {
		t.Fatal("same accepted attached scope/material", err)
	}
	return input
}

func refreshCitedMediaContext(t *testing.T, input *attachedworkerdaemon.VerifiedAttachedInputV1) {
	t.Helper()
	var err error
	clear(input.Context)
	input.Context, _, err = sessioncontext.ProjectCanonical(input.Job, input.CanonicalContext, maxInstructionBytes)
	if err != nil {
		t.Fatal("hash-bound canonical media projection", err)
	}
	input.AcceptedAttempt.ContextDigest, err = domain.AttachedWorkerJobContextDigestV1(input.Job, input.Manifest)
	if err != nil {
		t.Fatal(err)
	}
}

func TestMediaCitedCanonicalEncoderReachesAttachedReader(t *testing.T) {
	for _, media := range []bool{false, true} {
		t.Run(fmt.Sprintf("media_%t", media), func(t *testing.T) {
			legacy := citedMediaReaderFixture(t, media, false)
			old, err := prepareMediaInput(legacy)
			if err != nil {
				t.Fatal("unchanged v1 positive", err)
			}
			defer old.clear()
			input := citedMediaReaderFixture(t, media, true)
			before := bytes.Clone(input.Context)
			result, err := prepareMediaInput(input)
			if err != nil || result == nil {
				t.Fatal("actual canonical v2 rejected by attached media reader", err)
			}
			defer result.clear()
			frame, _ := json.Marshal(struct{ Role, Text string }{"assistant", citedMediaAnswer})
			if !bytes.Contains(result.prompt, append(frame, '\n')) || !bytes.Equal(before, input.Context) || strings.Contains(string(result.prompt), "tenants/") {
				t.Fatal("answer whitespace/Unicode or immutable input changed")
			}
			if media {
				if len(result.sources) != 2 || len(old.sources) != 2 || !reflect.DeepEqual(result.sources, old.sources) || result.associationDigest != old.associationDigest || result.sources[1].ImageOrdinal != 1 {
					t.Fatal("original text file/image association changed")
				}
			} else if len(result.sources) != 0 {
				t.Fatal("text input invented attachments")
			}
		})
	}
}

func TestMediaCitedCanonicalReaderDeniesMalformedAndCrossedMaterial(t *testing.T) {
	for _, mode := range []string{"unknown_schema", "extra_field", "wrong_run", "missing_run", "alias", "duplicate", "nul", "projection_mismatch", "input_cap", "tool"} {
		t.Run(mode, func(t *testing.T) {
			input := citedMediaReaderFixture(t, true, true)
			baseline, err := prepareMediaInput(input)
			if err != nil {
				t.Fatal("nonvacuous valid baseline", err)
			}
			baseline.clear()
			body := input.CanonicalContext.EventBodies[1]
			event := &input.CanonicalContext.Input.Events[1]
			switch mode {
			case "unknown_schema":
				body = bytes.Replace(body, []byte(domain.CitedAssistantMessageSchemaV2), []byte("sessionless.assistant-message.v999"), 1)
			case "extra_field":
				body = append([]byte(`{"unexpected":true,`), body[1:]...)
			case "wrong_run":
				other := domain.RunID("other-canonical-run")
				event.RunID = &other
			case "missing_run":
				event.RunID = nil
			case "alias":
				body = bytes.Replace(body, []byte(`"citations":`), []byte(`"CITATIONS":`), 1)
			case "duplicate":
				body = append([]byte(`{"schema":"sessionless.assistant-message.v1",`), body[1:]...)
			case "nul":
				originalSummary, _ := json.Marshal(citedMediaAnswer)
				body = bytes.Replace(body, append([]byte(`"summary":`), originalSummary...), []byte(`"summary":"\u0000"`), 1)
			case "tool":
				event.Kind = domain.SessionEventToolCall
				body = []byte(`{"schema":"sessionless.tool-event.v1","call_id":"bounded-call","tool_name":"bounded-tool","content":{}}`)
			case "projection_mismatch":
				input.Context[0] ^= 1
			case "input_cap":
				input.Job.Limits.MaxInputBytes = 1
			}
			if mode != "projection_mismatch" && mode != "input_cap" {
				if mode != "wrong_run" && mode != "missing_run" && mode != "tool" && bytes.Equal(body, input.CanonicalContext.EventBodies[1]) {
					t.Fatal("vacuous mutation")
				}
				digest := sha256.Sum256(body)
				event.Payload.Size, event.Payload.SHA256 = int64(len(body)), hex.EncodeToString(digest[:])
				input.CanonicalContext.EventBodies[1] = body
				if mode == "missing_run" {
					// The original canonical material guard rejects this before
					// the media-specific v2 dispatch; do not fake an admitted
					// nil-Run proof merely to force a later branch.
					if _, _, err := sessioncontext.ProjectCanonical(input.Job, input.CanonicalContext, maxInstructionBytes); err == nil {
						t.Fatal("missing canonical Run unexpectedly admitted")
					}
					if result, err := prepareMediaInput(input); err == nil || result != nil {
						t.Fatal("missing Run reached media preparation")
					}
					return
				}
				refreshCitedMediaContext(t, input)
			}
			if result, err := prepareMediaInput(input); err == nil || result != nil {
				if result != nil {
					result.clear()
				}
				t.Fatal("invalid/crossed media input was admitted")
			}
		})
	}
}

func mediaImageFixture(t *testing.T, kind string, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.SetNRGBA(x, y, color.NRGBA{R: 240, G: 30, B: 10, A: 255})
		}
	}
	var output bytes.Buffer
	var err error
	if kind == "image/png" {
		err = png.Encode(&output, img)
	} else {
		err = jpeg.Encode(&output, img, &jpeg.Options{Quality: 85})
	}
	if err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

func TestMediaFullImageValidation(t *testing.T) {
	for _, tc := range []struct {
		name, kind    string
		width, height int
	}{
		{"small-png", "image/png", 40, 20}, {"small-jpeg", "image/jpeg", 40, 20}, {"native-resize-required", "image/png", 3000, 1000}, {"maximum-pixels", "image/png", 2000, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := mediaImageFixture(t, tc.kind, tc.width, tc.height)
			original := bytes.Clone(body)
			width, height, err := validateMediaImage(tc.kind, body)
			if err != nil || width != tc.width || height != tc.height || !bytes.Equal(body, original) {
				t.Fatalf("original validation width=%d height=%d err=%v original-mutated=%t", width, height, err, !bytes.Equal(body, original))
			}
		})
	}
}

func pngChunk(kind string, body []byte) []byte {
	result := make([]byte, len(body)+12)
	binary.BigEndian.PutUint32(result, uint32(len(body)))
	copy(result[4:], kind)
	copy(result[8:], body)
	binary.BigEndian.PutUint32(result[len(result)-4:], crc32.ChecksumIEEE(result[4:len(result)-4]))
	return result
}

func TestMediaImageInvalidInput(t *testing.T) {
	pngBody := mediaImageFixture(t, "image/png", 20, 10)
	jpegBody := mediaImageFixture(t, "image/jpeg", 20, 10)
	corrupt := bytes.Clone(pngBody)
	corrupt[20] ^= 1
	animated := append(bytes.Clone(pngBody[:33]), pngChunk("acTL", make([]byte, 8))...)
	animated = append(animated, pngBody[33:]...)
	// A CRC-correct declared image bomb is rejected before full Decode.
	bomb := bytes.Clone(pngBody)
	binary.BigEndian.PutUint32(bomb[16:20], 4_000_001)
	binary.BigEndian.PutUint32(bomb[29:33], crc32.ChecksumIEEE(bomb[12:29]))
	truncated := bytes.Clone(pngBody[:len(pngBody)-12])
	truncated = append(truncated, pngChunk("IEND", nil)...)
	truncated[45] ^= 1
	for _, tc := range []struct {
		name, kind string
		body       []byte
	}{
		{"signature-mismatch", "image/png", jpegBody}, {"signature-mismatch-jpeg", "image/jpeg", pngBody}, {"crc", "image/png", corrupt}, {"animated", "image/png", animated},
		{"dimension-bomb", "image/png", bomb}, {"full-codec-corrupt", "image/png", truncated}, {"png-trailing", "image/png", append(bytes.Clone(pngBody), 0)},
		{"jpeg-trailing", "image/jpeg", append(bytes.Clone(jpegBody), 0)}, {"jpeg-truncated", "image/jpeg", jpegBody[:len(jpegBody)-3]},
		{"unsupported", "image/svg+xml", pngBody}, {"one-byte-compressed-over", "image/png", make([]byte, mediaImageBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := validateMediaImage(tc.kind, tc.body); err == nil {
				t.Fatal("invalid input reached full accepted image")
			}
		})
	}
}

func TestMediaProspectiveJSONFraming(t *testing.T) {
	for _, text := range []string{"ascii", `"quoted"`, "<tag>&\n\t\x00", "кириллица\u2028\u2029"} {
		value := struct {
			Text    string
			Ordinal int
			Empty   string `json:"empty,omitempty"`
		}{Text: text, Ordinal: 2}
		size, ok := mediaJSONSize(reflect.ValueOf(value), 0)
		encoded, err := json.Marshal(value)
		if !ok || err != nil || size != len(encoded) {
			t.Fatalf("prospective size=%d ok=%t actual=%d err=%v", size, ok, len(encoded), err)
		}
	}
	if _, ok := mediaJSONSize(reflect.ValueOf(map[string]string{"unknown": "shape"}), 0); ok {
		t.Fatal("unknown shape estimated")
	}
}

func TestMediaTextValidationPreservesOriginalJSONTokens(t *testing.T) {
	original := []byte(` { "huge": 90071992547409931234567890, "exponent": 1.0000000000000000001e+99 } `)
	if !validMediaText(original) || !json.Valid(original) {
		t.Fatal("valid numeric JSON rejected")
	}
	encoded, err := json.Marshal(struct {
		Content string `json:"content"`
	}{string(original)})
	var decoded struct {
		Content string `json:"content"`
	}
	if err != nil || json.Unmarshal(encoded, &decoded) != nil || decoded.Content != string(original) {
		t.Fatal("original numeric tokens changed")
	}
	for _, text := range [][]byte{{0xff}, []byte("nul\x00"), []byte(strings.Repeat("x", mediaTextBytes+1))} {
		if len(text) <= mediaTextBytes && validMediaText(text) {
			t.Fatalf("invalid text accepted %x", text)
		}
	}
}
