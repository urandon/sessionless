package canonicaloutput_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/canonicaloutput"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

// This is deliberately caller-created DATA. These encoder tests do not prove
// original operation provenance or substitute for the connected owner resolver.
func citedOutputManifest(t *testing.T) domain.AnswerCitationManifestV1 {
	t.Helper()
	op := domain.AttemptOperationDigestV1(strings.Repeat("a", 64))
	url := "https://example.com/source"
	v := domain.AnswerCitationManifestV1{
		Schema: domain.AnswerCitationManifestSchemaV1, RunID: "run-output", AttemptID: "attempt-output",
		Sources: []domain.AnswerCitationSourceV1{{
			SourceID: domain.WebSearchSourceIDV1(op, 1, url), Rank: 1, URL: url,
			Title: "A <source> & title", OperationDigest: op,
			ObservationDigest: domain.AttemptOperationObservationDigestV1(strings.Repeat("b", 64)),
			ResponseDigest:    strings.Repeat("c", 64), RetrievedAt: time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC),
			ContentKind: domain.AnswerCitationSearchExcerptV1,
		}},
	}
	if err := v.Validate(); err != nil {
		t.Fatal("valid bounded encoder input", err)
	}
	return v
}

func TestCitedCompletionPreservesDecodedAnswerAndOriginalToolWire(t *testing.T) {
	result := outputResult()
	result.Summary = " \nОтвет <&> 🦊\t "
	manifest := citedOutputManifest(t)
	limits := domain.ProductLimits{MaxToolEvents: 2, MaxToolEventBytes: 4096}
	legacy, err := canonicaloutput.EncodeCompletionV1("run-output", limits, result, "manifest-output")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(legacy.Release)
	plan, err := canonicaloutput.EncodeCitedCompletionV2("run-output", limits, result, "manifest-output", manifest, 1024, 8192)
	if err != nil || plan == nil {
		t.Fatal("explicit typed completion", err)
	}
	t.Cleanup(plan.Release)
	events, old := plan.Events(), legacy.Events()
	if len(events) != 3 || len(old) != 3 {
		t.Fatal("complete original tool batch and one assistant required")
	}
	for i := range events {
		if events[i].ID != old[i].ID || events[i].Kind != old[i].Kind {
			t.Errorf("event %d stable identity/order changed", i)
		}
		if i < 2 && (!bytes.Equal(events[i].Payload, old[i].Payload) || events[i].DisplayText != "") {
			t.Errorf("event %d original tool encoding changed", i)
		}
	}
	assistant := events[2]
	v, err := domain.DecodeCitedAssistantMessageV2(assistant.Payload, 1024, 8192)
	if err != nil || v.Summary != result.Summary || assistant.DisplayText != result.Summary || v.ArtifactManifestID != "manifest-output" {
		t.Fatal("decoded answer whitespace/Unicode or typed output changed", err)
	}
	want, err := domain.EncodeAnswerCitationManifestV1(manifest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := domain.EncodeAnswerCitationManifestV1(v.Citations)
	if err != nil || !bytes.Equal(want, got) {
		t.Fatal("manifest facts/order changed", err)
	}
	clear(want)
	clear(got)
	plan.Release()
	for _, event := range events {
		if !bytes.Equal(event.Payload, make([]byte, len(event.Payload))) {
			t.Error("released cited plan retained owned bytes")
		}
	}
	if string(result.ToolEvents[0].Payload) != `{"q":"<x>"}` || result.Summary != " \nОтвет <&> 🦊\t " || manifest.Sources[0].Title != "A <source> & title" {
		t.Error("release changed caller-owned input")
	}
}

func TestCitedCompletionExplicitEmptySourcesAndBounds(t *testing.T) {
	manifest := citedOutputManifest(t)
	manifest.Sources = []domain.AnswerCitationSourceV1{}
	result := ports.ExecutionResult{Summary: " \n "}
	baseline, err := canonicaloutput.EncodeCitedCompletionV2("run-output", domain.ProductLimits{}, result, "manifest-output", manifest, 3, 8192)
	if err != nil {
		t.Fatal("nonempty whitespace answer is not v1 fallback", err)
	}
	t.Cleanup(baseline.Release)
	payload := baseline.Events()[0].Payload
	v, err := domain.DecodeCitedAssistantMessageV2(payload, 3, uint64(len(payload)))
	if err != nil || v.Citations.Sources == nil || len(v.Citations.Sources) != 0 || v.Summary != result.Summary {
		t.Fatal("explicit empty manifest/answer changed", err)
	}
	for _, tc := range []struct {
		name          string
		text, payload uint64
		valid         bool
	}{
		{"exact", 3, uint64(len(payload)), true},
		{"answer_first_over", 2, uint64(len(payload)), false},
		{"payload_first_over", 3, uint64(len(payload) - 1), false},
		{"zero_text", 0, uint64(len(payload)), false},
		{"zero_payload", 3, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := canonicaloutput.EncodeCitedCompletionV2("run-output", domain.ProductLimits{}, result, "manifest-output", manifest, tc.text, tc.payload)
			if !tc.valid {
				if err == nil || plan != nil {
					t.Fatal("shorter admitted limit bypassed")
				}
				return
			}
			if err != nil || plan == nil {
				t.Fatal("exact bound denied", err)
			}
			t.Cleanup(plan.Release)
			if !bytes.Equal(plan.Events()[0].Payload, payload) {
				t.Fatal("bound selection changed canonical bytes")
			}
		})
	}
}

func TestCitedCompletionInvalidDataNeverFallsBack(t *testing.T) {
	for _, name := range []string{"empty_answer", "nul", "invalid_utf8", "foreign_run", "nil_sources", "duplicate_sources", "invalid_manifest", "late_bad_tool", "tool_count"} {
		t.Run(name, func(t *testing.T) {
			manifest := citedOutputManifest(t)
			result := outputResult()
			limits := domain.ProductLimits{MaxToolEvents: 2, MaxToolEventBytes: 4096}
			manifestID := domain.ArtifactManifestID("manifest-output")
			// A valid complete baseline makes every subsequent denial nonvacuous.
			baseline, err := canonicaloutput.EncodeCitedCompletionV2("run-output", limits, result, manifestID, manifest, 1024, 8192)
			if err != nil {
				t.Fatal("valid baseline", err)
			}
			baseline.Release()
			switch name {
			case "empty_answer":
				result.Summary = ""
			case "nul":
				result.Summary = "x\x00y"
			case "invalid_utf8":
				result.Summary = string([]byte{0xff})
			case "foreign_run":
				manifest.RunID = "other-run"
			case "nil_sources":
				manifest.Sources = nil
			case "duplicate_sources":
				manifest.Sources = append(manifest.Sources, manifest.Sources[0])
			case "invalid_manifest":
				manifestID = ""
			case "late_bad_tool":
				result.ToolEvents[1].Payload = []byte(`{"broken":`)
			case "tool_count":
				limits.MaxToolEvents = 1
			}
			plan, err := canonicaloutput.EncodeCitedCompletionV2("run-output", limits, result, manifestID, manifest, 1024, 8192)
			if err == nil || plan != nil {
				t.Fatal("invalid cited data became a canonical success")
			}
		})
	}
}
