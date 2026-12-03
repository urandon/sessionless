package compactioncontext_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image/color"
	"io"
	"testing"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

func TestManagedHistoryFixtureFreshRunKeepsProtectedOriginals(t *testing.T) {
	const file = "synthetic protected attachment"
	const noticeText = "protected_notice"
	pixel := color.NRGBA{B: 183, A: 255}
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
		view := build(t, records)
		latest := records[len(records)-1].Event
		j := job
		j.RunID, j.AttemptID, j.TriggerEventID = *latest.RunID, attempt, latest.ID
		j.ContextWindow = &domain.SessionContextWindow{ThroughSequence: latest.Sequence}
		j.Limits.MaxContextEvents = 8
		policy := *j.HarnessBinding.AgentLoopPolicy
		policy.RunID, policy.AttemptID = j.RunID, attempt
		j.HarnessBinding.AgentLoopPolicy = &policy
		ctx, _ := managedMediaContext(t)
		got, err := view.CaptureManagedOriginalsV1(ctx, j, managedMediaBudget(), func(_ context.Context, tenant domain.TenantID, ref domain.BlobRef) (io.ReadCloser, error) {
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
	checkBody := func(originals *compactioncontext.ManagedOriginalsV1, r compactioncontext.ManagedMediaFixtureRequestV1, tail string) {
		t.Helper()
		bound, bindErr := compactioncontext.BindManagedMediaHistoryFixtureV1(originals, history, r)
		if bindErr != nil {
			t.Fatal(bindErr)
		}
		frozen, _, body := freezeMedia(t, originals, bound)
		defer frozen.Release()
		defer clear(body)
		if !bytes.Contains(body, []byte("compacted observation")) || !bytes.Contains(body, []byte(noticeText)) ||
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
			!bytes.Contains(wire.Messages[1], []byte("compacted observation")) ||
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
	checkBody(orig, req, "current turn")
	if digest != view.Digest() {
		t.Fatal("compaction changed the canonical view")
	}
	orig.Release()
	view.Clear()

	next := append(append([]sessioncontext.EventPayload(nil), records...),
		canonicalRecord(t, 5, domain.SessionEventUserMessage, "run-fresh", `{"version":1,"text":"fresh run"}`))
	fresh, _, freshReq := capture(next, "attempt-fresh")
	checkBody(fresh, freshReq, "fresh run")
	next[1] = assistantRecord(t, 2, "substituted-run")
	changed, _, changedReq := capture(next, "attempt-fresh")
	if _, err := compactioncontext.BindManagedMediaHistoryFixtureV1(changed, history, changedReq); !errors.Is(err, compactioncontext.ErrManagedMediaHistory) {
		t.Fatal("accepted a fresh view with a different canonical prefix")
	}
}
