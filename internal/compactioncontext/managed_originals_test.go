package compactioncontext_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

func managedMediaBudget() compactioncontext.ManagedMediaLimitsV1 {
	return compactioncontext.ManagedMediaLimitsV1{
		TextFiles: 2, Images: 2, TextBytes: 16 << 10, ImageBytes: 64 << 10, TotalBytes: 160 << 10,
		ImageSide: 1024, ImagePixels: 1 << 20, ImageScratchBytes: 24 << 20,
	}
}

func managedMediaContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	return ctx, cancel
}

func managedMediaFixture(t *testing.T, media ...[]mediaFixtureFile) (*compactioncontext.ViewV1, domain.WorkerJob, []domain.Artifact) {
	t.Helper()
	var records []sessioncontext.EventPayload
	var artifacts []domain.Artifact
	for i, files := range media {
		record := canonicalRecord(t, i+1, domain.SessionEventUserMessage, "run", `{"version":1,"text":"fixture task"}`)
		var refs []domain.Artifact
		for j, file := range files {
			optKey := "source-" + strconv.Itoa(j)
			digest := sha256.Sum256(file.body)
			refs = append(refs, domain.Artifact{Name: "same-name", MediaType: file.mime,
				Blob: domain.BlobRef{TenantID: record.Event.TenantID,
					Key:  domain.SessionEventObjectPrefix(record.Event.TenantID, record.Event.SessionID, record.Event.ID) + optKey,
					Size: int64(len(file.body)), SHA256: hex.EncodeToString(digest[:])}})
		}
		raw, err := json.Marshal(struct {
			Version     int               `json:"version"`
			Text        string            `json:"text"`
			Attachments []domain.Artifact `json:"attachments"`
		}{1, "fixture task", refs})
		if err != nil {
			t.Fatal(err)
		}
		replacePayload(&record, string(raw))
		records = append(records, record)
		artifacts = append(artifacts, refs...)
	}
	trigger := records[len(records)-1].Event
	policy := &domain.AgentLoopPolicyV1{
		Profile: domain.AgentLoopOwnedPublicV1, TenantID: trigger.TenantID, OwnerUserID: *trigger.AuthorUserID,
		RunID: *trigger.RunID, AttemptID: "attempt", InputDataClass: domain.ProviderDataPublicV1,
		InputModalities: []domain.AgentInputModalityV1{domain.AgentInputFileV1, domain.AgentInputImageV1, domain.AgentInputTextV1},
		Limits:          domain.AgentLoopLimitsV1{MaxContextViewBytes: compactioncontext.MaxBytesV1},
	}
	job := domain.WorkerJob{
		TenantID: trigger.TenantID, SessionID: trigger.SessionID, RunID: *trigger.RunID, AttemptID: policy.AttemptID,
		TriggerEventID: trigger.ID, CredentialOwnerUserID: *trigger.AuthorUserID,
		ContextWindow:        &domain.SessionContextWindow{ThroughSequence: trigger.Sequence},
		Limits:               domain.ProductLimits{MaxContextBytes: compactioncontext.MaxBytesV1, MaxContextEvents: 4, MaxArtifacts: 4},
		ExecutionPlacementV2: domain.ExecutionPlacementV2{Kind: domain.ExecutionPlacementManaged, OwnerUserID: *trigger.AuthorUserID},
		HarnessBinding:       domain.HarnessBindingV2{Profile: domain.HarnessExecutionOwnedAgentV2, AgentLoopPolicy: policy},
		SubstrateBinding:     &domain.SubstrateBindingV1{Kind: domain.SubstrateDeterministicFixtureV1},
	}
	return build(t, records), job, artifacts
}

type mediaFixtureFile struct {
	mime string
	body []byte
}

func fixtureImage(t *testing.T, mime string, width int, pixel color.NRGBA) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, 1))
	for x := 0; x < width; x++ {
		img.SetNRGBA(x, 0, pixel)
	}
	var b bytes.Buffer
	var err error
	if mime == "image/jpeg" {
		err = jpeg.Encode(&b, img, &jpeg.Options{Quality: 85})
	} else {
		err = png.Encode(&b, img)
	}
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestManagedOriginalsPreserveExactOrderedBytesAndRelease(t *testing.T) {
	red := color.NRGBA{R: 220, A: 255}
	pngFile := mediaFixtureFile{"image/png", fixtureImage(t, "image/png", 2, red)}
	jpegFile := mediaFixtureFile{"image/jpeg", fixtureImage(t, "image/jpeg", 3, color.NRGBA{G: 210, A: 255})}
	textFile := mediaFixtureFile{"text/plain", []byte("example: π\nsecond line")}
	view, job, refs := managedMediaFixture(t, []mediaFixtureFile{textFile, pngFile}, []mediaFixtureFile{jpegFile})
	ctx, _ := managedMediaContext(t)
	files := []mediaFixtureFile{textFile, pngFile, jpegFile}
	var opened []domain.BlobRef
	got, err := view.CaptureManagedOriginalsV1(ctx, job, managedMediaBudget(), func(actual context.Context, tenant domain.TenantID, ref domain.BlobRef) (io.ReadCloser, error) {
		i := len(opened)
		opened = append(opened, ref)
		if actual != ctx || tenant != job.TenantID || i >= len(refs) || ref != refs[i].Blob {
			return nil, errors.New("unexpected source or order")
		}
		return io.NopCloser(bytes.NewReader(files[i].body)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(got.Release)
	if n, ok := got.Len(); n != 3 || !ok {
		t.Fatalf("attachment count=(%d,%v), want (3,true)", n, ok)
	}
	for i, want := range []struct {
		event         domain.SessionEventID
		seq           uint64
		ordinal       uint32
		width, height int
	}{{"event-1", 1, 0, 0, 0}, {"event-1", 1, 1, 2, 1}, {"event-2", 2, 0, 3, 1}} {
		source, body, err := got.CopyAt(i)
		if err != nil || source.EventID != want.event || source.Sequence != want.seq || source.Ordinal != want.ordinal ||
			source.Artifact != refs[i] || source.Width != want.width || source.Height != want.height || !bytes.Equal(body, files[i].body) {
			t.Fatalf("source %d: changed source/bytes, got %+v err=%v", i, source, err)
		}
		if i == 1 {
			decoded, e := png.Decode(bytes.NewReader(body))
			if e != nil || color.NRGBAModel.Convert(decoded.At(0, 0)) != red {
				t.Fatalf("PNG original pixel not available: %v", e)
			}
		}
		clear(body)
		_, second, err := got.CopyAt(i)
		if err != nil || !bytes.Equal(second, files[i].body) {
			t.Fatalf("copy %d aliases original: %v", i, err)
		}
		clear(second)
	}
	if _, err := json.Marshal(*got); err == nil {
		t.Fatal("material could be serialized")
	}
	alias := *got
	got.Release()
	if source, body, err := alias.CopyAt(0); !errors.Is(err, compactioncontext.ErrManagedOriginals) || body != nil || source.EventID != "" {
		t.Fatalf("released alias retained source/body: %+v err=%v", source, err)
	}
}

func TestManagedOriginalsDenyBeforeOpeningAnyObject(t *testing.T) {
	text := mediaFixtureFile{"text/plain", []byte("first")}
	cases := []struct {
		name   string
		mutate func(*domain.WorkerJob, *compactioncontext.ManagedMediaLimitsV1)
		second mediaFixtureFile
	}{
		{name: "foreign tenant", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) { j.TenantID = "other" }, second: text},
		{name: "foreign session", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) { j.SessionID = "other" }, second: text},
		{name: "foreign owner", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) {
			j.CredentialOwnerUserID = "other"
		}, second: text},
		{name: "wrong trigger", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) { j.TriggerEventID = "event-1" }, second: text},
		{name: "wrong attempt", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) { j.AttemptID = "other" }, second: text},
		{name: "local", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) {
			j.SubstrateBinding.Kind = domain.SubstrateLocalDevelopmentV1
		}, second: text},
		{name: "unadmitted data class", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) {
			j.HarnessBinding.AgentLoopPolicy.InputDataClass = ""
		}, second: text},
		{name: "unadmitted file", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) {
			j.HarnessBinding.AgentLoopPolicy.InputModalities = []domain.AgentInputModalityV1{domain.AgentInputTextV1}
		}, second: text},
		{name: "view count", mutate: func(_ *domain.WorkerJob, l *compactioncontext.ManagedMediaLimitsV1) { l.TextFiles = 1 }, second: text},
		{name: "aggregate", mutate: func(_ *domain.WorkerJob, l *compactioncontext.ManagedMediaLimitsV1) { l.TotalBytes = 9 }, second: text},
		{name: "sealed view cap", mutate: func(j *domain.WorkerJob, _ *compactioncontext.ManagedMediaLimitsV1) {
			j.HarnessBinding.AgentLoopPolicy.Limits.MaxContextViewBytes = 1
		}, second: text},
		{name: "unsupported second source", second: mediaFixtureFile{"application/pdf", []byte("synthetic")}},
		{name: "oversized second source", second: mediaFixtureFile{"text/plain", bytes.Repeat([]byte{'a'}, (16<<10)+1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			view, job, _ := managedMediaFixture(t, []mediaFixtureFile{text}, []mediaFixtureFile{c.second})
			budget := managedMediaBudget()
			if c.mutate != nil {
				c.mutate(&job, &budget)
			}
			ctx, _ := managedMediaContext(t)
			opened := 0
			got, err := view.CaptureManagedOriginalsV1(ctx, job, budget, func(context.Context, domain.TenantID, domain.BlobRef) (io.ReadCloser, error) {
				opened++
				return nil, errors.New("unexpected read")
			})
			if got != nil || !errors.Is(err, compactioncontext.ErrManagedOriginals) || opened != 0 {
				t.Fatalf("material=%v err=%v opens=%d, want denial before Open", got, err, opened)
			}
		})
	}
}

type managedMediaRead struct {
	io.Reader
	close func() error
}

func (r managedMediaRead) Close() error { return r.close() }

func TestManagedOriginalsRejectWrongBodiesAndLateReads(t *testing.T) {
	text := mediaFixtureFile{"text/plain", []byte("first")}
	blue := color.NRGBA{B: 200, A: 255}
	cases := []struct {
		name   string
		second mediaFixtureFile
		body   []byte
		after  string
	}{
		{name: "wrong source digest", second: text, body: []byte("other")},
		{name: "short", second: text, body: []byte("firs")},
		{name: "overlong", second: text, body: []byte("first!")},
		{name: "invalid UTF-8", second: mediaFixtureFile{"text/plain", []byte{0xff}}},
		{name: "NUL-containing text", second: mediaFixtureFile{"text/plain", []byte{0}}},
		{name: "wrong MIME", second: mediaFixtureFile{"image/png", fixtureImage(t, "image/jpeg", 2, blue)}},
		{name: "oversized dimensions", second: mediaFixtureFile{"image/png", fixtureImage(t, "image/png", 1025, blue)}},
		{name: "canceled during final read", second: text, after: "cancel"},
		{name: "view released during final read", second: text, after: "release"},
		{name: "close fails", second: text, after: "fail"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			view, job, refs := managedMediaFixture(t, []mediaFixtureFile{text}, []mediaFixtureFile{c.second})
			ctx, cancel := managedMediaContext(t)
			var opened, closed []domain.BlobRef
			got, err := view.CaptureManagedOriginalsV1(ctx, job, managedMediaBudget(), func(_ context.Context, _ domain.TenantID, ref domain.BlobRef) (io.ReadCloser, error) {
				body := text.body
				if ref == refs[1].Blob {
					body = c.second.body
					if c.body != nil {
						body = c.body
					}
				}
				opened = append(opened, ref)
				return managedMediaRead{Reader: bytes.NewReader(body), close: func() error {
					closed = append(closed, ref)
					if ref == refs[1].Blob {
						switch c.after {
						case "cancel":
							cancel()
						case "release":
							view.Clear()
						case "fail":
							return errors.New("synthetic close error")
						}
					}
					return nil
				}}, nil
			})
			if got != nil || !errors.Is(err, compactioncontext.ErrManagedOriginals) ||
				!reflect.DeepEqual(opened, []domain.BlobRef{refs[0].Blob, refs[1].Blob}) || !reflect.DeepEqual(opened, closed) {
				t.Fatalf("got=%v err=%v opens=%d closes=%d; want all-or-nothing denial and closed streams", got, err, len(opened), len(closed))
			}
		})
	}
}

func TestManagedOriginalsPublishedCopiesRespectOriginalLifetime(t *testing.T) {
	text := mediaFixtureFile{"text/plain", []byte("original")}
	view, job, _ := managedMediaFixture(t, []mediaFixtureFile{text})
	ctx, cancel := managedMediaContext(t)
	got, err := view.CaptureManagedOriginalsV1(ctx, job, managedMediaBudget(), func(context.Context, domain.TenantID, domain.BlobRef) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(text.body)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(got.Release)
	cancel()
	if n, ok := got.Len(); n != 0 || ok {
		t.Fatalf("invalidated originals len=(%d,%v)", n, ok)
	}
	if _, body, err := got.CopyAt(0); body != nil || !errors.Is(err, compactioncontext.ErrManagedOriginals) {
		t.Fatalf("canceled original returned bytes or wrong error: body_len=%d err=%v", len(body), err)
	}
}

type blockedManagedRead struct {
	started, unblocked chan struct{}
	unblockOnce        sync.Once
	closes             atomic.Int32
}

func (r *blockedManagedRead) Read([]byte) (int, error) {
	close(r.started)
	<-r.unblocked
	return 0, io.ErrClosedPipe
}

func (r *blockedManagedRead) unblock() {
	r.unblockOnce.Do(func() { close(r.unblocked) })
}

func (r *blockedManagedRead) Close() error {
	r.closes.Add(1)
	r.unblock()
	return nil
}

func TestManagedOriginalsCancelUnblocksReadAndClosesExactlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		view, job, _ := managedMediaFixture(t, []mediaFixtureFile{{"text/plain", []byte("original")}})
		ctx, cancel := managedMediaContext(t)
		reader := &blockedManagedRead{started: make(chan struct{}), unblocked: make(chan struct{})}
		type outcome struct {
			originals *compactioncontext.ManagedOriginalsV1
			err       error
		}
		result := make(chan outcome, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			got, err := view.CaptureManagedOriginalsV1(ctx, job, managedMediaBudget(), func(context.Context, domain.TenantID, domain.BlobRef) (io.ReadCloser, error) {
				return reader, nil
			})
			result <- outcome{got, err}
		}()
		t.Cleanup(func() {
			cancel()
			reader.unblock() // Also release the deliberate block on a regression.
			<-done
		})
		select {
		case <-reader.started:
		case got := <-result:
			t.Fatalf("capture did not reach blocked Read: %v", got.err)
		}
		cancel()
		select {
		case got := <-result:
			if got.originals != nil || !errors.Is(got.err, compactioncontext.ErrManagedOriginals) || reader.closes.Load() != 1 {
				t.Fatalf("originals=%v err=%v closes=%d; want canceled with exactly one close", got.originals, got.err, reader.closes.Load())
			}
		case <-time.After(time.Second):
			t.Fatal("cancellation did not interrupt the blocked object read")
		}
	})
}
