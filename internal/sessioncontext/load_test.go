package sessioncontext

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
)

func TestLoadCanonicalV1ReadsOnlyExactPinnedSource(t *testing.T) {
	const tenant, session = "load-tenant", "load-session"
	owner := domain.UserID("load-owner")
	payload := []byte(`{"version":1,"text":"exact canonical read"}`)
	digest := sha256.Sum256(payload)
	event := func(id domain.SessionEventID, seq uint64) domain.SessionEvent {
		return domain.SessionEvent{ID: id, TenantID: tenant, SessionID: session, Sequence: seq, Kind: domain.SessionEventUserMessage,
			IdempotencyKey: domain.IdempotencyKey(id), CreatedAt: time.Unix(int64(seq), 0).UTC(), AuthorUserID: &owner,
			Payload: domain.BlobRef{TenantID: tenant, Key: domain.SessionEventObjectPrefix(tenant, session, id) + "payload.json",
				Size: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])}}
	}
	first, tail := event("load-first", 1), event("load-tail", 2)
	compressed, historyFirst, err := EncodeSnapshot([]EventPayload{{Event: first, Payload: payload}})
	if err != nil {
		t.Fatal(err)
	}
	wireTail, err := EncodeRecord(tail, payload)
	if err != nil {
		t.Fatal(err)
	}
	expected := append(bytes.Clone(historyFirst), wireTail...)
	hash := sha256.Sum256(compressed)
	version := uint64(4)
	snapshot := domain.SessionSnapshot{ID: "load-snapshot", TenantID: tenant, SessionID: session, Version: version,
		FormatVersion: 1, Compression: "zstd", ThroughSequence: 1, EventCount: 1,
		UncompressedSize: uint64(len(historyFirst)), CreatedAt: time.Unix(2, 0).UTC(),
		Payload: domain.BlobRef{TenantID: tenant, Key: domain.SessionSnapshotObjectKey(tenant, session, version),
			Size: int64(len(compressed)), SHA256: hex.EncodeToString(hash[:])}}
	limits := domain.ProductLimits{MaxContextBytes: 1 << 20, MaxContextEvents: 4, MaxArtifacts: 1}
	job := domain.WorkerJob{TenantID: tenant, SessionID: session, TriggerEventID: tail.ID, Limits: limits,
		ContextWindow: &domain.SessionContextWindow{SnapshotVersion: &version, AfterSequence: 1, ThroughSequence: 2}}
	input := domain.SessionContextInput{TenantID: tenant, SessionID: session, Snapshot: &snapshot, Events: []domain.SessionEvent{tail}}

	tests := []struct {
		name                          string
		mutate                        func(*domain.WorkerJob, *domain.SessionContextInput) uint64
		readError, corrupt, cancelled bool
		wantReads                     int
	}{
		{name: "exact", wantReads: 2},
		{name: "wrong-snapshot", mutate: func(j *domain.WorkerJob, _ *domain.SessionContextInput) uint64 {
			other := version - 1
			window := *j.ContextWindow
			window.SnapshotVersion = &other
			j.ContextWindow = &window
			return limits.MaxContextBytes
		}},
		{name: "wrong-owner-window", mutate: func(j *domain.WorkerJob, _ *domain.SessionContextInput) uint64 {
			j.TenantID = "another-tenant"
			return limits.MaxContextBytes
		}},
		{name: "missing-tail", mutate: func(_ *domain.WorkerJob, in *domain.SessionContextInput) uint64 {
			in.Events = nil
			return limits.MaxContextBytes
		}},
		{name: "combined-source-limit", mutate: func(_ *domain.WorkerJob, _ *domain.SessionContextInput) uint64 {
			return snapshot.UncompressedSize + uint64(tail.Payload.Size) - 1
		}},
		{name: "corrupt-snapshot", corrupt: true, wantReads: 1},
		{name: "buffer-on-callback-error", readError: true, wantReads: 1},
		{name: "cancelled-after-read", cancelled: true, wantReads: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			j, in, limit := job, input, limits.MaxContextBytes
			if tt.mutate != nil {
				limit = tt.mutate(&j, &in)
			}
			var copies [][]byte
			got, refs, err := LoadCanonicalV1(ctx, j, in, limit, func(_ context.Context, ref domain.BlobRef, cap uint64) ([]byte, error) {
				if cap != uint64(ref.Size) {
					t.Fatalf("inexact read cap got %d want %d", cap, ref.Size)
				}
				var source []byte
				switch ref {
				case snapshot.Payload:
					source = compressed
				case tail.Payload:
					source = payload
				default:
					t.Fatal("unexpected object opened")
				}
				body := bytes.Clone(source)
				copies = append(copies, body)
				if tt.cancelled {
					cancel()
				}
				if tt.corrupt {
					body[0] ^= 1
				}
				if tt.readError {
					return body, errors.New("synthetic read failure")
				}
				return body, nil
			})
			defer clear(got)
			if len(copies) != tt.wantReads {
				t.Fatalf("size/scope preflight opens=%d want %d (error=%v)", len(copies), tt.wantReads, err)
			}
			for _, body := range copies {
				if !bytes.Equal(body, make([]byte, len(body))) {
					t.Fatal("owned source bytes were not relinquished")
				}
			}
			if tt.name == "exact" {
				if err != nil || !bytes.Equal(got, expected) || len(refs) != 0 {
					t.Fatalf("exact snapshot/tail projection failed: %v", err)
				}
			} else if err == nil || got != nil || refs != nil {
				t.Fatal("invalid source produced a partial canonical result")
			}
		})
	}
}
