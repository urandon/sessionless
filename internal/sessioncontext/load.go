package sessioncontext

import (
	"context"

	"gitcode.com/urandon/sessionless/internal/domain"
)

// CanonicalBlobReaderV1 belongs to the original, already admitted source. It
// must return caller-owned bytes for one immutable reference, honor the call
// context, and bound the accepted body by the supplied limit. This loader does not grant
// storage access or substitute for the original lease/scope transaction.
type CanonicalBlobReaderV1 func(context.Context, domain.BlobRef, uint64) ([]byte, error)

// LoadCanonicalV1 reads the exact pinned snapshot and tail and returns the
// canonical history and ordered attachment references without opening media.
// The caller owns history and must clear it. Mutable source buffers are always
// cleared here. A missing/corrupt snapshot is not replaced with older history.
func LoadCanonicalV1(ctx context.Context, job domain.WorkerJob, input domain.SessionContextInput, maxBytes uint64, read CanonicalBlobReaderV1) ([]byte, []AttachmentRef, error) {
	invalid := func(reason string) ([]byte, []AttachmentRef, error) {
		return nil, nil, domain.ValidationError{Field: "worker_context", Reason: reason}
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	limit := min(maxBytes, job.Limits.MaxContextBytes)
	window := job.ContextWindow
	if read == nil || limit == 0 || window == nil || window.Validate() != nil ||
		window.ThroughSequence > job.Limits.EffectiveMaxContextEvents() ||
		uint64(len(input.Events)) != window.ThroughSequence-window.AfterSequence ||
		input.TenantID != job.TenantID || input.SessionID != job.SessionID || input.Validate() != nil {
		return invalid("does not match the admitted scope and window")
	}
	remaining := limit
	if window.SnapshotVersion == nil {
		if input.Snapshot != nil {
			return invalid("unexpected snapshot")
		}
	} else {
		snapshot := input.Snapshot
		if snapshot == nil || snapshot.Version != *window.SnapshotVersion ||
			snapshot.ThroughSequence != window.AfterSequence || snapshot.Payload.Size <= 0 ||
			uint64(snapshot.Payload.Size) > limit || snapshot.UncompressedSize > remaining {
			return invalid("snapshot does not match its pinned immutable reference or byte limit")
		}
		remaining -= snapshot.UncompressedSize
	}
	if n := len(input.Events); n > 0 && input.Events[n-1].ID != job.TriggerEventID {
		return invalid("does not reach the exact admitted trigger boundary")
	}
	// All announced bodies must fit before the first object is opened. The
	// canonical projector independently measures the full JSONL framing.
	for _, event := range input.Events {
		if event.Payload.Size <= 0 || uint64(event.Payload.Size) > remaining {
			return invalid("exceeds the admitted context byte limit")
		}
		remaining -= uint64(event.Payload.Size)
	}
	proof := &CanonicalProof{Input: input}
	defer proof.Clear()
	if input.Snapshot != nil {
		var err error
		proof.SnapshotBytes, err = readCanonicalBlobV1(ctx, input.Snapshot.Payload, read)
		if err != nil {
			return nil, nil, err
		}
	}
	for _, event := range input.Events {
		body, err := readCanonicalBlobV1(ctx, event.Payload, read)
		if err != nil {
			return nil, nil, err
		}
		proof.EventBodies = append(proof.EventBodies, body)
	}
	history, refs, err := ProjectCanonical(job, proof, limit)
	if ctx.Err() != nil {
		clear(history)
		return nil, nil, ctx.Err()
	}
	return history, refs, err
}

func readCanonicalBlobV1(ctx context.Context, ref domain.BlobRef, read CanonicalBlobReaderV1) ([]byte, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	body, err := read(ctx, ref, uint64(ref.Size))
	if err != nil {
		clear(body)
		return nil, err
	}
	if ctx.Err() != nil {
		clear(body)
		return nil, ctx.Err()
	}
	if !matchesBlob(ref, body) {
		clear(body)
		return nil, domain.ValidationError{Field: "worker_context", Reason: "source body does not match its immutable reference"}
	}
	return body, nil
}
