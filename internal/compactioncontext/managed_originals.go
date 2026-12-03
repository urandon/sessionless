package compactioncontext

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"unicode/utf8"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/mediaoriginal"
)

var ErrManagedOriginals = errors.New("managed attachment originals are unavailable")

// ManagedMediaLimitsV1 is a caller-supplied restriction on the disabled first
// media contract, not model, price, read or execution authority.
type ManagedMediaLimitsV1 struct {
	TextFiles, Images      uint32
	TextBytes, ImageBytes  uint64
	TotalBytes             uint64
	ImageSide, ImagePixels int
	ImageScratchBytes      int
}

func (limits ManagedMediaLimitsV1) valid() bool {
	return limits.TextFiles > 0 && limits.TextFiles <= 2 && limits.Images > 0 && limits.Images <= 2 &&
		limits.TextBytes > 0 && limits.TextBytes <= 16<<10 && limits.ImageBytes > 0 && limits.ImageBytes <= 64<<10 &&
		limits.TotalBytes > 0 && limits.TotalBytes <= 160<<10 &&
		limits.ImageSide > 0 && limits.ImageSide <= 1024 && limits.ImagePixels > 0 && limits.ImagePixels <= 1<<20 &&
		limits.ImageScratchBytes > 0 && limits.ImageScratchBytes <= 24<<20
}

// ManagedOriginalV1 describes one exact envelope ordinal (zero-based). Names
// are display data; they are not source identities or ways to open an object.
type ManagedOriginalV1 struct {
	EventID       domain.SessionEventID
	Sequence      uint64
	Ordinal       uint32
	Artifact      domain.Artifact
	Width, Height int
}

type managedOriginalBody struct {
	source ManagedOriginalV1
	body   []byte
}

// ManagedOriginalsV1 owns bounded, verified DATA only. Copies share the same
// Release lifetime. It cannot establish current authorization, qualify a
// provider modality, or reserve/send a model operation.
type ManagedOriginalsV1 struct{ state *managedOriginalState }

type managedOriginalState struct {
	mu       sync.RWMutex
	lifetime context.Context
	view     *viewState
	identity managedOriginalIdentity
	items    []managedOriginalBody
	released bool
}

type managedOriginalIdentity struct {
	tenant  domain.TenantID
	session domain.SessionID
	owner   domain.UserID
	run     domain.RunID
	attempt domain.AttemptID
}

// ManagedOriginalOpenerV1 is the scoped BlobStore.Open shape. Open must honor
// the lifetime; a returned object's Close must be safe concurrently with Read
// and promptly interrupt a blocked Read. Do not pass an arbitrary stream that
// cannot be closed on cancellation.
type ManagedOriginalOpenerV1 func(context.Context, domain.TenantID, domain.BlobRef) (io.ReadCloser, error)

// CaptureManagedOriginalsV1 requires the original worker's admitted job,
// already-authorized canonical view, and its own bounded attempt lifetime and
// scoped opener (the existing BlobStore.Open shape). The caller must perform
// the original current-source/lease/revocation checks; this reader does not
// grant those checks or provide a way to turn an arbitrary view into authority.
// It preflights the entire selection before opening even the first object.
func (view *ViewV1) CaptureManagedOriginalsV1(
	lifetime context.Context, job domain.WorkerJob, limits ManagedMediaLimitsV1, open ManagedOriginalOpenerV1,
) (*ManagedOriginalsV1, error) {
	if lifetime == nil || lifetime.Err() != nil || view == nil || view.state == nil || open == nil || !limits.valid() {
		return nil, ErrManagedOriginals
	}
	if _, finite := lifetime.Deadline(); !finite {
		return nil, ErrManagedOriginals
	}
	selected, err := view.selectManagedOriginals(lifetime, job, limits)
	if err != nil {
		return nil, err
	}
	state := &managedOriginalState{
		lifetime: lifetime, view: view.state, items: selected,
		identity: managedOriginalIdentity{job.TenantID, job.SessionID, job.CredentialOwnerUserID, job.RunID, job.AttemptID},
	}
	result := &ManagedOriginalsV1{state: state}
	ok := false
	defer func() {
		if !ok {
			result.Release()
		}
	}()
	for i := range state.items {
		if !view.managedLive(lifetime) {
			return nil, ErrManagedOriginals
		}
		item := &state.items[i]
		r := item.source.Artifact
		body, err := readManagedOriginal(lifetime, job.TenantID, r.Blob, open)
		if err != nil {
			return nil, err
		}
		item.body = body
		if !view.managedLive(lifetime) {
			return nil, ErrManagedOriginals
		}
		if r.MediaType == "text/plain" {
			if !utf8.Valid(body) || bytes.IndexByte(body, 0) >= 0 {
				return nil, ErrManagedOriginals
			}
		} else {
			w, h, err := mediaoriginal.InspectImageV1(r.MediaType, body, mediaoriginal.ImageLimitsV1{
				MaxBytes: int(limits.ImageBytes), MaxSide: limits.ImageSide, MaxPixels: limits.ImagePixels,
				MaxScratchBytes: limits.ImageScratchBytes,
			})
			if err != nil {
				return nil, ErrManagedOriginals
			}
			item.source.Width, item.source.Height = w, h
		}
	}
	if !view.managedLive(lifetime) {
		return nil, ErrManagedOriginals
	}
	ok = true
	return result, nil
}

func admitsManagedOriginalJob(job domain.WorkerJob) bool {
	policy := job.HarnessBinding.AgentLoopPolicy
	if job.ContextWindow == nil || job.ContextWindow.Validate() != nil ||
		job.ExecutionPlacementV2.Kind != domain.ExecutionPlacementManaged ||
		job.ExecutionPlacementV2.OwnerUserID != job.CredentialOwnerUserID ||
		job.HarnessBinding.Profile != domain.HarnessExecutionOwnedAgentV2 || policy == nil ||
		policy.Profile != domain.AgentLoopOwnedPublicV1 || policy.InputDataClass != domain.ProviderDataPublicV1 ||
		policy.TenantID != job.TenantID || policy.OwnerUserID != job.CredentialOwnerUserID ||
		policy.RunID != job.RunID || policy.AttemptID != job.AttemptID ||
		job.SubstrateBinding == nil || job.SubstrateBinding.Kind == "" || job.SubstrateBinding.Kind == domain.SubstrateLocalDevelopmentV1 ||
		job.LocalCapacityAssociation != nil || job.CredentialOwnerUserID.Validate() != nil ||
		job.RunID.Validate() != nil || job.AttemptID.Validate() != nil {
		return false
	}
	return true
}

func matchesManagedOriginalTrigger(job domain.WorkerJob, event domain.SessionEvent) bool {
	return job.ContextWindow != nil && event.Sequence == job.ContextWindow.ThroughSequence &&
		event.TenantID == job.TenantID && event.SessionID == job.SessionID && event.ID == job.TriggerEventID &&
		event.Kind == domain.SessionEventUserMessage && event.RunID != nil && *event.RunID == job.RunID &&
		event.AuthorUserID != nil && *event.AuthorUserID == job.CredentialOwnerUserID
}

func (view *ViewV1) selectManagedOriginals(ctx context.Context, job domain.WorkerJob, limits ManagedMediaLimitsV1) ([]managedOriginalBody, error) {
	if !admitsManagedOriginalJob(job) {
		return nil, ErrManagedOriginals
	}
	policy := job.HarnessBinding.AgentLoopPolicy
	allowFile, allowImage := slices.Contains(policy.InputModalities, domain.AgentInputFileV1), slices.Contains(policy.InputModalities, domain.AgentInputImageV1)
	state := view.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	n := len(state.records)
	viewLimit := min(job.Limits.MaxContextBytes, policy.Limits.MaxContextViewBytes)
	if !state.live || n == 0 || uint64(n) != job.ContextWindow.ThroughSequence ||
		uint64(n) > job.Limits.EffectiveMaxContextEvents() || state.bytes > viewLimit {
		return nil, ErrManagedOriginals
	}
	if !matchesManagedOriginalTrigger(job, state.records[n-1].Event) {
		return nil, ErrManagedOriginals
	}
	remaining := min(limits.TotalBytes, viewLimit-state.bytes)
	var textFiles, images uint32
	var result []managedOriginalBody
	for _, record := range state.records {
		if ctx.Err() != nil {
			return nil, ErrManagedOriginals
		}
		if record.Event.Kind != domain.SessionEventUserMessage {
			continue
		}
		refs, ok := canonicalAttachmentRefs(record.Payload)
		if !ok {
			return nil, ErrManagedOriginals
		}
		for ordinal, ref := range refs {
			if uint64(len(result)) >= uint64(job.Limits.MaxArtifacts) || ref.Blob.Size <= 0 ||
				domain.ValidateSessionEventBlob(job.TenantID, job.SessionID, record.Event.ID, ref.Blob) != nil ||
				!take(&remaining, uint64(ref.Blob.Size)) {
				return nil, ErrManagedOriginals
			}
			switch ref.MediaType {
			case "text/plain":
				textFiles++
				if !allowFile || textFiles > limits.TextFiles || uint64(ref.Blob.Size) > limits.TextBytes {
					return nil, ErrManagedOriginals
				}
			case "image/png", "image/jpeg":
				images++
				if !allowImage || images > limits.Images || uint64(ref.Blob.Size) > limits.ImageBytes {
					return nil, ErrManagedOriginals
				}
			default:
				return nil, ErrManagedOriginals
			}
			result = append(result, managedOriginalBody{source: ManagedOriginalV1{
				EventID: record.Event.ID, Sequence: record.Event.Sequence, Ordinal: uint32(ordinal), Artifact: ref,
			}})
		}
	}
	return result, nil
}

func (view *ViewV1) managedLive(ctx context.Context) bool {
	view.state.mu.RLock()
	defer view.state.mu.RUnlock()
	return view.state.live && ctx.Err() == nil
}

func readManagedOriginal(ctx context.Context, tenant domain.TenantID, ref domain.BlobRef, open ManagedOriginalOpenerV1) ([]byte, error) {
	if ctx.Err() != nil {
		return nil, ErrManagedOriginals
	}
	r, err := open(ctx, tenant, ref)
	if err != nil || r == nil {
		if r != nil {
			_ = r.Close()
		}
		return nil, ErrManagedOriginals
	}
	// Either the cancellation callback or this goroutine owns Close, never
	// both. Join a running callback before publishing or clearing material.
	closed := make(chan struct{})
	var closeErr error
	stopClose := context.AfterFunc(ctx, func() {
		closeErr = r.Close()
		close(closed)
	})
	// The descriptor and size have already passed bounded preflight. The one
	// extra byte proves EOF without allocating from the untrusted reader.
	buf := make([]byte, int(ref.Size)+1)
	safe := false
	defer func() {
		if !safe {
			clear(buf)
		}
	}()
	offset := 0
	var eof bool
	for offset < len(buf) && ctx.Err() == nil {
		n, readErr := r.Read(buf[offset:])
		if n < 0 || n > len(buf)-offset {
			break
		}
		offset += n
		if readErr != nil {
			eof = readErr == io.EOF
			break
		}
		if n == 0 {
			break
		}
	}
	if stopClose() {
		closeErr = r.Close()
	} else {
		<-closed
	}
	if !eof || offset != int(ref.Size) || closeErr != nil || ctx.Err() != nil {
		return nil, ErrManagedOriginals
	}
	body := buf[:offset:offset]
	digest := sha256.Sum256(body)
	if hex.EncodeToString(digest[:]) != ref.SHA256 || ctx.Err() != nil {
		return nil, ErrManagedOriginals
	}
	safe = true
	return body, nil
}

// Len distinguishes a valid empty set from unavailable/released material.
func (value *ManagedOriginalsV1) Len() (int, bool) {
	if value == nil || value.state == nil {
		return 0, false
	}
	s := value.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released {
		return 0, false
	}
	s.view.mu.RLock()
	defer s.view.mu.RUnlock()
	if !s.view.live || s.lifetime.Err() != nil {
		return 0, false
	}
	return len(s.items), true
}

// CopyAt returns caller-owned bytes; callers must charge and clear the copy.
// Model requests still need the original final current-authority recheck.
func (value *ManagedOriginalsV1) CopyAt(index int) (ManagedOriginalV1, []byte, error) {
	if value == nil || value.state == nil {
		return ManagedOriginalV1{}, nil, ErrManagedOriginals
	}
	s := value.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released || index < 0 || index >= len(s.items) {
		return ManagedOriginalV1{}, nil, ErrManagedOriginals
	}
	s.view.mu.RLock()
	defer s.view.mu.RUnlock()
	if !s.view.live || s.lifetime.Err() != nil {
		return ManagedOriginalV1{}, nil, ErrManagedOriginals
	}
	item := s.items[index]
	body := bytes.Clone(item.body)
	if s.lifetime.Err() != nil {
		clear(body)
		return ManagedOriginalV1{}, nil, ErrManagedOriginals
	}
	return item.source, body, nil
}

func (value *ManagedOriginalsV1) Release() {
	if value == nil || value.state == nil {
		return
	}
	s := value.state
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.items {
		clear(s.items[i].body)
	}
	s.items, s.lifetime, s.view, s.released = nil, nil, nil, true
	s.identity = managedOriginalIdentity{}
}

func (ManagedOriginalsV1) MarshalJSON() ([]byte, error) { return nil, ErrManagedOriginals }
func (ManagedOriginalsV1) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "ManagedOriginalsV1{content:[redacted]}")
}
