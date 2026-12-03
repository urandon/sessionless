package compactioncontext

import (
	"context"
	"slices"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

// CaptureManagedCanonicalInputV1 captures the admitted owned worker's
// canonical view and original media in memory. The caller must supply the
// already authorized snapshot from its original lease/source transaction and
// scoped read adapters. This operation grants no current authority, does not
// register a profile or publish a result, and never materializes scratch paths.
//
// The caller owns both results. Release originals, then clear the view.
func CaptureManagedCanonicalInputV1(lifetime context.Context, job domain.WorkerJob, input domain.SessionContextInput,
	limits ManagedMediaLimitsV1, read sessioncontext.CanonicalBlobReaderV1, open ManagedOriginalOpenerV1,
) (*ViewV1, *ManagedOriginalsV1, error) {
	if lifetime == nil || lifetime.Err() != nil || read == nil || open == nil || !limits.valid() || !admitsManagedOriginalJob(job) {
		return nil, nil, ErrManagedOriginals
	}
	if _, finite := lifetime.Deadline(); !finite {
		return nil, nil, ErrManagedOriginals
	}
	policy := job.HarnessBinding.AgentLoopPolicy
	if !slices.Contains(policy.InputModalities, domain.AgentInputFileV1) &&
		!slices.Contains(policy.InputModalities, domain.AgentInputImageV1) {
		return nil, nil, ErrManagedOriginals
	}
	maxBytes := min(job.Limits.MaxContextBytes, policy.Limits.MaxContextViewBytes, MaxBytesV1)
	maxEvents := min(job.Limits.EffectiveMaxContextEvents(), MaxEventsV1)
	if job.ContextWindow.ThroughSequence > maxEvents {
		return nil, nil, ErrManagedOriginals
	}
	// If the trigger is in the tail, its original Run and author are
	// already available as metadata. Reject before opening even the
	// snapshot. Snapshot-only triggers are checked on the decoded view.
	if n := len(input.Events); n > 0 && !matchesManagedOriginalTrigger(job, input.Events[n-1]) {
		return nil, nil, ErrManagedOriginals
	}
	history, _, err := sessioncontext.LoadCanonicalV1(lifetime, job, input, maxBytes, read)
	if err != nil {
		return nil, nil, ErrManagedOriginals
	}
	defer clear(history)
	records, err := sessioncontext.DecodeJSONL(history, job.TenantID, job.SessionID)
	if err != nil {
		return nil, nil, ErrManagedOriginals
	}
	defer clearRecords(records)
	view, err := BuildCanonicalV1(records, maxBytes, maxEvents)
	if err != nil {
		return nil, nil, ErrManagedOriginals
	}
	originals, err := view.CaptureManagedOriginalsV1(lifetime, job, limits, open)
	if err != nil {
		view.Clear()
		return nil, nil, err
	}
	return view, originals, nil
}
