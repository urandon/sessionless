package compactioncontext

import (
	"encoding/json"

	"gitcode.com/urandon/sessionless/internal/canonicaloutput"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

// CitedAnswerResolutionV1 is derived correspondence DATA, never a source or
// publication capability. FinalTextBytes is the original sealed MODEL limit.
type CitedAnswerResolutionV1 struct {
	Answer         string
	Citations      domain.AnswerCitationManifestV1
	FinalTextBytes uint64
}

func historicalPolicyMatches(policy domain.AgentLoopPolicyV1, scope domain.AttemptOperationScopeV1) bool {
	if policy.Validate() != nil || policy.TenantID != scope.TenantID || policy.OwnerUserID != scope.OwnerUserID || policy.RunID != scope.RunID || policy.AttemptID != scope.AttemptID {
		return false
	}
	digest, err := policy.Digest()
	_, _, bundleErr := instructionBundleV1(policy)
	return err == nil && bundleErr == nil && digest == scope.AgentLoopPolicyDigest
}

// Only the authenticated historical reader supplies this policy/frontier. No
// active profile or current grant is recovered to interpret immutable output.
func historicalCompletion(policy domain.AgentLoopPolicyV1, operations []HistoricalOperationV1, text string, tools []ports.ExecutionToolEvent) (*canonicaloutput.PlanV1, error) {
	if len(operations) == 0 || !historicalPolicyMatches(policy, operations[0].Reservation.Operation.Scope) {
		return nil, ErrCanonical
	}
	limits := domain.ProductLimits{MaxToolEvents: 8, MaxToolEventBytes: MaxBytesV1}
	result := ports.ExecutionResult{Summary: text, ToolEvents: tools}
	manifest := canonicaloutput.ManifestIDV1(policy.RunID)
	if policy.InstructionVersion == InstructionVersionV1 {
		return canonicaloutput.EncodeCompletionV1(policy.RunID, limits, result, manifest)
	}
	frontier := make([]CompletedOperationV1, len(operations))
	for i, item := range operations {
		frontier[i] = CompletedOperationV1{Reservation: item.Reservation, Observation: item.Observation, Response: item.Normalized}
	}
	resolved, err := ResolveCitedAnswerV1(policy, frontier)
	if err != nil {
		return nil, err
	}
	result.Summary = resolved.Answer
	return canonicaloutput.EncodeCitedCompletionV2(policy.RunID, limits, result, manifest, resolved.Citations, resolved.FinalTextBytes, MaxBytesV1)
}

// ResolveCitedAnswerV1 validates bounded correspondence DATA only. Its serving
// caller must supply the COMPLETE original authenticated frontier; a caller map,
// structurally valid policy or these results are never publication authority.
// Historical callers instead authenticate the original parent/capsule/seal.
// No current grant, erased request, page fetch or operation replay is performed.
func ResolveCitedAnswerV1(policy domain.AgentLoopPolicyV1, operations []CompletedOperationV1) (*CitedAnswerResolutionV1, error) {
	deny := func() (*CitedAnswerResolutionV1, error) {
		return nil, ErrCanonical
	}
	if policy.Validate() != nil || policy.InstructionVersion != configuredinference.CitedAnswerInstructionVersionV1 || len(operations) == 0 || len(operations) > 12 {
		return deny()
	}
	if _, _, err := instructionBundleV1(policy); err != nil {
		return deny()
	}
	pd, err := policy.Digest()
	scope := operations[0].Reservation.Operation.Scope
	if err != nil || scope.Validate() != nil || scope.AgentLoopPolicyDigest != pd || scope.TenantID != policy.TenantID || scope.OwnerUserID != policy.OwnerUserID || scope.RunID != policy.RunID || scope.AttemptID != policy.AttemptID {
		return deny()
	}
	eligible := make(map[string]domain.AnswerCitationSourceV1, domain.AnswerCitationSourcesV1)
	var total uint64
	for i, item := range operations {
		r, o := item.Reservation, item.Observation
		if r.Validate() != nil || o.ValidateForReservation(r) != nil || r.Operation.Scope != scope || r.Operation.Sequence != uint64(i+1) || o.Usage.ExceedsReservation(r.Operation.Debit) || len(item.Response) > 64<<10 || uint64(len(item.Response)) > (384<<10)-total || uint64(len(item.Response)) != o.ResponseBytes || len(item.Response) > 0 && retainedDigest(item.Response) != o.ResponseDigest || i > 0 && r.Operation.ValidatePredecessor(operations[i-1].Reservation, operations[i-1].Observation) != nil {
			return deny()
		}
		total += uint64(len(item.Response))
		if r.Operation.Kind != domain.AttemptOperationWebSearchV1 || o.Outcome != domain.AttemptOperationCompletedV1 || o.Reason != domain.AttemptOperationReasonNoneV1 {
			continue
		}
		result, err := domain.DecodeWebSearchResultV1(item.Response)
		if err != nil || result.ValidateForOperation(r.Operation) != nil || r.Operation.ToolGrantDigest != policy.WebSearchGrantDigest || result.RetrievedAt.Before(r.ReservedAt) || result.RetrievedAt.After(o.ObservedAt) {
			return deny()
		}
		if result.Outcome != "known_results" {
			continue
		}
		observation, err := o.Digest()
		if err != nil {
			return deny()
		}
		for _, source := range result.Sources {
			if _, duplicate := eligible[source.SourceID]; duplicate || len(eligible) >= domain.AnswerCitationSourcesV1 {
				return deny()
			}
			entry := domain.AnswerCitationSourceV1{SourceID: source.SourceID, Rank: source.Rank, URL: source.URL, Title: source.Title, TitleTruncated: source.TitleTruncated,
				OperationDigest: r.OperationDigest, ObservationDigest: observation, ResponseDigest: o.ResponseDigest, RetrievedAt: result.RetrievedAt,
				ContentKind: domain.AnswerCitationSearchExcerptV1}
			if source.PublishedAt != nil {
				at := *source.PublishedAt
				entry.PublishedAt = &at
			}
			eligible[source.SourceID] = entry
		}
	}
	last := operations[len(operations)-1]
	if last.Reservation.Operation.Kind != domain.AttemptOperationModelV1 {
		return deny()
	}
	final, err := configuredinference.DecodeSealedRetainedResponseV2(policy.Backend.BackendProfileDigest, last.Reservation, last.Observation, last.Response)
	if err != nil || final.Stop != configuredinference.StopFinalV1 || final.Call != nil {
		if final.Call != nil {
			clear(final.Call.Arguments)
		}
		return deny()
	}
	// This field is read ONLY after the complete bounded normalized envelope
	// passed the strict canonical sealed decoder above (including profile,
	// request, raw hash/length, usage and limits). No new JSON acceptance arm.
	var sealed struct {
		Limits domain.ConfiguredInferenceLimitsV1 `json:"limits"`
	}
	if json.Unmarshal(last.Response, &sealed) != nil || sealed.Limits.Validate() != nil {
		return deny()
	}
	limit := min(sealed.Limits.FinalTextBytes, uint64(domain.CitedAnswerBytesV1))
	candidate, err := configuredinference.DecodeCitedAnswerV1([]byte(final.Text), limit)
	if err != nil {
		return deny()
	}
	manifest := domain.AnswerCitationManifestV1{Schema: domain.AnswerCitationManifestSchemaV1, RunID: scope.RunID, AttemptID: scope.AttemptID, Sources: []domain.AnswerCitationSourceV1{}}
	for _, id := range candidate.SourceIDs() {
		source, found := eligible[id]
		if !found {
			return deny()
		}
		manifest.Sources = append(manifest.Sources, source)
	}
	if manifest.Validate() != nil {
		return deny()
	}
	return &CitedAnswerResolutionV1{Answer: candidate.Answer(), Citations: manifest, FinalTextBytes: limit}, nil
}
