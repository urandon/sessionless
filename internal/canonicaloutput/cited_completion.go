package canonicaloutput

import (
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

// EncodeCitedCompletionV2 encodes already resolved citation DATA. It does not
// select an instruction, authenticate observations or permit publication. The
// original terminal owner must supply its verified manifest and shorter limits
// to this SAME encoder in prospective fit and actual output.
//
// Unlike v1, the decoded answer is preserved exactly: no trimming, fallback,
// citation repair or parsing of model text happens here. Existing tools and
// stable event identities use the original common encoder.
func EncodeCitedCompletionV2(runID domain.RunID, limits domain.ProductLimits, result ports.ExecutionResult, manifestID domain.ArtifactManifestID, citations domain.AnswerCitationManifestV1, finalTextBytes, payloadBytes uint64) (_ *PlanV1, err error) {
	if runID.Validate() != nil || citations.RunID != runID {
		return nil, domain.ValidationError{Field: "answer_citations.run_id", Reason: "must match the output Run"}
	}
	plan, err := encodeCompletionToolEventsV1(runID, limits, result.ToolEvents)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			plan.Release()
		}
	}()
	payload, err := domain.EncodeCitedAssistantMessageV2(domain.CitedAssistantMessageV2{
		Schema: domain.CitedAssistantMessageSchemaV2, Summary: result.Summary,
		ArtifactManifestID: manifestID, Citations: citations,
	}, finalTextBytes, payloadBytes)
	if err != nil {
		return nil, err
	}
	plan.events = append(plan.events, EventV1{
		ID:   domain.SessionEventID(stableID("evt", string(runID), "assistant")),
		Kind: domain.SessionEventAssistantMessage, Payload: payload, DisplayText: result.Summary,
	})
	success = true
	return plan, nil
}
