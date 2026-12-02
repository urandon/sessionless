package ydbstore

import (
	"context"
	"gitcode.com/urandon/sessionless/internal/canonicaloutput"
	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/sessionmaterial"
)

// Reserve copies prospectively, before the additional cited decoding/encoding.
// Eight input-sized spans cover lexical/typed/sealed reencoding, decoded final
// JSON and selected source strings. Four manifest spans cover validation,
// canonical encoding and enclosing payload copies. The fixed caps make both
// multiplication and addition bounded; these are NOT added allowances.
func localCitationCopyUpper(policy *domain.AgentLoopPolicyV1, normalized uint64) (uint64, error) {
	if policy == nil || normalized > 384<<10 {
		return 0, domain.ErrMembershipDenied
	}
	switch policy.InstructionVersion {
	case compactioncontext.InstructionVersionV1:
		return 0, nil
	case configuredinference.CitedAnswerInstructionVersionV1:
		return 8*normalized + 4*domain.AnswerCitationManifestBytesV1, nil
	default:
		return 0, domain.ErrMembershipDenied
	}
}

func chargeLocalCitationResolution(ctx context.Context, policy *domain.AgentLoopPolicyV1, normalized uint64) error {
	n, err := localCitationCopyUpper(policy, normalized)
	if err != nil || n == 0 {
		return err
	}
	return chargeOwnedAuthorityBody(ctx, n)
}

func (entry *LocalInvocationEntryV1) chargeProspectiveCitationCopies(ctx context.Context, q *ownedAuthorityQuery, ops []LocalCompactionOperationV1, future domain.AttemptOperationV1, followResultBytes uint64) error {
	policy := entry.parent.Authority.HarnessBinding.AgentLoopPolicy
	if policy != nil && policy.InstructionVersion == compactioncontext.InstructionVersionV1 {
		return nil // preserve the original v1 materialization language exactly
	}
	var normalized uint64
	for _, item := range ops {
		n := uint64(len(item.Response))
		if n > (384<<10)-normalized {
			return domain.ErrMembershipDenied
		}
		normalized += n
	}
	for _, n := range []uint64{min(future.ResultBytes, uint64(64<<10)), min(followResultBytes, uint64(64<<10))} {
		if n > (384<<10)-normalized {
			return domain.ErrMembershipDenied
		}
		normalized += n
	}
	n, err := localCitationCopyUpper(policy, normalized)
	if err != nil {
		return err
	}
	return chargeLocalTerminalFit(ctx, q, n)
}

// This dispatch is DATA correspondence only. The mounted original producer or
// retained parent/admission/seal reader supplies the actual immutable policy
// and COMPLETE frontier. Neither JSON shape nor presence of SEARCH selects it.
func encodeLocalInstructionCompletion(run domain.Run, limits domain.ProductLimits, policy domain.AgentLoopPolicyV1, ops []LocalCompactionOperationV1, result ports.ExecutionResult, manifest domain.ArtifactManifestID) (*canonicaloutput.PlanV1, error) {
	if policy.Validate() != nil || len(ops) == 0 {
		return nil, domain.ErrMembershipDenied
	}
	pd, err := policy.Digest()
	scope := ops[0].Reservation.Operation.Scope
	if err != nil || pd != scope.AgentLoopPolicyDigest || policy.Backend.BackendProfileDigest == "" || run.ID != policy.RunID || run.TenantID != policy.TenantID || run.ID != scope.RunID || run.SessionID != scope.SessionID {
		return nil, domain.ErrMembershipDenied
	}
	switch policy.InstructionVersion {
	case compactioncontext.InstructionVersionV1:
		if policy.CompactionPolicyDigest != compactioncontext.CompactionPolicyDigestV1() {
			return nil, domain.ErrMembershipDenied
		}
		return canonicaloutput.EncodeCompletionV1(run.ID, limits, result, manifest)
	case configuredinference.CitedAnswerInstructionVersionV1:
		frontier := make([]compactioncontext.CompletedOperationV1, len(ops))
		for i, item := range ops {
			frontier[i] = compactioncontext.CompletedOperationV1{Reservation: item.Reservation, Observation: item.Observation, Response: item.Response}
		}
		resolved, err := compactioncontext.ResolveCitedAnswerV1(policy, frontier)
		if err != nil {
			return nil, domain.ErrMembershipDenied
		}
		result.Summary = resolved.Answer
		return canonicaloutput.EncodeCitedCompletionV2(run.ID, limits, result, manifest, resolved.Citations, resolved.FinalTextBytes, sessionmaterial.MaxPayloadBytesV1)
	default:
		return nil, domain.ErrMembershipDenied
	}
}

// The SAME real encoder supplies all fixed syntax and event identities. Future
// bytes are LENGTH DATA only: no invented source/result/observation is sealed.
// A quoted answer is bounded by its containing normalized MODEL body. SEARCH
// additionally reserves the entire existing manifest subcap, without truncation
// or adding an allowance to the containing payload/capsule/logical-call budget.
func localProspectiveInstructionCompletion(run domain.Run, product domain.ProductLimits, policy domain.AgentLoopPolicyV1, scope domain.AttemptOperationScopeV1, tools []ports.ExecutionToolEvent, normalizedBytes uint64, search bool) (*canonicaloutput.PlanV1, uint64, error) {
	if policy.Validate() != nil || policy.TenantID != scope.TenantID || policy.OwnerUserID != scope.OwnerUserID || policy.RunID != scope.RunID || policy.AttemptID != scope.AttemptID || run.ID != scope.RunID || run.TenantID != scope.TenantID || run.SessionID != scope.SessionID || normalizedBytes < 3 {
		return nil, 0, domain.ErrMembershipDenied
	}
	digest, err := policy.Digest()
	if err != nil || digest != scope.AgentLoopPolicyDigest {
		return nil, 0, domain.ErrMembershipDenied
	}
	manifest := canonicaloutput.ManifestIDV1(run.ID)
	result := ports.ExecutionResult{Summary: "x", ToolEvents: tools}
	switch policy.InstructionVersion {
	case compactioncontext.InstructionVersionV1:
		if policy.CompactionPolicyDigest != compactioncontext.CompactionPolicyDigestV1() {
			return nil, 0, domain.ErrMembershipDenied
		}
		plan, err := canonicaloutput.EncodeCompletionV1(run.ID, product, result, manifest)
		return plan, normalizedBytes - 3, err
	case configuredinference.CitedAnswerInstructionVersionV1:
		if policy.CompactionPolicyDigest != compactioncontext.CitedCompactionPolicyDigestV1() {
			return nil, 0, domain.ErrMembershipDenied
		}
		citations := domain.AnswerCitationManifestV1{Schema: domain.AnswerCitationManifestSchemaV1, RunID: run.ID, AttemptID: scope.AttemptID, Sources: []domain.AnswerCitationSourceV1{}}
		plan, err := canonicaloutput.EncodeCitedCompletionV2(run.ID, product, result, manifest, citations, domain.CitedAnswerBytesV1, sessionmaterial.MaxPayloadBytesV1)
		extra := normalizedBytes - 3
		if search {
			extra += domain.AnswerCitationManifestBytesV1
		}
		return plan, extra, err
	default:
		return nil, 0, domain.ErrMembershipDenied
	}
}
