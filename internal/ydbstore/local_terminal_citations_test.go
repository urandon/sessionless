package ydbstore

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
)

func TestLocalTerminalCitationCopiesExactLogicalBudget(t *testing.T) {
	// This is the shared charge used BEFORE serving/replay/deletion resolution;
	// a successful charge is not a retained seal or permission to delete.
	policy := &domain.AgentLoopPolicyV1{InstructionVersion: configuredinference.CitedAnswerInstructionVersionV1}
	const normalized = uint64(12345)
	charge, err := localCitationCopyUpper(policy, normalized)
	if err != nil || charge != 8*normalized+4*domain.AnswerCitationManifestBytesV1 {
		t.Fatal("copy spans changed", charge, err)
	}
	for _, remaining := range []uint64{charge - 1, charge} {
		t.Run(map[bool]string{true: "exact", false: "first_over"}[remaining == charge], func(t *testing.T) {
			ctx, finish := ownedAuthorityCallContext(context.Background())
			defer finish()
			budget := ctx.Value(ownedAuthorityCallContextKey{}).(*ownedAuthorityBudget)
			if chargeOwnedAuthorityBody(ctx, ownedAuthorityMaxBytes-remaining) != nil {
				t.Fatal("preexisting original logical budget")
			}
			before := budget.bytes
			err := chargeLocalCitationResolution(ctx, policy, normalized)
			if remaining == charge {
				if err != nil || budget.bytes != ownedAuthorityMaxBytes {
					t.Fatal("exact remaining capacity denied", err)
				}
			} else if !errors.Is(err, domain.ErrMembershipDenied) || !budget.failed || budget.bytes != before || chargeLocalCitationResolution(ctx, policy, 0) == nil {
				t.Fatal("exhausted budget reopened or refunded", err)
			}
		})
	}
	legacy := &domain.AgentLoopPolicyV1{InstructionVersion: compactioncontext.InstructionVersionV1}
	if n, err := localCitationCopyUpper(legacy, normalized); err != nil || n != 0 || chargeLocalCitationResolution(context.Background(), legacy, normalized) != nil {
		t.Fatal("legacy acquired new copy charge", n, err)
	}
	for _, n := range []uint64{(384 << 10) + 1, math.MaxUint64} {
		if _, err := localCitationCopyUpper(policy, n); err == nil {
			t.Fatal("unbounded copy arithmetic", n)
		}
	}
	if _, err := localCitationCopyUpper(nil, normalized); err == nil {
		t.Fatal("missing policy")
	}
}

func TestLocalTerminalCitationProspectiveUsesExplicitPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, run, ops := terminalPlanV2Fixture(t)
		policy := f.entry.parent.Authority.HarnessBinding.AgentLoopPolicy.Clone()
		policy.InstructionVersion, policy.CompactionPolicyDigest = configuredinference.CitedAnswerInstructionVersionV1, compactioncontext.CitedCompactionPolicyDigestV1()
		scope := ops[0].Reservation.Operation.Scope
		scope.AgentLoopPolicyDigest, _ = policy.Digest()
		for _, search := range []bool{false, true} {
			encoded, extra, err := localProspectiveInstructionCompletion(run, domain.ProductLimits{}, policy, scope, nil, 4096, search)
			if err != nil {
				t.Fatal("valid explicit length DATA", err)
			}
			event := encoded.Events()[0]
			message, err := domain.DecodeCitedAssistantMessageV2(event.Payload, domain.CitedAnswerBytesV1, 256<<10)
			encoded.Release()
			want := uint64(4096 - 3)
			if search {
				want += domain.AnswerCitationManifestBytesV1
			}
			if err != nil || message.Citations.AttemptID != scope.AttemptID || message.Citations.RunID != run.ID || extra != want {
				t.Fatal("different prospective encoder/manifest bound", err)
			}
		}
		policy.CompactionPolicyDigest = compactioncontext.CompactionPolicyDigestV1()
		if plan, _, err := localProspectiveInstructionCompletion(run, domain.ProductLimits{}, policy, scope, nil, 4096, false); err == nil || plan != nil {
			t.Fatal("crossed instruction/bundle accepted")
		}
	})
}
