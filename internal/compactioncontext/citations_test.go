package compactioncontext_test

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
)

// These are correspondence DATA over the actual normalizers, not a Source,
// durable observation, caller-created authority map or terminal publication.
func citedResolutionFixture(t *testing.T, search, empty bool, ids func(string) []string) (domain.AgentLoopPolicyV1, []compactioncontext.CompletedOperationV1, domain.AnswerCitationSourceV1) {
	t.Helper()
	c, policy, operations, tools, _ := searchContextV3Fixture(t)
	policy.InstructionVersion = configuredinference.CitedAnswerInstructionVersionV1
	policy.CompactionPolicyDigest = compactioncontext.CitedCompactionPolicyDigestV1()
	pd, err := policy.Digest()
	if err != nil {
		t.Fatal(err)
	}
	var previous domain.AttemptOperationObservationDigestV1
	for i := range operations {
		item := &operations[i]
		item.Reservation.Operation.Scope.AgentLoopPolicyDigest = pd
		item.Reservation.Operation.PredecessorObservationDigest = previous
		item.Reservation.OperationDigest, err = item.Reservation.Operation.Digest()
		if err != nil {
			t.Fatal(err)
		}
		item.Observation.OperationDigest = item.Reservation.OperationDigest
		item.Observation.ReservationDigest, err = item.Reservation.Digest()
		if err != nil {
			t.Fatal(err)
		}
		previous, err = item.Observation.Digest()
		if err != nil {
			t.Fatal(err)
		}
	}
	result, err := domain.DecodeWebSearchResultV1(operations[1].Response)
	if err != nil {
		t.Fatal(err)
	}
	result.Scope = operations[1].Reservation.Operation.Scope
	result.OperationDigest = operations[1].Reservation.OperationDigest
	for i := range result.Sources {
		result.Sources[i].SourceID = domain.WebSearchSourceIDV1(result.OperationDigest, result.Sources[i].Rank, result.Sources[i].URL)
	}
	selected := result.Sources[0]
	if empty {
		result.Outcome, result.Sources = "known_empty", []domain.WebSearchSourceV1{}
	}
	operations[1].Response, err = domain.EncodeWebSearchResultV1(result)
	if err != nil {
		t.Fatal(err)
	}
	operations[1].Observation.ResponseDigest = retainedHash(operations[1].Response)
	operations[1].Observation.ResponseBytes = uint64(len(operations[1].Response))
	if result.ValidateForOperation(operations[1].Reservation.Operation) != nil {
		t.Fatal("rebound actual result DATA")
	}
	final := operations[0]
	final.Reservation = final.Reservation.Clone()
	final.Observation = final.Observation.Clone()
	if search {
		final.Reservation.Operation.Sequence = 3
		final.Reservation.Operation.CallID = "final-cited-model"
		final.Reservation.Operation.PredecessorObservationDigest, _ = operations[1].Observation.Digest()
		final.Reservation.ReservedAt = operations[1].Observation.ObservedAt.Add(time.Microsecond)
		final.Reservation.Operation.Deadline = final.Reservation.ReservedAt.Add(time.Second)
		final.Reservation.AggregateDebit, err = operations[1].Reservation.AggregateDebit.Add(final.Reservation.Operation.Debit)
		final.Reservation.ComponentAmounts = operations[1].Reservation.ComponentAmounts
		if err != nil {
			t.Fatal(err)
		}
	}
	frozen, err := configuredinference.FreezeRequestV1(c, c.Limits, configuredinference.RequestV1{Messages: []configuredinference.MessageV1{{Role: configuredinference.RoleUserV1, Text: "Find bounded public information."}}, Tools: tools, MaxOutputTokens: 20})
	if err != nil || !bytes.Equal(frozen.Body(), final.Request) {
		t.Fatal("same original MODEL request DATA", err)
	}
	sourceIDs := []string{}
	if ids != nil {
		sourceIDs = ids(selected.SourceID)
	} else if search && !empty {
		sourceIDs = append(sourceIDs, selected.SourceID)
	}
	candidate, err := json.Marshal(struct {
		Schema string   `json:"schema"`
		Answer string   `json:"answer"`
		IDs    []string `json:"source_ids"`
	}{configuredinference.CitedAnswerSchemaV1, "  exact <answer> & Unicode λ\n ", sourceIDs})
	if err != nil {
		t.Fatal(err)
	}
	defer clear(candidate)
	wire, err := json.Marshal(map[string]any{"model": c.ModelID, "choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": string(candidate)}, "finish_reason": "stop"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer clear(wire)
	final.Response, err = frozen.NormalizeResponseBodyV1(wire, domain.AttemptOperationModelV1, final.Reservation.Operation.ResultBytes)
	if err != nil {
		t.Fatal(err)
	}
	final.Reservation.OperationDigest, _ = final.Reservation.Operation.Digest()
	final.Observation.OperationDigest = final.Reservation.OperationDigest
	final.Observation.ReservationDigest, _ = final.Reservation.Digest()
	final.Observation.ResponseDigest, final.Observation.ResponseBytes = retainedHash(final.Response), uint64(len(final.Response))
	final.Observation.ObservedAt = final.Reservation.ReservedAt.Add(time.Microsecond)
	frontier := []compactioncontext.CompletedOperationV1{final}
	if search {
		frontier = append(operations, final)
	}
	for _, item := range frontier {
		if item.Reservation.Validate() != nil || item.Observation.ValidateForReservation(item.Reservation) != nil {
			t.Fatal("valid rehashed correspondence baseline")
		}
	}
	od, _ := operations[1].Observation.Digest()
	want := domain.AnswerCitationSourceV1{SourceID: selected.SourceID, Rank: selected.Rank, URL: selected.URL, Title: selected.Title, TitleTruncated: selected.TitleTruncated, OperationDigest: result.OperationDigest, ObservationDigest: od, ResponseDigest: operations[1].Observation.ResponseDigest, RetrievedAt: result.RetrievedAt, PublishedAt: selected.PublishedAt, ContentKind: domain.AnswerCitationSearchExcerptV1}
	t.Cleanup(func() {
		for _, item := range frontier {
			clear(item.Request)
			clear(item.Response)
		}
	})
	return policy, frontier, want
}

func TestCitedResolutionExactOriginalFrontier(t *testing.T) {
	for _, mode := range []string{"first_final", "known_empty", "known_results"} {
		t.Run(mode, func(t *testing.T) {
			policy, ops, want := citedResolutionFixture(t, mode != "first_final", mode == "known_empty", nil)
			resolved, err := compactioncontext.ResolveCitedAnswerV1(policy, ops)
			if err != nil || resolved == nil {
				t.Fatal("valid exact frontier", err)
			}
			if resolved.Answer != "  exact <answer> & Unicode λ\n " || resolved.Citations.RunID != policy.RunID || resolved.Citations.AttemptID != policy.AttemptID || resolved.Citations.Validate() != nil {
				t.Fatal("answer normalized or citation scope changed")
			}
			if mode == "known_results" {
				if len(resolved.Citations.Sources) != 1 || !reflect.DeepEqual(resolved.Citations.Sources[0], want) {
					t.Fatal("source lineage/metadata was not exact")
				}
			} else if resolved.Citations.Sources == nil || len(resolved.Citations.Sources) != 0 {
				t.Fatal("uncited answer invented provenance")
			}
		})
	}
}

func TestCitedResolutionRejectsFabricatedForeignOrIncompleteData(t *testing.T) {
	for _, mode := range []string{"fabricated", "duplicate", "foreign_run", "foreign_attempt", "response_digest", "missing_operation", "old_instruction", "wrong_bundle", "failed_search"} {
		t.Run(mode, func(t *testing.T) {
			policy, ops, _ := citedResolutionFixture(t, true, false, nil)
			if baseline, err := compactioncontext.ResolveCitedAnswerV1(policy, ops); err != nil || baseline == nil {
				t.Fatal("nonvacuous baseline", err)
			}
			switch mode {
			case "fabricated":
				policy, ops, _ = citedResolutionFixture(t, true, false, func(string) []string { return []string{"source-" + strings.Repeat("f", 64)} })
			case "duplicate":
				policy, ops, _ = citedResolutionFixture(t, true, false, func(id string) []string { return []string{id, id} })
			case "foreign_run":
				policy.RunID = "foreign-run"
			case "foreign_attempt":
				policy.AttemptID = "foreign-attempt"
			case "response_digest":
				ops[1].Observation.ResponseDigest = strings.Repeat("f", 64)
			case "missing_operation":
				ops = append(ops[:1], ops[2:]...)
			case "old_instruction":
				policy.InstructionVersion = compactioncontext.InstructionVersionV1
			case "wrong_bundle":
				policy.CompactionPolicyDigest = compactioncontext.CompactionPolicyDigestV1()
			case "failed_search":
				ops[1].Observation.Outcome, ops[1].Observation.Reason = domain.AttemptOperationAcceptedOutcomeUnknownV1, domain.AttemptOperationReasonMalformedV1
			}
			if result, err := compactioncontext.ResolveCitedAnswerV1(policy, ops); err == nil || result != nil {
				t.Fatal("invalid source correspondence published an answer")
			}
		})
	}
}
