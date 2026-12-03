package compactioncontext

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

type managedFixtureCompactionVerification struct {
	scope       domain.AttemptOperationScopeV1
	sequence    uint64
	observation domain.AttemptOperationObservationDigestV1
}

type managedFixtureCompactionSuccessor struct {
	scope      domain.AttemptOperationScopeV1
	prefixKeys [3]string
}

func managedHistoryDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func clearManagedHistoryOperations(operations []CompletedOperationV1) {
	for i := range operations {
		clear(operations[i].Request)
		clear(operations[i].Response)
	}
}

// PlanManagedMediaRecompactionFixtureV1 advances one offline generation on an
// unchanged canonical view. The complete prefix is the known first compaction
// and one now-closed synthetic model/tool pair. The fixed fixture shape is not
// a supported production transcript format or an alternate live planner.
func PlanManagedMediaRecompactionFixtureV1(ctx context.Context, originals *ManagedOriginalsV1, prior *ManagedMediaHistoryFixtureV1,
	afterFirst *FrozenManagedMediaFixtureV1, scope domain.AttemptOperationScopeV1,
	proofs []ports.AuthenticatedAttemptOperationObservationV1, verifier ManagedHistoryFixtureObservationVerifierV1, bodies ports.AttemptOperationBodyStoreV1,
) (*ManagedMediaCompactionFixtureV1, error) {
	if prior == nil || prior.verification != nil || len(prior.operationCoverage) != 0 ||
		!prior.identity.matches(scope) || afterFirst == nil || afterFirst.state == nil || len(proofs) != 3 {
		return nil, ErrManagedMediaHistory
	}
	base, err := PlanManagedMediaCompactionFixtureV1(originals)
	if err != nil {
		return nil, err
	}
	defer base.Release()
	if base.prefix != prior.prefix || base.count != prior.count || base.cut != prior.cut ||
		managedHistoryDigest(base.input) != prior.inputDigest {
		return nil, ErrManagedMediaHistory
	}
	ops, err := ReadManagedHistoryFixtureOperationsV1(ctx, scope, proofs, verifier, bodies)
	if err != nil {
		return nil, err
	}
	defer clearManagedHistoryOperations(ops)
	first, model, tool := ops[0], ops[1], ops[2]
	if first.Reservation.Operation.Kind != domain.AttemptOperationCompactionV1 ||
		first.Observation.Reason != domain.AttemptOperationReasonNoneV1 ||
		first.Reservation.Operation.RequestDigest != prior.inputDigest ||
		!bytes.Equal(first.Response, prior.summary) || uint64(len(first.Response)) > first.Reservation.Operation.SummaryBytes ||
		model.Reservation.Operation.Kind != domain.AttemptOperationModelV1 ||
		model.Observation.Reason != domain.AttemptOperationReasonNoneV1 ||
		tool.Reservation.Operation.Kind != domain.AttemptOperationMCPToolV1 ||
		tool.Observation.Reason != domain.AttemptOperationReasonNoneV1 {
		return nil, ErrManagedMediaHistory
	}
	afterFirst.state.mu.Lock()
	correctHistory := afterFirst.state.original == originals.state &&
		afterFirst.state.historySummaryDigest == managedHistoryDigest(prior.summary)
	afterFirst.state.mu.Unlock()
	_, rendered, err := afterFirst.CopyForFixtureOperation(model.Reservation.Operation)
	defer clear(rendered)
	if !correctHistory || err != nil || !bytes.Equal(rendered, model.Request) ||
		!managedFixtureClosedToolPair(model, tool) {
		return nil, ErrManagedMediaHistory
	}
	var keys [3]string
	for i, op := range ops {
		keys[i], err = OperationSourceKeyV1(op.Reservation, op.Observation)
		if err != nil {
			return nil, ErrManagedMediaHistory
		}
	}
	references := []configuredinference.CompactionReferenceV1{
		{SourceID: keys[1], Kind: configuredinference.CompactionOperationReferenceV1},
		{SourceID: keys[2], Kind: configuredinference.CompactionOperationReferenceV1},
	}
	// Input carries only the prior derived summary and this complete new unit.
	// The first compaction operation itself is not a new coverage source.
	input, err := json.Marshal(struct {
		Schema   string                     `json:"schema"`
		Previous json.RawMessage            `json:"previous"`
		Eligible []managedMediaSummaryFrame `json:"eligible"`
	}{
		"sessionless.compaction-input.fixture.v1", prior.summary, []managedMediaSummaryFrame{
			{keys[1], domain.SessionEventToolCall, model.Response},
			{keys[2], domain.SessionEventToolResult, tool.Response},
		},
	})
	if err != nil || len(input) > maxManagedWireBytes || ctx.Err() != nil {
		clear(input)
		return nil, ErrManagedMediaHistory
	}
	s := originals.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released || s.lifetime.Err() != nil || ctx.Err() != nil {
		clear(input)
		return nil, ErrManagedMediaHistory
	}
	s.view.mu.RLock()
	defer s.view.mu.RUnlock()
	if !s.view.live || s.lifetime.Err() != nil || ctx.Err() != nil {
		clear(input)
		return nil, ErrManagedMediaHistory
	}
	return &ManagedMediaCompactionFixtureV1{
		identity: base.identity, prefix: base.prefix, count: base.count, cut: base.cut,
		coverage: append([]string(nil), base.coverage...), input: input,
		references:        append(append([]configuredinference.CompactionReferenceV1(nil), base.references...), references...),
		operationCoverage: references, successor: &managedFixtureCompactionSuccessor{scope: scope, prefixKeys: keys},
	}, nil
}

// AcceptCompletedSuccessor requires the exact second input and result from
// original operation custody; a caller-authored summary cannot stand in for
// the second compaction. Read-back still conveys DATA, not a retained head.
func (v *ManagedMediaCompactionFixtureV1) AcceptCompletedSuccessor(ctx context.Context,
	proofs []ports.AuthenticatedAttemptOperationObservationV1, verifier ManagedHistoryFixtureObservationVerifierV1, bodies ports.AttemptOperationBodyStoreV1,
) (*ManagedMediaHistoryFixtureV1, error) {
	if v == nil || v.successor == nil || len(proofs) != len(v.successor.prefixKeys)+1 {
		return nil, ErrManagedMediaHistory
	}
	ops, err := ReadManagedHistoryFixtureOperationsV1(ctx, v.successor.scope, proofs, verifier, bodies)
	if err != nil {
		return nil, err
	}
	defer clearManagedHistoryOperations(ops)
	for i, want := range v.successor.prefixKeys {
		key, e := OperationSourceKeyV1(ops[i].Reservation, ops[i].Observation)
		if e != nil || key != want {
			return nil, ErrManagedMediaHistory
		}
	}
	done := ops[len(ops)-1]
	if done.Reservation.Operation.Kind != domain.AttemptOperationCompactionV1 ||
		done.Observation.Reason != domain.AttemptOperationReasonNoneV1 || !bytes.Equal(done.Request, v.input) ||
		uint64(len(done.Response)) > done.Reservation.Operation.SummaryBytes {
		return nil, ErrManagedMediaHistory
	}
	history, err := v.accept(done.Response)
	if err != nil {
		return nil, err
	}
	digest, err := done.Observation.Digest()
	if err != nil || ctx.Err() != nil {
		history.Release()
		return nil, ErrManagedMediaHistory
	}
	history.verification = &managedFixtureCompactionVerification{scope: v.successor.scope, sequence: done.Reservation.Operation.Sequence, observation: digest}
	return history, nil
}

// The controlled fixture deliberately has one simple call/result format. Match
// the exact call name, arguments and ID to the frozen catalog and paired tool.
// The real runtime instead interprets its normalized provider and MCP records.
func managedFixtureClosedToolPair(model, tool CompletedOperationV1) bool {
	if !json.Valid(tool.Response) || len(model.Response) > 8<<10 || len(tool.Response) > 64<<10 {
		return false
	}
	var call struct {
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	defer func() { clear(call.Arguments) }()
	if json.Unmarshal(model.Response, &call) != nil {
		return false
	}
	canonical, err := json.Marshal(call)
	defer clear(canonical)
	op := tool.Reservation.Operation
	limits := mediaFixtureToolLimits()
	if err != nil || !bytes.Equal(canonical, model.Response) || !bytes.Equal(call.Arguments, tool.Request) ||
		op.CallID != call.ID || op.ArgumentsDigest != managedHistoryDigest(call.Arguments) ||
		!mediaFixtureString(call.Name, int(limits.ToolNameBytes), false) ||
		!mediaFixtureString(call.ID, int(limits.ToolCallIDBytes), false) {
		return false
	}
	var request struct {
		Tools []struct {
			Function struct {
				Name       string
				Parameters json.RawMessage
			}
		}
	}
	defer func() {
		for i := range request.Tools {
			clear(request.Tools[i].Function.Parameters)
		}
	}()
	if json.Unmarshal(model.Request, &request) != nil {
		return false
	}
	for _, entry := range request.Tools {
		if entry.Function.Name == call.Name {
			return configuredinference.ValidateToolArgumentsV1(entry.Function.Parameters, call.Arguments, limits) == nil
		}
	}
	return false
}
