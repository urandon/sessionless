package ydbstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"reflect"
	"time"

	"gitcode.com/urandon/sessionless/internal/canonicaloutput"
	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

// This file implements historical DATA/body checks, not Start permission.
// The lifecycle's custody and prepared-parent guards remain in place until the
// complete SQL postimage/range capture and transactional rejoin are integrated.

type retainedDeletionProducerData struct {
	failure    *localFailureHistoryV1
	terminal   localTerminalHistorySnapshot
	allocation ownedAllocationSnapshots
	burnedAt   time.Time
}

func (p retainedDeletionProducerData) terminalBound() time.Time {
	if p.failure != nil {
		return p.failure.Run.TerminalFailure.CapturedAt
	}
	return p.terminal.Run.TerminalCustody.LocalEvidence.StoppedAt
}

// Original historical producer join. No current Source verifier, active lease
// or publisher is called, and no erased opaque receipt is reconstructed. The
// genuine tagged finalizer seal attests its ORIGINAL physical cleanup checks.
// This join alone is not Session-wide writer coverage or deletion permission.
func readRetainedDeletionProducer(ctx context.Context, q *ownedAuthorityQuery, run domain.Run, anchor domain.SessionEvent) (retainedDeletionProducerData, error) {
	deny := func() (retainedDeletionProducerData, error) {
		return retainedDeletionProducerData{}, q.budget.deny()
	}
	if run.TerminalFailure != nil {
		return readRetainedDeletionFailureProducer(ctx, q, run, anchor)
	}
	v, err := readHistoricalTerminalSnapshot(ctx, q, run, anchor)
	if err != nil || v.Evidence.ValidateForPersistedAuthority(v.Parent.Authority, v.Parent.Reservation) != nil {
		return deny()
	}
	// The historical compact join is not enough for retirement: also validate
	// every original physical parent/admission scalar through their canonical
	// readers, without consulting an expired current Source/profile verifier.
	parent, err := readOwnedAttemptEffectParent(ctx, q, ownedAllocationParentRequest(v.Parent.Reservation))
	if err != nil || parent == nil || !reflect.DeepEqual(*parent, v.Parent) {
		return deny()
	}
	admission, err := readOwnedAdmission(ctx, q, v.Parent.Scope)
	if err != nil || admission == nil || !reflect.DeepEqual(*admission, v.Admission) {
		return deny()
	}
	burned, at, err := readOwnedPreparationBurnObservation(ctx, q, v.Parent)
	if err != nil || !burned {
		return deny()
	}
	allocation, err := readOwnedAllocationSnapshots(ctx, q, v.Parent, v.Admission.Source, at)
	if err != nil || allocation == nil || allocation.original.LocalRuntime == nil || allocation.current.State != domain.RegisteredPreparationRetiredV1 || allocation.current.ValidateTransitionFrom(allocation.original) != nil {
		return deny()
	}
	original, oe := allocation.original.Digest()
	retired, re := allocation.current.Digest()
	e := v.Run.TerminalCustody.LocalEvidence
	if oe != nil || re != nil || string(original) != e.OriginalAllocationDigest || string(retired) != e.RetiredAllocationDigest || !allocation.current.UpdatedAt.Equal(e.RetiredAt) || e.StoppedAt.Before(at) || e.ErasedAt.After(v.Run.UpdatedAt) {
		return deny()
	}
	return retainedDeletionProducerData{terminal: v, allocation: *allocation, burnedAt: at}, nil
}

// retainedDeletionRunRefsData uses ONLY original SQL-owned Run metadata and
// the original deterministic cancellation codec. It does not discover objects
// from blob contents and grants no permission to delete unknown writers.
func retainedDeletionRunRefsData(run domain.Run) ([]domain.BlobRef, error) {
	if run.Validate() != nil {
		return nil, domain.ErrMembershipDenied
	}
	if run.TerminalCustody == nil {
		if run.DerivedContext != nil {
			return nil, domain.ErrMembershipDenied
		}
		return nil, nil
	}
	refs := []domain.BlobRef{run.TerminalCustody.Plan.Capsule}
	if run.DerivedContext != nil {
		for _, plan := range run.DerivedContext.Inventory {
			if plan.Scope != run.TerminalCustody.Plan.Scope {
				return nil, domain.ErrMembershipDenied
			}
			refs = append(refs, plan.Summary, plan.Manifest)
		}
	}
	if run.TerminalFailure != nil {
		return refs, nil
	}
	notice, err := canonicaloutput.EncodeFailureV1(run.ID, true, "cancelled")
	if err != nil {
		return nil, err
	}
	defer clear(notice.Payload)
	draft, err := canonicaloutput.PlanEventDraftV1(run, notice.ID, notice.Kind, notice.Payload, run.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return append(refs, draft.Payload), nil
}

// Each dependency must match its COMPLETE original same-Session SQL owner.
// Maps contain DATA copied from the captured SQL inventory, not blob-discovered
// references or an authorization DTO. Their capture/rejoin is still required.
type retainedDeletionOwnershipData struct {
	tenant  domain.TenantID
	session domain.SessionID
	rows    uint64
	events  map[domain.SessionEventID]domain.SessionEvent
	plans   map[string]domain.DerivedContextPlanV1
	runs    map[domain.RunID]bool
}

func newRetainedDeletionOwnershipData(tenant domain.TenantID, session domain.SessionID) (retainedDeletionOwnershipData, error) {
	if tenant.Validate() != nil || session.Validate() != nil {
		return retainedDeletionOwnershipData{}, domain.ErrMembershipDenied
	}
	return retainedDeletionOwnershipData{tenant: tenant, session: session, events: make(map[domain.SessionEventID]domain.SessionEvent), plans: make(map[string]domain.DerivedContextPlanV1), runs: make(map[domain.RunID]bool)}, nil
}

// Capture can stream one Run at a time. This index retains only bounded exact
// reference/identity DATA, never a slice of every 32-KiB Run payload.
func (v *retainedDeletionOwnershipData) addEvent(event domain.SessionEvent) error {
	if v == nil || v.events == nil || v.rows >= maxSessionDeletionRows || event.Validate() != nil || event.TenantID != v.tenant || event.SessionID != v.session {
		return domain.ErrMembershipDenied
	}
	if _, duplicate := v.events[event.ID]; duplicate {
		return domain.ErrMembershipDenied
	}
	v.events[event.ID] = event
	v.rows++
	return nil
}

func (v *retainedDeletionOwnershipData) addRun(run domain.Run) error {
	if v == nil || v.runs == nil || v.plans == nil || run.Validate() != nil || run.TenantID != v.tenant || run.SessionID != v.session || v.runs[run.ID] || v.rows >= maxSessionDeletionRows {
		return domain.ErrMembershipDenied
	}
	// Charge/validate the entire row before mutating the reference index.
	var plans []domain.DerivedContextPlanV1
	if run.DerivedContext != nil {
		plans = run.DerivedContext.Inventory
	}
	if uint64(len(plans))+1 > maxSessionDeletionRows-v.rows {
		return domain.ErrMembershipDenied
	}
	for _, plan := range plans {
		digest, err := plan.Digest()
		if err != nil {
			return domain.ErrMembershipDenied
		}
		if _, duplicate := v.plans[digest]; duplicate {
			return domain.ErrMembershipDenied
		}
	}
	v.runs[run.ID] = true
	v.rows++
	for _, plan := range plans {
		digest, _ := plan.Digest()
		v.plans[digest] = plan
		v.rows++
	}
	return nil
}

func (v retainedDeletionOwnershipData) contains(dependency *compactioncontext.RetainedV1) bool {
	if dependency == nil || v.events == nil || v.plans == nil {
		return false
	}
	plan := dependency.Plan()
	digest, err := plan.Digest()
	if err != nil || v.plans[digest] != plan {
		return false
	}
	var events []domain.SessionEvent
	var plans []domain.DerivedContextPlanV1
	switch dependency.CodecVersion() {
	case 1:
		events, plans = dependency.DependenciesV1()
	case 2:
		events, plans = dependency.DependenciesV2()
	default:
		return false
	}
	for _, event := range events {
		if !reflect.DeepEqual(v.events[event.ID], event) {
			return false
		}
	}
	for _, parent := range plans {
		digest, err := parent.Digest()
		if err != nil || v.plans[digest] != parent {
			return false
		}
	}
	return true
}

// Bounded exact Open/EOF/Close and hash verification outside SQL. The shared
// logical authority budget is mandatory; a missing or active callback denies
// BEFORE Open. The reader exposes no Put/Delete or prefix-list operation.
func readRetainedDeletionBlob(ctx context.Context, reader SessionDeletionBlobReader, ref domain.BlobRef, limit uint64) ([]byte, error) {
	// F1 retains original ordinary request bodies (the existing 1MiB ceiling).
	// Capsule/summary/canonical callers still pass their unchanged lower limits;
	// this is not a larger capsule or per-logical-call materialization allowance.
	if ctx == nil || reader == nil || ref.Validate() != nil || ref.Size < 0 || uint64(ref.Size) > limit || limit == 0 || limit > 1<<20 || chargeOwnedAuthorityBody(ctx, uint64(ref.Size)+1) != nil {
		return nil, domain.ErrMembershipDenied
	}
	r, err := reader.Open(ctx, ref.TenantID, ref)
	if err != nil {
		if r != nil {
			_ = r.Close()
		}
		return nil, domain.ErrMembershipDenied
	}
	if r == nil {
		return nil, domain.ErrMembershipDenied
	}
	body, readErr := io.ReadAll(io.LimitReader(r, ref.Size+1))
	closeErr := r.Close()
	sum := sha256.Sum256(body)
	if readErr != nil || closeErr != nil || ctx.Err() != nil || int64(len(body)) != ref.Size || hex.EncodeToString(sum[:]) != ref.SHA256 {
		clear(body)
		return nil, domain.ErrMembershipDenied
	}
	return body, nil
}

// Verify actual original capsule, canonical payload and ALL registered pairs.
// No current Source/profile/lease is reopened. This unexported result is DATA,
// not writer-quiescence proof, capture installation, erasure or a delete grant.
// The SQL verifier must first authenticate snapshot including the tagged seal,
// original allocation/burn and complete accounting, then rejoin after this I/O.
func verifyRetainedDeletionBodies(ctx context.Context, reader SessionDeletionBlobReader, snapshot localTerminalHistorySnapshot, ownership retainedDeletionOwnershipData, previous *compactioncontext.RetainedV1) (*compactioncontext.RetainedV1, error) {
	return verifyRetainedDeletionBodiesWithWriter(ctx, reader, snapshot, ownership, previous, nil)
}

func verifyRetainedDeletionBodiesWithWriter(ctx context.Context, reader SessionDeletionBlobReader, snapshot localTerminalHistorySnapshot, ownership retainedDeletionOwnershipData, previous *compactioncontext.RetainedV1, writer *retainedDeletionWriterData) (*compactioncontext.RetainedV1, error) {
	deny := func() (*compactioncontext.RetainedV1, error) { return nil, domain.ErrMembershipDenied }
	run := snapshot.Run
	if run.Validate() != nil || run.Status != domain.RunSucceeded || run.CancellationRequestedAt != nil || run.TerminalCustody == nil || run.TerminalCustody.LocalEvidence == nil || run.TerminalCustody.Correspondence == nil || !isLocalFinalizationMarkerV2(snapshot.Seal) || !reflect.DeepEqual(ownership.events[snapshot.Anchor.ID], snapshot.Anchor) || (previous != nil && !ownership.contains(previous)) {
		return deny()
	}
	body, err := readRetainedDeletionBlob(ctx, reader, run.TerminalCustody.Plan.Capsule, domain.MaxTerminalCapsuleBytesV1)
	if err != nil {
		return deny()
	}
	defer clear(body)
	if chargeOwnedAuthorityBody(ctx, uint64(len(body))) != nil {
		return deny()
	}
	if chargeLocalCitationResolution(ctx, snapshot.Parent.Authority.HarnessBinding.AgentLoopPolicy, min(uint64(len(body)), uint64(384<<10))) != nil {
		return deny()
	}
	if terminalCapsuleSchema(body) == "sessionless.terminal-custody.v2" {
		return verifyRetainedDeletionBodiesV2(ctx, reader, snapshot, ownership, previous, writer, body)
	}
	if terminalCapsuleSchema(body) == "sessionless.terminal-custody.v3" {
		return verifyRetainedDeletionBodiesV3(ctx, reader, snapshot, ownership, previous, writer, body)
	}
	var capsule localRetainedTerminalCapsuleV1
	if decodeOwnedEffectCanonicalJSON(string(body), &capsule) != nil {
		return deny()
	}
	defer func() {
		for i := range capsule.Operations {
			clear(capsule.Operations[i].NormalizedBody)
		}
	}()
	// The trusted deletion path joins the ACTUAL capsule operation chain to
	// every original persisted reservation/observation, not only to its totals.
	if writer != nil && (!reflect.DeepEqual(writer.producer.terminal, snapshot) || !writer.matchesCapsule(capsule)) {
		return deny()
	}
	ops := make([]LocalCompactionOperationV1, len(capsule.Operations))
	for i, item := range capsule.Operations {
		ops[i] = LocalCompactionOperationV1{Reservation: item.Reservation, Observation: item.Observation, Response: item.NormalizedBody}
	}
	if chargeOwnedAuthorityBody(ctx, uint64(len(body))) != nil {
		return deny()
	}
	encoded, err := encodeLocalTerminalCapsule(capsule.Scope, capsule.ProfileDigest, capsule.FrontierDigest, ops, capsule.DerivedContext, capsule.Events, capsule.PublicManifest, domain.MaxTerminalCapsuleBytesV1)
	equal := bytes.Equal(encoded, body)
	clear(encoded)
	if err != nil || !equal {
		return deny()
	}
	payload, err := readRetainedDeletionBlob(ctx, reader, snapshot.Anchor.Payload, domain.MaxTerminalCapsuleBytesV1)
	if err != nil {
		return deny()
	}
	defer clear(payload)
	if validateHistoricalCapsuleData(snapshot, capsule, []sessioncontext.EventPayload{{Event: snapshot.Anchor, Payload: payload}}, nil) != nil {
		return deny()
	}
	return verifyRetainedDeletionDerived(ctx, reader, snapshot, ownership, previous, capsule.ProfileDigest)
}

// V3 success reads the same sealed retained facts and ALL writer rows; it is
// not a current grant lookup, erased-body reconstruction or new query program.
func verifyRetainedDeletionBodiesV3(ctx context.Context, reader SessionDeletionBlobReader, snapshot localTerminalHistorySnapshot, ownership retainedDeletionOwnershipData, previous *compactioncontext.RetainedV1, writer *retainedDeletionWriterData, body []byte) (*compactioncontext.RetainedV1, error) {
	deny := func() (*compactioncontext.RetainedV1, error) { return nil, domain.ErrMembershipDenied }
	capsule, err := decodeLocalTerminalCapsuleV3(body)
	if err != nil {
		return deny()
	}
	defer func() {
		for _, item := range capsule.Operations {
			clear(item.NormalizedBody)
		}
	}()
	if writer != nil {
		if !reflect.DeepEqual(writer.producer.terminal, snapshot) || len(writer.operations) != len(capsule.Operations) || capsule.Accounting.ValidateFor(snapshot.Parent, snapshot.Admission.Source) != nil {
			return deny()
		}
		for i, row := range writer.operations {
			if row.observation == nil || !reflect.DeepEqual(row.reservation, capsule.Operations[i].Reservation) || !reflect.DeepEqual(*row.observation, capsule.Operations[i].Observation) {
				return deny()
			}
		}
	}
	if chargeOwnedAuthorityBody(ctx, uint64(len(body))) != nil {
		return deny()
	}
	byID := make(map[domain.SessionEventID]bool, len(capsule.Events))
	for _, item := range capsule.Events {
		if byID[item.ID] {
			return deny()
		}
		byID[item.ID] = true
	}
	count := 0
	var trigger domain.SessionEvent
	hasTrigger := false
	for id, event := range ownership.events {
		if id == snapshot.Run.TriggerEventID {
			if event.Kind != domain.SessionEventUserMessage || event.RunID == nil || *event.RunID != snapshot.Run.ID {
				return deny()
			}
			// Normal ingress assigns the original user input this RunID too.
			// It is not a capsule output. Retain it for the SAME strict V3
			// correspondence validator below, rather than silently omitting it.
			trigger, hasTrigger = event, true
			continue
		}
		if event.RunID != nil && *event.RunID == snapshot.Run.ID {
			if !byID[id] {
				return deny()
			}
			count++
		}
	}
	if count != len(capsule.Events) {
		return deny()
	}
	records := make([]sessioncontext.EventPayload, 0, len(capsule.Events)+1)
	defer func() {
		for _, record := range records {
			clear(record.Payload)
		}
	}()
	if hasTrigger {
		// Input is not a terminal capsule: use the reader's existing ordinary
		// body ceiling, charged to the SAME logical materialization budget.
		payload, err := readRetainedDeletionBlob(ctx, reader, trigger.Payload, 1<<20)
		if err != nil {
			return deny()
		}
		records = append(records, sessioncontext.EventPayload{Event: trigger, Payload: payload})
	}
	for _, item := range capsule.Events {
		event, found := ownership.events[item.ID]
		if !found || event.Kind != item.Kind || event.Payload != item.Payload || event.IdempotencyKey != item.IdempotencyKey || event.RunID == nil || *event.RunID != snapshot.Run.ID {
			return deny()
		}
		payload, err := readRetainedDeletionBlob(ctx, reader, event.Payload, domain.MaxTerminalCapsuleBytesV1)
		if err != nil {
			return deny()
		}
		records = append(records, sessioncontext.EventPayload{Event: event, Payload: payload})
	}
	if validateHistoricalCapsuleDataV3(snapshot, capsule, records) != nil {
		return deny()
	}
	return verifyRetainedDeletionDerived(ctx, reader, snapshot, ownership, previous, capsule.ProfileDigest)
}

func verifyRetainedDeletionDerived(ctx context.Context, reader SessionDeletionBlobReader, snapshot localTerminalHistorySnapshot, ownership retainedDeletionOwnershipData, previous *compactioncontext.RetainedV1, profileDigest string) (*compactioncontext.RetainedV1, error) {
	deny := func() (*compactioncontext.RetainedV1, error) { return nil, domain.ErrMembershipDenied }
	run := snapshot.Run
	if run.DerivedContext == nil {
		return previous, nil
	}
	policy := snapshot.Parent.Authority.HarnessBinding.AgentLoopPolicy
	if policy == nil || run.DerivedContext.Head == nil {
		return deny()
	}
	for _, plan := range run.DerivedContext.Inventory {
		if plan.Scope != run.TerminalCustody.Plan.Scope {
			return deny()
		}
		summary, err := readRetainedDeletionBlob(ctx, reader, plan.Summary, compactioncontext.MaxRetainedSummaryBytesV1)
		if err != nil {
			return deny()
		}
		manifest, err := readRetainedDeletionBlob(ctx, reader, plan.Manifest, compactioncontext.MaxRetainedManifestBytesV1)
		if err != nil {
			clear(summary)
			return deny()
		}
		// Decoder owns copies plus parsed bounded DATA; precharge before decoding.
		if chargeOwnedAuthorityBody(ctx, 3*uint64(len(summary)+len(manifest))) != nil {
			clear(summary)
			clear(manifest)
			return deny()
		}
		decoded, err := decodeLocalRetainedGeneration(nil, profileDigest, *policy, plan, summary, manifest, previous)
		clear(summary)
		clear(manifest)
		if err != nil || !ownership.contains(decoded) || verifyRetainedDeletionCanonicalProtection(ctx, reader, decoded) != nil {
			return deny()
		}
		previous = decoded
	}
	last, err := previous.Plan().Digest()
	if err != nil || last != run.DerivedContext.Head.PlanDigest {
		return deny()
	}
	return previous, nil
}

// Read the exact Session-owned canonical dependencies before interpreting a
// retained cut for destruction. Old wire DATA cannot self-attest protection.
func verifyRetainedDeletionCanonicalProtection(ctx context.Context, reader SessionDeletionBlobReader, retained *compactioncontext.RetainedV1) error {
	var events []domain.SessionEvent
	switch retained.CodecVersion() {
	case 1:
		events, _ = retained.DependenciesV1()
	case 2:
		events, _ = retained.DependenciesV2()
	default:
		return domain.ErrMembershipDenied
	}
	if len(events) > int(compactioncontext.MaxEventsV1) {
		return domain.ErrMembershipDenied
	}
	var records []sessioncontext.EventPayload
	defer func() {
		for _, record := range records {
			clear(record.Payload)
		}
	}()
	var size uint64
	for _, event := range events {
		if event.Payload.Size <= 0 || uint64(event.Payload.Size) > compactioncontext.MaxBytesV1-size {
			return domain.ErrMembershipDenied
		}
		size += uint64(event.Payload.Size)
		body, err := readRetainedDeletionBlob(ctx, reader, event.Payload, compactioncontext.MaxBytesV1)
		if err != nil {
			return domain.ErrMembershipDenied
		}
		records = append(records, sessioncontext.EventPayload{Event: event, Payload: body})
	}
	// Dependency order is canonical in the retained source; preserve it rather
	// than deriving protection from a map's accidental iteration order.
	return retained.ValidateUnresolvedToolProtection(records)
}
