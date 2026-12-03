package compactioncontext

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/sessioncontext"
)

var ErrManagedMediaHistory = errors.New("managed media fixture history is unavailable")

// ManagedMediaHistoryFixtureV1 is an OFFLINE view of an accepted structured
// summary and its source coverage. It is not a stored-history version, worker
// authority, or restoration of a previous operation. Live history must use the
// existing authenticated Run head, observation and object-custody protocol.
type ManagedMediaHistoryFixtureV1 struct {
	identity          managedOriginalIdentity
	prefix            string
	count             int
	cut               int
	coverage          []string
	summary           []byte
	inputDigest       string
	operationCoverage []configuredinference.CompactionReferenceV1
	verification      *managedFixtureCompactionVerification
}

// ManagedMediaCompactionFixtureV1 has no serialization or publisher. It
// separates actual eligible canonical units from protected originals before
// any summary input is emitted.
type ManagedMediaCompactionFixtureV1 struct {
	identity          managedOriginalIdentity
	prefix            string
	count             int
	cut               int
	coverage          []string
	references        []configuredinference.CompactionReferenceV1
	input             []byte
	operationCoverage []configuredinference.CompactionReferenceV1
	successor         *managedFixtureCompactionSuccessor
}

type managedMediaSummaryFrame struct {
	SourceID string                  `json:"source_id"`
	Kind     domain.SessionEventKind `json:"kind"`
	Original json.RawMessage         `json:"original"`
}

// PlanManagedMediaCompactionFixtureV1 models a single canonical-history cut.
// In-attempt recompression needs authenticated completed operations as inputs;
// extending the canonical window in this fixture is not a substitute.
func PlanManagedMediaCompactionFixtureV1(originals *ManagedOriginalsV1) (*ManagedMediaCompactionFixtureV1, error) {
	if originals == nil || originals.state == nil {
		return nil, ErrManagedMediaHistory
	}
	s := originals.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released || s.lifetime.Err() != nil {
		return nil, ErrManagedMediaHistory
	}
	v := s.view
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !v.live || len(v.units) < 2 {
		return nil, ErrManagedMediaHistory
	}
	cut := v.units[len(v.units)-1].Start
	if cut <= 0 || cut >= len(v.records) {
		return nil, ErrManagedMediaHistory
	}
	all, err := managedHistorySourceKeys(v)
	if err != nil {
		return nil, err
	}
	prefix, err := managedHistoryPrefixDigest(v.records)
	if err != nil {
		return nil, err
	}
	plan := &ManagedMediaCompactionFixtureV1{identity: s.identity, prefix: prefix, count: len(v.records), cut: cut}
	var fresh []managedMediaSummaryFrame
	remaining := uint64(maxManagedWireBytes)
	for _, unit := range v.units[:len(v.units)-1] {
		if unit.Protected {
			continue
		}
		for i := unit.Start; i < unit.End; i++ {
			k := all[i]
			r := v.records[i]
			plan.coverage = append(plan.coverage, k)
			plan.references = append(plan.references, configuredinference.CompactionReferenceV1{SourceID: k, Kind: configuredinference.CompactionCanonicalReferenceV1})
			if !take(&remaining, uint64(len(r.Payload))) {
				return nil, ErrManagedMediaHistory
			}
			fresh = append(fresh, managedMediaSummaryFrame{k, r.Event.Kind, r.Payload})
		}
	}
	if len(fresh) == 0 || s.lifetime.Err() != nil {
		return nil, ErrManagedMediaHistory
	}
	input, err := json.Marshal(struct {
		Schema   string                     `json:"schema"`
		Eligible []managedMediaSummaryFrame `json:"eligible"`
	}{"sessionless.compaction-input.fixture.v1", fresh})
	if err != nil || len(input) > maxManagedWireBytes || s.lifetime.Err() != nil {
		clear(input)
		return nil, ErrManagedMediaHistory
	}
	plan.input = input
	return plan, nil
}

func managedHistorySourceKeys(view *viewState) ([]string, error) {
	keys := make([]string, 0, len(view.records))
	for _, r := range view.records {
		k, err := CanonicalSourceKeyV1(r.Event)
		if err != nil {
			return nil, ErrManagedMediaHistory
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// Citation keys intentionally omit some event metadata (for example Run ID).
// Bind exact canonical envelopes including correlation metadata, not just
// citation keys. Frame lengths keep the record boundary unambiguous.
func managedHistoryPrefixDigest(records []sessioncontext.EventPayload) (string, error) {
	h := sha256.New()
	_, _ = io.WriteString(h, "sessionless.managed.media.history-prefix.fixture.v1")
	writeUint(h, uint64(len(records)))
	for _, record := range records {
		line, err := sessioncontext.EncodeRecord(record.Event, record.Payload)
		if err != nil {
			return "", ErrManagedMediaHistory
		}
		writeUint(h, uint64(len(line)))
		_, _ = h.Write(line)
		clear(line)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Input returns caller-owned bytes for a controlled summarizer, not any of
// the protected descriptions or payloads. Callers must clear the returned
// copy; Release clears the canonical plan's own bounded input.
func (v *ManagedMediaCompactionFixtureV1) Input() []byte {
	if v == nil {
		return nil
	}
	return bytes.Clone(v.input)
}

func (v *ManagedMediaCompactionFixtureV1) Accept(summary []byte) (*ManagedMediaHistoryFixtureV1, error) {
	if v == nil || v.successor != nil {
		return nil, ErrManagedMediaHistory
	}
	return v.accept(summary)
}

func (v *ManagedMediaCompactionFixtureV1) accept(summary []byte) (*ManagedMediaHistoryFixtureV1, error) {
	if len(v.input) == 0 {
		return nil, ErrManagedMediaHistory
	}
	if _, err := configuredinference.DecodeCompactionSummaryV1(summary, v.references); err != nil {
		return nil, ErrManagedMediaHistory
	}
	return &ManagedMediaHistoryFixtureV1{identity: v.identity, prefix: v.prefix, count: v.count,
		cut: v.cut, coverage: append([]string(nil), v.coverage...), summary: bytes.Clone(summary), inputDigest: managedHistoryDigest(v.input),
		operationCoverage: append([]configuredinference.CompactionReferenceV1(nil), v.operationCoverage...),
	}, nil
}

func (v *ManagedMediaCompactionFixtureV1) Release() {
	if v != nil {
		clear(v.input)
		*v = ManagedMediaCompactionFixtureV1{}
	}
}

func (v *ManagedMediaHistoryFixtureV1) Release() {
	if v != nil {
		clear(v.summary)
		*v = ManagedMediaHistoryFixtureV1{}
	}
}

func (ManagedMediaHistoryFixtureV1) MarshalJSON() ([]byte, error) { return nil, ErrManagedMediaHistory }
func (ManagedMediaHistoryFixtureV1) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "ManagedMediaHistoryFixtureV1{content:[redacted]}")
}
func (ManagedMediaCompactionFixtureV1) MarshalJSON() ([]byte, error) {
	return nil, ErrManagedMediaHistory
}
func (ManagedMediaCompactionFixtureV1) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "ManagedMediaCompactionFixtureV1{content:[redacted]}")
}

// BindManagedMediaHistoryFixtureV1 re-proves retained coverage on the fresh,
// same-session canonical view before allowing a summary to be placed into a
// new request as untrusted DATA. It never restores the old attempt or writes a
// head. It accepts a different Run only with the same original canonical prefix.
func BindManagedMediaHistoryFixtureV1(originals *ManagedOriginalsV1, history *ManagedMediaHistoryFixtureV1, request ManagedMediaFixtureRequestV1) (ManagedMediaFixtureRequestV1, error) {
	deny := func() (ManagedMediaFixtureRequestV1, error) {
		return ManagedMediaFixtureRequestV1{}, ErrManagedMediaHistory
	}
	if originals == nil || originals.state == nil || history == nil || request.history != nil || len(request.Messages) > 1 {
		return deny()
	}
	if len(request.Messages) == 1 {
		system := request.Messages[0]
		if system.Message.Role != configuredinference.RoleSystemV1 || system.Message.Call != nil ||
			system.Message.ToolCallID != "" || system.EventID != "" || system.Sequence != 0 {
			return deny()
		}
	}
	s := originals.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released || s.lifetime.Err() != nil || !s.identity.matches(request.Scope) ||
		s.identity.tenant != history.identity.tenant || s.identity.session != history.identity.session || s.identity.owner != history.identity.owner {
		return deny()
	}
	v := s.view
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !v.live || history.count <= 0 || history.count > len(v.records) {
		return deny()
	}
	prefix, err := managedHistoryPrefixDigest(v.records[:history.count])
	if err != nil || prefix != history.prefix {
		return deny()
	}
	keys, err := managedHistorySourceKeys(v)
	if err != nil {
		return deny()
	}
	var coverage []configuredinference.CompactionReferenceV1
	covered := make(map[int]bool)
	boundary := false
	for _, unit := range v.units {
		if unit.Start == history.cut {
			boundary = true
			break
		}
		if unit.End > history.cut {
			break
		}
		if !unit.Protected {
			for i := unit.Start; i < unit.End; i++ {
				coverage = append(coverage, configuredinference.CompactionReferenceV1{SourceID: keys[i], Kind: configuredinference.CompactionCanonicalReferenceV1})
				covered[i] = true
			}
		}
	}
	if !boundary || len(coverage) != len(history.coverage) {
		return deny()
	}
	for i, ref := range coverage {
		if ref.SourceID != history.coverage[i] {
			return deny()
		}
	}
	if history.verification != nil {
		p := history.verification
		if request.Scope.RunID == p.scope.RunID &&
			(request.Scope != p.scope || request.OperationSequence != p.sequence+1 || request.Predecessor != p.observation) {
			return deny()
		}
	}
	coverage = append(coverage, history.operationCoverage...)
	if _, err := configuredinference.DecodeCompactionSummaryV1(history.summary, coverage); err != nil || s.lifetime.Err() != nil {
		return deny()
	}
	// Derive the entire ordered projection from the authenticated view,
	// retaining protected non-user records as untrusted history, never as
	// runtime instructions or native tool operations. Neither a summary nor
	// a retained non-user record claims a canonical user/media position.
	if len(v.records)-len(covered)+1+len(request.Messages) > int(mediaFixtureToolLimits().Messages) {
		return deny()
	}
	messages := make([]ManagedMediaMessageV1, 0, len(v.records)-len(covered)+1+len(request.Messages))
	messages = append(messages, request.Messages...)
	messages = append(messages, managedUntrustedFixtureFrame("Derived summary, untrusted data: ", history.summary))
	for i, record := range v.records {
		if covered[i] {
			continue
		}
		if record.Event.Kind == domain.SessionEventUserMessage {
			messages = append(messages, ManagedMediaMessageV1{
				Message: configuredinference.MessageV1{Role: configuredinference.RoleUserV1},
				EventID: record.Event.ID, Sequence: record.Event.Sequence,
			})
		} else {
			messages = append(messages, managedUntrustedFixtureFrame("Historical event, untrusted data: ", record.Payload))
		}
	}
	request.Messages = nil
	request.history = &boundManagedMediaFixtureHistory{view: v, scope: request.Scope, messages: messages, summaryDigest: managedHistoryDigest(history.summary)}
	return request, nil
}

func managedUntrustedFixtureFrame(prefix string, body []byte) ManagedMediaMessageV1 {
	return ManagedMediaMessageV1{Message: configuredinference.MessageV1{
		Role: configuredinference.RoleUserV1, Text: prefix + string(body),
	}, historical: true}
}

type boundManagedMediaFixtureHistory struct {
	view          *viewState
	scope         domain.AttemptOperationScopeV1
	messages      []ManagedMediaMessageV1
	summaryDigest string
}
