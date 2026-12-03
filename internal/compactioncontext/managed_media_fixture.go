package compactioncontext

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
)

const ManagedMediaWireVersionV1 = "owned_media_chat_completions.v1"
const managedMediaFixtureModel = "sessionless-offline-managed-media-v1"
const managedMediaFixtureFitVersion = "synthetic_text_and_image_hi.v1"
const maxManagedWireBytes = 256 << 10

var ErrManagedMediaWire = errors.New("managed media wire fixture is invalid")
var ErrManagedMediaFit = errors.New("managed media wire fixture does not fit")

// ManagedMediaMessageV1 uses EventID/Sequence to reference original canonical
// user text and attachments. A user message must not supply alternate Text.
// Non-user messages carry the established closed role/call/result shape;
// the eventual runtime must source them from its verified operation history.
type ManagedMediaMessageV1 struct {
	Message    configuredinference.MessageV1
	EventID    domain.SessionEventID
	Sequence   uint64
	historical bool
}

// ManagedMediaFixtureBudgetV1 is synthetic DATA only. Spent is copied from
// the attempt's existing cumulative debit projection. The renderer does not
// mutate it, reserve anything, or treat a receipt as a dispatch capability.
type ManagedMediaFixtureBudgetV1 struct {
	WireBytes, ResultReserve                                        uint64
	InputTokens, OutputTokens, WindowTokens                         uint64
	AggregateInputTokens, AggregateOutputTokens, AggregateBodyBytes uint64
	ModelCalls                                                      uint64
	Spent                                                           domain.AttemptOperationDebitV1
}

func (b ManagedMediaFixtureBudgetV1) valid() bool {
	return b.WireBytes > 0 && b.WireBytes <= maxManagedWireBytes &&
		b.ResultReserve > 0 && b.ResultReserve <= 64<<10 &&
		b.InputTokens > 0 && b.InputTokens <= 32768 && b.OutputTokens > 0 && b.OutputTokens <= 2048 &&
		b.WindowTokens > 0 && b.WindowTokens <= 32768+2048 &&
		b.AggregateInputTokens > 0 && b.AggregateInputTokens <= 131072 &&
		b.AggregateOutputTokens > 0 && b.AggregateOutputTokens <= 16384 &&
		b.AggregateBodyBytes > 0 && b.AggregateBodyBytes <= 1<<20 &&
		b.ModelCalls > 0 && b.ModelCalls <= 8
}

type ManagedMediaFixtureRequestV1 struct {
	Scope             domain.AttemptOperationScopeV1
	OperationSequence uint64
	Predecessor       domain.AttemptOperationObservationDigestV1
	Messages          []ManagedMediaMessageV1
	Tools             []configuredinference.ToolV1
	Budget            ManagedMediaFixtureBudgetV1
	history           *boundManagedMediaFixtureHistory
}

// ManagedMediaFixtureReceiptV1 exposes no bytes, object keys or provider
// selection. BodyDigest interoperates with the existing attempt body store;
// BindingDigest also commits the ordinal mapping and fixture fit identity.
type ManagedMediaFixtureReceiptV1 struct {
	WireVersion, FitVersion                 string
	BodyDigest, SourceDigest, BindingDigest string
	WireBytes, ResultReserve                uint64
	InputTokens, ImageTokens, OutputTokens  uint64
}

// FrozenManagedMediaFixtureV1 cannot substitute for a live transport request.
// The fixed synthetic model and token fixture intentionally have no endpoint,
// credential, gate, or provider qualification. Ordinary copies share Release.
type FrozenManagedMediaFixtureV1 struct{ state *managedMediaFixtureState }

type managedMediaFixtureState struct {
	mu                   sync.Mutex
	original             *managedOriginalState
	scope                domain.AttemptOperationScopeV1
	sequence             uint64
	predecessor          domain.AttemptOperationObservationDigestV1
	receipt              ManagedMediaFixtureReceiptV1
	body                 []byte
	historySummaryDigest string
}

func FreezeManagedMediaFixtureV1(originals *ManagedOriginalsV1, request ManagedMediaFixtureRequestV1) (*FrozenManagedMediaFixtureV1, error) {
	if originals == nil || originals.state == nil || request.Scope.Validate() != nil ||
		request.OperationSequence == 0 || request.OperationSequence > 12 || !request.Budget.valid() ||
		request.Budget.Spent.Operations != request.OperationSequence-1 ||
		request.Budget.Spent.ModelCalls > request.Budget.Spent.Operations ||
		(request.OperationSequence == 1 && request.Predecessor != "") ||
		(request.OperationSequence > 1 && request.Predecessor.Validate() != nil) {
		return nil, ErrManagedMediaWire
	}
	s := originals.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.released || s.lifetime.Err() != nil || !s.identity.matches(request.Scope) {
		return nil, ErrManagedMediaWire
	}
	s.view.mu.RLock()
	defer s.view.mu.RUnlock()
	if !s.view.live {
		return nil, ErrManagedMediaWire
	}
	if request.history != nil {
		if request.history.view != s.view || request.history.scope != request.Scope || len(request.Messages) != 0 {
			return nil, ErrManagedMediaHistory
		}
		request.Messages = request.history.messages
	}
	plan, sourceDigest, imageTokens, err := prepareMediaFixturePlan(s, request)
	if err != nil {
		return nil, err
	}
	b := request.Budget
	wireLimit := b.WireBytes
	if b.Spent.BodyBytes > b.AggregateBodyBytes || b.ResultReserve >= b.AggregateBodyBytes-b.Spent.BodyBytes {
		return nil, ErrManagedMediaFit
	}
	wireLimit = min(wireLimit, b.AggregateBodyBytes-b.Spent.BodyBytes-b.ResultReserve)
	count := mediaWireWriter{limit: int(wireLimit)}
	emitMediaFixtureWire(&count, plan)
	if count.err {
		return nil, ErrManagedMediaFit
	}
	// The named fixture charges escaped non-image bytes, per-message/tool
	// framing and a fixed patch formula. It is not a real tokenizer.
	input := uint64(count.pos-count.encodedImageBytes) + 4*uint64(len(plan.messages)) + 16*uint64(len(plan.tools)) + imageTokens
	wire := uint64(count.pos)
	a, err := b.Spent.Add(domain.AttemptOperationDebitV1{
		Operations: 1, ModelCalls: 1, InputTokens: input, OutputTokens: b.OutputTokens,
		BodyBytes: wire + b.ResultReserve,
	})
	if err != nil || input > b.InputTokens || input+b.OutputTokens > b.WindowTokens ||
		a.InputTokens > b.AggregateInputTokens || a.OutputTokens > b.AggregateOutputTokens ||
		a.ModelCalls > b.ModelCalls || a.BodyBytes > b.AggregateBodyBytes {
		return nil, ErrManagedMediaFit
	}
	if s.lifetime.Err() != nil {
		return nil, ErrManagedMediaWire
	}
	body := make([]byte, count.pos)
	emit := mediaWireWriter{output: body, limit: count.pos}
	emitMediaFixtureWire(&emit, plan)
	if emit.err || emit.pos != count.pos || emit.encodedImageBytes != count.encodedImageBytes ||
		!json.Valid(body) || s.lifetime.Err() != nil {
		clear(body)
		return nil, ErrManagedMediaWire
	}
	sum := sha256.Sum256(body)
	receipt := ManagedMediaFixtureReceiptV1{
		WireVersion: ManagedMediaWireVersionV1, FitVersion: managedMediaFixtureFitVersion,
		BodyDigest: hex.EncodeToString(sum[:]), SourceDigest: sourceDigest,
		WireBytes: wire, ResultReserve: b.ResultReserve, InputTokens: input, ImageTokens: imageTokens, OutputTokens: b.OutputTokens,
	}
	// A receipt is per exact physical attempt identity and operation number.
	binding, err := json.Marshal(struct {
		Scope       domain.AttemptOperationScopeV1
		Sequence    uint64
		Predecessor domain.AttemptOperationObservationDigestV1
		Receipt     ManagedMediaFixtureReceiptV1
	}{request.Scope, request.OperationSequence, request.Predecessor, receipt})
	if err != nil {
		clear(body)
		return nil, ErrManagedMediaWire
	}
	bindingHash := sha256.New()
	_, _ = io.WriteString(bindingHash, "sessionless.managed.fixture.binding.v1\x00")
	bindingHash.Write(binding)
	clear(binding)
	receipt.BindingDigest = hex.EncodeToString(bindingHash.Sum(nil))
	state := &managedMediaFixtureState{
		original: s, scope: request.Scope, sequence: request.OperationSequence, predecessor: request.Predecessor,
		receipt: receipt, body: body,
	}
	if request.history != nil {
		state.historySummaryDigest = request.history.summaryDigest
	}
	return &FrozenManagedMediaFixtureV1{state: state}, nil
}

func (v managedOriginalIdentity) matches(scope domain.AttemptOperationScopeV1) bool {
	return v.tenant == scope.TenantID && v.session == scope.SessionID && v.owner == scope.OwnerUserID &&
		v.run == scope.RunID && v.attempt == scope.AttemptID
}

func mediaFixtureToolLimits() domain.ConfiguredInferenceLimitsV1 {
	return domain.ConfiguredInferenceLimitsV1{
		RequestBytes: maxManagedWireBytes, ResponseBytes: 64 << 10, ResponseHeaderBytes: 16 << 10,
		JSONDepth: 24, JSONMembers: 128, Choices: 1, ToolCalls: 1, ToolNameBytes: 128, ToolCallIDBytes: 128,
		ToolArgumentsBytes: 4 << 10, FinalTextBytes: 64 << 10, Messages: 64, Tools: 16,
		MaxInputTokens: 32768, MaxOutputTokens: 2048, OperationTimeout: 10 * time.Second, CleanupTimeout: 5 * time.Second,
	}
}

func mediaFixtureString(value string, limit int, allowEmpty bool) bool {
	return (len(value) != 0 || allowEmpty) && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

func prepareMediaFixturePlan(s *managedOriginalState, r ManagedMediaFixtureRequestV1) (mediaWirePlan, string, uint64, error) {
	bad := func() (mediaWirePlan, string, uint64, error) { return mediaWirePlan{}, "", 0, ErrManagedMediaWire }
	limits := mediaFixtureToolLimits()
	if len(r.Messages) == 0 || uint64(len(r.Messages)) > limits.Messages || uint64(len(r.Tools)) > limits.Tools {
		return bad()
	}
	catalog := make(map[string][]byte, len(r.Tools))
	catalogBudget := uint64(maxManagedWireBytes)
	for _, t := range r.Tools {
		if !mediaFixtureString(t.Name, int(limits.ToolNameBytes), false) ||
			!mediaFixtureString(t.Description, maxManagedWireBytes, true) ||
			catalog[t.Name] != nil || !take(&catalogBudget, uint64(len(t.Name)+len(t.Description))) ||
			!take(&catalogBudget, uint64(len(t.Parameters))) ||
			configuredinference.ValidateToolSchemaV1(t.Parameters, limits) != nil {
			return bad()
		}
		catalog[t.Name] = t.Parameters
	}
	plan := mediaWirePlan{messages: make([]mediaWireMessage, 0, len(r.Messages)), tools: r.Tools, items: s.items, output: r.Budget.OutputTokens}
	var pending string
	var fromRecord, sourceIndex int
	var imageTokens uint64
	ids := make(map[string]bool)
	inputSource := sha256.New()
	_, _ = io.WriteString(inputSource, "sessionless.managed.media.source-mapping.v1\x00")
	_, _ = io.WriteString(inputSource, s.view.digest)
	writeUint(inputSource, uint64(len(s.items)))
	for msgIndex, wrapped := range r.Messages {
		m := wrapped.Message
		if s.lifetime.Err() != nil || !mediaFixtureString(m.Text, maxManagedWireBytes, true) ||
			(pending != "" && m.Role != configuredinference.RoleToolV1) ||
			(m.Role != configuredinference.RoleUserV1 && (wrapped.EventID != "" || wrapped.Sequence != 0)) {
			return bad()
		}
		first := sourceIndex
		if wrapped.historical {
			if r.history == nil || pending != "" || m.Role != configuredinference.RoleUserV1 ||
				m.Text == "" || m.Call != nil || m.ToolCallID != "" || wrapped.EventID != "" || wrapped.Sequence != 0 {
				return bad()
			}
			plan.messages = append(plan.messages, mediaWireMessage{message: m, first: first, last: first})
			continue
		}
		switch m.Role {
		case configuredinference.RoleUserV1:
			if m.Text != "" || m.Call != nil || m.ToolCallID != "" {
				return bad()
			}
			for fromRecord < len(s.view.records) && s.view.records[fromRecord].Event.Kind != domain.SessionEventUserMessage {
				fromRecord++
			}
			if fromRecord == len(s.view.records) {
				return bad()
			}
			record := s.view.records[fromRecord]
			fromRecord++
			if record.Event.ID != wrapped.EventID || record.Event.Sequence != wrapped.Sequence {
				return bad()
			}
			var user struct{ Text string }
			if json.Unmarshal(record.Payload, &user) != nil || !mediaFixtureString(user.Text, maxManagedWireBytes, true) {
				return bad()
			}
			m.Text = user.Text
			for sourceIndex < len(s.items) && s.items[sourceIndex].source.EventID == wrapped.EventID {
				item := s.items[sourceIndex].source
				if item.Sequence != wrapped.Sequence || item.Ordinal != uint32(sourceIndex-first) {
					return bad()
				}
				sourceIndex++
				writeUint(inputSource, uint64(msgIndex))
				writeUint(inputSource, uint64(sourceIndex-first))
				if err := appendMediaFixtureSource(inputSource, item); err != nil {
					return bad()
				}
				if item.Artifact.MediaType != "text/plain" {
					if item.Width <= 0 || item.Width > 1024 || item.Height <= 0 || item.Height > 1024 {
						return bad()
					}
					imageTokens += uint64(2 * ((item.Width + 31) / 32) * ((item.Height + 31) / 32))
				}
			}
			if m.Text == "" && first == sourceIndex {
				return bad()
			}
		case configuredinference.RoleSystemV1:
			if msgIndex != 0 || m.Text == "" || m.Call != nil || m.ToolCallID != "" {
				return bad()
			}
		case configuredinference.RoleAssistantV1:
			if m.ToolCallID != "" || (m.Call == nil && m.Text == "") {
				return bad()
			}
			if c := m.Call; c != nil {
				if m.Text != "" || !mediaFixtureString(c.ID, int(limits.ToolCallIDBytes), false) ||
					!mediaFixtureString(c.Name, int(limits.ToolNameBytes), false) || ids[c.ID] || catalog[c.Name] == nil ||
					configuredinference.ValidateToolArgumentsV1(catalog[c.Name], c.Arguments, limits) != nil {
					return bad()
				}
				ids[c.ID], pending = true, c.ID
			}
		case configuredinference.RoleToolV1:
			if pending == "" || m.Call != nil || m.ToolCallID != pending || len(m.Text) > 64<<10 {
				return bad()
			}
			pending = ""
		default:
			return bad()
		}
		plan.messages = append(plan.messages, mediaWireMessage{message: m, first: first, last: sourceIndex})
	}
	for fromRecord < len(s.view.records) {
		if s.view.records[fromRecord].Event.Kind == domain.SessionEventUserMessage {
			return bad()
		}
		fromRecord++
	}
	if pending != "" || sourceIndex != len(s.items) {
		return bad()
	}
	return plan, hex.EncodeToString(inputSource.Sum(nil)), imageTokens, nil
}

func appendMediaFixtureSource(w io.Writer, item ManagedOriginalV1) error {
	encoded, err := json.Marshal(item)
	if err != nil {
		return err
	}
	defer clear(encoded)
	writeUint(w, uint64(len(encoded)))
	_, err = w.Write(encoded)
	return err
}

// CopyForFixtureStorage returns caller-owned bytes for staging in the original
// attempt body store. Hold no copy beyond that check and clear it after use.
func (v *FrozenManagedMediaFixtureV1) CopyForFixtureStorage() (ManagedMediaFixtureReceiptV1, []byte, error) {
	return v.copyFor(nil)
}

// CopyForFixtureOperation confirms that the existing operation claims this
// exact frozen body and debit. It does NOT validate the operation's current
// authority or allow a retry; the fixture verifies those outside this codec.
func (v *FrozenManagedMediaFixtureV1) CopyForFixtureOperation(op domain.AttemptOperationV1) (ManagedMediaFixtureReceiptV1, []byte, error) {
	return v.copyFor(&op)
}

func (v *FrozenManagedMediaFixtureV1) copyFor(op *domain.AttemptOperationV1) (ManagedMediaFixtureReceiptV1, []byte, error) {
	deny := func() (ManagedMediaFixtureReceiptV1, []byte, error) {
		return ManagedMediaFixtureReceiptV1{}, nil, ErrManagedMediaWire
	}
	if v == nil || v.state == nil {
		return deny()
	}
	s := v.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.original == nil {
		return deny()
	}
	orig := s.original
	orig.mu.RLock()
	defer orig.mu.RUnlock()
	if orig.released || orig.lifetime.Err() != nil {
		return deny()
	}
	orig.view.mu.RLock()
	defer orig.view.mu.RUnlock()
	if !orig.view.live {
		return deny()
	}
	r := s.receipt
	if op != nil && (op.Validate() != nil || op.Scope != s.scope || op.Sequence != s.sequence ||
		op.PredecessorObservationDigest != s.predecessor ||
		op.Kind != domain.AttemptOperationModelV1 || op.RequestDigest != r.BodyDigest || op.RequestBytes != r.WireBytes ||
		op.ResultBytes != r.ResultReserve || op.Debit.BodyBytes != r.WireBytes+r.ResultReserve ||
		op.Debit.InputTokens != r.InputTokens || op.Debit.OutputTokens != r.OutputTokens) {
		return deny()
	}
	body := bytes.Clone(s.body)
	if orig.lifetime.Err() != nil {
		clear(body)
		return deny()
	}
	return r, body, nil
}

func (v *FrozenManagedMediaFixtureV1) Release() {
	if v == nil || v.state == nil {
		return
	}
	s := v.state
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.body)
	s.body, s.original = nil, nil
	s.scope, s.sequence, s.receipt = domain.AttemptOperationScopeV1{}, 0, ManagedMediaFixtureReceiptV1{}
	s.predecessor = ""
	s.historySummaryDigest = ""
}

func (FrozenManagedMediaFixtureV1) MarshalJSON() ([]byte, error) { return nil, ErrManagedMediaWire }
func (FrozenManagedMediaFixtureV1) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "FrozenManagedMediaFixtureV1{content:[redacted]}")
}
