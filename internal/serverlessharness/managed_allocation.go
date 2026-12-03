package serverlessharness

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
)

// ManagedAllocationObservationV1 is the bounded report from the installed
// platform supervisor. A structurally matching image or an in-process fixture
// cannot assert a managed allocation. Signatures never authorize a model send.
type ManagedAllocationObservationV1 struct {
	Allocation   domain.PreparedAllocationV2
	AllocationID string
	ObservedAt   time.Time
	ExpiresAt    time.Time
	Signature    []byte
}

// ManagedAllocationObserverV1 observes an existing isolated boundary selected
// by trusted composition. The adapter does not expose a caller-selected URL,
// launcher, credential, provider, or allocation retry. This interface is not
// a claim that a real platform observer is installed.
type ManagedAllocationObserverV1 interface {
	ObserveManagedAllocation(context.Context, domain.ServerlessInvocationAuthorityV1, domain.AttemptEffectReservationV1, [32]byte) (ManagedAllocationObservationV1, error)
}

// ManagedAllocationObservationSigningBytesV1 is the supervisor's transcript.
// It binds the actual image/proxy/backend facts to the original parent, not
// just the selected profile. It does not sign, allocate or validate trust.
func ManagedAllocationObservationSigningBytesV1(authority domain.ServerlessInvocationAuthorityV1, parent domain.AttemptEffectReservationV1, challenge [32]byte, report ManagedAllocationObservationV1) ([]byte, error) {
	if challenge == ([32]byte{}) || !domain.IsManagedOwnedAllocationBindingV1(authority.HarnessBinding, authority.SubstrateBinding) ||
		authority.ValidateAt(report.ObservedAt) != nil || parent.ValidateForAuthority(authority) != nil ||
		domain.ValidateOpaqueID("managed_allocation.id", report.AllocationID) != nil ||
		!managedAllocationTime(report.ObservedAt) || !managedAllocationTime(report.ExpiresAt) || report.ObservedAt.Before(parent.ReservedAt) ||
		!report.ExpiresAt.After(report.ObservedAt) || report.ExpiresAt.After(authority.InvocationDeadline) || report.ExpiresAt.After(authority.Lease.ExpiresAt) ||
		report.ExpiresAt.After(authority.SubstrateBinding.ProfileEvidenceExpiresAt) {
		return nil, ErrInvalidPreparedInvocation
	}
	ad, ae := authority.Digest()
	pd, pe := parent.DigestForAuthority(authority)
	bd, be := report.Allocation.DigestForBinding(authority.SubstrateBinding, authority.HarnessBinding.Backend)
	if ae != nil || pe != nil || be != nil {
		return nil, ErrInvalidPreparedInvocation
	}
	return json.Marshal(struct {
		Kind, Authority, Parent, Prepared, AllocationID, Challenge string
		ObservedAt, ExpiresAt                                      time.Time
	}{"sessionless.managed-allocation-observation.v1", string(ad), string(pd), string(bd), report.AllocationID, hex.EncodeToString(challenge[:]), report.ObservedAt.UTC(), report.ExpiresAt.UTC()})
}

func managedAllocationTime(at time.Time) bool {
	return !at.IsZero() && at.Year() >= 1 && at.Year() <= 9999 && at.Nanosecond()%1000 == 0
}

type managedExecutionAllocationV1 struct {
	mu                sync.Mutex
	key               ed25519.PublicKey
	observer          ManagedAllocationObserverV1
	issuer            *CapabilityIssuer
	attempted, closed bool
	invocation        context.Context
	report            ManagedAllocationObservationV1
	authority         domain.ServerlessInvocationAuthorityDigestV1
	parent            domain.AttemptEffectReservationDigestV1
	prepared          domain.PreparedAllocationDigestV2
	bindingDigest     string
}

// NewBoundedOwnedManagedAllocationPreparationV1 installs one explicitly
// reviewed image/backend and supervisor key for one invocation. It does not
// configure a serving registry, platform credentials or provider routing.
// One-shot preparation/DB burn behavior is shared with the existing bridge.
func NewBoundedOwnedManagedAllocationPreparationV1(issuer *CapabilityIssuer, h domain.HarnessBindingV2, binding domain.SubstrateBindingV1,
	key ed25519.PublicKey, observer ManagedAllocationObserverV1, burn OwnedAttemptPreparationBurnV1,
) (*BoundedOwnedAllocationPreparationV1, error) {
	if issuer == nil || issuer.clock == nil || observer == nil || burn == nil ||
		len(key) != ed25519.PublicKeySize || bytes.Equal(key, make([]byte, ed25519.PublicKeySize)) || !domain.IsManagedOwnedAllocationBindingV1(h, binding) ||
		h.Backend.Validate() != nil || binding.Validate() != nil {
		return nil, ErrInvalidPreparedInvocation
	}
	digest, err := h.Digest()
	if err != nil {
		return nil, ErrInvalidPreparedInvocation
	}
	managed := &managedExecutionAllocationV1{issuer: issuer, key: bytes.Clone(key), observer: observer, bindingDigest: string(digest)}
	preparation := &BoundedOwnedAttemptPreparationV1{issuer: issuer, backend: h.Backend, binding: binding, managed: managed, burn: burn}
	return &BoundedOwnedAllocationPreparationV1{preparation: preparation, managed: managed}, nil
}

func (m *managedExecutionAllocationV1) matches(a domain.ServerlessInvocationAuthorityV1) bool {
	digest, err := a.HarnessBinding.Digest()
	return err == nil && string(digest) == m.bindingDigest && domain.IsManagedOwnedAllocationBindingV1(a.HarnessBinding, a.SubstrateBinding)
}

// Claim this per-invocation bridge before even consuming the issuer's grant.
// Accidental reuse must not burn a different, independently valid parent.
func (m *managedExecutionAllocationV1) claim() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.attempted || m.closed {
		return false
	}
	m.attempted = true
	return true
}

func (m *managedExecutionAllocationV1) preflight(setup, invocation context.Context, a domain.ServerlessInvocationAuthorityV1,
	parent domain.AttemptEffectReservationV1, preparedUntil time.Time) (domain.PreparedAllocationV2, error) {
	m.mu.Lock()
	claimed := m.attempted && !m.closed
	m.mu.Unlock()
	if !claimed || setup.Err() != nil || invocation.Err() != nil {
		return domain.PreparedAllocationV2{}, ErrInvalidPreparedInvocation
	}
	// This fresh challenge is generated ONLY after the original durable burn.
	// Replaying a signed observation captured prior to that burn cannot work.
	var challenge [32]byte
	if _, err := rand.Read(challenge[:]); err != nil {
		return domain.PreparedAllocationV2{}, ErrInvalidPreparedInvocation
	}
	obs, err := m.observer.ObserveManagedAllocation(setup, a.Clone(), parent.Clone(), challenge)
	obs.Allocation = obs.Allocation.Clone()
	obs.Signature = bytes.Clone(obs.Signature)
	now := m.issuer.clock().UTC().Truncate(time.Microsecond)
	if err != nil || setup.Err() != nil || invocation.Err() != nil || obs.ObservedAt.After(now) || !now.Before(obs.ExpiresAt) || obs.ExpiresAt.Before(preparedUntil) {
		return domain.PreparedAllocationV2{}, ErrInvalidPreparedInvocation
	}
	transcript, err := ManagedAllocationObservationSigningBytesV1(a, parent, challenge, obs)
	if err != nil || len(obs.Signature) != ed25519.SignatureSize || !ed25519.Verify(m.key, transcript, obs.Signature) {
		return domain.PreparedAllocationV2{}, ErrInvalidPreparedInvocation
	}
	ad, _ := a.Digest()
	pd, _ := parent.DigestForAuthority(a)
	bd, _ := obs.Allocation.DigestForBinding(a.SubstrateBinding, a.HarnessBinding.Backend)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || setup.Err() != nil || invocation.Err() != nil {
		return domain.PreparedAllocationV2{}, ErrInvalidPreparedInvocation
	}
	m.report, m.invocation, m.authority, m.parent, m.prepared = obs, invocation, ad, pd, bd
	return obs.Allocation.Clone(), nil
}

func (m *managedExecutionAllocationV1) identity(a domain.ServerlessInvocationAuthorityV1, parent domain.AttemptEffectReservationV1,
	p domain.PreparedAllocationV2, at, preparedUntil time.Time) (string, time.Time, error) {
	ad, ae := a.Digest()
	pd, pe := parent.DigestForAuthority(a)
	bd, be := p.DigestForBinding(a.SubstrateBinding, a.HarnessBinding.Backend)
	m.mu.Lock()
	defer m.mu.Unlock()
	if ae != nil || pe != nil || be != nil || m.closed || m.invocation == nil || m.invocation.Err() != nil ||
		ad != m.authority || pd != m.parent || bd != m.prepared || at.Before(m.report.ObservedAt) ||
		!at.Before(m.report.ExpiresAt) || preparedUntil.After(m.report.ExpiresAt) {
		return "", time.Time{}, ErrInvalidPreparedInvocation
	}
	return m.report.AllocationID, m.report.ObservedAt.UTC(), nil
}

func (m *managedExecutionAllocationV1) close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.invocation = nil // retire local permission; no platform effect or cleanup claim
}
