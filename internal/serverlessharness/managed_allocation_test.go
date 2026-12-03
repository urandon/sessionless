package serverlessharness

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

type managedObservationFixture struct {
	burn       *ownedPreparationBurnFixture
	key        ed25519.PrivateKey
	allocation domain.PreparedAllocationV2
	clock      func() time.Time
	fault      string
	calls      int
}

func (f *managedObservationFixture) ObserveManagedAllocation(ctx context.Context, a domain.ServerlessInvocationAuthorityV1,
	parent domain.AttemptEffectReservationV1, challenge [32]byte) (ManagedAllocationObservationV1, error) {
	f.calls++
	burned, _ := f.burn.snapshot()
	deadline, bounded := ctx.Deadline()
	if !burned || ctx.Err() != nil || !bounded || time.Until(deadline) > 31*time.Second {
		return ManagedAllocationObservationV1{}, errors.New("test observer called outside confirmed setup")
	}
	now := f.clock()
	report := ManagedAllocationObservationV1{Allocation: f.allocation.Clone(), AllocationID: "supervisor-synthetic-original", ObservedAt: now, ExpiresAt: now.Add(45 * time.Second)}
	key := f.key
	switch f.fault {
	case "other_key":
		key = ed25519.NewKeyFromSeed(bytes.Repeat([]byte{13}, ed25519.SeedSize))
	case "old_challenge":
		challenge[0] ^= 1
	case "other_parent":
		parent.PhysicalInvocationClaimID = "other-physical-claim"
	case "short_signed_window":
		report.ExpiresAt = now.Add(time.Second)
	case "future_observation":
		report.ObservedAt = now.Add(time.Second)
	case "observer_failed":
		return ManagedAllocationObservationV1{}, errors.New("synthetic supervisor unavailable")
	}
	wire, err := ManagedAllocationObservationSigningBytesV1(a, parent, challenge, report)
	if err != nil {
		return ManagedAllocationObservationV1{}, err
	}
	report.Signature = ed25519.Sign(key, wire)
	if f.fault == "changed_image" {
		report.Allocation.ObservedImageDigest = strings.Repeat("f", 64)
	}
	return report, nil
}

func managedAllocationBridgeFixture(t *testing.T) (*BoundedOwnedAllocationPreparationV1, *managedObservationFixture, ports.AttemptEffectOwnershipGrantV1, time.Time) {
	t.Helper()
	a, _, allocation, at := ownedPreparationAuthorityFixture(t)
	h := &a.HarnessBinding
	h.Backend.BackendKind = domain.HarnessBackendDirectOpenRouterV1
	h.Backend.ProviderContractKind = domain.ProviderContractInvocationV1
	h.Backend.CredentialDeliveryKind = domain.ProviderCredentialDeliveryDirectV1
	h.Resource.Kind, h.Resource.ResourceID = domain.ProviderResourceRouterAccountV1, "synthetic-managed-router"
	h.Resource.CredentialMode, h.Resource.CredentialGeneration = domain.ProviderCredentialInvocationV1, 7
	expires := at.Add(time.Minute)
	h.EvidenceExpiresAt = &expires
	h.AgentLoopPolicy.Backend, h.AgentLoopPolicy.Resource = h.Backend, h.Resource
	a.SubstrateBinding.Kind = domain.SubstrateManagedSandboxV1
	resealOwnedPreparationAuthority(t, &a, &allocation)
	parent, err := domain.BuildAttemptEffectReservationV1(a, "synthetic-managed-original", nil, at)
	if err != nil {
		t.Fatalf("test managed parent: %v / %v", err, a.ValidateAt(at))
	}
	issuer, err := NewCapabilityIssuer(func() time.Time { return at }, bytes.NewReader(bytes.Repeat([]byte{6}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	grant, err := issuer.MintAttemptEffectOwnershipGrant(a, parent, at.Add(30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	ad, _ := a.Digest()
	pd, _ := parent.DigestForAuthority(a)
	burn := &ownedPreparationBurnFixture{authority: ad, parent: pd, expires: grant.GrantExpiresAt}
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{11}, ed25519.SeedSize))
	f := &managedObservationFixture{burn: burn, key: key, allocation: allocation, clock: func() time.Time { return at }}
	bridge, err := NewBoundedOwnedManagedAllocationPreparationV1(issuer, a.HarnessBinding, a.SubstrateBinding, key.Public().(ed25519.PublicKey), f, burn)
	if err != nil {
		t.Fatal(err)
	}
	return bridge, f, grant, at
}

func TestManagedAllocationSignedObservationUsesOriginalBurnAndLease(t *testing.T) {
	bridge, f, grant, at := managedAllocationBridgeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p, err := bridge.PrepareAllocationPublication(ctx, grant)
	if err != nil || bridge.VerifyOwnedAllocationPublicationCurrent(p, at) != nil || p.AllocationID != "supervisor-synthetic-original" ||
		!reflect.DeepEqual(p.Reservation, grant.Reservation) || !p.ObservedAt.Equal(at) || !p.PreparedInvocationExpiresAt.Equal(grant.GrantExpiresAt) || f.calls != 1 {
		t.Fatalf("expected confirmed original managed observation: err=%v calls=%d", err, f.calls)
	}
	if _, err := json.Marshal(p); err == nil {
		t.Fatal("process-local observation crossed wire boundary")
	}
	if replay, err := bridge.PrepareAllocationPublication(ctx, grant); err == nil || !reflect.DeepEqual(replay, ports.OwnedAllocationPublicationV2{}) || f.calls != 1 ||
		bridge.VerifyOwnedAllocationPublicationCurrent(p, at) != nil {
		t.Fatal("retry reobserved or revoked the confirmed original")
	}
	mutation := p.Clone()
	mutation.AllocationID = "caller-selected-allocation"
	if bridge.VerifyOwnedAllocationPublication(mutation, at) == nil || bridge.VerifyOwnedAllocationPublicationCurrent(p, p.PreparedInvocationExpiresAt) == nil {
		t.Fatal("changed or expired observation retained validity")
	}
	otherKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{22}, ed25519.SeedSize)).Public().(ed25519.PublicKey)
	other, err := NewBoundedOwnedManagedAllocationPreparationV1(bridge.preparation.issuer, grant.Authority.HarnessBinding, grant.Authority.SubstrateBinding, otherKey, f, f.burn)
	if err != nil || other.VerifyOwnedAllocationPublication(p, at) == nil {
		t.Fatal("a bridge pinned to another supervisor accepted the observation")
	}
	cancel()
	if bridge.VerifyOwnedAllocationPublicationCurrent(p, at) == nil || bridge.VerifyOwnedAllocationPublication(p, at.Add(time.Hour)) != nil {
		t.Fatal("original historical observation was renewed or lost")
	}
}

func TestManagedAllocationRejectsSubstitutionAndNoSecondObservation(t *testing.T) {
	for _, fault := range []string{"unknown_burn", "other_key", "old_challenge", "other_parent", "short_signed_window", "future_observation", "observer_failed", "changed_image"} {
		t.Run(fault, func(t *testing.T) {
			bridge, f, grant, _ := managedAllocationBridgeFixture(t)
			f.fault = fault
			wantCalls := 1
			if fault == "unknown_burn" {
				f.burn.unknownCommit = true
				wantCalls = 0
			}
			for attempt := 0; attempt < 2; attempt++ {
				p, err := bridge.PrepareAllocationPublication(t.Context(), grant)
				if err == nil || !reflect.DeepEqual(p, ports.OwnedAllocationPublicationV2{}) {
					t.Fatal("unknown or substituted original produced publication")
				}
			}
			if burned, calls := f.burn.snapshot(); !burned || calls != 1 || f.calls != wantCalls {
				t.Fatalf("invalid durable burn/observation counts: burned=%t burn=%d observe=%d", burned, calls, f.calls)
			}
		})
	}
}

func TestManagedAllocationDoesNotBurnAnotherValidGrant(t *testing.T) {
	bridge, f, original, at := managedAllocationBridgeFixture(t)
	parent, err := domain.BuildAttemptEffectReservationV1(original.Authority, "another-valid-claim", nil, at)
	if err != nil {
		t.Fatal(err)
	}
	issuer := bridge.preparation.issuer
	other, err := issuer.MintAttemptEffectOwnershipGrant(original.Authority, parent, original.GrantExpiresAt)
	if err != nil || issuer.VerifyGrant(other) != nil {
		t.Fatalf("expected a separately authentic test grant: %v", err)
	}
	if _, err := bridge.PrepareAllocationPublication(t.Context(), original); err != nil {
		t.Fatal(err)
	}
	rejected, err := bridge.PrepareAllocationPublication(t.Context(), other)
	_, burnCalls := f.burn.snapshot()
	if err == nil || !reflect.DeepEqual(rejected, ports.OwnedAllocationPublicationV2{}) ||
		burnCalls != 1 || f.calls != 1 || issuer.ConsumePreparationGrant(other) != nil {
		t.Fatalf("a reused bridge consumed another grant: err=%v burns=%d observations=%d", err, burnCalls, f.calls)
	}
}
