package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

// ManagedCapacityAssociationV1 identifies a capacity bucket, not an
// entitlement, funding grant or authorization to execute. Revisions belong
// to the original attempt source, not to the capacity identity.
type ManagedCapacityAssociationV1 struct {
	Version      uint32                 `json:"version"`
	TenantID     TenantID               `json:"tenant_id"`
	OwnerUserID  UserID                 `json:"owner_user_id"`
	ResourceKind ProviderResourceKindV1 `json:"resource_kind"`
	ResourceID   string                 `json:"resource_id"`
}

func isManagedCapacityResourceV1(kind ProviderResourceKindV1) bool {
	return kind == ProviderResourceAPIAccountV1 || kind == ProviderResourceRouterAccountV1
}

func isManagedCapacitySubstrateV1(kind SubstrateKindV1) bool {
	switch kind {
	case SubstrateYandexServerlessContainerV1, SubstrateCloudRunJobV1, SubstrateAzureDynamicSessionV1, SubstrateManagedSandboxV1:
		return true
	default:
		return false
	}
}

func isManagedCapacityBackendV1(b HarnessBackendDescriptorV1) bool {
	return b.BackendKind == HarnessBackendDirectOpenRouterV1 && b.ProviderContractKind == ProviderContractInvocationV1 &&
		b.CredentialDeliveryKind == ProviderCredentialDeliveryDirectV1
}

// IsManagedOwnedAllocationBindingV1 identifies the image-backed direct owned
// loop, not a local/fixture or native subprocess profile. This is structural
// routing only: the publisher still needs original platform attestation and
// Store current authority before registration.
func IsManagedOwnedAllocationBindingV1(h HarnessBindingV2, s SubstrateBindingV1) bool {
	return h.Profile == HarnessExecutionOwnedAgentV2 && h.AgentLoopPolicy != nil && h.AgentLoopPolicy.Profile == AgentLoopOwnedPublicV1 &&
		isManagedCapacityBackendV1(h.Backend) && isManagedCapacityResourceV1(h.Resource.Kind) &&
		h.Resource.CredentialMode == ProviderCredentialInvocationV1 && isManagedCapacitySubstrateV1(s.Kind) &&
		s.WorkloadMode == SubstrateWorkloadInProcessDirectV1
}

// ValidateManagedCapacityProfileV1 checks structural eligibility only. It
// neither verifies an installation's review nor checks current Store authority.
func ValidateManagedCapacityProfileV1(p OwnedAgentProfileCurrentV1) error {
	if p.Locator.Profile != AgentLoopOwnedPublicV1 || !isManagedCapacityResourceV1(p.Resource.Kind) ||
		!isManagedCapacityBackendV1(p.Backend) || p.Resource.CredentialMode != ProviderCredentialInvocationV1 ||
		!isManagedCapacitySubstrateV1(p.Substrate.Kind) {
		return ValidationError{Field: "managed_capacity_association.profile", Reason: "requires a public owned profile with invocation credentials and a non-local managed substrate"}
	}
	return p.Validate()
}

func (a ManagedCapacityAssociationV1) Validate() error {
	if a.Version != 1 || !isManagedCapacityResourceV1(a.ResourceKind) {
		return ValidationError{Field: "managed_capacity_association", Reason: "requires version 1 and an API or router account"}
	}
	if err := a.TenantID.Validate(); err != nil {
		return err
	}
	if err := a.OwnerUserID.Validate(); err != nil {
		return err
	}
	return ValidateOpaqueID("managed_capacity_association.resource_id", a.ResourceID)
}

// ValidateForOwnedSource verifies data correspondence with the original
// attempt scope supplied by the caller. It neither authenticates the
// installed source nor checks its current state.
func (a ManagedCapacityAssociationV1) ValidateForOwnedSource(record string, scope AttemptExecutionSourceScopeV1, placement ExecutionPlacementV2, binding HarnessBindingV2, substrate *SubstrateBindingV1, cost *AdmissionCostCeilingV2) error {
	source, err := checkedOwnedExecutionSource(record, scope, placement, binding, substrate, cost)
	if err != nil {
		return err
	}
	return a.validateForCheckedSource(source, scope, binding, substrate)
}

func (a ManagedCapacityAssociationV1) validateForCheckedSource(source AttemptExecutionSourceV1, scope AttemptExecutionSourceScopeV1, binding HarnessBindingV2, substrate *SubstrateBindingV1) error {
	deny := ValidationError{Field: "managed_capacity_association.source", Reason: "requires the original managed owned source, scope and resource"}
	if a.Validate() != nil || scope.Validate() != nil ||
		a.TenantID != scope.TenantID || a.OwnerUserID != scope.OwnerUserID ||
		binding.Profile != HarnessExecutionOwnedAgentV2 || !isManagedCapacityBackendV1(binding.Backend) ||
		binding.Resource.Kind != a.ResourceKind || binding.Resource.ResourceID != a.ResourceID ||
		binding.Resource.OwnerUserID != a.OwnerUserID || binding.Resource.CredentialMode != ProviderCredentialInvocationV1 ||
		substrate == nil || !isManagedCapacitySubstrateV1(substrate.Kind) {
		return deny
	}
	if source.Profile.Locator.Profile != AgentLoopOwnedPublicV1 ||
		source.Profile.Locator.ResourceKind != a.ResourceKind || source.Profile.Locator.ResourceID != a.ResourceID {
		return deny
	}
	for _, spending := range source.Spending {
		if spending.SourceKind != AttemptSpendingManagedSourceV1 {
			return deny
		}
	}
	return nil
}

// validateExecutionCapacityProjection correlates immutable DATA; callers
// still authenticate the original Source and enforce all current Store gates.
func validateExecutionCapacityProjection(run Run, local *LocalCapacityAssociationV1, managed *ManagedCapacityAssociationV1, record string,
	scope AttemptExecutionSourceScopeV1, placement ExecutionPlacementV2, binding HarnessBindingV2, substrate *SubstrateBindingV1, cost *AdmissionCostCeilingV2) error {
	source, err := checkedOwnedExecutionSource(record, scope, placement, binding, substrate, cost)
	if err != nil {
		return err
	}
	denied := ValidationError{Field: "managed_capacity_association.projection", Reason: "must preserve the owning Run and original managed source"}
	if !equalManagedCapacity(managed, run.ManagedCapacityAssociation) {
		return denied
	}
	if managed != nil {
		if local != nil || run.SubscriptionConnectionID != "" || source.ManagedFundingReceipt == "" {
			return denied
		}
		return managed.validateForCheckedSource(source, scope, binding, substrate)
	}
	for _, row := range source.Spending {
		if row.SourceKind == AttemptSpendingManagedSourceV1 {
			return denied // Never fall back to subscription identity.
		}
	}
	return validateLocalCapacityProjection(run, local, scope.OwnerUserID, placement, binding, substrate, cost, record)
}

func cloneManagedCapacity(value *ManagedCapacityAssociationV1) *ManagedCapacityAssociationV1 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func equalManagedCapacity(a, b *ManagedCapacityAssociationV1) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func EncodeManagedCapacityAssociationV1(a ManagedCapacityAssociationV1) ([]byte, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return encodeOwnedCurrent(a)
}

// DecodeManagedCapacityAssociationV1 accepts the exact canonical String value,
// unlike the nested JSON object, which can be reordered by the storage engine.
func DecodeManagedCapacityAssociationV1(raw []byte) (ManagedCapacityAssociationV1, error) {
	var a ManagedCapacityAssociationV1
	if err := decodeOwnedCurrent(raw, &a); err != nil {
		return ManagedCapacityAssociationV1{}, err
	}
	want, err := EncodeManagedCapacityAssociationV1(a)
	if err != nil || !bytes.Equal(raw, want) {
		return ManagedCapacityAssociationV1{}, ValidationError{Field: "managed_capacity_association.codec", Reason: "requires exact canonical producer bytes"}
	}
	return a, nil
}

func (a *ManagedCapacityAssociationV1) UnmarshalJSON(raw []byte) error {
	if a == nil {
		return ValidationError{Field: "managed_capacity_association", Reason: "requires a destination"}
	}
	if err := terminalJSONPreflight(raw, "managed_capacity"); err != nil {
		return err
	}
	type wire ManagedCapacityAssociationV1
	var decoded wire
	if err := decodeOwnedCurrent(raw, &decoded); err != nil {
		return err
	}
	value := ManagedCapacityAssociationV1(decoded)
	if err := value.Validate(); err != nil {
		return err
	}
	*a = value
	return nil
}

func (a ManagedCapacityAssociationV1) Digest() (string, error) {
	raw, err := EncodeManagedCapacityAssociationV1(a)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// CapacityKey returns a server-internal storage address, not a subscription ID.
func (a ManagedCapacityAssociationV1) CapacityKey() (string, error) {
	if err := a.Validate(); err != nil {
		return "", err
	}
	hash := sha256.New()
	for _, part := range []string{"sessionless.managed-capacity.v1", string(a.TenantID), string(a.OwnerUserID), string(a.ResourceKind), a.ResourceID} {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(part)))
		hash.Write(length[:])
		hash.Write([]byte(part))
	}
	return "managed-v1/" + hex.EncodeToString(hash.Sum(nil)), nil
}
