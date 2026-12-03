package domain_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
)

func TestManagedCapacityCanonicalIdentity(t *testing.T) {
	a := domain.ManagedCapacityAssociationV1{
		Version: 1, TenantID: "tenant-a", OwnerUserID: "user-a", ResourceKind: domain.ProviderResourceAPIAccountV1, ResourceID: "model-account",
	}
	const canonical = `{"version":1,"tenant_id":"tenant-a","owner_user_id":"user-a","resource_kind":"api_account","resource_id":"model-account"}`
	raw, err := domain.EncodeManagedCapacityAssociationV1(a)
	if err != nil || string(raw) != canonical {
		t.Fatalf("canonical record: %q, %v", raw, err)
	}
	if got, err := domain.DecodeManagedCapacityAssociationV1(raw); err != nil || got != a {
		t.Fatalf("canonical round trip: %+v, %v", got, err)
	}
	key, err := a.CapacityKey()
	const canonicalKey = "managed-v1/23acc3ba0d80d9ce8e6c801a80e33e1112ea07a4921cf92fb131de50b4226b8d"
	if err != nil || key != canonicalKey || domain.SubscriptionConnectionID(key).Validate() == nil {
		t.Fatalf("capacity address must be outside subscription space: %q, %v", key, err)
	}
	for _, changed := range []domain.ManagedCapacityAssociationV1{
		{Version: 1, TenantID: "tenant-b", OwnerUserID: a.OwnerUserID, ResourceKind: a.ResourceKind, ResourceID: a.ResourceID},
		{Version: 1, TenantID: a.TenantID, OwnerUserID: "user-b", ResourceKind: a.ResourceKind, ResourceID: a.ResourceID},
		{Version: 1, TenantID: a.TenantID, OwnerUserID: a.OwnerUserID, ResourceKind: domain.ProviderResourceRouterAccountV1, ResourceID: a.ResourceID},
		{Version: 1, TenantID: a.TenantID, OwnerUserID: a.OwnerUserID, ResourceKind: a.ResourceKind, ResourceID: "another-account"},
	} {
		if other, err := changed.CapacityKey(); err != nil || other == key {
			t.Fatalf("changed identity must address a different bucket: %q, %v", other, err)
		}
	}

	reordered := []byte(`{"resource_id":"model-account","resource_kind":"api_account", "owner_user_id":"user-a","tenant_id":"tenant-a","version":1}`)
	var nested domain.ManagedCapacityAssociationV1
	if err := json.Unmarshal(reordered, &nested); err != nil || nested != a {
		t.Fatalf("reordered JSON object: %+v, %v", nested, err)
	}
	if _, err := domain.DecodeManagedCapacityAssociationV1(reordered); err == nil {
		t.Fatal("noncanonical String value accepted")
	}
	for name, damaged := range map[string]string{
		"unknown":      strings.Replace(canonical, `"version":1`, `"version":1,"credential_generation":1`, 1),
		"duplicate":    strings.Replace(canonical, `"version":1`, `"version":1,"version":1`, 1),
		"escaped_dup":  strings.Replace(canonical, `"version":1`, `"version":1,"versio\u006e":1`, 1),
		"case_alias":   strings.Replace(canonical, `"resource_id"`, `"Resource_ID"`, 1),
		"null":         strings.Replace(canonical, `"model-account"`, `null`, 1),
		"missing":      strings.Replace(canonical, `,"resource_id":"model-account"`, "", 1),
		"version":      strings.Replace(canonical, `"version":1`, `"version":2`, 1),
		"local":        strings.Replace(canonical, "api_account", "local_endpoint", 1),
		"subscription": strings.Replace(canonical, "api_account", "subscription", 1),
		"path":         strings.Replace(canonical, "model-account", "../account", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(damaged), &nested); err == nil {
				t.Fatal("unexpected acceptance")
			}
			if nested != a {
				t.Fatal("invalid value changed destination")
			}
		})
	}
}

func managedCurrentProfileFixture(t testing.TB) (domain.OwnedAgentProfileCurrentV1, time.Time) {
	t.Helper()
	p, at := ownedCurrentProfileFixture(t)
	p.Backend.BackendKind = domain.HarnessBackendDirectOpenRouterV1
	p.Backend.ProviderContractKind = domain.ProviderContractInvocationV1
	p.Backend.CredentialDeliveryKind = domain.ProviderCredentialDeliveryDirectV1
	p.Resource.Kind, p.Resource.ResourceID = domain.ProviderResourceRouterAccountV1, "synthetic-router-account"
	p.Resource.CredentialMode, p.Resource.CredentialGeneration = domain.ProviderCredentialInvocationV1, 7
	p.Locator.ResourceKind, p.Locator.ResourceID = p.Resource.Kind, p.Resource.ResourceID
	p.Substrate.Kind = domain.SubstrateManagedSandboxV1
	if err := p.ValidateAt(at); err != nil {
		t.Fatalf("synthetic managed profile: %v", err)
	}
	return p, at
}

func TestManagedCapacityMatchesOriginalOwnedPackage(t *testing.T) {
	p, at := managedCurrentProfileFixture(t)
	a := domain.ManagedCapacityAssociationV1{
		Version: 1, TenantID: p.Locator.TenantID, OwnerUserID: p.Locator.OwnerUserID, ResourceKind: p.Resource.Kind, ResourceID: p.Resource.ResourceID,
	}
	scope := domain.AttemptExecutionSourceScopeV1{TenantID: a.TenantID, OwnerUserID: a.OwnerUserID, SessionID: "session-189", RunID: "run-189", AttemptID: "attempt-189"}
	build := func(profile domain.OwnedAgentProfileCurrentV1, scope domain.AttemptExecutionSourceScopeV1) domain.OwnedAgentExecutionPackageV1 {
		t.Helper()
		var rows []domain.AttemptSpendingAuthorizationCurrentV1
		for _, kind := range domain.OwnedSpendingComponentsV1(profile.Locator.Profile) {
			row := ownedSpendingFixtureForSource(t, profile, kind, domain.AttemptSpendingManagedSourceV1)
			row.SessionID, row.RunID, row.Locator.AttemptID = scope.SessionID, scope.RunID, scope.AttemptID
			bindOwnedSpendingSource(t, &row)
			rows = append(rows, row)
		}
		wrongSource := rows[0]
		wrongSource.SourceKind = domain.AttemptSpendingOwnerLocalSourceV1
		bindOwnedSpendingSource(t, &wrongSource)
		if wrongSource.Validate() == nil {
			t.Fatal("managed account accepted with an owner-local source")
		}
		wrongSource = rows[0]
		wrongSource.ResourceGeneration = 0
		bindOwnedSpendingSource(t, &wrongSource)
		if wrongSource.Validate() == nil {
			t.Fatal("managed provider accepted without a credential generation")
		}
		pkg, err := domain.BuildOwnedAgentExecutionPackageV1(scope, profile, rows, at)
		if err != nil {
			t.Fatalf("canonical package: %v", err)
		}
		if pkg.Binding.EvidenceExpiresAt == nil || !pkg.Binding.EvidenceExpiresAt.Equal(profile.Window.ExpiresAt) {
			t.Fatal("original evidence window not retained")
		}
		return pkg
	}
	validate := func(a domain.ManagedCapacityAssociationV1, pkg domain.OwnedAgentExecutionPackageV1, scope domain.AttemptExecutionSourceScopeV1) error {
		t.Helper()
		raw, err := domain.EncodeAttemptExecutionSourceV1(pkg.Source)
		if err != nil {
			t.Fatalf("canonical source: %v", err)
		}
		return a.ValidateForOwnedSource(string(raw), scope, pkg.Placement, pkg.Binding, &pkg.Substrate, &pkg.Cost)
	}
	pkg := build(p, scope)
	if err := validate(a, pkg, scope); err != nil {
		t.Fatalf("original package rejected: %v", err)
	}
	otherScope := scope
	otherScope.SessionID = "another-session"
	if validate(a, pkg, otherScope) == nil {
		t.Fatal("source replay accepted across sessions")
	}
	other := a
	other.ResourceKind = domain.ProviderResourceAPIAccountV1
	if validate(other, pkg, scope) == nil {
		t.Fatal("source replay accepted across resource kinds")
	}
	damaged := pkg
	damaged.Binding.Resource.CredentialGeneration++
	if validate(a, damaged, scope) == nil {
		t.Fatal("changed credentials accepted with original source")
	}
	damaged = pkg
	damaged.Substrate.Kind = domain.SubstrateDeterministicFixtureV1
	if validate(a, damaged, scope) == nil {
		t.Fatal("fixture substrate accepted for managed capacity")
	}
	p.ProfileRevision++
	p.Resource.Revision++
	p.Resource.CredentialGeneration++
	freshScope := scope
	freshScope.RunID, freshScope.AttemptID = "fresh-run", "fresh-attempt"
	if err := validate(a, build(p, freshScope), freshScope); err != nil {
		t.Fatalf("new original package should use same resource capacity: %v", err)
	}
	if validate(a, pkg, freshScope) == nil {
		t.Fatal("original funding snapshots accepted for a new attempt")
	}
}
