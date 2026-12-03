package ydbstore

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
)

func managedAdmissionTestJSON(t *testing.T, data any) string {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func managedAdmissionTestCredential(t *testing.T, credential domain.ProviderCredentialBindingV1) managedHoldAuthorityRead {
	t.Helper()
	return managedHoldAuthorityRead{
		args: []driver.Value{string(credential.TenantID), string(credential.OwnerUserID), string(credential.ResourceKind), credential.ResourceID},
		row: []driver.Value{int64(credential.ResourceRevision), int64(credential.CredentialGeneration), credential.CandidateMutationID, string(credential.State),
			"synthetic-reference", string(credential.SecretFingerprint), credential.UpdatedAt, managedAdmissionTestJSON(t, credential)},
	}
}

func signedManagedCapacityTestInputs(t *testing.T) (*managedHoldSQLFixture, *Store, domain.Attempt, domain.DispatchOutbox, domain.QuotaReservation, domain.ProviderCredentialBindingV1) {
	t.Helper()
	const realm = "synthetic-store-managed"
	f, store, reservation := newManagedHoldSQLFixture(t)
	reader := newOwnedReaderFixtureAt(t, f.at, "-managed-join")
	p := reader.profile.Clone()
	p.Backend.BackendKind = domain.HarnessBackendDirectOpenRouterV1
	p.Backend.ProviderContractKind = domain.ProviderContractInvocationV1
	p.Backend.CredentialDeliveryKind = domain.ProviderCredentialDeliveryDirectV1
	p.Substrate.Kind = domain.SubstrateManagedSandboxV1
	secretRef, err := domain.NewCredentialSecretRef("synthetic-reference")
	if err != nil {
		t.Fatal(err)
	}
	credential := domain.ProviderCredentialBindingV1{Version: 1, TenantID: p.Locator.TenantID, OwnerUserID: p.Locator.OwnerUserID,
		ResourceKind: domain.ProviderResourceRouterAccountV1, ResourceID: "managed-resource", ResourceRevision: 1, CredentialGeneration: 3,
		CandidateMutationID: "fake-store-installation", State: domain.ProviderCredentialActiveV1, SecretRef: secretRef,
		SecretFingerprint: domain.FingerprintCredential([]byte("constant-synthetic-only")), UpdatedAt: f.at}
	p.Resource, err = credential.ResourceBinding()
	if err != nil {
		t.Fatal(err)
	}
	p.Locator.ResourceKind, p.Locator.ResourceID = p.Resource.Kind, p.Resource.ResourceID
	profileDigest, err := p.Digest()
	if err != nil {
		t.Fatal(err)
	}
	reviewSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	fundingSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	reviewKey, fundingKey := reviewSigner.Public().(ed25519.PublicKey), fundingSigner.Public().(ed25519.PublicKey)
	reviewBytes, err := managedsource.ReviewSigningBytesV1(realm, p, fundingKey)
	if err != nil {
		t.Fatal(err)
	}
	store.ownedAttemptEffectSourceVerifier, err = managedsource.NewVerifierV1(realm, reviewKey, []managedsource.InstallationV1{
		{Profile: p, FundingPublicKey: fundingKey, ReviewSignature: ed25519.Sign(reviewSigner, reviewBytes)},
	})
	if err != nil {
		t.Fatal(err)
	}
	reader.profile = p
	reader.ref = domain.OwnedAgentProfileReferenceV1{Locator: p.Locator, RevocationGeneration: p.RevocationGeneration, Digest: profileDigest}
	for i := range reader.spending {
		v := &reader.spending[i]
		v.SourceKind, v.SourceProfile = domain.AttemptSpendingManagedSourceV1, reader.ref
		if v.Locator.ComponentKind == domain.AttemptSpendingProviderV1 {
			v.ResourceID, v.ResourceRevision, v.ResourceGeneration = p.Resource.ResourceID, p.Resource.Revision, p.Resource.CredentialGeneration
		}
		wire, err := managedsource.FundingSigningBytesV1(realm, *v)
		if err != nil {
			t.Fatal(err)
		}
		v.SourceAuthorization, err = managedsource.FundingReferenceV1(*v, ed25519.Sign(fundingSigner, wire))
		if err != nil {
			t.Fatal(err)
		}
	}
	reader.sync(t)
	scope := domain.AttemptExecutionSourceScopeV1{TenantID: reader.scope.tenant, OwnerUserID: reader.scope.owner, SessionID: reader.scope.session,
		RunID: reader.scope.run, AttemptID: reader.scope.attempt}
	pkg, err := domain.BuildOwnedAgentExecutionPackageV1(scope, p, reader.spending, f.at)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := managedsource.OriginalSigningBytesV1(realm, pkg.Source)
	if err != nil {
		t.Fatal(err)
	}
	pkg.Source.ManagedFundingReceipt, err = managedsource.OriginalFundingReceiptV1(ed25519.Sign(fundingSigner, wire))
	if err != nil {
		t.Fatal(err)
	}
	source, err := domain.EncodeAttemptExecutionSourceV1(pkg.Source)
	if err != nil {
		t.Fatal(err)
	}
	return managedAdmissionBindFixture(t, f, store, reader, reservation, credential, scope, pkg, source)
}

func managedAdmissionBindFixture(t *testing.T, f *managedHoldSQLFixture, store *Store, reader *ownedReaderFixture,
	reservation domain.QuotaReservation, credential domain.ProviderCredentialBindingV1, scope domain.AttemptExecutionSourceScopeV1,
	pkg domain.OwnedAgentExecutionPackageV1, source []byte) (*managedHoldSQLFixture, *Store, domain.Attempt, domain.DispatchOutbox, domain.QuotaReservation, domain.ProviderCredentialBindingV1) {
	t.Helper()
	a := &domain.ManagedCapacityAssociationV1{Version: 1, TenantID: scope.TenantID, OwnerUserID: scope.OwnerUserID,
		ResourceKind: pkg.Binding.Resource.Kind, ResourceID: pkg.Binding.Resource.ResourceID}
	f.run.TenantID, f.run.ID, f.run.SessionID, f.run.ManagedCapacityAssociation = scope.TenantID, scope.RunID, scope.SessionID, a
	reservation.TenantID, reservation.RunID, reservation.ManagedCapacityAssociation = scope.TenantID, scope.RunID, a
	var err error
	f.physicalKey, err = a.CapacityKey()
	if err != nil {
		t.Fatal(err)
	}
	attempt := domain.Attempt{ID: scope.AttemptID, TenantID: scope.TenantID, RunID: scope.RunID, Number: 1,
		Status: domain.AttemptCreated, CreatedAt: f.at, UpdatedAt: f.at}
	outbox := domain.DispatchOutbox{ID: "dispatch", TenantID: scope.TenantID, RunID: scope.RunID, AttemptID: scope.AttemptID, InputManifestID: "manifest",
		ContextSnapshot:       domain.BlobRef{TenantID: scope.TenantID, Key: "tenants/" + string(scope.TenantID) + "/context", Size: 1, SHA256: strings.Repeat("c", 64)},
		CredentialOwnerUserID: scope.OwnerUserID, ExecutionPlacementV2: pkg.Placement, HarnessBinding: pkg.Binding, SubstrateBinding: &pkg.Substrate, AdmissionCostCeiling: &pkg.Cost,
		ManagedCapacityAssociation: a, OwnedExecutionSourceRecord: string(source),
		Origin: &domain.FrontendEventOrigin{BindingID: "web-binding", BindingRevision: 1, Frontend: domain.FrontendWeb, ExternalConversationID: "conversation", ExternalEventID: "event"},
		Status: domain.DispatchPending, IdempotencyKey: "managed-dispatch", CreatedAt: f.at, UpdatedAt: f.at}
	if err := outbox.ValidateForAttempt(f.run, attempt); err != nil {
		t.Fatalf("coherent stored managed outbox: %v", err)
	}
	session := domain.Session{ID: scope.SessionID, TenantID: scope.TenantID, CreatedBy: scope.OwnerUserID, Status: domain.SessionActive, CreatedAt: f.at, UpdatedAt: f.at}
	member := domain.TenantMembership{TenantID: scope.TenantID, UserID: scope.OwnerUserID, Role: domain.TenantMembershipOwner, Status: domain.TenantMembershipActive, SecurityVersion: 1, CreatedAt: f.at, UpdatedAt: f.at}
	part := domain.SessionParticipant{TenantID: scope.TenantID, SessionID: scope.SessionID, UserID: scope.OwnerUserID, Role: domain.SessionParticipantOwner, Status: domain.SessionParticipantActive, CreatedAt: f.at, UpdatedAt: f.at}
	bucket, err := webBucket(string(scope.OwnerUserID))
	if err != nil {
		t.Fatal(err)
	}
	principal := managedHoldAuthorityRead{
		args: []driver.Value{string(scope.TenantID), string(scope.SessionID), string(scope.OwnerUserID), int64(bucket)},
		row: []driver.Value{managedAdmissionTestJSON(t, session), string(session.CreatedBy), string(session.Status), int64(0), int64(0),
			managedAdmissionTestJSON(t, member), string(member.Role), string(member.Status), int64(member.SecurityVersion),
			managedAdmissionTestJSON(t, part), string(part.Role), string(part.Status), int64(0)},
	}
	joined := managedHoldAuthorityRead{args: append([]driver.Value(nil), reader.driver.profileArgs...), row: append([]driver.Value(nil), reader.driver.profileRow...)}
	for i := range reader.spending {
		joined.args = append(joined.args, reader.driver.spendingArgs[i]...)
		joined.row = append(joined.row, reader.driver.spendingRows[i]...)
	}
	f.authorityReads = map[string]managedHoldAuthorityRead{
		ownedAdmissionPrincipalSQL: principal, ownedAdmissionSourcesJoinSQL: joined, providerCredentialReadSQL: managedAdmissionTestCredential(t, credential),
	}
	return f, store, attempt, outbox, reservation, credential
}

func TestManagedAdmissionJoinsCurrentAuthorityBeforeAnyHold(t *testing.T) {
	for _, name := range []string{"exact", "uninstalled", "forged receipt", "deleted session", "revoked membership", "missing funding", "revoked funding", "rotated credential", "future credential stamp", "expired source", "hold beyond source"} {
		t.Run(name, func(t *testing.T) {
			f, store, attempt, outbox, hold, credential := signedManagedCapacityTestInputs(t)
			source, err := domain.DecodeAttemptExecutionSourceV1([]byte(outbox.OwnedExecutionSourceRecord))
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "uninstalled":
				store.ownedAttemptEffectSourceVerifier = nil
			case "forged receipt":
				source.ManagedFundingReceipt = "opaque-untrusted-receipt"
				raw, err := domain.EncodeAttemptExecutionSourceV1(source)
				if err != nil {
					t.Fatal(err)
				}
				outbox.OwnedExecutionSourceRecord = string(raw)
			case "deleted session":
				read := f.authorityReads[ownedAdmissionPrincipalSQL]
				read.row[12] = int64(1)
				f.authorityReads[ownedAdmissionPrincipalSQL] = read
			case "revoked membership":
				read := f.authorityReads[ownedAdmissionPrincipalSQL]
				var member domain.TenantMembership
				if err := json.Unmarshal([]byte(read.row[5].(string)), &member); err != nil {
					t.Fatal(err)
				}
				member.Status, member.SecurityVersion = domain.TenantMembershipRevoked, member.SecurityVersion+1
				read.row[5], read.row[7], read.row[8] = managedAdmissionTestJSON(t, member), string(member.Status), int64(member.SecurityVersion)
				f.authorityReads[ownedAdmissionPrincipalSQL] = read
			case "missing funding":
				read := f.authorityReads[ownedAdmissionSourcesJoinSQL]
				read.row = nil
				f.authorityReads[ownedAdmissionSourcesJoinSQL] = read
			case "revoked funding":
				read := f.authorityReads[ownedAdmissionSourcesJoinSQL]
				changed := source.Spending[0].Clone()
				changed.State, changed.RevocationGeneration = domain.OwnedAgentCurrentRevokedV1, changed.RevocationGeneration+1
				raw, err := domain.EncodeAttemptSpendingAuthorizationCurrentV1(changed)
				if err != nil {
					t.Fatal(err)
				}
				digest, err := changed.Digest()
				if err != nil {
					t.Fatal(err)
				}
				const providerOffset = 11 // exact profile projection before ordered funding rows
				read.row[providerOffset], read.row[providerOffset+2], read.row[providerOffset+3], read.row[providerOffset+4] =
					string(raw), int64(changed.RevocationGeneration), string(changed.State), digest
				f.authorityReads[ownedAdmissionSourcesJoinSQL] = read
			case "rotated credential":
				credential.ResourceRevision++
				credential.CredentialGeneration++
				f.authorityReads[providerCredentialReadSQL] = managedAdmissionTestCredential(t, credential)
			case "future credential stamp":
				credential.UpdatedAt = f.at.Add(time.Microsecond)
				f.authorityReads[providerCredentialReadSQL] = managedAdmissionTestCredential(t, credential)
			case "expired source":
				f.at = source.ExpiresAt
			case "hold beyond source":
				hold.ExpiresAt = source.ExpiresAt.Add(time.Microsecond)
			}
			err = store.ownedAuthorityTx(t.Context(), func(ctx context.Context, q *ownedAuthorityQuery) error {
				replay, err := store.reserveManagedDispatchCapacityV2(ctx, q.canonicalState(store, f.run.TenantID), f.run, attempt, outbox, hold)
				if replay {
					t.Error("fresh attempt called a replay")
				}
				if err == nil && (q.budget.callbacks != 1 || q.budget.statements != 10 || q.budget.writes != 3 || q.budget.bytes <= 8) {
					t.Errorf("same-callback accounting: callbacks=%d statements=%d bytes=%d writes=%d", q.budget.callbacks, q.budget.statements, q.budget.bytes, q.budget.writes)
				}
				return err
			})
			if name == "exact" {
				if err != nil || f.writes != 3 || f.commits != 1 || f.queries != 7 || len(f.expiry) != 1 ||
					len(f.slot) != 9 || f.slot[1] != string(f.run.ID) || f.quota[5] != string(domain.ReservationHeld) {
					t.Fatalf("valid exact current graph failed: err=%v queries=%d writes=%d commits=%d", err, f.queries, f.writes, f.commits)
				}
			} else if !errors.Is(err, domain.ErrMembershipDenied) || f.writes != 0 || f.commits != 0 ||
				len(f.quota) != 0 || len(f.slot) != 0 || len(f.expiry) != 0 {
				t.Fatalf("unadmitted graph changed capacity: err=%v queries=%d writes=%d commits=%d", err, f.queries, f.writes, f.commits)
			}
		})
	}
}
