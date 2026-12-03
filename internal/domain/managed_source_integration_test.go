package domain_test

import (
	"bytes"
	"crypto/ed25519"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/managedsource"
)

func TestManagedSourceAuthenticatesOriginalReviewedPackage(t *testing.T) {
	const realm = "synthetic-managed-test"
	p, at := managedCurrentProfileFixture(t)
	reviewSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	fundingSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	untrustedSigner := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{3}, ed25519.SeedSize))
	reviewKey := reviewSigner.Public().(ed25519.PublicKey)
	fundingKey := fundingSigner.Public().(ed25519.PublicKey)
	reviewBytes, err := managedsource.ReviewSigningBytesV1(realm, p, fundingKey)
	if err != nil {
		t.Fatal(err)
	}
	entry := managedsource.InstallationV1{Profile: p.Clone(), FundingPublicKey: bytes.Clone(fundingKey), ReviewSignature: ed25519.Sign(reviewSigner, reviewBytes)}
	v, err := managedsource.NewVerifierV1(realm, reviewKey, []managedsource.InstallationV1{entry})
	if err != nil {
		t.Fatal(err)
	}
	scope := domain.AttemptExecutionSourceScopeV1{
		TenantID: p.Locator.TenantID, OwnerUserID: p.Locator.OwnerUserID,
		SessionID: "session-189", RunID: "run-189", AttemptID: "attempt-189",
	}
	kinds := domain.OwnedSpendingComponentsV1(p.Locator.Profile)
	sign := func(row domain.AttemptSpendingAuthorizationCurrentV1, signer ed25519.PrivateKey, realm string) domain.AttemptSpendingAuthorizationCurrentV1 {
		t.Helper()
		wire, err := managedsource.FundingSigningBytesV1(realm, row)
		if err != nil {
			t.Fatal(err)
		}
		row.SourceAuthorization, err = managedsource.FundingReferenceV1(row, ed25519.Sign(signer, wire))
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	var prepared, rows []domain.AttemptSpendingAuthorizationCurrentV1
	firstCallback, publishedAt := at.Add(time.Microsecond), at.Add(2*time.Microsecond)
	for _, kind := range kinds {
		row := sign(ownedSpendingFixtureForSource(t, p, kind, domain.AttemptSpendingManagedSourceV1), fundingSigner, realm)
		prepared = append(prepared, row)
		abandoned := row.WithDBPublicationTime(firstCallback)
		committed := row.WithDBPublicationTime(publishedAt)
		if row.SourceAuthorization != committed.SourceAuthorization || abandoned.Window.PublishedAt == committed.Window.PublishedAt ||
			v.VerifyFundingDeclarationV1(row) != nil || v.VerifyFundingDeclarationV1(abandoned) != nil || v.VerifyFundingDeclarationV1(committed) != nil {
			t.Fatal("declared funding must survive the real Store's differing publication stamps")
		}
		rows = append(rows, committed)
	}
	build := func(scope domain.AttemptExecutionSourceScopeV1, profile domain.OwnedAgentProfileCurrentV1, funding []domain.AttemptSpendingAuthorizationCurrentV1, issued time.Time) domain.AttemptExecutionSourceV1 {
		t.Helper()
		pkg, err := domain.BuildOwnedAgentExecutionPackageV1(scope, profile, funding, issued)
		if err != nil {
			t.Fatalf("require structurally valid package for each authentication case: %v", err)
		}
		return pkg.Source
	}
	seal := func(source domain.AttemptExecutionSourceV1) domain.AttemptExecutionSourceV1 {
		t.Helper()
		wire, err := managedsource.OriginalSigningBytesV1(realm, source)
		if err != nil {
			t.Fatal(err)
		}
		source.ManagedFundingReceipt, err = managedsource.OriginalFundingReceiptV1(ed25519.Sign(fundingSigner, wire))
		if err != nil {
			t.Fatal(err)
		}
		return source
	}
	unsigned := build(scope, p, rows, publishedAt)
	if v.VerifyOwnedAttemptEffectSource(unsigned) == nil {
		t.Fatal("signed declarations alone authorized a published source")
	}
	original := seal(unsigned)
	if err := v.VerifyOwnedAttemptEffectSource(original); err != nil {
		t.Fatalf("authentic original rejected: %v", err)
	}
	originalBytes, err := domain.EncodeAttemptExecutionSourceV1(original)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := domain.DecodeAttemptExecutionSourceV1(originalBytes)
	if err != nil || decoded.ManagedFundingReceipt != original.ManagedFundingReceipt || v.VerifyOwnedAttemptEffectSource(decoded) != nil {
		t.Fatalf("canonical round trip lost the managed original receipt: %v", err)
	}

	t.Run("composed_verifier_retains_immutable_originals", func(t *testing.T) {
		supplied := entry
		supplied.Profile = p.Clone()
		supplied.FundingPublicKey = bytes.Clone(entry.FundingPublicKey)
		supplied.ReviewSignature = bytes.Clone(entry.ReviewSignature)
		v, err := managedsource.NewVerifierV1(realm, reviewKey, []managedsource.InstallationV1{supplied})
		if err != nil {
			t.Fatal(err)
		}
		supplied.Profile.InputModalities[0] = "foreign-modality"
		*supplied.Profile.CostCeiling.MaxTotalAmountMicrounits = 0
		clear(supplied.FundingPublicKey)
		clear(supplied.ReviewSignature)
		if err := v.VerifyOwnedAttemptEffectSource(original); err != nil {
			t.Fatalf("mutation of constructor inputs changed trusted snapshot: %v", err)
		}
	})
	t.Run("foreign_review_and_realm", func(t *testing.T) {
		for _, change := range []struct {
			realm string
			key   ed25519.PublicKey
			entry managedsource.InstallationV1
		}{
			{"another-realm", reviewKey, entry},
			{realm, untrustedSigner.Public().(ed25519.PublicKey), entry},
			{realm, reviewKey, managedsource.InstallationV1{Profile: p, FundingPublicKey: untrustedSigner.Public().(ed25519.PublicKey), ReviewSignature: entry.ReviewSignature}},
		} {
			if verifier, err := managedsource.NewVerifierV1(change.realm, change.key, []managedsource.InstallationV1{change.entry}); verifier != nil || err == nil {
				t.Fatal("foreign review, funding key or realm installed")
			}
		}
		for name, installations := range map[string][]managedsource.InstallationV1{
			"empty": nil, "duplicate": {entry, entry}, "oversized": make([]managedsource.InstallationV1, 33),
		} {
			if verifier, err := managedsource.NewVerifierV1(realm, reviewKey, installations); verifier != nil || err == nil {
				t.Fatalf("%s installation set accepted", name)
			}
		}
	})
	t.Run("signature_cannot_be_substituted_or_redated", func(t *testing.T) {
		for name, candidate := range map[string]domain.AttemptSpendingAuthorizationCurrentV1{
			"wrong_issuer": sign(rows[0], untrustedSigner, realm),
			"wrong_realm":  sign(rows[0], fundingSigner, "another-realm"),
		} {
			altered := append([]domain.AttemptSpendingAuthorizationCurrentV1(nil), rows...)
			altered[0] = candidate
			if v.VerifyOwnedAttemptEffectSource(seal(build(scope, p, altered, publishedAt))) == nil {
				t.Fatalf("%s signed funding accepted", name)
			}
		}
		mutation := append([]domain.AttemptSpendingAuthorizationCurrentV1(nil), rows...)
		mutation[0].MutationID = "another-published-event"
		mutation[0].RevocationGeneration++
		changedDB := build(scope, p, mutation, publishedAt)
		changedIssue := build(scope, p, rows, publishedAt.Add(time.Microsecond))
		changedDB.ManagedFundingReceipt, changedIssue.ManagedFundingReceipt = original.ManagedFundingReceipt, original.ManagedFundingReceipt
		if v.VerifyOwnedAttemptEffectSource(changedDB) == nil || v.VerifyOwnedAttemptEffectSource(changedIssue) == nil {
			t.Fatal("changed DB snapshot or original issue time accepted")
		}
		firstRows := make([]domain.AttemptSpendingAuthorizationCurrentV1, len(prepared))
		for i, row := range prepared {
			firstRows[i] = row.WithDBPublicationTime(firstCallback)
		}
		abandoned := build(scope, p, firstRows, firstCallback)
		abandoned.ManagedFundingReceipt = original.ManagedFundingReceipt
		if v.VerifyOwnedAttemptEffectSource(abandoned) == nil {
			t.Fatal("receipt for committed retry accepted with abandoned postimages")
		}
	})
	t.Run("digest_only_and_cross_attempt_are_not_source_proof", func(t *testing.T) {
		forged := append([]domain.AttemptSpendingAuthorizationCurrentV1(nil), rows...)
		forged[0].SourceAuthorization.Ref = "attacker-computed-canonical-digest"
		if v.VerifyOwnedAttemptEffectSource(seal(build(scope, p, forged, publishedAt))) == nil {
			t.Fatal("digest alone accepted")
		}
		fresh := scope
		fresh.SessionID, fresh.RunID, fresh.AttemptID = "different-session", "different-run", "different-attempt"
		for i := range forged {
			forged[i] = rows[i]
			forged[i].SessionID, forged[i].RunID, forged[i].Locator.AttemptID = fresh.SessionID, fresh.RunID, fresh.AttemptID
			// Recompute the public canonical digest and length, retaining the
			// original good signature over a different Attempt.
			bindOwnedSpendingSource(t, &forged[i])
			forged[i].SourceAuthorization.Ref = rows[i].SourceAuthorization.Ref
		}
		if v.VerifyOwnedAttemptEffectSource(seal(build(fresh, p, forged, publishedAt))) == nil {
			t.Fatal("original signature accepted in a fresh attempt")
		}
	})
	t.Run("another_profile_must_be_independently_reviewed", func(t *testing.T) {
		replacement := p.Clone()
		replacement.ProfileRevision++
		var changed []domain.AttemptSpendingAuthorizationCurrentV1
		for _, kind := range kinds {
			changed = append(changed, sign(ownedSpendingFixtureForSource(t, replacement, kind, domain.AttemptSpendingManagedSourceV1), fundingSigner, realm))
		}
		if v.VerifyOwnedAttemptEffectSource(seal(build(scope, replacement, changed, at))) == nil {
			t.Fatal("even a good funding key cannot approve its own new profile")
		}
	})
	t.Run("altered_execution_projection_requires_canonical_rebuild", func(t *testing.T) {
		altered := original.Clone()
		altered.HarnessBindingDigest = domain.HarnessBindingDigestV2(altered.AgentLoopPolicyDigest)
		if altered.Validate() != nil {
			t.Fatal("test requires structurally valid altered execution projection")
		}
		if v.VerifyOwnedAttemptEffectSource(seal(altered)) == nil {
			t.Fatal("funding signatures accepted for a different execution projection")
		}
	})
}
