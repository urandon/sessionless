// Package managedsource authenticates historical installation and funding
// snapshots. It does not own current permissions, quotas, dispatch or effects.
package managedsource

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

const (
	maxInstallationsV1  = 32
	fundingRefPrefixV1  = "managed-funding-v1-"
	originalRefPrefixV1 = "managed-original-v1-"
)

var ErrDenied = errors.New("managed source evidence denied")

// InstallationV1 is input to trusted composition, not a Web or Store DTO.
// The review signature attests the exact profile, its evidence references
// and the one funding issuer approved for that profile's exact payer.
type InstallationV1 struct {
	Profile          domain.OwnedAgentProfileCurrentV1
	FundingPublicKey ed25519.PublicKey
	ReviewSignature  []byte
}

type reviewedInstallationV1 struct {
	profile   domain.OwnedAgentProfileCurrentV1
	funding   ed25519.PublicKey
	reference domain.OwnedAgentProfileReferenceV1
}

// VerifierV1 is immutable after construction. It owns bounded, authenticated
// originals and no private keys, clients, clocks or issuance capability.
type VerifierV1 struct {
	realm         string
	installations map[string]reviewedInstallationV1
}

var _ ports.OwnedAttemptEffectSourceVerifierV1 = (*VerifierV1)(nil)

// NewVerifierV1 accepts the realm and review key from trusted composition,
// never from a profile, database record, or incoming execution request.
func NewVerifierV1(realm string, reviewKey ed25519.PublicKey, installations []InstallationV1) (*VerifierV1, error) {
	if !validKey(reviewKey) || len(installations) == 0 || len(installations) > maxInstallationsV1 {
		return nil, ErrDenied
	}
	v := &VerifierV1{realm: realm, installations: make(map[string]reviewedInstallationV1, len(installations))}
	for _, entry := range installations {
		profile := entry.Profile.Clone()
		if len(entry.ReviewSignature) != ed25519.SignatureSize || bytes.Equal(reviewKey, entry.FundingPublicKey) {
			return nil, ErrDenied
		}
		transcript, err := ReviewSigningBytesV1(realm, profile, entry.FundingPublicKey)
		if err != nil || !ed25519.Verify(reviewKey, transcript, entry.ReviewSignature) {
			return nil, ErrDenied
		}
		digest, err := profile.Digest()
		if err != nil {
			return nil, ErrDenied
		}
		if _, exists := v.installations[digest]; exists {
			return nil, ErrDenied
		}
		v.installations[digest] = reviewedInstallationV1{
			profile: profile, funding: bytes.Clone(entry.FundingPublicKey),
			reference: domain.OwnedAgentProfileReferenceV1{Locator: profile.Locator, RevocationGeneration: profile.RevocationGeneration, Digest: digest},
		}
	}
	return v, nil
}

// ReviewSigningBytesV1 is the transcript for the independent review authority,
// which must examine the referenced evidence before signing. Neither this
// helper nor the constructor chooses or proves a currently admitted provider.
func ReviewSigningBytesV1(realm string, p domain.OwnedAgentProfileCurrentV1, fundingKey ed25519.PublicKey) ([]byte, error) {
	if !validRealm(realm) || !validKey(fundingKey) || domain.ValidateManagedCapacityProfileV1(p) != nil || p.ValidateAt(p.UpdatedAt) != nil {
		return nil, ErrDenied
	}
	raw, err := domain.EncodeOwnedAgentProfileCurrentV1(p)
	if err != nil {
		return nil, ErrDenied
	}
	prefix := "sessionless.managed-source.review.v1\n" + realm + "\n" + hex.EncodeToString(fundingKey) + "\n"
	return append([]byte(prefix), raw...), nil
}

// FundingSigningBytesV1 binds the immutable spending declaration, excluding
// the DB's callback-time stamps. Publication may retry without reissuing it.
func FundingSigningBytesV1(realm string, s domain.AttemptSpendingAuthorizationCurrentV1) ([]byte, error) {
	if !validRealm(realm) || s.SourceKind != domain.AttemptSpendingManagedSourceV1 {
		return nil, ErrDenied
	}
	raw, err := s.SourceCanonicalBytes()
	if err != nil {
		return nil, err
	}
	prefix := "sessionless.managed-source.funding.v1\n" + realm + "\n"
	return append([]byte(prefix), raw...), nil
}

// FundingReferenceV1 encodes an already obtained signature into the existing
// source reference. It does not verify that signature or authorize funding.
func FundingReferenceV1(s domain.AttemptSpendingAuthorizationCurrentV1, signature []byte) (domain.OwnedAgentAuthorityBodyRefV1, error) {
	if len(signature) != ed25519.SignatureSize {
		return domain.OwnedAgentAuthorityBodyRefV1{}, ErrDenied
	}
	return fundingBodyRefV1(s, fundingRefPrefixV1+base64.RawURLEncoding.EncodeToString(signature))
}

func fundingBodyRefV1(s domain.AttemptSpendingAuthorizationCurrentV1, ref string) (domain.OwnedAgentAuthorityBodyRefV1, error) {
	if s.SourceKind != domain.AttemptSpendingManagedSourceV1 {
		return domain.OwnedAgentAuthorityBodyRefV1{}, ErrDenied
	}
	raw, err := s.SourceCanonicalBytes()
	if err != nil {
		return domain.OwnedAgentAuthorityBodyRefV1{}, ErrDenied
	}
	sum := sha256.Sum256(raw)
	result := domain.OwnedAgentAuthorityBodyRefV1{Ref: ref, Digest: hex.EncodeToString(sum[:]), Bytes: uint64(len(raw))}
	if result.Validate() != nil {
		return domain.OwnedAgentAuthorityBodyRefV1{}, ErrDenied
	}
	return result, nil
}

// OriginalSigningBytesV1 is for the same approved payer issuer, AFTER
// confirmed canonical publication/read-back, outside retryable callbacks.
// It binds the actual published snapshots, exact issue time and execution
// projection without changing a published spending row or granting anything
// anew. The receipt is attached only to the immutable source package.
func OriginalSigningBytesV1(realm string, source domain.AttemptExecutionSourceV1) ([]byte, error) {
	if !validRealm(realm) || len(source.Spending) == 0 || len(source.Spending) > 4 {
		return nil, ErrDenied
	}
	for _, row := range source.Spending {
		if row.SourceKind != domain.AttemptSpendingManagedSourceV1 {
			return nil, ErrDenied
		}
	}
	source.ManagedFundingReceipt = ""
	raw, err := domain.EncodeAttemptExecutionSourceV1(source)
	if err != nil || len(raw) > domain.OwnedExecutionSourceProducerMaxBytesV1 {
		return nil, ErrDenied
	}
	return append([]byte("sessionless.managed-source.original.v1\n"+realm+"\n"), raw...), nil
}

// OriginalFundingReceiptV1 encodes an already obtained signature, not a
// publication or verification. The signer must have read authentic DB results.
func OriginalFundingReceiptV1(signature []byte) (string, error) {
	if len(signature) != ed25519.SignatureSize {
		return "", ErrDenied
	}
	return originalRefPrefixV1 + base64.RawURLEncoding.EncodeToString(signature), nil
}

// VerifyFundingDeclarationV1 authenticates the proposed immutable declaration
// against the reviewed issuer before any publication. It does not publish or
// establish current state; the original callback may assign authoritative time.
func (v *VerifierV1) VerifyFundingDeclarationV1(row domain.AttemptSpendingAuthorizationCurrentV1) error {
	if v == nil || row.Validate() != nil {
		return ErrDenied
	}
	installation, ok := v.installations[row.SourceProfile.Digest]
	if !ok || row.SourceProfile != installation.reference {
		return ErrDenied
	}
	return v.verifyFundingDeclaration(row, installation.funding)
}

func (v *VerifierV1) verifyFundingDeclaration(row domain.AttemptSpendingAuthorizationCurrentV1, key ed25519.PublicKey) error {
	signature, ok := readSignature(row.SourceAuthorization.Ref, fundingRefPrefixV1)
	if !ok {
		return ErrDenied
	}
	transcript, err := FundingSigningBytesV1(v.realm, row)
	if err != nil || !ed25519.Verify(key, transcript, signature) {
		return ErrDenied
	}
	return nil
}

func readSignature(ref, prefix string) ([]byte, bool) {
	encoded, ok := strings.CutPrefix(ref, prefix)
	if !ok || len(encoded) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return nil, false
	}
	signature, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	return signature, err == nil && len(signature) == ed25519.SignatureSize && base64.RawURLEncoding.EncodeToString(signature) == encoded
}

// VerifyOwnedAttemptEffectSource authenticates historical original data for a
// Store retry. The Store separately checks live membership, canonical heads,
// time, the claimant and the held reservation in the same transaction.
func (v *VerifierV1) VerifyOwnedAttemptEffectSource(source domain.AttemptExecutionSourceV1) error {
	if v == nil || source.Validate() != nil {
		return ErrDenied
	}
	installation, ok := v.installations[source.Profile.Digest]
	if !ok || source.Profile != installation.reference {
		return ErrDenied
	}
	signature, ok := readSignature(source.ManagedFundingReceipt, originalRefPrefixV1)
	if !ok {
		return ErrDenied
	}
	transcript, err := OriginalSigningBytesV1(v.realm, source)
	if err != nil || !ed25519.Verify(installation.funding, transcript, signature) {
		return ErrDenied
	}
	for _, row := range source.Spending {
		if v.verifyFundingDeclaration(row, installation.funding) != nil {
			return ErrDenied
		}
	}
	derived, err := domain.BuildOwnedAgentExecutionPackageV1(source.Scope, installation.profile, source.Spending, source.IssuedAt)
	if err != nil {
		return ErrDenied
	}
	derived.Source.ManagedFundingReceipt = source.ManagedFundingReceipt
	want, err := domain.EncodeAttemptExecutionSourceV1(derived.Source)
	if err != nil {
		return ErrDenied
	}
	got, err := domain.EncodeAttemptExecutionSourceV1(source)
	if err != nil || len(got) > domain.OwnedExecutionSourceProducerMaxBytesV1 || !bytes.Equal(want, got) {
		return ErrDenied
	}
	return nil
}

func validRealm(realm string) bool {
	return domain.ValidateOpaqueID("managed_source.realm", realm) == nil
}

func validKey(key ed25519.PublicKey) bool {
	return len(key) == ed25519.PublicKeySize && !bytes.Equal(key, make([]byte, ed25519.PublicKeySize))
}
