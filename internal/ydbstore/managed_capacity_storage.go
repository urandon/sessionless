package ydbstore

import (
	"database/sql"

	"gitcode.com/urandon/sessionless/internal/domain"
)

// capacityStorageV2 is the closed physical shape for the existing slot and
// expiry indexes. Both pairs are nullable, but at most one pair is present.
// The physical key never selects an arm, and neither internal key becomes a
// SubscriptionConnectionID. This codec does not enable a database writer.
type capacityStorageV2 struct {
	capacityStorageV1
	managedAssociation sql.NullString
	managedDigest      sql.NullString
}

func encodeCapacityStorageV2(tenant domain.TenantID, subscription domain.SubscriptionConnectionID, local *domain.LocalCapacityAssociationV1, managed *domain.ManagedCapacityAssociationV1) (capacityStorageV2, error) {
	if managed == nil {
		base, err := encodeCapacityStorageV1(tenant, subscription, local)
		return capacityStorageV2{capacityStorageV1: base}, err
	}
	if tenant.Validate() != nil || subscription != "" || local != nil || managed.Validate() != nil || managed.TenantID != tenant {
		return capacityStorageV2{}, domain.ErrMembershipDenied
	}
	raw, err := domain.EncodeManagedCapacityAssociationV1(*managed)
	if err != nil {
		return capacityStorageV2{}, domain.ErrMembershipDenied
	}
	digest, err := managed.Digest()
	if err != nil {
		return capacityStorageV2{}, domain.ErrMembershipDenied
	}
	key, err := managed.CapacityKey()
	if err != nil {
		return capacityStorageV2{}, domain.ErrMembershipDenied
	}
	return capacityStorageV2{
		capacityStorageV1:  capacityStorageV1{key: key},
		managedAssociation: sql.NullString{String: string(raw), Valid: true},
		managedDigest:      sql.NullString{String: digest, Valid: true},
	}, nil
}

func decodeCapacityStorageV2(tenant domain.TenantID, stored capacityStorageV2) (domain.SubscriptionConnectionID, *domain.LocalCapacityAssociationV1, *domain.ManagedCapacityAssociationV1, error) {
	deny := func() (domain.SubscriptionConnectionID, *domain.LocalCapacityAssociationV1, *domain.ManagedCapacityAssociationV1, error) {
		return "", nil, nil, domain.ErrMembershipDenied
	}
	for _, field := range []sql.NullString{stored.association, stored.digest, stored.managedAssociation, stored.managedDigest} {
		if !field.Valid && field.String != "" {
			return deny()
		}
	}
	if stored.managedAssociation.Valid != stored.managedDigest.Valid || stored.association.Valid != stored.digest.Valid {
		return deny()
	}
	if !stored.managedAssociation.Valid {
		subscription, local, err := decodeCapacityStorageV1(tenant, stored.capacityStorageV1)
		return subscription, local, nil, err
	}
	if stored.association.Valid || len(stored.key) != len("managed-v1/")+64 ||
		len(stored.managedDigest.String) != 64 || len(stored.managedAssociation.String) > domain.OwnedAgentCurrentMaxRecordBytesV1 {
		return deny()
	}
	managed, err := domain.DecodeManagedCapacityAssociationV1([]byte(stored.managedAssociation.String))
	if err != nil {
		return deny()
	}
	want, err := encodeCapacityStorageV2(tenant, "", nil, &managed)
	if err != nil || want != stored {
		return deny()
	}
	return "", nil, &managed, nil
}
