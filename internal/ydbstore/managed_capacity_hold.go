package ydbstore

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ydbpartition"
)

const managedSlotReadSQLV2 = `SELECT SUBSTRING(CAST(state AS String),0,33),
 SUBSTRING(CAST(active_run_id AS String),0,161), SUBSTRING(CAST(active_reservation_id AS String),0,161),
 blocked_until, updated_at, SUBSTRING(local_capacity_association,0,32769), SUBSTRING(CAST(local_capacity_digest AS String),0,65),
 SUBSTRING(managed_capacity_association,0,32769), SUBSTRING(CAST(managed_capacity_digest AS String),0,65)
 FROM subscription_scheduler_slots WHERE tenant_id=$1 AND subscription_connection_id=$2`

const managedExpiryReadSQLV2 = `SELECT shard_bucket, expires_at,
 SUBSTRING(CAST(tenant_id AS String),0,161), SUBSTRING(CAST(quota_reservation_id AS String),0,161),
 SUBSTRING(CAST(run_id AS String),0,161), SUBSTRING(CAST(subscription_connection_id AS String),0,161),
 SUBSTRING(local_capacity_association,0,32769), SUBSTRING(CAST(local_capacity_digest AS String),0,65),
 SUBSTRING(managed_capacity_association,0,32769), SUBSTRING(CAST(managed_capacity_digest AS String),0,65)
 FROM quota_expiry_v2 WHERE shard_bucket=$1 AND expires_at=$2 AND tenant_id=$3 AND quota_reservation_id=$4`

const managedSlotWriteSQLV2 = `UPSERT INTO subscription_scheduler_slots
 (tenant_id, subscription_connection_id, state, active_run_id, active_reservation_id, blocked_until, updated_at,
  local_capacity_association, local_capacity_digest, managed_capacity_association, managed_capacity_digest)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`

const managedQuotaWriteSQLV2 = `UPSERT INTO quota_reservations
 (tenant_id, quota_reservation_id, run_id, subscription_connection_id, status, capacity_units,
  held_at, expires_at, retention_expire_at, payload)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,CAST($10 AS JsonDocument))`

const managedExpiryWriteSQLV2 = `UPSERT INTO quota_expiry_v2
 (shard_bucket, expires_at, tenant_id, quota_reservation_id, run_id, subscription_connection_id,
  local_capacity_association, local_capacity_digest, managed_capacity_association, managed_capacity_digest)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`

const managedExpiryDeleteSQLV2 = `DELETE FROM quota_expiry_v2
 WHERE shard_bucket=$1 AND expires_at=$2 AND tenant_id=$3 AND quota_reservation_id=$4`

var inactiveManagedBlockV2 = time.Unix(0, 0).UTC()

// managedCapacityHoldV2 is the storage-only sequence within an already owned
// serializable callback. The future caller must authenticate current source,
// actor, lease/effect and tenant limits before use. These private functions
// neither enter a transaction nor compose a serving path on their own.
type managedCapacityHoldV2 struct {
	q        *ownedAuthorityQuery
	tx       *stateTx
	run      domain.Run
	original domain.QuotaReservation
	physical capacityStorageV2
	bucket   uint32
}

func newManagedCapacityHoldV2(ctx context.Context, tx *stateTx, run domain.Run, original domain.QuotaReservation) (managedCapacityHoldV2, error) {
	if tx == nil || tx.store == nil || ctx.Err() != nil {
		return managedCapacityHoldV2{}, domain.ErrMembershipDenied
	}
	q, bounded := tx.sqlTx.(*ownedAuthorityQuery)
	if !bounded || q == nil || q.budget == nil || q.budget.check() != nil || q.at.IsZero() ||
		run.ManagedCapacityAssociation == nil || run.TenantID != tx.tenantID || run.UpdatedAt.After(q.at) ||
		original.ValidateForRun(run) != nil || original.Status != domain.ReservationHeld || original.CapacityUnits != 1 ||
		!original.UpdatedAt.Equal(original.HeldAt) || original.HeldAt.After(q.at) ||
		original.HeldAt.Nanosecond()%1000 != 0 || original.ExpiresAt.Nanosecond()%1000 != 0 {
		return managedCapacityHoldV2{}, domain.ErrMembershipDenied
	}
	physical, err := encodeCapacityStorageV2(run.TenantID, "", nil, run.ManagedCapacityAssociation)
	if err != nil {
		return managedCapacityHoldV2{}, err
	}
	bucket, err := ydbpartition.BucketV1(string(original.ID))
	if err != nil {
		return managedCapacityHoldV2{}, err
	}
	return managedCapacityHoldV2{q: q, tx: tx, run: run.Clone(), original: original.Clone(), physical: physical, bucket: bucket}, nil
}

func (m managedCapacityHoldV2) readSlot(ctx context.Context) (domain.SubscriptionSchedulerSlot, bool, error) {
	var state, runID, holdID string
	var blocked, updated time.Time
	stored := capacityStorageV2{capacityStorageV1: capacityStorageV1{key: m.physical.key}}
	err := m.q.scanMetadata(ctx, managedSlotReadSQLV2, []any{m.run.TenantID, m.physical.key},
		&state, &runID, &holdID, &blocked, &updated, &stored.association, &stored.digest, &stored.managedAssociation, &stored.managedDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.SubscriptionSchedulerSlot{}, false, nil
	}
	if err != nil {
		return domain.SubscriptionSchedulerSlot{}, false, err
	}
	if stored != m.physical || len(state) > 32 || len(runID) > 160 || len(holdID) > 160 ||
		updated.After(m.q.at) || (!blocked.Equal(inactiveManagedBlockV2) && state != string(domain.SchedulerBlockedUntilReset)) {
		return domain.SubscriptionSchedulerSlot{}, false, domain.ErrMembershipDenied
	}
	_, _, association, err := decodeCapacityStorageV2(m.run.TenantID, stored)
	if err != nil {
		return domain.SubscriptionSchedulerSlot{}, false, err
	}
	slot := domain.SubscriptionSchedulerSlot{TenantID: m.run.TenantID, ManagedCapacityAssociation: association, State: domain.SchedulerState(state),
		ActiveRunID: domain.RunID(runID), ActiveReservationID: domain.QuotaReservationID(holdID), UpdatedAt: updated}
	if (slot.State == domain.SchedulerPressured) != (slot.ActiveRunID != "") {
		return domain.SubscriptionSchedulerSlot{}, false, domain.ErrMembershipDenied
	}
	if slot.State == domain.SchedulerBlockedUntilReset {
		slot.BlockedUntil = &blocked
	}
	return slot, true, slot.Validate()
}

func (m managedCapacityHoldV2) readExpiry(ctx context.Context) (bool, error) {
	v := m.original
	var rowBucket uint32
	var expires time.Time
	var tenant, id, run string
	var stored capacityStorageV2
	err := m.q.scanMetadata(ctx, managedExpiryReadSQLV2, []any{m.bucket, v.ExpiresAt, v.TenantID, v.ID},
		&rowBucket, &expires, &tenant, &id, &run, &stored.key, &stored.association, &stored.digest, &stored.managedAssociation, &stored.managedDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if rowBucket != m.bucket || !expires.Equal(v.ExpiresAt) || tenant != string(v.TenantID) ||
		id != string(v.ID) || run != string(v.RunID) || stored != m.physical {
		return false, domain.ErrMembershipDenied
	}
	_, _, _, err = decodeCapacityStorageV2(v.TenantID, stored)
	return err == nil, err
}

func (m managedCapacityHoldV2) writeSlot(ctx context.Context, occupied bool) error {
	state := domain.SchedulerReady
	var run domain.RunID
	var id domain.QuotaReservationID
	if occupied {
		state, run, id = domain.SchedulerPressured, m.original.RunID, m.original.ID
	}
	_, err := m.q.ExecContext(ctx, managedSlotWriteSQLV2, m.original.TenantID, m.physical.key, state, run, id,
		inactiveManagedBlockV2, m.q.at, m.physical.association, m.physical.digest, m.physical.managedAssociation, m.physical.managedDigest)
	return err
}

func (m managedCapacityHoldV2) writeQuota(ctx context.Context, v domain.QuotaReservation) error {
	payload, err := marshal(v)
	if err != nil || len(payload) > ownedAuthorityHeadBytes {
		return domain.ErrMembershipDenied
	}
	_, err = m.q.ExecContext(ctx, managedQuotaWriteSQLV2, v.TenantID, v.ID, v.RunID, v.SubscriptionConnectionID, v.Status,
		v.CapacityUnits, v.HeldAt, v.ExpiresAt, v.ExpiresAt.Add(m.tx.store.operationalRetention), payload)
	return err
}

func (m managedCapacityHoldV2) matchesOriginal(stored domain.QuotaReservation) bool {
	v := m.original
	return stored.ID == v.ID && stored.TenantID == v.TenantID && stored.RunID == v.RunID &&
		stored.SubscriptionConnectionID == "" && stored.LocalCapacityAssociation == nil &&
		stored.ManagedCapacityAssociation != nil && *stored.ManagedCapacityAssociation == *v.ManagedCapacityAssociation &&
		stored.CapacityUnits == v.CapacityUnits && stored.HeldAt.Equal(v.HeldAt) && stored.ExpiresAt.Equal(v.ExpiresAt)
}

func (m managedCapacityHoldV2) slotOwnsHold(slot domain.SubscriptionSchedulerSlot) bool {
	return slot.State == domain.SchedulerPressured && slot.ActiveRunID == m.original.RunID && slot.ActiveReservationID == m.original.ID
}

// reserve correlates all three keys before the first write. Ambiguous failure
// is reconciled by an exact read-only replay; missing/partial rows never
// authorize repairing an old hold or recreating a reservation.
func (m managedCapacityHoldV2) reserve(ctx context.Context) (replay bool, err error) {
	v := m.original
	if m.run.Status != domain.RunQueued || !v.ExpiresAt.After(m.q.at) {
		return false, domain.ErrMembershipDenied
	}
	previous, found, err := readQuotaReservationStorageV1(ctx, m.tx, m.run, v.ID)
	if err != nil {
		return false, err
	}
	slot, slotFound, err := m.readSlot(ctx)
	if err != nil {
		return false, err
	}
	expiryFound, err := m.readExpiry(ctx)
	if err != nil {
		return false, err
	}
	if found {
		if !m.matchesOriginal(previous) || previous.Status != domain.ReservationHeld || !previous.UpdatedAt.Equal(v.UpdatedAt) ||
			!slotFound || !m.slotOwnsHold(slot) || !expiryFound {
			return false, domain.ErrMembershipDenied
		}
		return true, nil
	}
	if expiryFound || !v.HeldAt.Equal(m.q.at) || (slotFound && (slot.State != domain.SchedulerReady || slot.ActiveRunID != "")) {
		return false, domain.ErrMembershipDenied
	}
	if err := m.writeQuota(ctx, v); err != nil {
		return false, err
	}
	if _, err := m.q.ExecContext(ctx, managedExpiryWriteSQLV2, m.bucket, v.ExpiresAt, v.TenantID, v.ID, v.RunID, m.physical.key,
		m.physical.association, m.physical.digest, m.physical.managedAssociation, m.physical.managedDigest); err != nil {
		return false, err
	}
	return false, m.writeSlot(ctx, true)
}

// release is storage correspondence only. Even after an outer authority
// check, expiry requires the original queued Run and its deadline; normal
// terminal closure requires a terminal Run. Replay does not retime a record
// or clear a slot that has since been assigned to a different attempt.
func (m managedCapacityHoldV2) release(ctx context.Context, to domain.ReservationStatus) (replay bool, err error) {
	v := m.original
	switch to {
	case domain.ReservationExpired:
		if v.ExpiresAt.After(m.q.at) || (m.run.Status != domain.RunQueued && m.run.Status != domain.RunQuotaBlocked) {
			return false, domain.ErrMembershipDenied
		}
	case domain.ReservationCommitted:
		if m.run.Status != domain.RunSucceeded {
			return false, domain.ErrMembershipDenied
		}
	case domain.ReservationReleased:
		if m.run.Status != domain.RunFailed && m.run.Status != domain.RunCancelled {
			return false, domain.ErrMembershipDenied
		}
	default:
		return false, domain.ErrMembershipDenied
	}
	previous, found, err := readQuotaReservationStorageV1(ctx, m.tx, m.run, v.ID)
	if err != nil {
		return false, err
	}
	if !found || !m.matchesOriginal(previous) || previous.UpdatedAt.After(m.q.at) {
		return false, domain.ErrMembershipDenied
	}
	slot, slotFound, err := m.readSlot(ctx)
	if err != nil {
		return false, err
	}
	expiryFound, err := m.readExpiry(ctx)
	if err != nil {
		return false, err
	}
	if previous.Status == to {
		if !slotFound || slot.ActiveRunID == v.RunID || slot.ActiveReservationID == v.ID || expiryFound {
			return false, domain.ErrMembershipDenied
		}
		return true, nil
	}
	if to == domain.ReservationExpired && m.run.Status != domain.RunQueued {
		return false, domain.ErrMembershipDenied // A quota-blocked Run can only replay its already committed expiry.
	}
	if !slotFound || !m.slotOwnsHold(slot) || !expiryFound || previous.Status != domain.ReservationHeld ||
		!previous.UpdatedAt.Equal(v.UpdatedAt) || previous.Transition(to, m.q.at) != nil {
		return false, domain.ErrMembershipDenied
	}
	if _, err := m.q.ExecContext(ctx, managedExpiryDeleteSQLV2, m.bucket, v.ExpiresAt, v.TenantID, v.ID); err != nil {
		return false, err
	}
	if err := m.writeQuota(ctx, previous); err != nil {
		return false, err
	}
	return false, m.writeSlot(ctx, false)
}
