package ydbstore

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

func TestManagedCapacityStorageV2UsesExactSeparatePair(t *testing.T) {
	const tenant = domain.TenantID("tenant-a")
	managed := domain.ManagedCapacityAssociationV1{Version: 1, TenantID: tenant, OwnerUserID: "owner-a", ResourceKind: domain.ProviderResourceAPIAccountV1, ResourceID: "managed-resource"}
	local := domain.LocalCapacityAssociationV1{Version: 1, Kind: domain.ProviderResourceLocalEndpointV1, TenantID: tenant, OwnerUserID: "owner-a", ResourceID: "local-resource"}
	v1Local, err := encodeCapacityStorageV1(tenant, "", &local)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := encodeCapacityStorageV2(tenant, "", nil, &managed)
	if err != nil {
		t.Fatal(err)
	}
	sub, l, m, err := decodeCapacityStorageV2(tenant, stored)
	if err != nil || sub != "" || l != nil || m == nil || *m != managed || stored.association.Valid || stored.digest.Valid {
		t.Fatalf("managed pair lost its exact arm: %v", err)
	}
	for _, prior := range []struct {
		sub   domain.SubscriptionConnectionID
		local *domain.LocalCapacityAssociationV1
	}{
		{sub: "subscription"}, {local: &local},
	} {
		v1, err := encodeCapacityStorageV1(tenant, prior.sub, prior.local)
		if err != nil {
			t.Fatal(err)
		}
		v2, err := encodeCapacityStorageV2(tenant, prior.sub, prior.local, nil)
		if err != nil || v2 != (capacityStorageV2{capacityStorageV1: v1}) {
			t.Fatalf("changed original arm's storage bytes/key: %v", err)
		}
		sub, l, m, err := decodeCapacityStorageV2(tenant, v2)
		if err != nil || sub != prior.sub || !reflect.DeepEqual(l, prior.local) || m != nil {
			t.Fatalf("old arm gained managed capacity: %v", err)
		}
	}
	for _, fault := range []string{"partial", "null with stale data", "mixed", "mixed local partial", "wrong key", "no pair", "wrong digest", "noncanonical", "foreign tenant", "legacy address"} {
		t.Run(fault, func(t *testing.T) {
			value, scope := stored, tenant
			switch fault {
			case "partial":
				value.managedDigest = sql.NullString{}
			case "null with stale data":
				value.managedAssociation.Valid = false
			case "mixed":
				value.association, value.digest = v1Local.association, v1Local.digest
			case "mixed local partial":
				value.association = v1Local.association
			case "wrong key":
				value.key = "managed-v1/" + strings.Repeat("a", 64)
			case "no pair":
				value.managedAssociation, value.managedDigest = sql.NullString{}, sql.NullString{}
			case "wrong digest":
				value.managedDigest.String = strings.Repeat("a", 64)
			case "noncanonical":
				value.managedAssociation.String = " " + value.managedAssociation.String
			case "foreign tenant":
				scope = "foreign-tenant"
			case "legacy address":
				value.key = "subscription"
			}
			sub, l, m, err := decodeCapacityStorageV2(scope, value)
			if !errors.Is(err, domain.ErrMembershipDenied) || sub != "" || l != nil || m != nil {
				t.Fatalf("bad pair returned partial capacity: %v", err)
			}
		})
	}
	if _, err := encodeCapacityStorageV2(tenant, "subscription", &local, &managed); !errors.Is(err, domain.ErrMembershipDenied) {
		t.Fatal("mixed source encoded")
	}
}

func TestManagedCanonicalQuotaReservationReadRejectsMixedArms(t *testing.T) {
	for _, fault := range []string{"exact", "foreign resource", "missing", "null", "local null", "subscription empty", "scalar changed"} {
		t.Run(fault, func(t *testing.T) {
			fixture, store, reservation := quotaCapacityFixture(t, false)
			a := domain.ManagedCapacityAssociationV1{Version: 1, TenantID: reservation.TenantID, OwnerUserID: "owner-a", ResourceKind: domain.ProviderResourceRouterAccountV1, ResourceID: "managed-resource"}
			fixture.run.SubscriptionConnectionID, fixture.run.ManagedCapacityAssociation = "", &a
			reservation.SubscriptionConnectionID, reservation.ManagedCapacityAssociation = "", &a
			before := reservation.Clone()
			quotaJSON, err := json.Marshal(reservation)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(quotaJSON, &fields); err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "foreign resource":
				a.ResourceID = "another-resource"
				fields["managed_capacity_association"], _ = json.Marshal(a)
				fixture.run.ManagedCapacityAssociation = before.ManagedCapacityAssociation
			case "missing":
				delete(fields, "managed_capacity_association")
			case "null":
				fields["managed_capacity_association"] = json.RawMessage("null")
			case "local null":
				fields["local_capacity_association"] = json.RawMessage("null")
			case "subscription empty":
				fields["subscription_connection_id"] = json.RawMessage(`""`)
			}
			quotaJSON, err = json.Marshal(fields) // simulate JSONDocument reordering
			if err != nil {
				t.Fatal(err)
			}
			scalar := ""
			if fault == "scalar changed" {
				scalar = "subscription"
			}
			fixture.quota = []driver.Value{string(quotaJSON), string(reservation.ID), string(reservation.TenantID), string(reservation.RunID), scalar,
				string(reservation.Status), int64(reservation.CapacityUnits), reservation.HeldAt, reservation.ExpiresAt, reservation.ExpiresAt}
			tx, err := store.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelSerializable})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			state := &stateTx{store: store, sqlTx: tx, tenantID: reservation.TenantID}
			got, found, err := readQuotaReservationStorageV1(t.Context(), state, fixture.run, reservation.ID)
			if fault == "exact" {
				if err != nil || !found || !reflect.DeepEqual(got, before) {
					t.Fatalf("exact managed reservation lost at canonical reader: found=%t err=%v", found, err)
				}
			} else if !errors.Is(err, domain.ErrMembershipDenied) || found || !reflect.DeepEqual(got, domain.QuotaReservation{}) {
				t.Fatalf("changed reservation returned permitted DATA: found=%t err=%v", found, err)
			}
			if fixture.queries != 1 || fixture.writes != 0 || fixture.commits != 0 {
				t.Fatalf("unexpected reads/writes/commits: %d/%d/%d", fixture.queries, fixture.writes, fixture.commits)
			}
		})
	}
}

func TestManagedCapacityLegacyServingWritersStayClosed(t *testing.T) {
	a := &domain.ManagedCapacityAssociationV1{Version: 1, TenantID: "tenant-a", OwnerUserID: "owner-a", ResourceKind: domain.ProviderResourceAPIAccountV1, ResourceID: "managed-resource"}
	ctx := t.Context()
	tx := &stateTx{tenantID: a.TenantID} // no SQL: even a read would fail this fixture
	run := domain.Run{TenantID: a.TenantID, ManagedCapacityAssociation: a}
	for _, step := range []struct {
		name string
		try  func() error
	}{
		{"run", func() error { return tx.PutRun(ctx, run) }},
		{"quota", func() error {
			return tx.PutQuotaReservation(ctx, domain.QuotaReservation{ManagedCapacityAssociation: a})
		}},
		{"usage", func() error {
			return tx.AppendUsageObservation(ctx, domain.UsageObservation{ManagedCapacityAssociation: a})
		}},
		{"job", func() error { return tx.PutWorkerJob(ctx, domain.WorkerJob{ManagedCapacityAssociation: a}) }},
		{"outbox", func() error { return tx.PutDispatchOutbox(ctx, domain.DispatchOutbox{ManagedCapacityAssociation: a}) }},
		{"slot", func() error {
			return writeSchedulerSlot(ctx, tx, domain.SubscriptionSchedulerSlot{ManagedCapacityAssociation: a})
		}},
		{"worker hold", func() error {
			_, _, err := readWorkerQuotaReservationStorageV1(ctx, tx, run, "reservation")
			return err
		}},
	} {
		t.Run(step.name, func(t *testing.T) {
			if err := step.try(); !errors.Is(err, domain.ErrMembershipDenied) {
				t.Fatalf("managed arm reached uninstalled serving path: %v", err)
			}
		})
	}
}

func TestManagedCapacityLegacyWriteParentDeniesSeededRun(t *testing.T) {
	for _, path := range []string{"attempt", "lease", "checkpoint", "artifact", "worker claim"} {
		t.Run(path, func(t *testing.T) {
			fixture, store, _ := quotaCapacityFixture(t, false)
			run := &fixture.run
			run.SubscriptionConnectionID = ""
			run.ManagedCapacityAssociation = &domain.ManagedCapacityAssociationV1{
				Version: 1, TenantID: run.TenantID, OwnerUserID: "owner-a", ResourceKind: domain.ProviderResourceAPIAccountV1, ResourceID: "resource-a",
			}
			if err := run.Validate(); err != nil {
				t.Fatalf("seed must be a valid managed Run: %v", err)
			}
			ctx := t.Context()
			var err error
			if path == "worker claim" {
				var claimed domain.Lease
				claimed, err = store.ClaimWorkerLease(ctx, ports.WorkerLeaseRequest{
					TenantID: run.TenantID, RunID: run.ID, AttemptID: "attempt", LeaseID: "lease", WorkerID: "worker",
					Now: run.CreatedAt, ExpiresAt: run.CreatedAt.Add(time.Minute),
				})
				if claimed != (domain.Lease{}) {
					t.Fatal("managed claim returned a lease")
				}
			} else {
				err = store.Transact(ctx, run.TenantID, func(tx ports.StateTx) error {
					switch path {
					case "attempt":
						return tx.PutAttempt(ctx, domain.Attempt{TenantID: run.TenantID, RunID: run.ID, ID: "attempt"})
					case "lease":
						return tx.PutLease(ctx, domain.Lease{TenantID: run.TenantID, RunID: run.ID, AttemptID: "attempt", ID: "lease"})
					case "checkpoint":
						return tx.PutCheckpoint(ctx, domain.Checkpoint{TenantID: run.TenantID, RunID: run.ID, AttemptID: "attempt"})
					case "artifact":
						return tx.PutArtifactManifest(ctx, domain.ArtifactManifest{TenantID: run.TenantID, RunID: run.ID})
					default:
						t.Fatalf("unrecognized write path %q", path)
						return nil
					}
				})
			}
			if !errors.Is(err, domain.ErrMembershipDenied) || fixture.queries != 1 || fixture.writes != 0 || fixture.commits != 0 {
				t.Fatalf("write parent did not deny before side effects: err=%v queries=%d writes=%d commits=%d", err, fixture.queries, fixture.writes, fixture.commits)
			}
		})
	}
}
