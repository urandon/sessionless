package domain_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
)

func managedCapacityProjectionFixture(t *testing.T) (domain.Run, domain.Attempt, domain.DispatchOutbox, domain.WorkerJob, domain.AttemptExecutionSourceV1) {
	t.Helper()
	run, attempt, outbox, job := localCapacityProjectionFixture(t, false, false)
	p, at := managedCurrentProfileFixture(t)
	scope := domain.AttemptExecutionSourceScopeV1{TenantID: run.TenantID, OwnerUserID: job.CredentialOwnerUserID, SessionID: run.SessionID, RunID: run.ID, AttemptID: attempt.ID}
	var spending []domain.AttemptSpendingAuthorizationCurrentV1
	for _, kind := range domain.OwnedSpendingComponentsV1(p.Locator.Profile) {
		spending = append(spending, ownedSpendingFixtureForSource(t, p, kind, domain.AttemptSpendingManagedSourceV1))
	}
	pkg := mustAdmissionPackage(t, scope, p, spending, at)
	// This is an inert DATA projection test. Actual signature verification has
	// independent original-source tests and is never implied by this marker.
	pkg.Source.ManagedFundingReceipt = "synthetic-managed-original-data"
	record, err := domain.EncodeAttemptExecutionSourceV1(pkg.Source)
	if err != nil {
		t.Fatal(err)
	}
	a := domain.ManagedCapacityAssociationV1{Version: 1, TenantID: run.TenantID, OwnerUserID: job.CredentialOwnerUserID, ResourceKind: p.Resource.Kind, ResourceID: p.Resource.ResourceID}
	run.SubscriptionConnectionID, run.ManagedCapacityAssociation = "", &a
	job.ManagedCapacityAssociation, outbox.ManagedCapacityAssociation = &a, &a
	job.ManagedDispatchOutboxID = outbox.ID
	job.OwnedExecutionSourceRecord, outbox.OwnedExecutionSourceRecord = string(record), string(record)
	job.ExecutionPlacementV2, outbox.ExecutionPlacementV2 = pkg.Placement, pkg.Placement
	job.HarnessBinding, outbox.HarnessBinding = pkg.Binding, pkg.Binding
	job.SubstrateBinding, outbox.SubstrateBinding = &pkg.Substrate, &pkg.Substrate
	job.AdmissionCostCeiling, outbox.AdmissionCostCeiling = &pkg.Cost, &pkg.Cost
	return run, attempt, outbox, job, pkg.Source
}

func TestManagedCapacityRunOutboxAndJobKeepExactOriginal(t *testing.T) {
	run, attempt, outbox, job, original := managedCapacityProjectionFixture(t)
	if err := job.ValidateForRun(run); err != nil {
		t.Fatalf("managed job: %v", err)
	}
	if err := outbox.ValidateForAttempt(run, attempt); err != nil {
		t.Fatalf("managed outbox: %v", err)
	}
	cloneRun, cloneJob, cloneOutbox := run.Clone(), job.Clone(), outbox.Clone()
	cloneRun.ManagedCapacityAssociation.ResourceID = "another-run-account"
	cloneJob.ManagedCapacityAssociation.ResourceID = "another-job-account"
	cloneOutbox.ManagedCapacityAssociation.ResourceID = "another-outbox-account"
	if run.ManagedCapacityAssociation.ResourceID != original.Profile.Locator.ResourceID ||
		job.ManagedCapacityAssociation.ResourceID != original.Profile.Locator.ResourceID ||
		outbox.ManagedCapacityAssociation.ResourceID != original.Profile.Locator.ResourceID {
		t.Fatal("clone overwrote the original resource")
	}
	for _, fault := range []string{"missing arm", "changed resource", "changed owner", "managed falls back to subscription", "mixed run", "mixed projection", "missing receipt", "foreign source session"} {
		t.Run(fault, func(t *testing.T) {
			r, a, o, j, s := managedCapacityProjectionFixture(t)
			projected := *r.ManagedCapacityAssociation
			o.ManagedCapacityAssociation, j.ManagedCapacityAssociation = &projected, &projected
			switch fault {
			case "missing arm":
				o.ManagedCapacityAssociation, j.ManagedCapacityAssociation = nil, nil
			case "changed resource":
				projected.ResourceID = "foreign-account"
			case "changed owner":
				projected.OwnerUserID = "foreign-owner"
			case "managed falls back to subscription":
				r.ManagedCapacityAssociation, r.SubscriptionConnectionID = nil, "legacy-subscription"
				o.ManagedCapacityAssociation, j.ManagedCapacityAssociation = nil, nil
			case "mixed run":
				r.SubscriptionConnectionID = "legacy-subscription"
			case "mixed projection":
				local := domain.LocalCapacityAssociationV1{Version: 1, Kind: domain.ProviderResourceLocalEndpointV1, TenantID: r.TenantID, OwnerUserID: projected.OwnerUserID, ResourceID: "local"}
				o.LocalCapacityAssociation, j.LocalCapacityAssociation = &local, &local
			case "missing receipt":
				s.ManagedFundingReceipt = ""
			case "foreign source session":
				s.Scope.SessionID = "foreign-session"
				for i := range s.Spending {
					s.Spending[i].SessionID = s.Scope.SessionID
					bindOwnedSpendingSource(t, &s.Spending[i])
				}
			}
			body, err := domain.EncodeAttemptExecutionSourceV1(s)
			if err != nil {
				t.Fatalf("negative requires structurally valid original bytes: %v", err)
			}
			o.OwnedExecutionSourceRecord, j.OwnedExecutionSourceRecord = string(body), string(body)
			if err := j.ValidateForRun(r); err == nil {
				t.Error("job accepted cross-arm or mismatched input")
			}
			if err := o.ValidateForAttempt(r, a); err == nil {
				t.Error("outbox accepted cross-arm or mismatched input")
			}
		})
	}
}

func TestManagedCapacityQuotaAndSlotKeepRunResource(t *testing.T) {
	run, attempt, _, _, _ := managedCapacityProjectionFixture(t)
	a := run.ManagedCapacityAssociation
	hold := domain.QuotaReservation{ID: "managed-hold", TenantID: run.TenantID, RunID: run.ID, ManagedCapacityAssociation: a,
		Status: domain.ReservationHeld, CapacityUnits: 1, HeldAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, ExpiresAt: run.CreatedAt.Add(time.Minute)}
	usage := domain.UsageObservation{ID: "usage", TenantID: run.TenantID, RunID: run.ID, AttemptID: attempt.ID, ManagedCapacityAssociation: a,
		Source: domain.UsageSourceProvider, InputTokens: new(uint64), ObservedAt: run.CreatedAt}
	slot := domain.SubscriptionSchedulerSlot{TenantID: run.TenantID, ManagedCapacityAssociation: a, State: domain.SchedulerReady, UpdatedAt: run.UpdatedAt}
	if err := hold.ValidateForRun(run); err != nil {
		t.Fatalf("managed reservation: %v", err)
	}
	if err := usage.ValidateForAttempt(run, attempt); err != nil {
		t.Fatalf("managed usage: %v", err)
	}
	if err := slot.Validate(); err != nil {
		t.Fatalf("managed slot: %v", err)
	}
	altered := hold.Clone()
	altered.ManagedCapacityAssociation.ResourceID = "different-account"
	if hold.ManagedCapacityAssociation.ResourceID == "different-account" || altered.ValidateForRun(run) == nil {
		t.Fatal("reservation accepted different resource or mutated original")
	}
	usage.ManagedCapacityAssociation = nil
	slot.SubscriptionConnectionID = "subscription"
	if usage.ValidateForAttempt(run, attempt) == nil || slot.Validate() == nil {
		t.Fatal("missing usage association or mixed scheduler slot accepted")
	}
	slot.SubscriptionConnectionID = ""
	slot.TenantID = "foreign-tenant"
	if slot.Validate() == nil {
		t.Fatal("foreign tenant accepted by slot")
	}
}

func TestManagedCapacityRunJSONClosedAndLegacyBytesUnchanged(t *testing.T) {
	run, _, _, _, _ := managedCapacityProjectionFixture(t)
	raw, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	var restored domain.Run
	if err := json.Unmarshal(raw, &restored); err != nil || restored.Validate() != nil ||
		restored.ManagedCapacityAssociation == nil || *restored.ManagedCapacityAssociation != *run.ManagedCapacityAssociation {
		t.Fatalf("canonical Run lost managed resource: %v", err)
	}
	const key = `"managed_capacity_association"`
	for _, changed := range [][]byte{
		append([]byte(`{"managed_capacity_association":null,`), raw[1:]...),
		bytes.Replace(raw, []byte(key), []byte(`"Managed_capacity_association"`), 1),
		append([]byte(`{"subscription_connection_id":"subscription",`), raw[1:]...),
	} {
		var decoded domain.Run
		if err := json.Unmarshal(changed, &decoded); err == nil && decoded.Validate() == nil {
			t.Fatalf("noncanonical or mixed run accepted: %s", changed)
		}
	}
	for _, local := range []bool{false, true} {
		r, _, o, j := localCapacityProjectionFixture(t, local, false)
		for _, v := range []any{r, o, j} {
			raw, err := json.Marshal(v)
			if err != nil || strings.Contains(string(raw), "managed_capacity_association") {
				t.Fatalf("predecessor unexpectedly gained managed bytes: %T %v", v, err)
			}
		}
	}
}
