package ydbstore

import (
	"bytes"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/serverlessharness"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func (g *managedDispatchFixtureGraph) lookupManagedEffect(statement string) (managedHoldAuthorityRead, bool) {
	if g.leaseClaim == nil {
		return managedHoldAuthorityRead{}, false
	}
	var row []driver.Value
	switch statement {
	case ownedAttemptEffectParentSQL:
		row = g.pending["effect"]
	case ownedAttemptPreparationBurnSQL:
		if g.pending["effect"] != nil {
			row = g.pending["burn"]
			if row == nil {
				row = []driver.Value{int64(0), int64(0), time.Unix(0, 0).UTC(), "", int64(0)}
			}
		}
	case ownedOperationAccountingSQL:
		if g.pending["effect"] != nil {
			row = g.pending["effect-accounting"]
			if row == nil {
				row = []driver.Value{int64(0), int64(0), "", ""}
			}
		}
	default:
		return managedHoldAuthorityRead{}, false
	}
	return managedHoldAuthorityRead{args: []driver.Value{string(g.run.TenantID), string(g.attempt.ID), string(domain.ProviderEffectTurnV1)}, row: row}, true
}

func (g *managedDispatchFixtureGraph) writeManagedEffect(statement string, v []driver.Value) (driver.Result, error) {
	if g.leaseClaim == nil {
		return nil, errManagedStorageFixture
	}
	switch statement {
	case ownedAttemptEffectParentInsertSQL:
		if len(v) != 12 || v[0] != string(g.run.TenantID) || v[1] != string(g.attempt.ID) || v[2] != string(domain.ProviderEffectTurnV1) ||
			v[3] != string(g.run.ID) || v[4] != string(g.leaseClaim.LeaseID) || v[5] != int64(1) || g.pending["effect"] != nil {
			return nil, errManagedStorageFixture
		}
		g.pending["effect"] = append(append([]driver.Value{}, v[:10]...), int64(0), int64(1), int64(1), v[10], v[11])
	case ownedAttemptPreparationBurnUpdateSQL:
		parent := g.pending["effect"]
		if len(v) != 5 || len(parent) != 15 || v[1] != parent[14] || v[2] != parent[0] || v[3] != parent[1] || v[4] != parent[2] || g.pending["burn"] != nil {
			return nil, errManagedStorageFixture
		}
		g.pending["burn"] = []driver.Value{int64(1), int64(1), v[0], v[1], int64(0)}
	case ownedOperationAccountingWriteSQL:
		parent := g.pending["effect"]
		if len(v) != 6 || len(parent) != 15 || v[2] != parent[0] || v[3] != parent[1] || v[4] != parent[2] || v[5] != parent[14] || g.pending["effect-accounting"] != nil {
			return nil, errManagedStorageFixture
		}
		g.pending["effect-accounting"] = []driver.Value{int64(1), int64(1), v[0], v[1]}
	default:
		return nil, errManagedStorageFixture
	}
	return driver.RowsAffected(1), nil
}

func assertManagedWorkerEffectFenced(t *testing.T, f *managedHoldSQLFixture, store *Store, lease domain.Lease) {
	t.Helper()
	ctx := t.Context()
	g := f.dispatch
	issuer, err := serverlessharness.NewCapabilityIssuer(func() time.Time { return f.at }, bytes.NewReader(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	store.attemptEffectGrantIssuer, store.ownedPreparationGrantVerifier = issuer, issuer
	opIssuer, err := serverlessharness.NewOperationCapabilityIssuer(func() time.Time { return f.at }, bytes.NewReader(bytes.Repeat([]byte{7}, 32)), 8)
	if err != nil {
		t.Fatal(err)
	}
	store.attemptOperationIssuer = opIssuer
	request := ports.ReserveAttemptEffectRequestV1{TenantID: lease.TenantID, RunID: lease.RunID, AttemptID: lease.AttemptID,
		LeaseID: lease.ID, FenceToken: lease.FenceToken, PhysicalInvocationClaimID: "synthetic-original-physical-claim"}
	base := cloneLocalInstallationRows(g.rows)
	for _, mode := range []string{"wrong_fence", "missing_expiry", "foreign_outbox_projection", "unknown_provider_generation", "lost_membership", "disagreeing_run_index"} {
		t.Run(mode, func(t *testing.T) {
			g.rows = cloneLocalInstallationRows(base)
			req := request
			switch mode {
			case "wrong_fence":
				req.FenceToken++
			case "missing_expiry":
				delete(g.rows, "lease-expiry")
			case "foreign_outbox_projection":
				g.rows["outbox-physical"][1] = "different-run"
			case "unknown_provider_generation":
				old := f.authorityReads[providerCredentialReadSQL]
				var cred domain.ProviderCredentialBindingV1
				if err := json.Unmarshal([]byte(old.row[7].(string)), &cred); err != nil {
					t.Fatal(err)
				}
				cred.CredentialGeneration++
				f.authorityReads[providerCredentialReadSQL] = managedAdmissionTestCredential(t, cred)
				t.Cleanup(func() { f.authorityReads[providerCredentialReadSQL] = old })
			case "lost_membership":
				old := f.authorityReads[ownedAdmissionPrincipalSQL]
				missing := old
				missing.row = nil
				f.authorityReads[ownedAdmissionPrincipalSQL] = missing
				t.Cleanup(func() { f.authorityReads[ownedAdmissionPrincipalSQL] = old })
			case "disagreeing_run_index":
				g.rows["run-index"][1] = string(domain.RunQueued)
			}
			before, writes := cloneLocalInstallationRows(g.rows), f.writes
			if got, err := store.reserveBoundedOwnedAttemptEffect(t.Context(), req); !errors.Is(err, domain.ErrMembershipDenied) ||
				got.Status != "" || got.Grant != nil || got.ObservationGrant != nil || f.writes != writes || !reflect.DeepEqual(before, g.rows) {
				t.Fatalf("unconfirmed managed effect produced authority or writes: result=%s err=%v", got.Status, err)
			}
		})
	}
	for _, mode := range []string{"first_grant_and_burn", "burn_write_failure", "lost_commit_only_observation"} {
		t.Run(mode, func(t *testing.T) {
			g.rows = cloneLocalInstallationRows(base)
			if mode == "lost_commit_only_observation" {
				g.firstCommitACK = func() error {
					return retry.RetryableError(errors.New("synthetic effect commit ACK loss"), retry.WithBackoff(retry.TypeNoBackoff))
				}
			}
			call, cancel := ownedAuthorityCallContext(ctx)
			defer cancel()
			budget := call.Value(ownedAuthorityCallContextKey{}).(*ownedAuthorityBudget)
			writes := f.writes
			got, err := store.reserveBoundedOwnedAttemptEffect(call, request)
			if f.writes != writes+1 || g.rows["effect"] == nil || budget.writes != 1 || budget.statements > ownedAuthorityMaxTotalStatements || budget.bytes > ownedAuthorityMaxBytes {
				t.Fatalf("expected one original parent in bounded callback; writes=%d sql=%d bytes=%d result=%s err=%v", f.writes-writes, budget.statements, budget.bytes, got.Status, err)
			}
			if mode == "lost_commit_only_observation" {
				if !errors.Is(err, domain.ErrMembershipDenied) || got.Grant != nil || got.ObservationGrant != nil {
					t.Fatalf("unconfirmed commit exposed a capability: %v", err)
				}
				before := cloneLocalInstallationRows(g.rows)
				obs, err := store.observeBoundedOwnedAttemptEffect(t.Context(), request)
				if err != nil || obs.Status != ports.AttemptEffectReconcileOnlyV1 || obs.Grant != nil || obs.ObservationGrant == nil ||
					f.writes != writes+1 || !reflect.DeepEqual(g.rows, before) {
					t.Fatalf("lost ACK did not recover observation-only parent: %v", err)
				}
				return
			}
			if err != nil || got.Status != ports.AttemptEffectOwnedV1 || got.Grant == nil || got.ObservationGrant != nil || !reflect.DeepEqual(got.Grant.Authority.Lease, lease) ||
				got.Grant.Authority.InvocationDeadline.After(lease.ExpiresAt) || issuer.VerifyGrant(got.Grant.Clone()) != nil {
				t.Fatalf("managed first effect did not use the exact original deadline/fence: status=%q err=%v", got.Status, err)
			}
			if mode == "burn_write_failure" {
				before := cloneLocalInstallationRows(g.rows)
				rollbacks, commits := f.rollbacks, f.commits
				f.failWrite = f.writes + 2 // accounting first; fail its paired preparation burn
				t.Cleanup(func() { f.failWrite = 0 })
				if fresh, err := store.beginBoundedOwnedAttemptPreparation(t.Context(), got.Grant.Clone()); !errors.Is(err, domain.ErrMembershipDenied) ||
					fresh || f.writes != writes+3 || f.rollbacks != rollbacks+1 || f.commits != commits || !reflect.DeepEqual(before, g.rows) {
					t.Fatalf("failed burn exposed authority or left partial accounting: fresh=%t err=%v", fresh, err)
				}
				return
			}
			replayed, err := store.reserveBoundedOwnedAttemptEffect(t.Context(), request)
			if err != nil || replayed.Status != ports.AttemptEffectReplayedV1 || !reflect.DeepEqual(replayed.Grant, got.Grant) || f.writes != writes+1 {
				t.Fatalf("same claimant reissued a parent or extended its window: %v", err)
			}
			// Possessing a real grant is not a bypass: revoke the current
			// membership after mint, before its first preparatory burn.
			originalPrincipal := f.authorityReads[ownedAdmissionPrincipalSQL]
			missing := originalPrincipal
			missing.row = nil
			f.authorityReads[ownedAdmissionPrincipalSQL] = missing
			if fresh, err := store.beginBoundedOwnedAttemptPreparation(t.Context(), got.Grant.Clone()); !errors.Is(err, domain.ErrMembershipDenied) ||
				fresh || f.writes != writes+1 || g.rows["burn"] != nil {
				t.Fatalf("stale grant bypassed current authority at preparation: fresh=%t err=%v", fresh, err)
			}
			if replayed, err := store.reserveBoundedOwnedAttemptEffect(t.Context(), request); !errors.Is(err, domain.ErrMembershipDenied) ||
				replayed.Grant != nil || f.writes != writes+1 {
				t.Fatalf("stale managed parent was granted fresh preparation: %v", err)
			}
			f.authorityReads[ownedAdmissionPrincipalSQL] = originalPrincipal
			if fresh, err := store.beginBoundedOwnedAttemptPreparation(t.Context(), got.Grant.Clone()); err != nil || !fresh || f.writes != writes+3 ||
				g.rows["burn"] == nil || g.rows["effect-accounting"] == nil {
				t.Fatalf("actual owned preparation gate failed to burn exactly once: fresh=%t err=%v writes=%d", fresh, err, f.writes-writes)
			}
			if fresh, err := store.beginBoundedOwnedAttemptPreparation(t.Context(), got.Grant.Clone()); err != nil || fresh || f.writes != writes+3 {
				t.Fatalf("burn replay authorized physical preparation again: fresh=%t err=%v", fresh, err)
			}
			other := request
			other.PhysicalInvocationClaimID = "other-physical-claim"
			obs, err := store.reserveBoundedOwnedAttemptEffect(t.Context(), other)
			if err != nil || obs.Status != ports.AttemptEffectReconcileOnlyV1 || obs.Grant != nil || obs.ObservationGrant == nil || f.writes != writes+3 {
				t.Fatalf("losing claim did not stay observation-only: %v", err)
			}
		})
	}
}
