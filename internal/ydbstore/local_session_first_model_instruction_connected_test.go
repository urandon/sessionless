package ydbstore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/configuredinference"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/operationbody"
	"gitcode.com/urandon/sessionless/internal/providerloopsession"
	"gitcode.com/urandon/sessionless/internal/ydbstore"
)

// This is the actual first-body admission path, not a pure codec/control map.
// Source/Store/issuer/entry/body adapter are real; SQL, funding declarations and
// blob storage remain fixtures. The existing unchanged OneDurableModel test
// separately proves an actual MODEL send/observation and absent auth header.
func TestLocalSessionFactoryFirstModelInstructionBeforeBody(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		choice ydbstore.LocalFirstModelInstructionCase
	}{
		{"known_legacy_default", ydbstore.LocalFirstModelKnownLegacy},
		{"unknown_bundle", ydbstore.LocalFirstModelUnknownBundle},
		{"unknown_version", ydbstore.LocalFirstModelUnknownVersion},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			peer := newLocalLoopbackPeer(t, false)
			var seed *ydbstore.LocalSessionConnectedSeed
			if scenario.choice == ydbstore.LocalFirstModelKnownLegacy {
				// Exercise the exact default constructor inherited by the failing
				// factory, worker-entry and generic first-MODEL budget tests.
				seed = ydbstore.NewLocalSessionConnectedSeed(t, peer.endpoint())
			} else {
				seed = ydbstore.NewLocalFirstModelInstructionConnectedSeed(t, peer.endpoint(), scenario.choice)
			}
			receipt := seed.OriginalProfileReceipt()
			knownBundle := compactioncontext.CompactionPolicyDigestV1()
			switch scenario.choice {
			case ydbstore.LocalFirstModelKnownLegacy:
				if receipt.Profile.InstructionVersion != compactioncontext.InstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != knownBundle {
					t.Fatal("default raw fixture did not seal the explicit known legacy instruction pair")
				}
			case ydbstore.LocalFirstModelUnknownBundle:
				if receipt.Profile.InstructionVersion != compactioncontext.InstructionVersionV1 || receipt.Profile.CompactionPolicyDigest != strings.Repeat("f", 64) || receipt.Profile.CompactionPolicyDigest == knownBundle {
					t.Fatal("wrong-bundle control did not seal its precise supported-version mismatch")
				}
			case ydbstore.LocalFirstModelUnknownVersion:
				if receipt.Profile.InstructionVersion != "fixture-unsupported-instructions.v1" || receipt.Profile.CompactionPolicyDigest != knownBundle {
					t.Fatal("unknown-version control did not retain the known bundle independently")
				}
			default:
				t.Fatal("unsupported instruction scenario")
			}
			// The raw fixture still has its original UNQUALIFIED calibration
			// digest, not a newly installed utf8_affine body/token-fit approval.
			if seed.Profile.CalibrationDigest != strings.Repeat("a", 64) || receipt.Profile.CalibrationDigest != seed.Profile.CalibrationDigest || seed.Profile.TokenEstimatorVersion != "fixture-estimator.v1" || seed.Profile.Auth != domain.ConfiguredInferenceAuthNoneV1 {
				t.Fatal("instruction-only selection changed calibration/estimator/noauth declarations")
			}
			configuration := seed.Profile.Clone()
			blobs := newConnectedOperationBlobs(seed.Scope)
			before := seed.Stats()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			session, err := providerloopsession.NewLocalV1(ctx, providerloopsession.LocalConfigV1{Source: seed.Source, DB: seed.DB, StoreOptions: seed.Options, Prepare: seed.Prepare, Operate: seed.Operate, Backend: seed.Backend, Substrate: seed.Substrate, Blobs: blobs})
			if err != nil || session == nil || seed.Stats() != before {
				t.Fatal("instruction control failed before an inert genuine original factory", err)
			}
			t.Cleanup(func() {
				if err := session.Close(); err != nil {
					t.Error("instruction-control session cleanup/join", err)
				}
			})
			parent, err := session.Start(ctx, seed.Request)
			if err != nil || parent.Validate() != nil || parent.Scope != seed.Scope || parent.Authority.HarnessBinding.AgentLoopPolicy == nil {
				t.Fatal("instruction denial must occur AFTER actual original entry", err)
			}
			policy := parent.Authority.HarnessBinding.AgentLoopPolicy
			if policy.Validate() != nil || policy.InstructionVersion != receipt.Profile.InstructionVersion || policy.CompactionPolicyDigest != receipt.Profile.CompactionPolicyDigest || !reflect.DeepEqual(policy.Limits, receipt.Profile.Limits) {
				t.Fatal("original entry did not retain exact pre-intake instruction/calibration/limits")
			}
			entered := seed.Stats()
			if entered.Parent != 1 || entered.Burn != 1 || entered.Allocation != 1 || entered.Proxy != 0 || entered.Operation != 0 || entered.Call != 0 || entered.Observation != 0 {
				t.Fatal("control did not establish exactly one original entry without operations", entered)
			}
			frozen, err := configuredinference.FreezeRequestV1(configuration, configuration.Limits, sessionRequest())
			if err != nil {
				t.Fatal("negative control must not fail the request codec", err)
			}
			body := frozen.Body()
			defer clear(body)
			ref, writeErr := session.WriteModelRequest(ctx, configuration.Limits, sessionRequest())
			if ctx.Err() != nil || seed.Stats() != entered {
				t.Fatal("first-body instruction control expired or reserved an operation", ctx.Err())
			}
			puts, opens, closes, deletes := blobs.counts()
			if scenario.choice == ydbstore.LocalFirstModelKnownLegacy {
				sum := sha256.Sum256(body)
				// StoreV1.Write verifies the successful PUT by one bounded
				// Open/read/Close before returning its exact reference.
				if writeErr != nil || ref.Bytes != uint64(len(body)) || ref.Digest != hex.EncodeToString(sum[:]) || puts != 1 || opens != 1 || closes != 1 || deletes != 0 {
					t.Fatalf("known legacy first-body PUT/readback: err=%v ref=%+v wantBytes=%d wantDigest=%s storage puts/open/close/delete=%d/%d/%d/%d", writeErr, ref, len(body), hex.EncodeToString(sum[:]), puts, opens, closes, deletes)
				}
			} else {
				if !errors.Is(writeErr, providerloopsession.ErrSession) || errors.Is(writeErr, ydbstore.ErrTerminalCapacity) || ref != (operationbody.ReferenceV1{}) || puts != 0 || opens != 0 || closes != 0 || deletes != 0 {
					t.Fatal("unsupported instruction/bundle did not deny before all physical body effects", writeErr)
				}
				// The outer caller remains healthy. A second real Write enters
				// the same cancelled original session and must not reopen it.
				if again, retryErr := session.WriteModelRequest(ctx, configuration.Limits, sessionRequest()); ctx.Err() != nil || !errors.Is(retryErr, providerloopsession.ErrSession) || again != (operationbody.ReferenceV1{}) || seed.Stats() != entered {
					t.Fatal("instruction denial was non-sticky or retry merely saw an expired caller", retryErr)
				}
				if p, o, c, d := blobs.counts(); p != 0 || o != 0 || c != 0 || d != 0 {
					t.Fatal("sticky instruction denial touched body storage")
				}
			}
			if err := session.Close(); err != nil {
				t.Fatal("original instruction-control close/join", err)
			}
			// Close joins the original gate/keeper, so no future connector can
			// race this absence observation. No Invoke/send is attempted here.
			select {
			case <-peer.accepted:
				t.Fatal("first-body instruction control reached the MODEL TCP peer")
			default:
			}
			after, configErr := seed.Source.Configuration()
			life, lifeErr := seed.Source.ExecutionLifetime()
			if ctx.Err() != nil || configErr != nil || lifeErr != nil || life.Err() != nil || !reflect.DeepEqual(configuration, after) || seed.Stats() != entered {
				t.Fatal("instruction control mutated/closed borrowed Source or original rows", configErr, lifeErr)
			}
			if err := seed.DB.PingContext(ctx); err != nil {
				t.Fatal("instruction control closed borrowed DB", err)
			}
		})
	}
}
