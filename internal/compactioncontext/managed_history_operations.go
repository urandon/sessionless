package compactioncontext

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/ports"
)

// ManagedHistoryFixtureObservationVerifierV1 is the verification-only part of the
// original attempt's observation issuer. It cannot mint or consume a grant.
type ManagedHistoryFixtureObservationVerifierV1 interface {
	VerifyAttemptOperationObservation(ports.AuthenticatedAttemptOperationObservationV1) error
}

// ReadManagedHistoryFixtureOperationsV1 materializes a bounded, authenticated
// prefix as history DATA for the managed-media compaction fixture. It accepts
// only the fixture's zero starting debit, not an owned runtime's authenticated
// setup or consent debits. Only the original attempt's trusted adapters may
// supply proofs and custody. Neither exact bodies nor a verified historical
// observation permit another dispatch or replace the store's live scope,
// revocation, retention and head checks.
//
// The returned request and response bytes are caller-owned and must be cleared.
func ReadManagedHistoryFixtureOperationsV1(ctx context.Context, scope domain.AttemptOperationScopeV1,
	proofs []ports.AuthenticatedAttemptOperationObservationV1, verifier ManagedHistoryFixtureObservationVerifierV1,
	bodies ports.AttemptOperationBodyStoreV1,
) ([]CompletedOperationV1, error) {
	if ctx.Err() != nil || scope.Validate() != nil || verifier == nil || bodies == nil ||
		len(proofs) == 0 || len(proofs) > 12 {
		return nil, ErrManagedMediaHistory
	}
	// Authenticate the entire chain and debit budget before reading any body.
	// In particular, a valid proof from a different fence must not open even
	// the otherwise valid early objects in this group.
	var aggregate domain.AttemptOperationDebitV1
	remaining := uint64(1 << 20)
	result := make([]CompletedOperationV1, 0, len(proofs))
	for i, proof := range proofs {
		r, o := proof.Reservation, proof.Observation
		op := r.Operation
		if ctx.Err() != nil || op.Scope != scope || op.Sequence != uint64(i+1) ||
			proof.Validate() != nil || verifier.VerifyAttemptOperationObservation(proof) != nil ||
			o.Outcome != domain.AttemptOperationCompletedV1 || o.Usage.ExceedsReservation(op.Debit) ||
			op.RequestBytes > maxManagedWireBytes || o.ResponseBytes > 64<<10 ||
			!take(&remaining, op.RequestBytes) || !take(&remaining, o.ResponseBytes) {
			return nil, ErrManagedMediaHistory
		}
		if i > 0 {
			prev := result[i-1]
			if op.ValidatePredecessor(prev.Reservation, prev.Observation) != nil || r.ReservedAt.Before(prev.Observation.ObservedAt) {
				return nil, ErrManagedMediaHistory
			}
		}
		used, err := aggregate.Add(op.Debit)
		if err != nil || used != r.AggregateDebit || used.BodyBytes > 1<<20 {
			return nil, ErrManagedMediaHistory
		}
		aggregate = used
		result = append(result, CompletedOperationV1{Reservation: r.Clone(), Observation: o.Clone()})
	}
	failed := func() ([]CompletedOperationV1, error) {
		for i := range result {
			clear(result[i].Request)
			clear(result[i].Response)
		}
		return nil, ErrManagedMediaHistory
	}
	for i := range result {
		item := &result[i]
		op, o := item.Reservation.Operation, item.Observation
		var err error
		if ctx.Err() != nil {
			return failed()
		}
		item.Request, err = bodies.ReadAttemptOperationBody(ctx, scope, op.RequestRef, op.RequestBytes)
		if err != nil || !exactCompletedBody(item.Request, op.RequestBytes, op.RequestDigest) || ctx.Err() != nil {
			return failed()
		}
		item.Response, err = bodies.ReadAttemptOperationBody(ctx, scope, o.ResponseRef, o.ResponseBytes)
		if err != nil || !exactCompletedBody(item.Response, o.ResponseBytes, o.ResponseDigest) || ctx.Err() != nil {
			return failed()
		}
	}
	return result, nil
}

func exactCompletedBody(body []byte, size uint64, digest string) bool {
	if uint64(len(body)) != size {
		return false
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]) == digest
}
