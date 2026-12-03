package ports

import (
	"context"

	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/queuecontract"
)

// ManagedWorkerDeliveryStoreV2 is used only by the explicitly composed,
// capacity-backed Manager. Neither a generic lease nor a caller-supplied job
// can stand in for the original canonical dispatch envelope.
type ManagedWorkerDeliveryStoreV2 interface {
	LoadManagedWorkerDeliveryV2(context.Context, queuecontract.Envelope) (WorkerJobState, error)
	EnterManagedWorkerDeliveryV2(context.Context, queuecontract.Envelope, WorkerLeaseRequest, string) (ManagedWorkerDeliveryEntryV2, error)
}

// ManagedWorkerDeliveryEntryV2 carries one current first lease and its
// confirmed effect disposition. A replay is never a new execution grant.
type ManagedWorkerDeliveryEntryV2 struct {
	Lease  domain.Lease
	Effect ReserveAttemptEffectResultV1
}

// ManagedOwnedWorkerRunnerV2 owns the rest of the original invocation:
// preparation/registration, isolated execution, and original terminal custody.
// The Manager supplies only a fresh confirmed grant and keeps queue ownership;
// a nil Go error alone cannot authorize ACK or a success projection.
type ManagedOwnedWorkerRunnerV2 interface {
	RunManagedOwnedWorkerV2(context.Context, AttemptEffectOwnershipGrantV1) error
}
