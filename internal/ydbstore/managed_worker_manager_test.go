package ydbstore_test

import (
	"context"
	"testing"
	"time"

	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/worker"
	"gitcode.com/urandon/sessionless/internal/ydbstore"
)

func TestManagedDeliveryManagerRequiresConfirmedPublicationAndOneOriginalIntake(t *testing.T) {
	ydbstore.ExerciseManagedDeliveryManagerForTest(t, func(
		state ports.WorkerStateStore, queue ports.Queue, clock ports.Clock, projection ports.FrontendProjectionWakePublisher,
		runner ports.ManagedOwnedWorkerRunnerV2, claim func(context.Context) (string, error),
	) (func(context.Context) (string, error), error) {
		manager, err := worker.New(worker.Config{WorkerID: "managed-original-worker", LeaseTTL: time.Minute,
			MaxDeliveryCount: 6, ProjectionWakePublisher: projection, ManagedOwnedRunner: runner,
			PhysicalClaimGenerator: claim,
		}, clock, queue, state, nil, nil)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context) (string, error) {
			outcome, err := manager.RunOnce(ctx)
			return string(outcome), err
		}, nil
	})
}
