package compactioncontext_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"gitcode.com/urandon/sessionless/internal/compactioncontext"
	"gitcode.com/urandon/sessionless/internal/domain"
)

func TestCaptureManagedCanonicalInputV1DeniesBeforeContentReads(t *testing.T) {
	view, job, _ := managedMediaFixture(t, []mediaFixtureFile{})
	records := view.Records()
	defer clearCopies(records)
	input := domain.SessionContextInput{TenantID: job.TenantID, SessionID: job.SessionID, Events: []domain.SessionEvent{records[0].Event}}
	tests := []struct {
		name   string
		change func(*domain.WorkerJob, *domain.SessionContextInput)
	}{
		{"closed-modality", func(j *domain.WorkerJob, _ *domain.SessionContextInput) {
			policy := *j.HarnessBinding.AgentLoopPolicy
			policy.InputModalities = []domain.AgentInputModalityV1{domain.AgentInputTextV1}
			j.HarnessBinding.AgentLoopPolicy = &policy
		}},
		{"foreign-tenant", func(_ *domain.WorkerJob, in *domain.SessionContextInput) { in.TenantID = "other-tenant" }},
		{"wrong-trigger", func(j *domain.WorkerJob, _ *domain.SessionContextInput) { j.TriggerEventID = "other-trigger" }},
		{"wrong-trigger-author", func(_ *domain.WorkerJob, in *domain.SessionContextInput) {
			other := domain.UserID("other-owner")
			in.Events[0].AuthorUserID = &other
		}},
		{"wrong-trigger-run", func(_ *domain.WorkerJob, in *domain.SessionContextInput) {
			other := domain.RunID("other-run")
			in.Events[0].RunID = &other
		}},
		{"wrong-trigger-kind", func(_ *domain.WorkerJob, in *domain.SessionContextInput) {
			in.Events[0].Kind = domain.SessionEventSystemNotice
			in.Events[0].RunID, in.Events[0].AuthorUserID = nil, nil
		}},
		{"local-substrate", func(j *domain.WorkerJob, _ *domain.SessionContextInput) {
			j.SubstrateBinding = &domain.SubstrateBindingV1{Kind: domain.SubstrateLocalDevelopmentV1}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, _ := managedMediaContext(t)
			j, in := job, input
			in.Events = append([]domain.SessionEvent(nil), input.Events...)
			tt.change(&j, &in)
			bodyReads, mediaOpens := 0, 0
			got, originals, err := compactioncontext.CaptureManagedCanonicalInputV1(ctx, j, in, managedMediaBudget(),
				func(context.Context, domain.BlobRef, uint64) ([]byte, error) {
					bodyReads++
					return nil, errors.New("unexpected body read")
				},
				func(context.Context, domain.TenantID, domain.BlobRef) (io.ReadCloser, error) {
					mediaOpens++
					return nil, errors.New("unexpected media open")
				},
			)
			if got != nil || originals != nil || bodyReads != 0 || mediaOpens != 0 || !errors.Is(err, compactioncontext.ErrManagedOriginals) {
				t.Fatalf("denied input reached content: reads=%d opens=%d error=%v", bodyReads, mediaOpens, err)
			}
		})
	}
}
