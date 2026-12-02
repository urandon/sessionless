package ydbstore

import (
	"sync/atomic"
	"testing"

	"gitcode.com/urandon/sessionless/internal/domain"
)

// Reuse one genuine original private entry. The holders below are deliberately
// structural lookup DATA only: no reservation, authenticated observation or
// conservative witness is fabricated, and no serving method consumes them.
// Genuine five-operation success belongs to the separate queued producer test.
func TestLocalSearchConservativeLookup(t *testing.T) {
	var absent *LocalInvocationEntryV1
	if absent.findOriginalSearch(2) != nil || new(LocalInvocationEntryV1).findOriginalSearch(2) != nil {
		t.Fatal("nil/non-original entry resolved an original holder")
	}
	f := newLocalBootstrapFixture(t)
	completeLocalEntryFixture(t, f)
	blobs := &localEntryBlobs{}
	entry, err := f.bootstrap.StartLocalInvocation(f.actual.ctx, f.parent.request, blobs)
	if err != nil || !entry.original() || entry.preparedSearch == nil {
		t.Fatal("existing genuine original entry fixture", err)
	}
	slot, original := entry.preparedSearch, entry.preparedSearch.Load()
	parents, burns, bodyCalls := f.parent.sql.inserts, f.parent.sql.burnUpdates, blobs.calls
	for _, scenario := range []struct {
		name      string
		sequence  uint64
		wantDepth int // -1=nil, 0=head, 1=prior; no other mode is accepted
		mutate    func(*LocalInvocationEntryV1, *localPreparedSearchV1, *localPreparedSearchV1)
	}{
		{name: "prepared_head", sequence: 4, wantDepth: 0},
		{name: "prepared_prior", sequence: 2, wantDepth: 1},
		{name: "prior_behind_unprepared_head", sequence: 2, wantDepth: 1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.prepared = false }},
		{name: "unprepared_head_is_not_a_target", sequence: 4, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.prepared = false }},
		{name: "unprepared_prior", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) { prior.prepared = false }},
		{name: "head_self", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, prior *localPreparedSearchV1) { head.self = prior }},
		{name: "prior_self", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, prior *localPreparedSearchV1) { prior.self = head }},
		{name: "head_cross_entry", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) {
			head.entry = new(LocalInvocationEntryV1)
		}},
		{name: "prior_cross_entry", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) {
			prior.entry = new(LocalInvocationEntryV1)
		}},
		{name: "head_pending_absent", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.pending = nil }},
		{name: "prior_pending_absent", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) { prior.pending = nil }},
		{name: "head_pending_self", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.pending.self = nil }},
		{name: "prior_pending_self", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) { prior.pending.self = nil }},
		{name: "head_pending_cross_entry", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) {
			head.pending.entry = new(LocalInvocationEntryV1)
		}},
		{name: "prior_pending_cross_entry", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) {
			prior.pending.entry = new(LocalInvocationEntryV1)
		}},
		{name: "head_conservative_slot_absent", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.conservative = nil }},
		{name: "prior_conservative_slot_absent", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) { prior.conservative = nil }},
		{name: "third_link_out_of_bounds", sequence: 6, wantDepth: -1, mutate: func(entry *LocalInvocationEntryV1, _, prior *localPreparedSearchV1) {
			prior.previous = localSearchLookupHolder(entry, 6, true)
		}},
		{name: "missing_sequence", sequence: 6, wantDepth: -1},
		{name: "self_cycle_missing_target", sequence: 2, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, _ *localPreparedSearchV1) { head.previous = head }},
		{name: "two_node_cycle_missing_target", sequence: 6, wantDepth: -1, mutate: func(_ *LocalInvocationEntryV1, head, prior *localPreparedSearchV1) { prior.previous = head }},
		{name: "empty_head", sequence: 2, wantDepth: -1, mutate: func(entry *LocalInvocationEntryV1, _, _ *localPreparedSearchV1) { entry.preparedSearch.Store(nil) }},
		{name: "absent_slot", sequence: 2, wantDepth: -1, mutate: func(entry *LocalInvocationEntryV1, _, _ *localPreparedSearchV1) { entry.preparedSearch = nil }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// Fresh graph per independently selectable subtest; no ordering,
			// clock progression, network or prior subtest state is consumed.
			prior := localSearchLookupHolder(entry, 2, true)
			head := localSearchLookupHolder(entry, 4, true)
			head.previous = prior
			slot.Store(head)
			t.Cleanup(func() {
				entry.preparedSearch = slot
				slot.Store(original)
			})
			if scenario.mutate != nil {
				scenario.mutate(entry, head, prior)
			}
			var want *localPreparedSearchV1
			switch scenario.wantDepth {
			case -1:
			case 0:
				want = head
			case 1:
				want = prior
			default:
				t.Fatal("unsupported expected lookup depth")
			}
			if got := entry.findOriginalSearch(scenario.sequence); got != want {
				t.Fatalf("sequence=%d resolved head=%t prior=%t; want depth=%d", scenario.sequence, got == head, got == prior, scenario.wantDepth)
			}
			if f.parent.sql.inserts != parents || f.parent.sql.burnUpdates != burns || blobs.calls != bodyCalls {
				t.Fatal("private structural lookup caused a parent, burn or body effect")
			}
		})
	}
}

func localSearchLookupHolder(entry *LocalInvocationEntryV1, sequence uint64, prepared bool) *localPreparedSearchV1 {
	pending := &localSearchConsentV1{entry: entry}
	pending.self = pending
	holder := &localPreparedSearchV1{entry: entry, pending: pending, prepared: prepared, operation: domain.AttemptOperationV1{Sequence: sequence}, conservative: new(atomic.Pointer[localSearchConservativeV4])}
	holder.self = holder
	return holder
}
