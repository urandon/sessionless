# Managed execution admission without a user host

Proposal 0.1.0 · owner [#175](https://gitcode.com/urandon/sessionless/issues/175)

This is the missing control-plane join for one explicitly selected
Sessionless-managed owned-agent profile. It is not a provider choice, a new
runtime profile, a migration approval, or evidence that a cloud deployment
works. The ready-made attached harness remains an independent MVP track.
Owner-local inference remains a development path, not the managed product.

## What blocks the normal path

| Boundary | Checked source and actual constraint |
|---|---|
| Web entry | [Message admission](../../internal/webapi/service.go) resolves a single subscription or owner-local connection. Its public compute shape does not carry an admitted managed choice. Upload claims/promotions happen after selection. |
| Canonical identity | [Execution authority](../../internal/ports/canonical_ingress.go) requires a subscription for the non-local branch and rejects non-subscription provider resources except the deterministic fixture. [Run](../../internal/domain/run.go) accepts a subscription or the [local capacity association](../../internal/domain/local_capacity.go), not a third arm. |
| Scheduler | [Dispatch](../../internal/ydbstore/scheduler.go) accepts bounded owned admission from the installed local source; its non-local owned check has a fixture-only backend condition. Non-local capacity goes through subscription entitlement and the subscription slot. |
| Owner and current sources | [Owned profile/spending readers](../../internal/ydbstore/owned_authority_current.go), [source projection](../../internal/domain/attempt_execution_admission.go), and [API/router resource generation read](../../internal/ydbstore/serverless_current_authority.go) already exist. The production [original-source verifier](../../internal/localoperator/source_verifier.go) authenticates a local installation. A matching DB row is not a separate managed verifier. |
| Runtime | [Worker startup](../../cmd/worker-runtime/main.go) on the non-local route installs a deterministic single-turn runner. The [local owned session](../../internal/worker/local_owned_v2.go) proves composition mechanics, not a credentialed managed session. |

Consequently, a new binder, a valid model key, or a functioning endpoint alone
cannot produce a supported managed Run. Do not pass an API account as a fake
subscription, add a fake local association, or weaken owned dispatch and
terminal gates to make an example run.

## One selected source and one capacity arm

The managed selector denotes one operator-reviewed profile for the authenticated
actor, not a user-provided resource ID, endpoint, credential, policy or payer.
For the first release, one server-registered choice is sufficient; do not make
the post-MVP [general eligible compute chooser](eligible-compute-choice.md) a
dependency. An explicit managed selection must not silently use the attached
or local route, and their existing selection/denial rules must not change.

The existing authenticated compute-status response may include one optional
managed choice: label, ready/unavailable state, supported input kinds, and
one opaque `managed_choice_revision` on a ready choice. The existing message
POST accepts that same optional field. A present field selects only this
managed route and must be exactly 64 lowercase hex characters; absent
preserves the original routes, and an empty or malformed supplied value is
invalid, not absent. There is no separate “choose arbitrary model” API. Raw
locators, costs, endpoint paths, and credential generations never leave the
server. Use SHA-256 with domain `sessionless.web-managed-choice.v1` and
length-framed fields in this order:
tenant, authenticated owner, Session, active membership security version,
trusted registration revision, exact current owned-profile digest (seals the
provider/route/model/input kinds/cost policy), and the exact substrate/resource
binding digest pair (substrate first). Frame the domain and each field with
its unsigned 64-bit big-endian byte length; encode numeric revisions as
unsigned 64-bit big-endian and identifiers/digests as canonical strings.
Do not include browser time, label, Run/Attempt, or a live quota count.
The current status is transient; this digest is a stale-selection guard, not
permission. Recompute it from current authenticated sources on fresh submit
and in the canonical write; a different or unavailable revision denies before
new effects, even if a replacement would otherwise be eligible.

For this arm, hash the closed per-request mutation JSON in field order:
`version: 2`, `text`, `upload_ids` (original order and original null/array
semantics), `managed_choice_revision`. Absent managed revision leaves the
existing version 1 digest bytes unchanged; present never falls back to the
old digest. Session/owner authorization still gates
lookup of an already committed attempt. The original matching committed
intent can be replayed after model selection changes, without another upload,
grant or hold; a changed revision at the same idempotency key is a conflict
even when text/attachments are unchanged. The accepted Run's original
immutable source record, not today's selector, determines replays/read-back.

Server-derived selection resolves a current, independently reviewed and
explicitly admitted non-local owned profile with an exact owner-scoped
API/router resource, capability and modality evidence, model/route/egress
and data-class policy, substrate, and expiring price/terms. The registry must
be installed by trusted composition and checked against the current canonical
heads. Neither an unconfigured endpoint nor a structurally valid profile
qualifies. Missing evidence is unavailable, not free or supported. No live
provider or price candidate is selected by this proposal.

Use the existing normalized `AttemptExecutionSourceV1` projection and its
original profile/reservation/observation chain; do not store a second
independently mutable managed policy. The installed managed source must
authenticate the original reviewed profile and exact funding snapshots at
the existing verifier port. Its local verification inside a DB callback may
use only already authenticated, bounded original data. It must not mint a
grant in a retryable callback, perform I/O there, accept a caller's permission
flag, or interpret digest equality as current authority. The installed local
source is not a managed verifier.

The managed verifier uses a trusted deployment realm and pinned independent
review public key. An installation receipt signs the exact canonical profile
and binds the distinct funding verification key for that profile's payer.
Before publication the payer issuer signs each immutable funding declaration.
Its signature occupies the existing managed source-reference field; its
canonical digest and byte count still identify the declaration. Callback time
may change between retries without invalidating it. Only after confirmed
canonical read-back, the issuer signs one exact package with the committed
snapshots, publication stamps, original issuance time and execution digests,
outside SQL retries; an ambiguous write cannot supply that read-back. The
receipt is part of the existing immutable original source record and never
rewrites a published budget row. Historical verification checks both proof
stages and rebuilds the exact canonical package without publishing or
extending anything. This is separate from current Store authority. The
verifier keeps no credentials or independent mutable provider/funding policy.

Add a distinct `ManagedCapacityAssociationV1` to the existing closed capacity
projection. It is mutually exclusive with subscription identity and
`LocalCapacityAssociationV1`. Its closed JSON fields are `version: 1`,
`tenant_id`, `owner_user_id`, `resource_kind` (API or router account), and
`resource_id` (opaque). Its effective
scope is validated against the original owned source and binding. A profile
or credential revision change must not create parallel capacity for the same
resource. Derive a physical `managed-v1/<sha256>` address from domain-separated
length-framed fields; reject collisions with subscription/local storage arms.
The address is never a domain subscription ID and never leaves the server.

Retain the association in the original Run and exact scheduler/job/reservation
projections that need it for equality; don't put a second copy of profile
policy or credentials there. Reuse `subscription_scheduler_slots`,
`quota_expiry_v2` and the existing tenant counters, held reservations and
operation budgets. Follow the [local capacity precedent](../architecture/entity-registry.md#configured-local-capacity-source-extension-not-applied-schema):
use a separate nullable `managed_capacity_association` String /
`managed_capacity_digest` Utf8 pair in the two scalar lookup
projections, never relabel the local columns. Verify the exact arm, canonical
record, digest and address on read, release and expiry. Both managed columns
absent means not managed; partial, mixed or mismatched arms deny. This is a
proposal for existing-table extensions, not new tables or a parallel ledger.
Inventory all readers/writers and update the entity registry with any schema
patch. Preserve existing rows with no data backfill. Managed writers remain
disabled until all older readers/writers are drained and a separate migration
and rollout are approved.

## From selection to original completion

1. **Web and canonical ingress.** Use the same exact server-selected revision
   for status and submit; recheck current authenticated Session write access
   and that selection before new upload claims/promotions, and rejoin it in
   the original canonical write before event/Run/outbox commit. A stale
   selection fails explicitly; no fallback. Committed identical retries may
   read back the authorized original without claiming another upload, making a
   new reservation or reissuing effective authority. A different payload at
   the same key remains a conflict. Record only opaque choice/status and safe
   reasons in public projections; no raw provider reference, budget,
   credential generation or endpoint.
2. **Admission and dispatch.** The same bounded transaction authenticates
   current Session/membership and exact original source, provider generation,
   profile/route/substrate and all selected funding, then checks the exact
   managed slot and tenant policy, holds quota and emits the existing
   managed-queue job. The original source must reconstruct the same tuple as
   the ingress binding. No subscription SQL or entitlement fabrication for the
   managed arm; no queue publish for a failed or ambiguous admission.
   The existing logical-call ceilings apply across retries, including the
   downstream callback graph (10 seconds, 32 statements per callback,
   3 callbacks, 96 statements total, 4 MiB). Implementation must record and
   independently review the exact query/byte manifest and prove the maximum
   supported path fits before enabling the arm; these are budgets, not measured
   costs. Reuse bounded exact point reads; no discovery scans or network calls
   inside the transaction.
3. **Runtime and retained input/output.** The original queue/worker owner
   acquires the same lease/fence and one physical effect reservation and joins
   the current managed source again before preparation and each separately
   authorized send. Reuse the [accepted synchronous credential entry](https://gitcode.com/urandon/sessionless/wiki/Managed-Provider-Credential-Entry-185.md)
   when that profile requires a credential: one session-owned materialization,
   no legacy Manager issuance, and release after I/O has stopped. No default
   route change or one-shot registry substitute. The [media contract](managed-harness-media.md)
   loads exact authorized history/original bytes, not paths; retained compaction,
   normalized observations and the original terminal owner publish canonical
   answer/artifacts. The worker reads back terminal state, wakes projection,
   then acknowledges the original queue message. Unknown effects remain
   reconcile-only. Admission/retirement/expiry use the same physical capacity
   key; queued expiry never erases running/unknown authority.

## Implementation and evidence

| Owner | Ordered change and acceptance |
|---|---|
| #175 / #189 | Closed identity, physical storage/read/release projections, exact managed source verifier and same-transaction bounded admission. Scripted and native-shaped checks: no valid substitute via subscription/local/fixture, zero dispatch for missing/duplicate/mixed/cross-owner/stale selection, exhausted quota and revoked/replaced sources, lost admission response without duplicate hold, cap/byte/fanout/retry overflow, old-arm parity. |
| #175 with #190 / #191 / #192 / #247 | Enable only explicit trusted composition in controlled tests; select/send through ordinary Web→queue→worker→canonical output, refresh/re-login and durable artifacts whose contents distinguish original file bytes and pixels; verify tool/compaction and current source revocation/no-replay/cleanup at the real joins. No success credit for a fitted request, deterministic fixture call, or memory-only summary. |
| #90 / #92 / #35 | Separately approved real substrate capacity/isolation, one exact eligible profile and bounded cost, two-owner canary, safe diagnostics, original cleanup and reversible rollout evidence; independent Yandex login and both execution tracks at release. |

Implementation changes require exact independent review, required CI, guarded
merge and live tracker read-back. Do not amend original issue descriptions to
record execution progress. No new hidden Telegram, provider marketplace or
general compute-choice gate is introduced.
