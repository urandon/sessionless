# YDB migrations

> Migrations 00126–00129 execute destructive retirement of exactly four legacy
> discovery indexes. Before applying them to retained data, complete the
> [retirement rollout prerequisites](#legacy-readyexpiry-retirement). Source
> acceptance or a successful disposable CI run is not rollout authorization.

The application owns its YDB tables. Terraform may provision a database and
IAM bindings, but it must not manage the tables in this directory.

The ordered SQL files are embedded into `schema-migrate` and executed through
the Goose library. Every file contains exactly one idempotent schema operation.
YDB does not support transactional DDL, so grouping multiple operations into
one migration would make crash recovery ambiguous.

## Entity and durability registry

Maintain the [application entity registry](../../docs/architecture/entity-registry.md)
alongside table, primary-key, consumer and retention changes. It distinguishes
physical schema observations from reviewed logical-state decisions. New tables
must justify separate storage against reuse of authoritative records or indexes.
Run `make entity-registry-check` and `make entity-registry-test`; both are part
of `make docs-check` and read source files without connecting to YDB.
The [state storage simplification design](../../docs/design/state-storage-simplification.md)
is a draft, not migration or table-retirement authority. Reports and reduction
decisions belong in [#205](https://gitcode.com/urandon/sessionless/issues/205)
comments. Baseline compaction in #174 is separate from actual schema reduction.

## Baseline freeze

Migrations `00110` and `00111` add the exact-key installed-profile and
per-Attempt/component spending current projections for #189. Their lossless
`String` records and physical scalars are strictly correlated by bounded private
readers; revocation tombstones and Attempt attachments have no independent TTL.
These tables do not authenticate installation or funding, create balances,
enable a runtime, or publish approval. Trusted source publication,
original admission references, Session retention joins and writer-first rollout
remain mandatory before any consumer is mounted. There is no serving consumer
in this prerequisite slice. Apply only under separate migration authority.

`make owned-current-ydb-gate` verifies exact schema/read correlation and native
serializable read-versus-revocation conflict on an explicitly disposable migrated
loopback YDB. Set `SESSIONLESS_OWNED_CURRENT_YDB_DISPOSABLE=1` and the usual
`YDB_CONNECTION_STRING`/credential environment. Raw test-owned rows are scripted
storage controls, not evidence of trusted publication, permitted payment or
profile activation. The suite removes only its unique exact-key rows; it does
not drop tables or alter shared serving receipts.

Migration `00112` adds immutable exact-key profile publication receipts. The
Store's bounded profile CAS/audit writer requires an explicitly installed local
verifier, authenticated exact intent/predecessor and a fresh nonrenewable grant;
the default Store denies before SQL. Only update time and active publication time
are assigned from the transaction DB clock. Exact replay returns the historical
receipt without rewriting a current head, even after a later revocation. An
expired grant cannot mutate or recover a receipt; later historical lookup needs
its separately bounded authority. No production issuer/source composition is
installed, and no live/public installation API or runtime consumer is enabled.
Synthetic test-only verifier receipts prove storage CAS/audit/lost-ACK behavior,
not actual installed-source approval, payer permission or operation atomicity.
Profile audit/tombstones follow owning-registration retention with no Session TTL;
per-Attempt spending publication/admission and canonical retention remain required.
The explicit native gate also tests create/create and replace/revoke conflicts.

Migration `00113` adds immutable per-Attempt/component spending publication
receipts with a tenant/Session cleanup index and no independent TTL. The
default-deny Store writer requires a separately installed source-owner verifier;
initial creation also point-joins the original active profile generation/digest
and component/payer/price envelope in the same serializable DB-time snapshot.
Only create-on-absence and exact predecessor revocation are permitted: no
top-up, renewal, reassignment or balance is introduced. Fresh authenticated
cleanup revoke may retain an expired/revoked source's original envelope.
Historical replay never rewrites a missing/revoked head and does not establish
current permission. Speculative outputs are discarded after ambiguous commits.
The native gate exercises all four components, source revocation and concurrent
create/create and revoke/revoke. Test-only exact-intent allowlist/HMAC remains
synthetic; authentic installed/admission composition, canonical Attempt joins,
aggregate operation debits and Session retention integration remain mandatory.
No production verifier, serving caller or paid/live authority is installed.

Migration `00102` adds the bounded, non-authoritative `run_explanation_heads_v1`
read projection (design 0.1.2, #187). Apply its additive schema only under
separate migration authority, then upgrade every canonical writer before
enabling a consumer. No HTTP route is mounted by #187; historical missing
locators remain unknown, with no backfill. Rollback disables consumers and
preserves this table/canonical state. Session deletion removes its exact
tenant/run row even while the route is disabled. No destructive down migration
or production apply is authorized by this change.

Migrations `00103` and `00104` add the finite shared read-rate slots and checked
writer-first deployment receipt for #188 (evidence design 0.1.3). They do not
mount the route or create a receipt. `WEB_RUN_EXPLANATION_ENABLED` is absent/false
by default. Explicit true additionally requires `WEB_RUN_EXPLANATION_WRITER_COMMIT`
to be the exact lower-case 40-hex deployed projection-writer commit, matched by
`run-explanation-rated-v1-writer-first-cutover` in
`run_explanation_cutover_state_v1`. Receipt version, writer, schema and rated
reader versions must all be 1; `old_writer_count` must be zero, completion must
not be in the future, and a 64-hex SHA-256 digest must link the separately retained
old-writer inventory/drain evidence. A flag alone, branch name or missing table
is insufficient. Startup checks both exact-key table schemas without writing.

Under separate deployment authority: apply the additive migrations; upgrade all
canonical writers (scheduler/admission, workers, reconcilers, attached completion
and session deletion); inventory each deployed instance and drain every old
writer; preserve its inventory/commit/drain evidence; then record the exact
typed cutover receipt and enable the BFF with the matching deployment pin.
These repository changes do not perform any of those cloud steps. Rollback
disables the route, retaining both projection and cutover evidence. Session/Run
projection deletion is never gated on read enablement. Rate rows hold only
hashes and bounded 30-second debit receipts, expire logically after ten minutes,
and occupy only slots 0–4095. No independent TTL is enabled: it could delete a
corrupt row based on a mismatched expiry column before validation. Logical reuse
checks the whole row and exact expiry equality, while the finite slot space
bounds physical metadata without a cleanup requirement.

Before the first production deployment, the migration baseline may be rebased
in a reviewed change. Local, CI, and the current pre-production `cloud-dev`
database contain disposable development data and must be recreated from the
revised baseline. A cloud-dev rebase must use the repository-owned guarded
`make cloud-app-reset-plan` / `make cloud-app-reset` procedure; manual table or
bucket deletion is not an accepted migration step.

The first production deployment freezes every migration present in that
deployment. Record the deployed commit and migration head in the deployment
evidence. From that point onward:

- never edit, renumber, or delete an applied migration;
- make every correction through a new forward migration;
- verify checksum history before application rollout.

A baseline rebase must run the complete migration set twice against a clean YDB
Local instance and reset every affected disposable environment before applying
the revised files. The guarded cloud-dev reset drops only the explicit
Sessionless application-table allowlist and deletes only the `tenants/` Object
Storage prefix. It preserves Terraform state, bootstrap/deployment-lock YDB,
IAM, Lockbox, KMS, queues, registry, bucket configuration, and unrelated object
prefixes.

## Commands

```text
make migrate-local
make migration-status
make partition-status
make partition-backfill
make cloud-app-reset-plan
make cloud-app-reset
```

`make partition-backfill` populates lifecycle indexes and their cutover markers.
It no longer copies the four legacy ready/expiry tables. Before deploying the
compatible v2-only code with retained work, use the dual-writing predecessor
pinned in [#206 execution comments](https://gitcode.com/urandon/sessionless/issues/206)
for that separate ready/expiry backfill, tuple verification and reader/writer
drain. Historical legacy CREATE migrations and optional reset ownership remain;
the registry covers 105 CREATE records and 101 effective active tables after the
four declared forward DROPs. Application is separately authorized.

For a single authorized missing v2 tuple, use
[`make ready-expiry-repair`](../../docs/ready-expiry-repair.md). This bounded
operator command validates retained sources and Session deletion fences in the
same transaction. It is not a migration or replacement for the four-family
upgrade backfill; ambiguous metadata completion never grants external replay.

Both commands require `YDB_CONNECTION_STRING`. Authentication is selected by
the official YDB environment credential chain:

- local YDB: `YDB_ANONYMOUS_CREDENTIALS=1`;
- Yandex Cloud serverless runtime: `YDB_METADATA_CREDENTIALS=1`, or its default
  metadata fallback;
- temporary developer access: `YDB_ACCESS_TOKEN_CREDENTIALS`, injected from
  the shell or an OS secret store.

Credentials must not be added to the connection string, command line, image,
or repository.

## Safety protocol

Before a migration is executed, the runner:

1. bootstraps the idempotent migration metadata tables;
2. acquires the fenced `sessionless-schema` lease in YDB;
3. records the file name and SHA-256 checksum as `pending`;
4. applies one Goose migration;
5. records the checksum as `applied`;
6. renews the lease before the next file and releases it at the end.

If the process stops after DDL but before Goose records the version, the next
run replays the same `CREATE ... IF NOT EXISTS` statement. If it stops after
Goose records the version but before the final checksum update, the next run
promotes the already-recorded pending checksum. A changed file fails closed
with checksum drift.

## Expand, migrate, contract

Production changes use three separately deployed phases:

1. **Expand:** add compatible nullable columns/tables/indexes.
2. **Migrate:** deploy dual-read/write code and complete a resumable,
   tenant-keyed backfill.
3. **Contract:** remove obsolete data only in a later release after evidence
   shows that no deployed version depends on it.

For migrations `00062`-`00067`, deploy the expanded schema and dual-write
code first, run `make partition-backfill` after old writers have drained, and
only then treat the `session-lifecycle-indexes-v1` marker as cutover evidence.
Before that marker, serving reads union the new indexes with bounded legacy
fallback queries, so an existing binding or deletion object cannot silently
disappear. The backfill also copies delivery/checkpoint BlobRefs into durable
non-TTL ledgers. If their operational source row has already expired, stop and
handle it as a retention incident; an object reference must never be guessed.

Migrations `00068`-`00070` are additive session-API tables: tenant/user-scoped
create and mutation idempotency ledgers plus a bounded, rebuildable display
materialization. None contains canonical event payloads or attachment bytes.

Migrations `00071`-`00072` add operational projection indexes only. The
per-run index includes `frontend` so one adapter cannot claim another
frontend's work; the ready index uses the stable 16-bucket hash contract for
lost-wake recovery. `make partition-backfill` derives both from existing
projection rows and their canonical event run references. Pre-index orphan
rows whose canonical event is already absent are skipped so one retired tenant
cannot block unrelated backfill; no canonical content or replacement run ID is
invented.

Migrations `00073`-`00074` add the tenant-partitioned Web upload-intent entity
and its user-scoped creation-idempotency ledger. Upload metadata is stored as
one bounded JSON document; object bytes remain in Object Storage. Migration
`00075` adds an optional request-content digest to the canonical frontend
ingress ledger so new Web messages can reject reuse of an idempotency key with
changed text or ordered upload selectors before resolving compute or touching
staged objects. Existing non-Web ingress rows remain compatible.

Migration `00076` adds the owner-keyed `subscription_connections_by_user`
projection. Telegram identity enrollment writes it atomically with the base
connection and repairs an absent projection on an exact retry. The Web resolver
reads at most two rows from one authorized user prefix, then point-reads the
base connection and its actor mapping; stale or mismatched rows fail closed.
Pre-production environments created before this projection must replay their
authoritative identity enrollment or be reset through the guarded application
reset before Web compute selection is enabled.

Migrations `00077`-`00079` add the owner-scoped attached-worker identity
boundary. The enrollment table retains the digest-only single-use grant beyond
its bootstrap expiry and applies TTL to `retain_until`, not `expires_at`. The
worker table stores the durable Ed25519 public identity and monotonic enrollment,
connection, and revision fences. The audit table is content-free and ordered by
worker revision, including enrollment creation at revision zero. All serving
queries use exact `(tenant_id, owner_user_id, ...)` keys or bounded owner-prefix
ranges; transport, provider, credential, capability, and dispatch state are not
stored by these tables.

Migrations `00080`-`00083` add the bounded outbound attached-worker transport
state. Single-use attach challenges retain their consumed marker beyond the
authentication deadline; immutable capability content is keyed by its digest
while the current per-connection signed observation stays on the connection
head; that owner-scoped head coalesces protocol watermarks and presence
checkpoints; and the stable 16-bucket expiry index supports
bounded offline recovery. Raw nonces, bearer credentials, proofs, prompts,
provider credentials, and tool payloads are never persisted by these tables.

Migrations `00084`-`00086` add the fenced attached-worker execution boundary.
One owner-scoped worker head is the concurrency-one contention point and stores
only the current bounded attempt snapshot. Directional attempt messages retain
exact fingerprints and canonical protocol records for ambiguous-response replay.
The stable 16-bucket composite deadline index drives bounded lease and cancel
recovery without scanning worker or attempt payloads. These tables contain no
prompt, result, credential, provider, tool, MCP, path, URL, bearer, nonce,
signature, proof, or channel-binding bytes.

Migration `00087` records the one-time explicit execution-placement cutover.
With every old dispatch writer and reader stopped under the deployment lock,
`make partition-backfill` uses one serializable transaction to require both
legacy `dispatch_outbox` and `worker_jobs` empty and write the marker. The
current pre-production rollout must use the typed reset and is fresh-only;
retained-data migration requires a separately reviewed bounded backfill.
Web BFF, control API, reconciler, and worker runtime refuse startup before the
marker. Serving readers never reinterpret a missing placement as managed.

Migration `00088` originally recorded the separate one-time HarnessBindingV1 empty-backlog
cutover. Stop every ingress, scheduler, reconciler, managed worker, and attached
worker admission process; drain `dispatch_outbox` and `worker_jobs`; then run
the serializable cutover. That historical migration and V1 marker are preserved;
the V1 marker does not authorize the successor reader.

The HarnessBindingV2 writer-first cutover uses a new
`harness-binding-v2-empty-cutover` key in the same cutover-state table. Under the
deployment lock, stop all binding writers and readers; one serializable cutover
transaction requires `dispatch_outbox`, `worker_jobs`, and
`attempt_effect_reservations` empty before writing this key. Those tables can
contain nested binding authority. Current serving binaries require the V2 key
and never decode V1 or zero bindings as single-turn/default execution. Historical
scalar/digest-only effect reconciliation and attached-worker output receipts are
not erased or required empty by this cutover. This is not a data backfill or
authority to apply migrations, drain/reset production, or activate the owned
agent profile; retained nested authority requires a separately approved rollout.

Migrations `00089`-`00093` add the owner-scoped provider credential authority
for API and router accounts. The binding row contains only resource revisions,
credential generations, a safe fingerprint, and an opaque secret-backend
locator; plaintext credential bytes never enter YDB or its JSON document. A
rotation or revocation enqueues the superseded locator atomically in the
bounded cleanup table and its stable 16-bucket ready index so an ambiguous
secret-backend deletion is recoverable without another owner mutation.
Each accepted generation or revoke transition also writes one content-free,
deterministic owner/resource audit receipt in the same serializable transaction.
The candidate-fence ledger is a permanent mutation tombstone: candidate cleanup
and binding CAS serialize on the exact owner/resource/mutation tuple, so cleanup
may delete plaintext only after making a paused or retried CAS unable to promote
that candidate. If the CAS won first, cleanup observes the exact authoritative
binding and recovers the candidate instead. The guarded cloud-development reset
therefore requires bindings, cleanup work, and candidate fences to be empty only
after the external secret namespace has been explicitly drained; it never drops
the last deletion/fencing locators on its own.
These tables are separate from subscription connection credentials and do not
authorize provider routing, admission, or execution by themselves.

This slice remains feature-disabled: migrations and contracts do not authorize
credential ingestion or provider use. Enabling it requires a separately
reviewed tenant-scoped encrypted secret backend, bounded candidate recovery,
the cleanup drain, invocation-only materialization/release, and the serving
cutover that proves those components are composed. Until then no binary may
mount an ingestion route or accept a real provider key.

Migrations `00094`-`00095` add the immutable managed provider-effect fence and
the fresh-only ManagedExecutionAuthorityV2 cutover marker. The effect table is
keyed by `(tenant_id, attempt_id, kind)` and is written with `INSERT` only after
the canonical worker job, lease/fence, cancellation state, evidence freshness,
context/input digests and database time have been checked in one serializable
transaction. A different physical claim is reconcile-only. Before enabling any
dispatch reader or writer, the cutover transaction requires `dispatch_outbox`,
`worker_jobs` and `attempt_effect_reservations` all empty; serving code never
coerces an old payload or a missing substrate/cost binding.

Migration `00096` adds one content-free, typed substrate execution evidence
record per managed attempt. The terminal worker transaction validates it
against the persisted effect authority and reservation, stores it atomically
with canonical completion, and includes its digest in finalization
idempotency. The substrate observation remains distinct from canonical run
terminal state and never asserts that commit itself.

Migration `00097` adds append-only reconciliation evidence for a reserved
provider effect. Each row seals the persisted invocation authority,
reservation digest, winning physical claim, typed substrate observation and
observation time. Repeated evidence is idempotent by digest. A `not_found`
observation is inserted in the same transaction that terminally fails the
attempt; other closed observation states are durable retry diagnostics and do
not permit another provider effect.

Migration `00098` adds the owner-scoped attached-worker control-message ledger.
One semantic drain revision is keyed by worker, revision, and direction. The
outbound row may start without a connection envelope while an earlier platform
frame is unacknowledged; delivery or reconnect replaces only that envelope.
The worker's Drained acknowledgement is a separate immutable direction row.
Worker desired/observed state, connection snapshot, control ledger, attempt
retirement checks, and sanitized audit events are reconciled in the same
serializable transaction.

Automatic production down migrations are intentionally disabled. The `Down`
sections are comments so neither Goose nor an operator can accidentally drop
state.

## Crash repair

The [Session retention and replay draft](../../docs/design/session-retention-replay.md)
owns the proposed four-table retention, versioned replay/ownership indexes,
historical coverage and cutover design for #159 / #57. It adds no executable
migration, TTL or current coverage marker. Existing migration behavior below
remains unchanged until that contract and its implementation are accepted.

When a migration fails:

1. stop concurrent deploys and run `schema-migrate status`;
2. compare the pending file with the schema in YDB;
3. restore the original committed file if checksum drift is reported;
4. rerun the idempotent step if it is partially applied;
5. add a new forward migration for corrections—never edit an applied file.

Do not delete or manually advance `sessionless_goose_versions`,
`schema_migration_checksums`, or `schema_migration_lock` without a reviewed
incident procedure.

## Legacy ready/expiry retirement

The complete ordered source has 132 SQL operations: 105 historical CREATEs,
23 ALTERs and four retirement DROPs. Its intended effective application layout
has 101 tables. Migration-runner bookkeeping is not an application entity, and
source counts are not a census of a retained environment.

| Forward operation | Retired legacy table | Retained successor |
| --- | --- | --- |
| `00126_retire_lease_expiry.sql` | `lease_expiry` | `lease_expiry_v2` |
| `00127_retire_dispatch_ready.sql` | `dispatch_ready` | `dispatch_ready_v2` |
| `00128_retire_quota_expiry.sql` | `quota_expiry` | `quota_expiry_v2` |
| `00129_retire_telegram_delivery_ready.sql` | `telegram_delivery_ready` | `telegram_delivery_ready_v2` |

The canonical [source declaration](retirements.json) binds each DROP to its
original and successor CREATE and the compatible schema predecessor. The
registry checker and migration loader validate it before any database opening
or Goose operation. The declaration is not a deployment marker, drain receipt,
runtime permission or another durable ledger. Original CREATE/ALTER files and
their applied checksums remain unchanged; each new file owns exactly one
`DROP TABLE IF EXISTS` and a comment-only Down section.

Before retained-data application, follow the
[accepted upgrade/rollback contract](../../docs/design/state-storage-simplification.md#upgrade-retained-data-and-rollback):

1. Preserve the compatible dual-writing predecessor while completing all-four
   v2 tuple coverage verification. An existing lifecycle marker does not prove
   coverage; the bounded operator repair does not certify a complete backfill.
2. Inventory/drain actual old readers and writers over the configured maximum
   lease/retry observation window; do not substitute a source default duration.
3. Use the v2-only source delivered by #206. Verify retained sources, canonical
   useful output and effect/custody fences, then obtain exact environment and
   migration-operation authorization before invoking the migrator. It applies
   these embedded pending DROPs automatically; `make migrate-local` is not a
   read-only inventory command.
4. Before retirement, rolling back old binaries still requires their discovery
   coverage. After retirement, keep forward v2-only code or reconstruct the old
   schema and its metadata before restoring a dual-writing binary. Neither
   path replays unknown model/upload effects. Never edit applied CREATE history
   or manually advance migration receipts to simulate completion.

Partition inspection still describes the physical v2 successors with 16 buckets;
old logical labels are not table reads. Reset's four old-name entries are
optional historical cleanup (`IF EXISTS`), not active-schema membership or an
expanded reset grant. Ordinary tests now require successful native inventory
proof of absence, not SQL errors treated as empty tables.

The separate `make ready-expiry-retirement-ydb-gate` is restricted to the
explicitly authorized disposable GitHub CI partition. It recreates/seeds only
these four owned old indexes, applies their exact DROP definitions, repeats
them when absent and compares preserved v2/source tuples and complete table
ownership. It does not reset the database, call a model or prove deployed drain.
Local author validation is offline source/model tests and integration compilation
only. A successful CI run certifies its disposable fixture, not a shared rollout.

Migrations `00130` and `00131` add nullable `delete_after` to the existing Web
challenge table, then change that table's TTL to this column. The original
`00053` CREATE/checksum and 105/101 table lineage remain unchanged. Apply only
under the [identity-retention freeze/drain and cutover prerequisites](../../docs/development.md#identity-v2-retention-and-cutover-prerequisites).
The runner applies both pending files without a maintenance pause. Old NULL
cells do not expire after the TTL switch; bounded inventory/backfill/retirement
and V1 writer/challenge/cookie retirement are not implemented by these DDL files.
Do not unfreeze until their separately authorized coverage is complete.

`ADD COLUMN` is not asserted idempotent after DDL succeeded but Goose did not
record its version. On ambiguity, stop and inspect exact schema, file checksum
and Goose/checksum histories under the migration safety protocol; do not blindly
retry, ignore an already-exists error or advance metadata by hand. This change
adds no automatic ambiguous-ADD recovery or destructive down operation.

## Configured-local capacity extension

Migrations `00133` and `00134` add nullable `local_capacity_association String`
and `local_capacity_digest Utf8` to the existing `subscription_scheduler_slots`
and `quota_expiry_v2` tables respectively. They are two files because each
migration owns exactly one schema statement; each ALTER adds both columns.
Original `00039`/`00026` CREATE bytes, primary keys, legacy subscription rows,
retention and the 105 historical/101 active table counts remain unchanged.
There is no default, data backfill, new table/index or TTL operation.

The local record retains exact canonical JSON bytes, their lowercase SHA256
digest and the existing physical `subscription_connection_id` Utf8 column's
`local-v1/<sha256>` capacity address. This is a lookup key, never a domain
subscription identity or an entitlement. Both new columns NULL select the
genuine legacy arm; local rows require both plus complete byte/digest/key and
original tenant/owner/resource correlation. Partial NULL or conflicting rows
deny rather than being repaired, overwritten or interpreted as subscriptions.
See the [accepted contract](../../docs/design/configured-local-inference.md#local-resource-capacity-without-a-fabricated-subscription).

Before enabling local writers, under separate deployment/migration authority:

1. Preserve the original subscription data and checksum history; inspect the
   exact schema and apply both additive files only to the authorized target.
2. Upgrade all canonical admission/slot/expiry writers and all control-plane,
   worker, repair and reconciler readers, terminal-release and queued-expiry
   consumers to the explicit arm. Inventory and drain every old executor before
   local rows can appear; none may cast the physical local address into a
   subscription identity. Preserve deployment/drain evidence.
3. Verify complete genuine local admission, claim, terminal/replay release and
   queued-only expiry with the original finite hold and association before
   enabling the separately configured local writer. Do not release running or
   unknown effects or reconstruct missing holds during this transition.

The source DDL and offline policy checks do not apply migrations, implement the
bounded runtime consumers, certify deployed drain or activate local execution.
On an ambiguous ADD (DDL succeeded but its version was not recorded), stop and
inspect the exact schema, file checksums and Goose/checksum histories under the
existing safety protocol. Do not blindly replay, ignore already-exists errors,
advance metadata by hand or run destructive down DDL. Disabling local writers
does not make an old binary safe to read retained local rows; keep exact-arm
consumers for their original release/retention lifecycle.

## Managed capacity extension

Forward files `00135` and `00136` add only two nullable columns to each
existing slot or expiry table: `managed_capacity_association String` and
`managed_capacity_digest Utf8`. A managed row requires a complete managed pair,
NULL local columns, and the original `managed-v1/<sha256>` address.
No backfill, new table/index/TTL, default, or destructive down is introduced.

The private bounded storage code is not wired to runtime. Applying the files
does not enable managed writes. Before any managed row is written, separately
authorize schema rollout, drain legacy executors, and qualify the complete
same-transaction current-source, reserve, claim, terminal and queued-expiry
paths. Neither absent nor ambiguous rows may be silently repaired; use the
same additive-DDL ambiguity protocol as configured-local capacity.

References:

- https://ydb.tech/docs/en/integrations/migration/goose
- https://ydb.tech/docs/en/reference/ydb-sdk/auth
