# Entity registry and storage decisions

The [entity registry](entity-registry.json) maps physical application tables to
their creation migrations, observed keys, schema retention and source consumers.
The v2 registry keeps **105 historical CREATE records** and derives **101
effective active tables** after four forward retirement definitions. These are
source-layout counts, not an assertion about any retained deployment.
Logical state and durability decisions are specified in the
[state storage simplification design](../design/state-storage-simplification.md).
The owning [issue #205](https://gitcode.com/urandon/sessionless/issues/205) holds
the report, problem register, review findings and implementation decisions.

### Configured-local capacity source extension (not applied schema)

The [configured-local inference capacity contract](../design/configured-local-inference.md#local-resource-capacity-without-a-fabricated-subscription)
reuses `subscription_scheduler_slots` and `quota_expiry_v2`; it creates no table,
index, scheduler or ledger. Forward migrations
[00133](../../migrations/ydb/00133_add_scheduler_slot_local_capacity.sql) and
[00134](../../migrations/ydb/00134_add_quota_expiry_local_capacity.sql) each add
nullable `local_capacity_association String` and `local_capacity_digest Utf8` to
one existing table. The `String` retains the exact closed canonical JSON bytes;
the digest is lowercase SHA256 of those bytes. For the local arm only, the
existing physical `subscription_connection_id` Utf8 column holds the 73-byte
`local-v1/<sha256>` lookup address. This address is not a domain subscription
identity or authority.

Both new columns NULL select the genuine legacy subscription arm. Local rows
require both non-NULL and exact byte/digest/key plus tenant/owner/resource
correspondence to the original Run, reservation and source. Partial NULL,
noncanonical bytes, mismatched digest/key or conflicting ownership denies;
there is no decoder fallback or reinterpretation. Original subscription
row bytes, keys, CREATE migration lineage and retention remain unchanged, with
no data backfill and no new physical TTL. The registry still has 105 historical
CREATE records and 101 effective active tables.

The original admission transaction owns the finite hold and its expiry
projection. Canonical terminal release and queued-only hold expiry must validate
the retained exact association and preserve existing fence/replay rules; running
or unknown effects are not released by a TTL-based cleanup shortcut. These
schema files do not implement those consumers or prove their completeness.
Before local writers are enabled, upgrade and drain every old control-plane,
worker and reconciler executor that could read/write/release these rows without
the explicit arm. Applying the nullable columns alone does not establish runtime
compatibility. The separately authorized migration/drain prerequisites are in
the [migration notes](../../migrations/ydb/README.md#configured-local-capacity-extension).

### Managed capacity projections (not enabled)

The [managed admission contract](../design/managed-execution-admission.md)
adds a distinct resource association to the existing Run, dispatch,
worker job, scheduler slot, reservation and usage projections. It does not
change retention or create a new table. The canonical reservation reader
requires the exact arm of the original Run; absent, null, foreign or mixed
resource arms do not fall back to subscription identity.

Forward files [00135](../../migrations/ydb/00135_add_scheduler_slot_managed_capacity.sql)
and [00136](../../migrations/ydb/00136_add_quota_expiry_managed_capacity.sql)
add a separate nullable pair to the existing slot and expiry indexes.
The physical codec verifies the `managed-v1/<sha256>` address from the
exact association and keeps the configured-local pair NULL for managed.
The private storage path checks and mutates the canonical hold, its expiry
row and the exact slot in one bounded callback, with read-only exact replay.
It is not composed into serving admission, worker or expiry paths. Applying
columns or decoding a projection cannot authorize execution. Existing rows,
table counts, retention, defaults and keys are unchanged.

### Authentication V2 source extension (not applied schema)

The [dual-provider account-linking design](../design/dual-provider-account-linking.md)
for [#237](https://gitcode.com/urandon/sessionless/issues/237) requires no new
physical table: versioned active/unlinked ownership and shared active-set
revision live in `external_identities`; `external_identities_by_user` projects
at most two active methods. Immutable unlinked-subject ownership tombstones
have no operational TTL and are not account erasure. `web_sessions` snapshot
the authenticating identity revision; every authorization consumer rechecks it.
`NewWebIdentityRuntimeV2` now constructs the immutable Store/account service
pair used by explicit V2 `cmd/web-bff` startup. It performs no SQL or cutover;
the existing tables/readers remain authoritative. Sensitive OFF preserves V2
login/revision checks/receipts, not a V1 rollback. Legacy enrollment, bootstrap
and Telegram-chat writers are retired in V2; command guards do not retire old
revisions/private invokers. See the [writer inventory](../development.md#immutable-identity-runtime-and-retired-writers).
The machine
registry lists these source consumers and retains the original CREATE lineage.
Forward migrations [00130](../../migrations/ydb/00130_add_identity_challenge_delete_after.sql)
and [00131](../../migrations/ydb/00131_set_identity_challenge_delete_after_ttl.sql)
add nullable `delete_after` and change the SAME `oidc_login_challenges` table's
physical TTL from `expires_at` to this column. Original `00053` is unchanged.
There remain 105 historical CREATEs and 101 effective active tables; these two
ALTERs add neither an account registry nor a challenge/receipt table.

The operator-only `web_identity_maintenance_v2.go` consumer uses these SAME four
identity/reverse/challenge/Web-cookie tables plus read-only existing migration
metadata. `identity-maintenance.v1` inventories all fixed buckets before an
exact prepared user/row CAS under separately verified writer freeze; it neither
installs V2 nor records a new global cutover grant. Coherent V1 conversion
projects only legacy JSON timestamps to their already-persisted physical
microsecond facts, preserving owner/subject and reverse timestamps. Existing
V2 rows/tombstones remain strict and unchanged; V1 challenges retire only by
exact deletion, V1 cookies by exact immutable-time revocation. Progress/candidate
files are operator artifacts, not new database entities, ownership authority or
evidence of TTL erasure. Unknown deletion attribution stays unknown.

V1 challenge writes set `delete_after` to their original expiry without changing
their JSON contract or authorizing a V2 fallback. V2 pending operations and
proof/login challenges retain their original at-most-ten-minute deadline. Only
a terminal transaction that strips subjects, proofs and secret bindings from
the JSON AND physical scalar columns may retain a minimal receipt until
creation plus 24 hours. Consumed login and proof challenges clear physical
PKCE/nonce as well as their JSON secrets. The private
[`web_login_challenge_v2.go`](../../internal/ydbstore/web_login_challenge_v2.go)
adapter reuses the same strict physical challenge reader/writer and existing
login ports; it is not a V1 fallback, linking proof or public activation. Initial
carrier timestamps are converted once to UTC microseconds (expiry rounds down,
never renews); stored physical/JSON times must still match exactly on every read.
Existing audit tables retain content-free events under their original policy.

The private [`web_identity_outcome_v2.go`](../../internal/ydbstore/web_identity_outcome_v2.go)
owner reads minimal operation status under current same-user authorization,
including after legitimate relogin with sensitive operations disabled. Reads do
not refresh activity, prune records, extend retention or recover a lost cookie.
A logically expired pending row reports expiry without inventing a stored
receipt. Explicit cancellation and SQL-clock expiry require the original
scope, browser, CSRF, revision and trusted configuration. They atomically prune
the existing operation row and append a typed content-free security event via
the canonical audit writer. Unknown authorization or storage failures produce
no terminal receipt; identity, membership, cookie and child-proof rows remain
unchanged. Negative receipts have no successor revision and retain only until
original creation plus 24 hours. This reuses the existing challenge and security
audit tables; it is not a public handler or a serving-mode installation.

The registry's `delete_after` retention is the intended effective SOURCE schema,
not evidence of applied DDL or runtime enablement. NULL old cells do not expire
after the switch; logical expiry is checked independently of asynchronous TTL.
The [freeze/drain, NULL-row maintenance and V1 retirement prerequisites](../development.md#identity-v2-retention-and-cutover-prerequisites)
remain separately authorized work. No bounded retained-data backfill or cutover
executor is delivered by this storage description, and no old identity may be
silently reactivated. Keep V2 serving disabled until the complete transition and
all transactional authorization consumers are independently verified.

The private compute-choice LIST transaction can select the V2 cookie contract
and point-read the authenticating forward identity before membership, Session,
limiter and candidate reads. The existing compute-choice resource budget owns
that read and charges its returned prefix before decoding. Default V1 mode
remains unchanged. This source reader adds no durable state, public serving
installation or SEND authority; persisted CSRF-column correspondence is not
verification of a presented CSRF token.

The private V2 explanation-read integration reuses the canonical cookie and
identity codecs inside each original direct/rated resource transaction. It
checks the authenticating identity's exact active revision before resource reads
or rate probes/debits. Membership and participant checks remain required. One
additional bounded identity point read shares the existing aggregate twenty-
statement budget and three-second deadline; no activity, identity or membership
row is refreshed. These two explanation readers do not establish the complete
V2 cutover; the other consumers still require their own integrations.

The private consent integration selects the V2 cookie and authenticating
identity inside each owning transaction: discovery, pre-body intent, final
read/decision and receipt consumption before SEARCH reservation or send.
The original shared resource budget charges the existing bounded row helpers;
there is no activity refresh, new table or public installation. Negative-only
reconciliation distinguishes observed canonical identity removal/revision from
malformed or unavailable data. Pending requests remain browser-cookie-free.
This is a consumer integration, not acceptance of the complete V2 cutover.

An authenticated exact-query consent view is transient private data derived
from the existing consent state and its immutable scoped argument body. It has
no new row, table, TTL, cache, approval registry or custody owner. The original
consent transaction owns decisions; the existing Session deletion inventory
continues to own their argument objects. A browser view grants no search send
or replay authority and is never part of public execution evidence.
Private pending discovery point-reads the existing canonical Session, Run and
Job/Attempt mapping plus the same bounded consent projection. It stores no
discovery index or Run lifecycle field and exposes no query/body reference.

Consent argument objects use one closed, versioned key arm within the original
operation-body owner's Attempt scope. They share its I/O gate, prospective
write/byte charges and physical inventory; they are not a second store, ledger
or erasure authority. Ordinary keys and namespace/inventory digest formulas
remain unchanged. The joint policy-derived ceiling stays at most 24 keys, so
the producer must reject an unrepresentable sequence before effects. Physical
custody compatibility alone does not establish consent-aware terminal accounting
or retained-history deletion: those original consumers stay fail-closed until
their genuine integration is proved. See the
[argument-custody contract](../design/owned-harness-web-search.md#original-owner-argument-custody).

The genuine search resource-grant reference belongs in the existing
installed profile as one optional explicitly versioned body-reference arm. Its
original operator source owns immutable bytes and authentic publication; raw
body SHA is distinct from the semantic resource-grant digest. Invocation scope
already belongs to the existing policy, spending/source, parent and operation
records, not another grant table or per-Attempt profile rewrite. Old nil-arm
profile bytes remain unchanged. Source publication alone supplies neither
current database authority nor runtime dispatch permission. See the
[resource-grant contract](../design/owned-harness-web-search.md#reusable-resource-grant-and-original-invocation-scope).

The optional Source-pinned `search_credential` declaration is nonsecret DATA in
the same immutable installation manifest. Its `web_search_account` binding,
audit, candidate fencing and cleanup reuse the existing provider-credential
records and invocation handle registry; no table, secret ledger or approval
owner is added. Credential revision/generation are independent of search grant
resource revision/revocation. Only the fixed `tavily.search` direct SEARCH
consumer may borrow that credential; every MODEL backend rejects it. Declaration
or lifecycle success alone grants neither consent nor search execution.

`OwnerLocalSearchExpenditureV2` and closed owner-accepted price/terms snapshots
are nonsecret declarations within the same private installation manifest and
bounded original Source holder. They are not new YDB records, a payer registry,
an approval map or a balance. The original source files/key and exact publication
receipt authenticate reconstruction; a copied body reference cannot reconstruct
the keeper. Accepted evidence identities do not prove vendor credit, current
tariffs or legal interpretation. Source/config/profile/grant/expenditure/snapshot
and invocation limits bound use; existing per-Attempt spending/current/audit
records retain the durable allocation facts and no-top-up fence.

An entity is not a table. A canonical Session may have several rebuildable
lookup projections; a current execution record may contain several bounded
operational fields. Separate physical storage requires a concrete access,
lifecycle or transaction reason, not one table for every state or proof.

## Owner-local subscription state

The [owner-local subscription state design](../design/owner-local-subscription-state.md)
under #133 keeps the existing logical canonical credential binding, encrypted
secret candidates and superseded-secret cleanup intents in one explicitly scoped
private owner-host root. One bounded atomic metadata image owns generation,
revocation and cleanup relations; immutable encrypted bodies remain local.
Invocation handles, refresh serialization and ephemeral auth materialization
retain the existing lifecycle owner rather than becoming new durable entities.
The `internal/ownerlocalcredential` adapter implements these existing binding
and secret ports using this bounded local format and the original credential
lifecycle. It adds no table, cloud secret store, permission ledger, scheduler or
applied schema change. The physical registry and migration counts are unchanged.
Its metadata-only native reader uses the same owner-held backend, not another
durable authority. Authenticated metadata-only publication into
the existing resource/admission owner remains separate #133 composition work;
the local state alone does not make a sealed resource eligible.

The generation-publication source adds only the nullable bounded
`attached_resource_generation_v1` JsonDocument column to the existing
`subscription_connections` resource (migration `00132_add_attached_resource_generation.sql`).
Its seven fields retain the exact owner/worker/enrollment/baseline generation
and revocation fence, not credentials, provider observations or entitlement.
Authenticated mutation and exact readback reuse current membership, canonical
actor-to-user ownership and the existing worker connection. Unknown commit is
not permission to retry a mutation or a provider effect. There is no separate
ACK journal, table, scheduler, lifecycle or changed retention owner. Fresh
binding/admission composition remains owned by #233; schema source and local
fault-connector tests do not apply migrations or qualify native YDB/rollout.

The [derived-compaction design](../design/owned-harness-compaction.md#durable-head-and-terminal-correspondence)
selects one bounded typed head and terminal correspondence in existing Run JSON,
with immutable summary/manifest bodies in scoped object storage. The typed
head/inventory codec and generic Run writer preserve this storage envelope;
the dedicated publisher, terminal correspondence and retained-object lifecycle
still require their owning implementation. There is no new table or applied
schema change. Attempt/checkpoint TTL cannot own fresh-Run context retention. The dedicated
publisher must preserve current-authority/CAS checks; generic Run writers must
preserve the head exactly, and canonical finalization must seal its terminal
mapping into the existing replay digest. Session deletion owns the bounded
object closure. Retained summary/manifest pairs use a distinct Session/Run
namespace, with verified custody before the original operation namespace is
erased. The same Run metadata inventories at most two exact planned pairs
before upload, including failed/unpublished objects; registration grants no
send, retry or reconstructed write authority. Generic writers preserve the
complete metadata. Each producing Run retains its pairs until Session deletion;
head replacement does not require a reference-count table or unsafe early
garbage collection. Common Run writes enforce the complete 32 KiB payload
ceiling, and common point reads reject larger payloads before decoding. The
WebUI explanation projects only its base Run fields within the existing
8 KiB read budget; that read-only projection must never feed a writer.
Physical table counts and existing TTLs remain unchanged.

The same Run payload owns optional typed `terminal_custody` metadata: one
immutable private capsule plan, including failed/unpublished residue, and
success-only correspondence/local evidence. Generic writers preserve this
complete value together with derived inventory/head. The capsule is not a
public `ArtifactManifest` entry or another derived pair; Session deletion owns
its exact registered object. Structural validation does not prove original
upload, stop, retirement or erasure. Their dedicated producer and terminal
replay seal remain required; no table, TTL or complete 32 KiB Run bound changes.

The initial known MCP service-error arm adds optional `Run.terminal_failure`
V1 correspondence in that SAME payload and Plan/capsule slot. A strict
`local_f1:` finalization binds the complete authenticated completed frontier,
full original debit/UNKNOWN financial usage, exact call/result plus one fixed
failure notice, and `joined_retained` cleanup. Success correspondence, local
execution evidence, assistant and public output manifest are absent. The
original private keeper/bridge/writer gates must actually stop and join; the
same ordinary-body adapter is fenced without erasure. Every retained body key
must map to its complete persisted operation so deletion can inventory exact
SQL-owned targets and independently verify capsule/canonical/body bytes before
its existing destructive admission. Generic Run writers preserve F1 metadata;
it grants no replay, settled money or erasure.

The explicit failure capsule/accounting V2 successor uses that SAME compact
commitment shape and `local_f1:` family for a known successful MCP prefix followed
by an authenticated, actually reserved UNKNOWN MODEL tail. The exact request is
retained; `normalized:null` and absent response-reference fields mean no validated
response exists, not a zero-length successful answer. Original setup and every
operation debit and usage provenance, including reported overruns, remain
retained. The configured HTTP decoder preserves independently valid
provider-reported usage before rejecting a response's finish reason; absent
validated response bytes do not erase that report or settle/refund it. Known MCP
pairs keep their original successful payload bytes; the one fixed
`model_outcome_unknown` notice remains protected historical DATA. An explicit
new user request does not replay the old MODEL or MCP, and the UNKNOWN tail is
never completed context or a safe compaction source. Retained readers and deletion
verify the complete original capsule/accounting/marker/events and inventory only
actual request/response objects, never a fabricated UNKNOWN response. Missing or
conflicting observations, tainted PUT custody and late success-candidate reuse
remain reconciliation-only. No table, ledger, migration,
indefinite retention gate, active-reader relaxation or larger Run is introduced.

The strict failure capsule/accounting V3 arm retains a complete authenticated
known prefix ending in UNKNOWN MCP before any terminal candidate exists. It
uses the same compact commitment, Plan, `local_f1:` marker and original one-use
failure lifecycle, with separate V3 digest domains and the fixed
`mcp_outcome_unknown` notice. The UNKNOWN result is a closed five-field
Sessionless outcome containing exact operation/reservation/observation digests,
not service content or a fabricated response; `normalized:null` and absent
response-reference fields retain request-only custody. The original grant,
actual MODEL/schema and exact tools/call request are checked by the original
holder; retained DATA never restores those permissions. Original setup, all
operation debits and UNKNOWN usage remain nonrefundable. F1/F2 and successful
accounting/capsules retain their existing wire languages.

The explicit failure capsule/accounting V4 reader uses the same Run commitment,
Plan, `local_f1:` family and physical body inventory for five closed SEARCH
failure tails, including a stopped consent with no SEARCH reservation. It joins
the actual retained parent accounting row/digest and its own timestamp, ordered
consent projection and BODY-only charge frontiers, original allocation,
operation/call/proxy rows and canonical seal. Unknown USD is not provider
credits or a refund. A closed V4 canonical notice retains the actual tail
operation/reservation/observation identities. Old V1–V3 encodings are unchanged.
These are mounted historical/deletion readers only: no V4 serving failure
producer, dispatch holder, publication, cleanup receipt or erasure is created.

Authenticated UNKNOWN tool call/result/notice facts remain lossless protected
canonical history, never completed-operation context or safe compaction
coverage. Existing retained-compaction wires carry no new caller-populated
flag: actual-payload checks at current/historical context, cleanup and deletion
consumers reject even rehashed cuts covering or splitting those facts. Fresh
Run preparation denies the same unresolved tenant/owner/Session/resource/tool
and normalized-argument identity before request PUT, reservation or send, even
with a fresh call ID or grant revision. Different bounded work and unrelated
compaction remain admissible. The bounded identities are derived transiently
from the same authenticated Session history, not a new ledger or global gate.
Prospective admission counts the selected initial capsule, complete canonical
batch/notice and original attempted-body inventory with the actual serializers;
no larger body, artifact, SQL, time or 32-KiB Run allowance is introduced.

The local completion successor uses that same Run and the existing
`substrate_execution_evidence` row, with explicitly tagged V2 evidence; it does
not reinterpret managed V1 rows or add an execution table. Its full original
debit/components and reported-or-unknown usage remain reserved, not refunded
or presented as measured cost. The canonical finalization transaction owns
the Run/Attempt/quota, event, manifest, evidence and replay marker together.

The original public-MCP continuation uses an explicit terminal capsule V2 and
accounting/residual V3 within these same immutable objects and rows. Its capsule
retains the complete UNKNOWN/full-reserved disposition and exact operation to
canonical tool-call/result/assistant event mapping; a digest alone is not a
replacement for those retained facts. Old capsule V1 and accounting/residual V2
remain strict, without cross-version decode fallback. Current execution still
requires the original private Source/Store funding witness on every admission
join. Historical restore and deletion authenticate the original terminal seal,
V3 financial parent/accounting correspondence and all actual canonical bodies;
their bounded SQL candidate collection cannot recreate financial or dispatch
authority. Retained compaction V2 preserves operation citation provenance at
canonical pair rows without emitting the same pair twice. No new table, TTL,
financial settlement store, namespace-erasure shortcut or larger Run/body/event
ceiling is introduced. See the [versioned contract](../design/mcp-conservative-continuation.md)
for implementation and separate live-profile acceptance requirements.

Before fencing the ordinary body namespace, the original cleanup owner also
uploads one deterministic prepaid cancellation SystemNotice body. This object
is separate from the success capsule's event list. The owning registered Run
must retain its exact cancellation reference for deletion/reconciliation even
when success commits or no terminal event commits. Late cancellation selects
only that notice, never assistant drafts or success correspondence/evidence.
The fixed cancelled notice cannot represent another failure. The conservative
deletion inventory must include these residues, not just visible output or the
selected retained Head. Their registration does not prove stopped writers.

The [writer-aware deletion contract](../design/retained-history-deletion.md)
reuses `session_deletions.record` for one content-free, at most 2 KiB
`retained_verification` commitment. It binds the immutable original request,
full SQL postimages/ranges and exact reconstructable object inventory; it is
not a new table, upload capability, scheduler or per-object delete ledger.
The tombstone and commitment survive completion for bounded audit evidence.
Current principal/membership and legal hold remain separate live checks.

The bounded table/postimage catalog is in
[`session_deletion_capture_sql.go`](../../internal/ydbstore/session_deletion_capture_sql.go);
[`session_deletion_capture.go`](../../internal/ydbstore/session_deletion_capture.go)
joins existing owners and rejects absent/foreign/mismatched scalar and JSON
facts. Original per-Run verification work and historical writer/body checks
remain transient, not additional persistent entities. Trusted lifecycle
composition in
[`session_deletion_verified.go`](../../internal/ydbstore/session_deletion_verified.go)
may install a commitment only after successful body verification and final
SQL rejoin; retries reconstruct it from SQL without resurrecting deleted
bodies or granting fresh effects. Exactly proven admission/parent/operation
scopes retire in the same canonical completion transaction, not at Plan or
Request. Uncertain writers remain blocked. Neither status nor Object Storage
absence proves that an earlier PUT cannot complete late. See the
[explicit operator opt-in](../session-lifecycle.md#retained-successful-local-loop-history).

The original operation-body adapter reserves 160 KiB per retained pair before
generation: at most 32 KiB for the encoded summary artifact and 128 KiB for its
manifest. At most two pairs share the original aggregate byte allowance and
I/O gate; copying a handle cannot restore capacity. These process-local slots
are nonrefundable and are not durable entities or publication authority.
Uncertain writes disable further writes while preserving reconciliation reads.
Run inventory registration must commit before either retained PUT; a new
process cannot reconstruct write ownership from that inventory. Semantic
summary validation, head publication, terminal custody and Session deletion
remain separate parts of the retained-object lifecycle.

## Logical entity groups

The following groups map the first reviewed questions to physical storage.
They overlap where a table contains both current and historical data; a group
is not a request for another table. The complete physical list remains in JSON.

| Logical entity | Physical mapping | Required or proposed durability |
| --- | --- | --- |
| Canonical conversation and useful output | `sessions`, `session_events`, `artifact_manifests`, `run_finalizations` | Durable acknowledged content and exact finalization; large immutable bytes have separate storage ownership. |
| Accepted Run identity and cancellation | `runs`, `run_idempotency`, `runs_by_session` | Durable accepted identity/cancellation; the lookup projection has a separate reconstruction/lifecycle decision. |
| Current execution | `attempts`, `lease_heads`, `leases`, `worker_jobs` | Current owner/fence/expiry and admitted input remain transactional; a merged layout needs replacement of existing joins. |
| Historical execution detail | Historical `attempts`/`leases`, `checkpoints`, diagnostics | Evaluate bounded retention, derived views or ephemeral progress separately from current execution. No blanket permanent-history requirement. |
| Irreversible effect and output custody | `attempt_effect_reservations`, reconciliation evidence, `attached_worker_output_receipts` | Retain exact accepted/ambiguous effect identity and custody until owning reconciliation/retention permits retirement. |
| Ready and expiry discovery | Four `_v2` tables; historical lineage for `lease_expiry`, `dispatch_ready`, `quota_expiry`, `telegram_delivery_ready` | Single v2 serving projection per family. Legacy entries remain as historical CREATE and optional reset-cleanup ownership, not active tables. |

The [consumer and durability study](../research/state-storage-and-durability.md)
records actual joins, default retention, old-index callers and source write
counts. The [first reduction contract](../design/state-storage-simplification.md#first-reduction-contract)
does not classify every remaining physical table. The separately accepted
[current lease within Run design](../design/current-execution-slot.md) selects
seven typed Run columns instead of `lease_heads`, retaining bounded `leases`
evidence. That replacement is not implemented: the active source inventory
remains 101 tables, including `lease_heads`. Other Run/Attempt/history and
owner/retention decisions stay open in #205.

### Answer citation payloads

The [citation contract](../design/owned-harness-citations.md) reuses the existing
canonical assistant event and immutable payload object. Its explicit
`sessionless.assistant-message.v2` payload contains one bounded ordered source
manifest alongside the answer. This is acknowledged conversation content, not
a separate entity, citation table, lookup index, downloadable artifact or TTL
policy. It adds no migration or physical table to the registry.

The original terminal owner resolves source references from its authenticated
durable operation frontier; model text and a structurally valid manifest are
not source authority. The canonical BlobRef/digest, prepared event and existing
terminal seal bind the same bytes. Retained interpretation uses the original
admitted instruction and existing text/MCP/SEARCH capsule and accounting arms,
not today's configuration or a replacement capsule family. Raw queries,
excerpts, credentials and private consent receipts are not manifest fields.

Existing membership-authorized event reads, Session retention/deletion and
output-custody rules continue to own these bytes. Compaction must preserve
original source/tool lineage without granting a new Run permission to cite an
old result as its own. These storage decisions do not assert that every writer,
retained reader, compaction path or live profile is implemented or enabled;
[#196](https://gitcode.com/urandon/sessionless/issues/196) and
[#197](https://gitcode.com/urandon/sessionless/issues/197) own that proof.

## Attached output custody

Inline V2 reuses `attached_worker_output_receipts` and its existing primary key.
The versioned row moves through `prepared`, `body_claimed`,
`canonical_copying`, `ready`, or `retired_without_writes`. Preparation stores
the exact authenticated plan; the body claim consumes the only submission
before reading content. Canonical copy custody records every planned immutable
reference and its sole writer before the first object write. Deletion inventory
must include those references even when publication or a physical write failed.
Only a transaction that proves no canonical writer was issued and fences late
promotion may retire a pre-copy row without writes. Expiry, object absence or
client disconnect do not dispose of an ambiguous writer.

The local `output-receipt-checkpoint.json` remains the sole client journal under
its installation runtime lease. Its explicit V2 payload separates an immutable
plan from monotonic Prepare/body/reconciliation burns and READY/ACK progress;
the full encoded local record is capped at 32 KiB. Exact compare-and-swap and
no-token idempotent observation preserve the client fence across restart.
This file is not server custody, a producer witness or another execution
lifecycle. Private artifact bytes stay in the original completed owner until
the original adapter verifies ACK and retires its exact journal identity.
No table, index, TTL or worker source-object namespace is added. See the
[inline output contract](../design/attached-harness-media-and-artifacts.md#inline-worker-output-transport-v2).

## Configured local resource records

The disabled #216 local-inference contracts reuse
`owned_agent_profile_current_v1` and its publication audit for the real
`local_endpoint` resource. No-auth has generation zero and no credential row;
it still requires the exact original active profile/generation/digest at the
same transactional time. Bearer additionally uses the existing
`provider_credential_bindings` and credential audit with a positive generation.
The profile's sealed executable and host/network-namespace installation facts
are configuration identity, not measured cloud/container isolation. Host
identity includes the actual kernel boot UUID (Darwin `kern.bootsessionuuid`,
Linux `/proc/sys/kernel/random/boot_id`), not just hostname/UID. Same-boot process
restart can resume; reboot or host transfer requires explicit reconciliation
and requalification, never automatic fresh installation or old-receipt reuse.

Canonical local-profile data alone cannot install or authorize the resource.
The local publication intent binds the exact configured profile and, for a
replacement, the original predecessor receipt plus a distinct retirement
mutation. The existing serializable publication writes both locator heads
(retained predecessor tombstone and absent successor) with both immutable audit
rows under one complete intent digest. Replay reads both exact intents and
retained heads without rewriting either; a partial pair or unknown commit
returns no usable receipt. These records add no execution permission by
themselves: fresh IDs and source/terms authentication remain producer-owned.
The owner-local source keeper reads an explicitly selected bounded private
manifest and separate signing key through owner/mode-checked retained file
descriptors. It mints fresh resource/installation/mutation IDs internally;
resume requires the original source/key/configuration and exact receipt, and
cannot create a new head. Replacement additionally requires the predecessor
keeper and the existing paired CAS. The key, retained declaration bytes and
pending grants are process-local, not a new database entity or credential row.
The manifest fingerprint and source reference are nonsecret canonical identity;
the signing key is distinct from any inference Bearer credential and is never
serialized into profiles, grants or audits.

`owner_local_installation` spending references this exact installed profile and
its original finite terms. The keeper can authenticate only the explicitly
owner-supplied provider/substrate zero invoice; that is not measured zero
economic cost or a free external-service grant. In `owned_agent_public_v1`,
MCP/search retain independent source/price authority and all four current joins
remain mandatory. The explicitly selected `owned_local_text_v1` profile instead
retains exactly two actual provider/substrate authorizations and checks absence
of service heads; it has no MCP/search grant, price or spending permission.
Its Source and registered allocation use the same bounded canonical ordered
record lists: two entries for text, four for the full profile. Existing full
four-entry bytes and hashes are unchanged. Neither null placeholders nor
zero-valued service grants create extra durable records. The new profile is
limited to the existing configured no-auth local substrate and one text MODEL;
it does not provide full-agent or cloud activation evidence. See the
[local text contract](../design/configured-local-inference.md#local-text-qualification-profile).
Actual
declaration bodies do not establish model qualification, independent review or
execution permission. The complete effect-source producer, tagged connector
and normal composition remain disabled until their owning contracts pass.
Existing head/audit/source/operation tables hold the necessary
facts; no endpoint inventory, zero-generation secret row or operational ledger
is introduced. Applied migration history and physical table counts do not change.

Owned connector observations use the canonical tagged
`RegisteredProxyAttestationV2` record. The first observation still lives in the
existing `attempt_effect_reservations` original/current/body columns; later
sequences still use `attempt_operation_proxies_v1`. The table suffix is not a
record-codec fallback. V2 seals the original operation digest and sequence, with
exclusive pinned-HTTPS, local MODEL-loopback, or local public-MCP HTTPS facts,
and is reread by reservation,
before-send and history/custody consumers. No new endpoint or observation table
is needed. Retained V1 rows are not rewritten or promoted into V2 authority;
their presence blocks unsupported serving/recovery and needs the separately
authorized [drained format cutover](../serverless-egress.md#owned-observation-format-and-cutover).
The explicit `local_public_mcp_https.v1` arm binds the original local runtime
installation/profile/host/namespace to the independent retained MCP grant,
descriptor, fixed endpoint, public-address resolution and verified TLS peer.
It does not reinterpret MODEL loopback as a tool proxy. Its stateless POST-only
protocol counters remain bounded process-local execution state; durable
operation reservation/observation and exact proxy bodies reuse the records
above. Missing local state cannot authorize protocol or tool replay. This
component enables no real profile; unknown service money remains unknown and
cannot authorize MODEL continuation. No table, index, migration or operational
progress ledger is added.
Local observation data cannot be relabelled as an image-backed allocation or
replace the actual retained local connector.

The separate `local_search_https.v1` DATA arm uses that same V2 record and its
existing policy/attestation body columns, bound only to SEARCH spending and the
original local runtime. Its retained policy embeds the existing resource grant;
the historical reader checks its fixed endpoint/schema/compiler, cost and
operation/window correlations. Synthetic attestation fields are not actual
DNS/TLS evidence. This reader-only arm is deliberately absent from the serving
publication codec; it cannot publish a proxy or authorize a search. No table,
controller, transport implementation or operational ledger is added.

Canonical `PreparedAllocationV2` and `RegisteredAllocationV2` preserve the same
allocation original/current/intent columns in `attempt_effect_reservations`.
The explicit local runtime body seals the actual executable/installation/host/
namespace correlations and exact configured owned-IO limits, not an image,
cgroup or whole-host memory claim. The original short preparation/first-entry
expiry remains a separate immutable field. A local allocation's active window
is derived once from original invocation/active/source/funding limits, not
extended from publication time; image-backed allocations keep their original
prepared-expiry ceiling. Current joins reproduce the exact original authority.
The concrete retained producer, entered-capability bit, context, nonce and
buffer/connection ownership stay process-local. Losing them cannot reconstruct
execution permission from these rows. No new table, token store or ledger is
introduced; old V1 allocation records require the same separately authorized
drained cutover, not reinterpretation or migration-history rewriting.

Provider token reports use the existing `attempt_operations_v1` immutable
observation JSON and digest, with explicit `provider_reported` provenance rather
than claiming measured usage. Existing `observed`/`unknown` record encodings are
unchanged. No reported money, refund, new column, ledger or migration is added.
Known model/compaction outcome may continue with unmeasured usage only under the
existing full worst-case reservation and all original authority/lineage checks;
reported or measured overruns stop work without discarding their evidence.
Completed tool/search predecessors retain their measured-money gate. Residual
disposal/retention and finalization remain separately owned; this continuation
rule does not qualify their measured-usage requirements or retire any facts.
See the [provider-usage clarification](../design/owned-agent-harness-minimum.md#provider-usage-provenance-and-conservative-continuation).

Operation bodies reuse BlobStore objects under the existing session/run prefix,
with `attempt-operations-v1/<full-scope-digest>/opbody-v1.<bytes>.<sha256>` keys.
The canonical operation rows retain their existing reference/digest/size fields;
there is no body index table, transcript or durable adapter accounting. The
complete claim scope separates object namespaces and every read rechecks exact
size/hash. Local adapter write counters bound physical I/O only and cannot
restore Store quota after reconstruction. Ambiguous writes retain possible
objects and stop new writes. The original adapter additionally keeps at most
24 distinct attempted ordinary references in process memory, before each PUT,
including bodies not referenced by a durable operation. Its one-use cleanup
fences the same shared I/O gate, verifies all known bodies and deletes only
those exact references under one original deadline. An ambiguous PUT blocks
erasure even if the object currently appears absent. Exact absence requires
an explicit storage capability; S3 uses one bounded, non-redirecting HEAD and
accepts only an authenticated not-found response, not arbitrary read errors.
This inventory and its opaque original-owner receipt are not another table,
quota ledger or durable proof after process loss.

The bounded search compiler introduces scoped `WebSearchGrantV1` and
`WebSearchResultV1` data, not new tables or a search-owned transcript. Frozen
argument/wire buffers and decoder state are process-local and reconstruct no
send permission. Once the original publisher/operation integration is delivered,
grant custody is correctness-critical authority data, while exact arguments,
physical request and normalized result use the existing authorized operation
body/observation references and retention/deletion closure. A retained hash or
serialized result is not authenticated observation or continuation authority;
lost or erased source cannot be recovered by searching again. The current
data-only codec publishes no records and changes no table, TTL or migration.
See the [search contract](../design/owned-harness-web-search.md#distinct-argument-and-physical-request-commitments).

The optional `AttemptOperationSearchWireV1` encoding belongs inside the existing
`attempt_operations_v1` reservation record and its original digest/call index;
argument size and compiler/profile commitments are not a new grant or ledger.
It adds no row, object reference, TTL or deletion owner. Nil-arm historical bytes
stay unchanged; strict readers do not turn retained data into send permission.
Until the authentic search producer is installed, the original Store denies
fresh new-arm reserve/send before generic evidence materialization or effects.

The original local terminal owner joins its actual keeper/lease and allocation,
uses the existing allocation retirement CAS, authenticates the historical
Run/frontier and retained capsule/canonical/derived objects, then invokes that
physical erasure. Its private cleanup record does not claim measured usage,
canonical terminal success or Session-deletion readiness. The canonical
finalizer, V2 accounting disposition and post-erasure restore remain separate
integration requirements; the conservative Session-deletion guard above stays
in force. No new durable entity or applied migration is added. See the
[scoped body contract](../design/owned-agent-harness-minimum.md#scoped-operation-body-storage).

Configured model successes use a bounded normalized body in that same namespace
and the existing observation reference/digest/size, not another response table.
Its immutable profile/request/effective-limits fields are DATA; the local
bootstrap's private original configuration clone is ephemeral decoding state,
not another current-authority registry. Record and authenticated read verify
the body and its exact usage correlation. No new retention/deletion semantics
or table are introduced; see the
[normalized body contract](../design/owned-agent-harness-minimum.md#normalized-successful-model-bodies).

The local invocation's constructor-ordering bridge is one process-local closed
reader attached to the original bootstrap, armed once with a body adapter derived
from the confirmed existing parent reservation. It adds no persisted entity,
approval registry, scheduler or quota ledger. Entry/source/adapter object identity
is not current permission or canonical retirement/disposal evidence; see the
[construction contract](../design/owned-agent-harness-minimum.md#local-invocation-construction-and-first-model-composition).

## Source and rollout boundary

The [compatible code step](https://gitcode.com/urandon/sessionless/issues/206)
removes unversioned ready/expiry writes, ordinary cleanup and the unused tenant
lease-expiry reader. Normal bootstrap backfills lifecycle indexes only; it no
longer copies the four legacy ready/expiry tables. The four legacy CREATE
records and optional historical reset ownership remain. The ordered retirement
definitions now remove those four tables from the effective source schema;
the registry still covers every one of the 105 historical CREATE tables.

Before deploying v2-only code with retained work, complete ready/expiry v2
backfill and exact tuple verification using the compatible dual-writing
predecessor, then drain its actual old readers/writers over the configured
lease/retry window. The lifecycle cutover marker is not that verification.
The predecessor handoff and rollback evidence belong in #206 execution
comments; no deployment or backfill execution is granted by a source check.

Legacy `knownRefs` entries with no serving SQL readers/writers do not mean the
physical table is absent. Reset allowlists, immutable migrations, v2 logical
partition names and test-owned cleanup are retained metadata/ownership, not
legacy scheduling consumers. Retained v2 entries distinguish SELECT readers
from UPSERT/DELETE writers. These remain bounded static samples, not a complete
runtime graph.

The [bounded operator repair](../ready-expiry-repair.md) reconstructs one selected
v2 tuple from retained, correlated sources in a serializable transaction. It
adds no table and changes no canonical parent or external effect. Its source
and output refusal limits do not establish environment rollout; deployment
handoff and physical retirement still require their own evidence. Physical
retirement and effective-schema tracking
belong to [#207](https://gitcode.com/urandon/sessionless/issues/207), under the
separate rollout authority described in the design.

## What the inventory establishes

Each record identifies a table, its CREATE migration and primary key. The
observed key scope describes those columns, not authenticated tenant or owner
permissions. Reader and writer paths are bounded static-reference samples;
their counts do not prove a complete runtime call graph or that a table is safe
to retire. A schema TTL clause is an observed storage setting. An absent TTL is
not a permanent-retention requirement; runtime deletion and retention owners
must be reviewed separately.

`durabilityReview: pending` and `proposedDisposition: review` mean a storage
decision is still open. They are not approval to drop, merge or weaken a table.
Migration-runner bookkeeping and other infrastructure databases are outside
this application-table list. ALTER-only files are migration operations, not
additional entities.

## Required logical entity decision

For each reviewed entity, record these decisions in the linked design or owning
issue, and reference them from its registry disposition:

| Field | Question |
| --- | --- |
| Authority and scope | Which actor owns it, and which tenant, user, Session or resource does it authorize? |
| Loss consequence | Is loss merely missing progress, or can it lose accepted content, repeat an effect or publish a stale result? |
| Durability | Canonical durable, correctness-critical operational, rebuildable projection or process-local ephemeral? |
| Reconstruction | Which authoritative inputs recreate it, and may reconstruction repeat an external operation? |
| Retention | What keeps it live, who retires it, and which pending custody or revocation facts forbid deletion? |
| Access and atomicity | Which bounded query or transaction needs a separate record, table or index? |
| Disposition | Keep, merge, rebuild, ephemeral or retire; proposed versus independently accepted must remain distinct. |
| Verification | Which loss, restart, stale-worker, ambiguous-effect and retention cases establish the decision? |

## Maintenance

Update the registry with any application-table addition, rename, removal or
primary-key change. Update reviewed decisions when consumers, lifecycle or
retention change. New persistence must explain reuse of existing records,
fields and indexes before introducing another table. Do not silently overwrite
the original issue assignment with execution history.

Run from the repository root:

```sh
make entity-registry-check
make entity-registry-test
```

The checker derives historical CREATE names/keys and the effective active set
in numeric migration order. The canonical
[retirement declaration](../../migrations/ydb/retirements.json) binds exactly four
owned old tables, their original/successor CREATEs and DROP files; the migration
loader consumes the same declaration before opening YDB. Missing, duplicate,
foreign, early, no-IF/extra-statement DROP, subsequent reactivation/ALTER,
registry active/history drift and invalid source references fail closed.
The four original CREATE mappings are not deleted. A retired record's
`retirement` field must match the ordered source exactly. It is not a general SQL parser, deployed-schema census,
authorization verifier or proof of retention/call-graph correctness. A static
pass cannot authorize a database reset or table deletion.

Actual schema reductions follow accepted design, bounded implementation,
independent review and applicable checks. A separately authorized rollout
resolves deployed readers/writers and retained data before retiring old state.
Baseline compaction belongs to [#174](https://gitcode.com/urandon/sessionless/issues/174);
it does not by itself reduce the entity or table count.
