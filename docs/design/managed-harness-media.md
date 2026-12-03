# Managed harness file and image input

**Proposal 0.1.0 — offline engineering design, not an enabled profile.**

Implements the media portion of [#175](https://gitcode.com/urandon/sessionless/issues/175)
and feeds the real WebUI proof in [#35](https://gitcode.com/urandon/sessionless/issues/35).
Consumes the [owned loop](owned-agent-harness-minimum.md), its
[compaction policy](owned-harness-compaction.md), and the
[provider comparison in #175](https://gitcode.com/urandon/sessionless/issues/175#note_206412912).
It neither replaces the attached-worker track nor widens the local text
qualification in #212.

## Decision and gap

Prove useful input from one small UTF-8 text file and one PNG or JPEG alongside
a text message, under one eligible managed profile with no user host. A file
name, digest, alt text, OCR substitute, or upload receipt does not count as
reading the original content. A subsequent tool/result/model turn and a
later user turn must retain the association and contents of selected history
while the sources remain in the admitted context. Use the existing canonical
answer/artifact, refresh and re-login paths for the output; do not introduce
a provider transcript, remote file store, new database table or separate
media service.

The latest user envelope and its artifacts already have immutable,
participant-scoped provenance. The attached media design proves a useful
**shape** for matching event, order, content and source, but its process and
CLI file staging are not managed-worker requirements. The domain modality
enum is an admission constraint, not media support. The current text history
compiler rejects such envelopes and the existing direct OpenRouter codec
accepts one string; widening that codec or relabeling its fixed wire-model
contract would not implement the managed agent loop.

## One input path

1. **Admission.** Web and the worker consult the same selected, server-owned
   profile and admitted modalities: the client never supplies a provider URL,
   artifact URL, path, model, route, or policy. Keep committed message retry
   lookup before the current compute check. New provably unsupported MIME,
   count or declared size returns safe input denial before claim or promotion
   where available. The uploaded body is still untrusted. A status response
   can describe limitations but cannot authorize a worker effect.
2. **Custody.** The worker uses its current attempt's authorized canonical
   context and input artifacts, not arbitrary object keys. Match original
   event ID, sequence, and attachment ordinal to the complete immutable
   reference and its tenant/session/event ownership. Do not equate repeated
   filenames or infer eligibility from object existence. Preflight bounded
   counts and metadata before opening any body. Read only the original
   selected reference with cancellation, an exact size + EOF check and
   digest verification. A missing, different, denied or corrupt byte string
   fails; a partial set is never rendered. Reuse scoped object reads, not
   presigned links or provider uploads. In-memory derived material is
   attempt-owned; release it on completion, failure and cancellation.
3. **Content.** Initially accept UTF-8 `text/plain` with no NUL and static
   `image/png` or `image/jpeg` whose actual encoding, dimensions and decode
   meet the profile bounds. Input is untrusted data even when a file contains
   instructions. Render the original UTF-8 bytes with data quoting and source
   association, not as system instructions. Carry the original image as a
   typed inline image part from those exact bytes; do not perform OCR, resize,
   transcode, remote fetch, or store it at the provider. Output remains text
   plus the existing admitted artifact contract. PDF, Office, archives,
   SVG, animation, audio/video, generic parser/plugin infrastructure,
   external file IDs and native provider tools are not in this slice.
4. **Freeze and effect.** Only a versioned compatible compiler can render
   the frozen provider request. Bind ordered source identity, dimensions,
   payload digest, renderer, wire format, detail, and actual encoded bytes
   to the existing signed-in attempt and request digest. Reuse immutable
   operation-body custody, final send revalidation, monotonic operation
   accounting and the single physical claim. Do not inject bytes after digest
   or estimate a text-only request and then send images. Any failed validation
   stops without a model send. Do not pass MIME, content, object keys or
   provider body text into public operations logs. No new blind retry on
   transport ambiguity and no secondary provider on error.
5. **History and compaction.** Media belongs to its original event, not to
   the newest message or to the native provider's past response. Preserve
   event order in both ordinary and restored views and carry the same
   bounded admitted originals after TOOL/RESULT. For the first media policy,
   protect media-bearing units and their original content; compact only a
   contiguous legal text-only prefix and retain the whole protected suffix.
   A protected media unit is not passed to a text-only summarizer or reduced
   to a reference. If that cutoff cannot yield a safe fitting request, return
   a typed limit/unsupported stop. Never drop attachments from a user's
   mixed history, append a fake replacement event, or pretend the summary
   observed pixels it did not receive. Existing text profiles and old
   retained receipts keep their own encoding/compatibility; they are not
   silently reinterpreted. Superseding a stored context encoding requires
   explicit version validation.

The renderer need not duplicate the file bytes in every representation. Count
encoded body bytes and memory copies at each boundary, including inline
encoding, canonical text, preserved originals, tools, results and response
reserves. Exact profile limits cover per-file and total compressed bytes,
image dimensions and decoded pixel count, attachment count per entire
admitted view, retained reads, encoder bytes, image detail and conservative
model-token/cost upper bounds. The fixture should use explicit narrow local
limits (for example 16 KiB text, 64 KiB compressed image, 1024 px per side);
these are **test inputs**, not approved real profile ceilings. An existing
byte-only text estimator is not evidence that the actual image tokens fit.
Every repeated model send debits the still-present source material against
per-call and aggregate ceilings. Never re-open a network operation for
pricing or token introspection of a user's file.

## Provider choice and alternatives

Use one explicit Chat Completions-shaped wire validation target for offline
fixtures: ordered text plus inline image content parts, one function call
and correlated result, no provider-side conversation state, remote file
reference or server tools. The fixture validates bytes and correlation, not
a vendor account. The encoder must not make a promise for every compatible
provider: content parts, tool-result replay and finish/usage fields are
checked for one exact route before enabling it.

- Inline media avoids a provider fetch of a public/presigned URL and provider
  file lifecycle; its byte expansion is accounted for. A separate OCR/parser
  would add a trust boundary and not establish generic image understanding.
- [OpenRouter](https://openrouter.ai/docs/guides/routing/provider-selection)
  supports route requirements. A candidate still needs one provider and
  resolved model revision, parameter and retention checks, no fallbacks, and
  one response/effect attribution path; do not relabel the existing text
  adapter as this contract.
- [Gemini's documented OpenAI compatibility](https://aistudio.google.com/docs/openai)
  and [Gemini 3.5 Flash-Lite](https://aistudio.google.com/docs/models/gemini-3.5-flash-lite)
  give a direct comparison. The model's capabilities are not evidence of
  combined mixed input/function continuation or a strict revision pin on
  that route. [Free and paid data handling differ](https://ai.google.dev/gemini-api/docs/pricing).
- [OpenAI's vision documentation](https://developers.openai.com/api/docs/guides/images-vision)
  illustrates why image size/detail affect token fit; no generic byte
  estimate. Select no deprecated snapshot as a default and do not infer
  retention or paid API credentials from a consumer subscription.

No live route is selected in this proposal. Pin exact backend/protocol,
provider/endpoint/model/response identity, auth custody, lawful allowed data
class, price/usage evidence and rollback before any rollout. The first
synthetic/public canary is distinct from approval to send private uploads.
Documentation is not proof of account availability, simultaneous features,
metering, policy terms for a particular account, or successful operation.

## Implementation handoff in #175

| Order | Bounded deliverable | Acceptance evidence |
| --- | --- | --- |
| 1 | Adapt authorized canonical attachment selection to a bounded in-memory validation step. No composer, transport, or profile activation changes. | Exact ordered file bytes and static image pixels available for declared test attachments; malformed/oversize/count/digest/tenant/session/ordinal/wrong MIME/cancel paths deny with no provider effect; rejected/tombstoned material cannot be restored by a late read. |
| 2 | Compile ordered media into a versioned immutable request and conservative joint fit; verify repeated request custody. | Fake transport observes bounded original UTF-8 and decodable exact image parts alongside text, not path or reference only. Scripted MODEL → TOOL → RESULT → MODEL validates correlation and same admitted media, single send, cumulative original-byte/token charges, and no leaks or fallback. |
| 3 | Wire explicit admitted profile and safe Web failure projection; retain originals across canonical history/compaction. | Normal Web and queue fixture returns durable answer/artifacts after refresh; later turn and compaction fixtures require facts unique to older protected originals. Cross-owner/tenant and corrupt history, unavailable model, revoke, abort and ambiguous outcomes fail safely. Local text and attached media regression unchanged. |
| 4 | Real selected-route qualification and browser evidence in #175/#35 with #90/#92. | Separately approved budget, data class, egress and immutable profile/image; verified actual file-specific fact and image-only fact, useful model/tool/result loop, current readback, rollback. An adversarial comparison changes only source bytes, not its name or user prompt, to show actual consumption. |

Work items are ordered integration slices, not new release gates. Steps 1–3
can use offline synthetic fixtures; step 4 requires separate live authority.
Reject a green text-only or mock-only check as evidence of actual media
use. Do not mark the attached, managed, local-demo or full MVP criteria
complete based on this design.
