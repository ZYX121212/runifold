# Changelog

All notable changes to Runifold are documented here. This project follows
[Semantic Versioning](https://semver.org/); while the public API is below 1.0,
breaking changes require a minor-version increment.

## [Unreleased]

## [0.10.11] - 2026-12-09

- Update Serde, serde_core and serde_derive to 1.0.230 across the Rust, Python and benchmark workspaces.

## [0.10.10] - tagged, not published

- The signed tag is retained. Its release verification encountered withdrawn Serde 1.0.229 packages. The security changes below are carried forward in 0.10.11.

### Security

- Update the Rust and Python dependency graphs for SQLite, JSON parsing and URL
  handling. Update the workspace QUIC dependencies and replace the withdrawn
  pin-projection dependency release.
- Raise the minimum supported Rust version to 1.89 to use the official patched
  SQLite dependency. Upgrades that rely on system SQLite need SQLite 3.54.0 or
  later for the upstream SQLite security fix.
- Provision real PostgreSQL test containers with the maintained Docker client,
  removing the stopped-maintenance archive dependency from the test graph.
- Run both strict dependency audits on a schedule independently of release timing.
- Renew the exact Bedrock transitive maintenance exception for pin-utils 0.1.0
  through 2027-01-07 00:00 UTC, exclusively. Remove the retired archive exception.
  Vulnerabilities and all other warnings still fail the audit.

## [0.10.9] - 2026-11-05

### Fixed

- Preserve server-provided HTTP failure reasons for OpenAI-compatible, Anthropic,
  Gemini and Ollama model requests through `ModelError::provider_message()`.
  Explicit private inspection retains up to 16 KiB of UTF-8 text with a truncation
  marker; ordinary Display, journal receipts and safe diagnostics exclude it.
  RunError normalization also excludes the private explanation.
  HTTP 400/422 classification and retry safety remain unchanged.

### Security policy

- Retain Rust 1.88 while accepting only the reviewed maintenance notices
  RUSTSEC-2026-0440 (astral-tokio-tar 0.6.4) and RUSTSEC-2026-0441
  (pin-utils 0.1.0), expiring at 2026-12-05 00:00 UTC. The shared audit gate
  rejects vulnerabilities, other warnings, changed package versions,
  reclassification, hidden audit filters and expired exceptions.

## [0.10.8] - tagged, not published

- The signed tag is retained unchanged. Strict release auditing stopped before
  package publication on two newly reported unmaintained dependency notices;
  the HTTP rejection diagnostics fix is included in 0.10.9.

## [0.10.7] - 2026-11-03

### Added

- Explicit `ReviewLimits` for complete terminal/turn review requests and repair
  feedback, with lossless verdict construction, adapter/runtime enforcement, and
  checkpoint policy identity. Original 1 MiB/64 KiB defaults remain unchanged.
- Opt-in native `CompletionRequirement::retry_truncated_response` for Length
  completions, sharing the existing terminal repair allowance, transcript, usage,
  deadline, cancellation, and checkpoint path. Unknown outcomes and partial Tool
  calls remain fail-closed.
- Versioned physical `ModelRouteReceipt` on native router responses/errors and
  Agent journal completion/failure events, retaining prior failures and reported
  usage. Conservative settlement distinguishes completed, undispatched, and
  unknown attempts; safe retry metadata alone cannot authorize continuation.

### Fixed

- Retain native route attempts and observed usage when caller cancellation wins
  over the final stream event, through an invocation-scoped settlement snapshot.
- Reject expired native route contexts before provider invocation and retain
  known failed-attempt usage in receipts and run budgets, including fallback.

## [0.10.6] - 2026-11-03

### Fixed

- Scope OpenAI Responses private reasoning replay to the physical request model,
  including compatible-provider aliases, automatic fallback and return routing.
  Preserve canonical history and Tool pairing; report omitted foreign-model
  reasoning in response warnings. Reject legacy reasoning without verified origin
  metadata locally rather than forwarding it to an arbitrary model.
- Stabilize the SQLite crash-recovery fixture under slow durable setup while
  explicitly verifying expired owners are rejected before successor takeover.

## [0.10.5] - 2026-10-27

### Added

- Independent `bindings/python/` application SDK using the canonical Rust runtime:
  asyncio calls and streams, typed Python Tools, Pydantic outputs, bounded shared
  request capacity, per-run budgets/deadlines, safe errors and SQLite recovery.
  Includes wheel/source packaging, type hints, installed-native HTTP tests,
  artifact/configuration fingerprints and reproducible offline examples.
- Offline Rust application SDK example and generated task recipe.


### Fixed

- Make the S3 timeout fixture cover requests timing out before headers are sent,
  retaining bounded completion and reliable server-thread cleanup.

- Keep original Python Run/Stream consumers alive when another consumer or event
  loop misuses the handle; reject restarts and invalid shutdown before mutation.
- Preserve every native retry-safety variant across Python errors, keep legacy
  Tool failure values compatible, and retain safe model categories/remediation.
- Validate Python Tool identities/signatures early and close returned coroutine
  objects without executing hidden work. Preserve rich canonical Tool results.
- Retain InvalidOutput classification for Tool serialization failures, including
  unsupported values and non-finite numeric output, in durable Effect receipts.
- Isolate mutable Python usage projections from canonical execution facts.
- Keep example scripts in source distributions instead of installing a generic
  top-level `examples` namespace from wheels.
- Retain complete API prefixes without requiring a trailing slash. Build Linux
  SDK wheels under manylinux_2_28, audit the independent native lockfile, and gate
  Python formatting/imports and installed-native regression tests in CI.

- Preserve a present JSON `null` structured Tool channel through Effect and
  transcript serialization, distinct from an absent structured channel.

- Include internal development and build dependencies in publication order,
  publishing SQLite before its MCP test consumer. The protected registry workflow
  pins its publication controller to the workflow commit while packaging only
  the requested clean, detached release tag. Published tags remain immutable.

## [0.10.4] - 2026-10-27

### Fixed

- Honor Cargo's resolved target directory throughout release verification and
  isolate benchmark, MSRV and SemVer build outputs from execution artifacts.
  SemVer regression coverage includes a configured target path containing spaces.

- Parse bounded request-resource observations from both plain and serial
  libtest-prefixed output so serial soak runs cannot silently lose measurements.

- Preserve existing model-error and Agent-event variant indices when extending
  the public enums; new variants are appended instead of shifting old variants.

- Select the default public-API compatibility baseline from tags reachable from
  the tested checkout, rather than a newer release on another branch.
- Bind disposable PostgreSQL databases to explicitly selected host ports and
  verify bounded SQL readiness across restarts, avoiding transient Docker
  dynamic-port inspection as the connection authority. Explicit pre-start bind
  conflicts alone receive at most four provisioning attempts, with owned-container
  cleanup; SQL failures and test assertions are never replayed. Real occupied-port
  regressions verify successful reselection, exhaustion and cleanup.

- Updated locked TLS/QUIC, HTTP/2, Tokio, certificate-root and cryptographic utility dependencies
  to patched versions in both workspaces. Internal path-only development
  dependencies now carry the actual workspace version constraint, so the existing
  wildcard-denial policy passes without exemptions.

- Removed untrusted upstream error-message bodies and request URLs from native
  model/embedding HTTP, stream and transport failure Display messages, while
  retaining normalized categories, status/classification metadata and retry safety.
  Added real loopback HTTP/SSE/NDJSON and transport-query privacy regressions.

- Promoted supported legacy Workflow checkpoints to schema v5 atomically with
  the first successful state advance. Read-only loads and completed-result
  replay retain their original envelope. Added SQLite/PostgreSQL upgrade,
  future-schema preservation and drained-worker fencing tests, plus a CI gate
  that builds the v0.7.2 reader and proves it rejects advanced v5 checkpoints.

- Preserved bounded HTTP, retry and known provider-error diagnostics in every
  routed attempt summary, including successful fallback and terminal failure.
  OpenTelemetry exports the same safe projection and terminal failure history
  without duplicate attempt events or private response/message metadata.
  Compatible HTTP adapters also preserve their actual Provider namespace while
  retaining the historical OpenAI error-field aliases.
- Added scheduled-error lifecycle facts separating admission, opening, streaming,
  queue/execution time, Provider invocation and released local capacity from
  unknown remote outcomes. Cancellation never claims remote termination.

- Preserved complete capability descriptors across child Run, Gateway and
  Workflow grants. Reusing a parent capability ID with altered schemas, version,
  effect, risk or metadata now rejects authority escalation before child work.
  Added public delegation contracts and concurrent SQLite Effect recovery
  regressions; clarified that a missing receipt does not prove a live previous
  attempt cannot still commit.
- Kept MCP completion child scopes bound to the exact Prompt/Resource grant and
  reference identity/version. Conflicting references fail before provider work;
  mismatched Tool descriptors return a protocol denial instead of panicking.

- Rejected Effect requests whose side-effect classification differs from the
  granted capability before storage, dispatch, reconciliation or result replay.
  A matching capability ID can no longer relabel non-idempotent writes as safe
  reads to acquire `RetrySafe` recovery. Added classification regressions and a
  real SQLite completion-write failure/reopen/receipt-reconciliation test.

- Classified window-truncated historical prefixes as `IncompleteHistory`, with
  explicit exclusion reports and no archive mutation. Managed sessions can
  continue after rolling summaries leave an orphaned historical Tool result;
  incomplete current Tool exchanges still fail. When a summarizer is configured,
  complete the prefix summary under existing batch/pass/usage limits before
  analysis instead of excluding its evidence. Avoided copying accumulated
  context-report metadata into outgoing requests, and rejected zero output limits
  before dispatch. Added bounded-window cut and durable replay regressions.

- Kept historical user/model/Tool turns atomic when reference or system messages
  are interleaved. Context recovery now validates original group boundaries,
  provenance and protection, with plan-integrity checks and safe accounting
  revalidation for legacy snapshots without rerunning selection. Context counting
  and hashing stream canonical JSON; overhead accounting no longer clones history
  and outgoing projection moves selected messages instead of cloning them again.

### Added

- Added offline `runifold ai environment` to fingerprint locked resolved versions,
  features, dependency edges and actual source contents, including vendor patches,
  without emitting private paths, source URLs or environment-file contents.
- Added repeated request/resource stability checks and source-bound soak evidence
  schema 3: short passes cannot claim release-duration acceptance, and changed
  sources, incomplete runs or unknown revisions cannot preserve stale pass results.
- Extended durable upgrade checks to rejected legacy/future Session admission
  records and current PostgreSQL Session replay across reconnections.

- Added explicit circuit disabling through runtime profiles and router builders,
  plus opt-in `CircuitFailurePolicy::ServiceAvailability` so request/output
  failures need not suppress independent tasks sharing a route. Existing defaults
  and retry authority remain unchanged. Added payload-free, versioned
  `RuntimePolicySnapshot` for effective retry/circuit/delivery policy auditing.

- Added opt-in Agent `ContextManager` with per-call input/output reservations,
  versioned token counters and selection policies, atomic historical-turn and
  reference-document selection, and protected instructions, summaries and current
  Tool exchanges. Context plans are observable and checkpointed before model
  dispatch; explicit recovery reuses the original plan. Full transcripts remain
  intact. Includes an offline durable continuous-analysis example with validated
  source-linked state. The built-in text counter is explicitly approximate;
  multimodal input requires a model-aware counter.

- Added opt-in shared physical-model request scheduling with atomic account/model
  pool admission, bounded queues, concurrency and rolling request/token limits,
  starvation protection, cancellation/deadlines, conservative usage settlement,
  and payload-free accounting. Bind providers with `ProviderModelExt::scheduled`
  before runtime construction so retries reacquire capacity without holding slots
  during backoff. Includes an offline 100-Agent example and regression contracts.
- Added explicit `ModelTokenSettlement` trust policy: default conservative
  settlement retains reservations when final usage completeness is unverified.
  Wake-object cloning/destruction and notifications stay outside scheduler locks;
  concurrent expiry charges retain timestamp order. Cancellation/deadlines are
  rechecked after physical opening and stream polling, retaining usage debt even
  when a racing result is discarded.
- Added the safe local `ModelErrorKind::AdmissionDenied` category and
  `RF-PROVIDER-010` diagnostic; local admission denial is never automatically
  retried or bypassed through fallback.

## [0.10.3] - 2026-10-14

### Added

- Added native Anthropic and Bedrock JSON Schema output, strict tool metadata,
  native Anthropic PDF documents and explicit Cohere rerank truncation/priority.

### Fixed

- Updated rustls to 0.23.46 in workspace and standalone benchmark locks for
  RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349.
  Also repaired the standalone benchmark h2 advisory and yanked chacha20 lock.
- Preserved Anthropic/Bedrock private reasoning, Gemini signed function-call
  parts, and DeepSeek/OpenRouter/Qwen/MiniMax/Zhipu thinking through persisted
  assistant history and subsequent requests.
- Preserved Ollama parallel tool-call/result IDs and opaque Gemini native parts
  across persisted history and subsequent requests.
- Corrected cached/thinking/tool-prompt usage accounting for Anthropic, Gemini,
  DeepSeek and xAI; corrected Mistral seed and Groq output-limit field names.
- Bounded Cohere streaming response reads and Bedrock encrypted reasoning,
  protected private decoder Debug output and validated incompatible thinking
  tool choices. See RFC 0077 for official sources and verification limits.

## [0.10.2] - 2026-10-14

### Added

- Added explicit OpenAI background response creation, retrieval, cancellation,
  deletion, cursor reattachment and native context compaction. Remote generation
  state remains separate from Agent conversation commit acknowledgement.
- Added native Responses WebSocket connections with bounded independent lanes,
  steering events and a reusable canonical Model adapter through the existing
  `openai-realtime` transport feature. Ambiguous sends are never replayed.
- Added canonical custom-tool and client-tool-search calls/results, namespaced and
  deferred Tool definitions, and scoped serializable async job/result correlation.
  Default Agent Tool execution still awaits results at its existing turn boundary.
- Added GPT Image 2/2.5 profiles and JSON image editing with validated references.


### Fixed

- Updated locked QUIC/TLS dependencies to resolve six RustSec advisories while
  retaining the workspace MSRV; updated standalone benchmark locks together.
- Kept current Rust quality checks passing and rebuilt the real MinIO CI fixture
  from pinned official source commits after upstream images became unavailable.
  Reliability evidence records source commits and actual build identities.
- Rounded browser request timeouts up to Fetch's millisecond precision and
  bounded them to the supported timer range, preserving deadline classification
  without changing native timeout precision.
- Included continuation, stream consistency and native WebSocket ownership
  regressions in the multi-hour reliability soak.
- Updated the pinned API compatibility checker for Rust 1.99 rustdoc output and
  replaced stale cached checker versions during CI and release validation.
- Made PostgreSQL cleanup lease fault injection use explicit database-clock expiry,
  preserving heartbeat, expired-owner and fencing assertions under CI load.
- Corrected malformed-stream fixtures to verify protocol rejection and matched
  requests without requiring successful writes after the client closes its socket.

- Corrected the client Tool Search regression fixture to use valid function
  metadata values, ensuring it tests unsupported Tool kinds rather than an
  earlier metadata type error.
- Preserved original OpenAI assistant message phases, IDs and boundaries through
  canonical Agent history, durable checkpoint/transcript storage and replay.
- Qualified namespaced Tool calls for correct registry dispatch and preserved
  caller/output-kind correlation; Chat rejects unsupported Responses metadata.
- Validated public GPT-6 reasoning, sampling and tool combinations before transport;
  retained reported cache-write usage and cache diagnostics.
- Rejected transparent JPEG image output before transport.
- Kept Responses WebSocket failures scoped to their lane and invalidated expired
  connections without replay; recognized documented GPT Image 2.5 dated snapshots.
- Rejected function/custom-only metadata on client tool-search descriptors before
  sending fields absent from the documented tool-search schema.
- Preserved unknown retry safety for Responses WebSocket decoder failures after
  dispatch and delayed atomic socket reuse until terminal size checks pass.
- Bound delayed async Tool result routing to the original call, including absent
  caller/output-type metadata, and checked correlation in restored snapshots.
- Enforced cross-event Responses identity and function/message consistency,
  rejected duplicate Tool call identities and preserved partial streamed messages
  without promoting them to successful completion.
- Closed compatible-metadata aliases in async result correlation and rejected
  unknown Tool output kinds instead of silently replaying them as functions.
- Preserved documented compaction options, rejected incompatible options, checked
  returned image formats and omitted private content from decoder Debug output.
- Resolved self-namespaced discovery calls to the advertised flat Tool registry
  name in HTTP/WebSocket Models while preserving wire identity on replay and
  rejecting ambiguous flat/explicit namespace definitions before transport.
- Rejected Responses-specific Tool call/result and assistant-history semantics
  when replaying through Chat Completions instead of silently discarding them.

- Grouped Anthropic tool results into the following user turn with results before text, as required by Messages tool-use history.
- Kept Gemini remote tool media in the structured function response, limited function-response media parts to inline data, and preserved scalar and error results as JSON objects.
- Rejected OpenAI Chat tool-role text without a call ID and rejected OpenAI/Gemini forced tool choices without declared tools before sending provider requests.
- Reconciled OpenAI Responses final text and refusal events with streamed deltas, rejecting disagreement, and rejected parseable JSON from incomplete structured responses.
- Rejected unresolved OpenAI strict JSON Schema references before transport.

## [0.10.1] - 2026-09-13

### Added

- Added the AI-native development contract: root/scoped Agent guides, versioned
  recipes, generated manifest/API indexes, instruction adapters and Markdown indexes.
- Added `runifold ai context`, `recipe`, `explain` and affected `check --execute`,
  plus offline `doctor --ai --json` application diagnostics.
- Added stable diagnostic accessors for Model, Tool, Effect and Agent errors while
  preserving existing Display, serialization and run-level diagnostic codes.
- Added knowledge/schema/fingerprint and architecture CI checks, compiled API
  contracts, and an evidence-bound AI coding evaluation harness.

### Changed

- Aligned the quickstart with the recommended long-lived ProviderRuntime path.


## [0.10.0] - 2026-09-13

### Added

- Added `AgentSession` with persistent pre-execution conversation admission,
  stable request replay, and explicit recovery after the prior owner exits.
- Added durable conversation streaming and post-commit `ConversationCommitted`
  events, including completed-checkpoint replay without model work.
- Added opt-in bounded read-only tool concurrency with ordered results, serial
  write barriers, sibling draining, and shared budget enforcement.
- Added an executable offline SQLite session example.
- Added opt-in checkpointed summary Agents to sessions, persisted batch progress,
  summary commit acknowledgement recovery, shared-budget restoration, bounded
  compaction across retries, and summary progress stream events.
- Admission records now use schema 3 and bind the main Agent and Reviewer
  definitions before the first execution checkpoint; occupied records from the earlier unreleased
  session prototype must be drained with that build before upgrading.

### Changed

- **Breaking:** checkpoint recovery now requires a matching declarative
  `AgentRecoveryContract`. Legacy checkpoints can be inspected but require the
  previous worker version to finish. See RFC 0073 and the 0.10 upgrade guide.

### Fixed

- Added asynchronous deadline-bounded cassette completion waits and regression
  coverage for response-writer completion races in concurrent Provider tests.
  Repeating cassettes now join finished handlers continuously so long benchmarks
  do not retain one thread resource set per historical request.
- Rechecked Effect lifecycle before dispatch, including after remote reconciliation.
- Fixed PostgreSQL tenant lease admission using a fresh snapshot after acquiring
  the tenant lock; concurrent claims can no longer share a stale active-lease
  count. Added an orchestrated old-snapshot regression and repeated two-connection
  claims. Run `PostgresWorkflowStore::ensure_schema` before starting 0.10 workers.
- Repaired standalone Rig source dependencies and refreshed its lockfile; both
  CI and release checks now compile and test the independent workspace.
- Soak now exercises SQLite Session recovery and retains sanitized failure evidence.
- Added an executable report-publication acceptance harness with forced process
  kill, denied dispatch and receipt reconciliation without repeated effects.
- Graduated from pre-alpha with documented supported contracts and migration
  boundaries, retaining synchronized pre-1.0 SemVer across public crates.
- The quickstart example now runs its async prompt and prints the result.

## [0.9.1] - 2026-09-01

### Fixed

- Updated the locked `chacha20` dependency from the yanked 0.10.1 release to
  0.10.2 so RustSec supply-chain policy checks pass for release builds.

### Documentation

- Redesigned the project README around a concise product overview, quickstart,
  package-selection guide, Provider support, executable reliability claims,
  and direct links to the Runifold API reference and technical documentation.

## [0.9.0] - 2026-08-27

### Added

- Added optional Agent `TerminalReviewer` gating with deterministic rule and
  structured `AgentReviewer` adapters, bounded same-transcript regeneration,
  attenuated reviewer child runs, review stream events, and crash-safe
  `review_ready`/`review_in_flight` checkpoint recovery.
- Bound terminal-review checkpoints to versioned SHA-256 reviewer
  fingerprints, added deterministic `CompositeTerminalReviewer` composition,
  bounded review requests and errors, escaped transcript feedback delimiters,
  and verified SQLite process-kill recovery without candidate regeneration.
- Added optional internal `TurnReviewer` gating before Tool execution, with
  intermediate-only or every-response scope, bounded same-transcript plan
  repair, durable approved-plan replay, policy/capability checkpoint binding,
  and process-kill verification without regeneration or duplicate review.
- Added reusable workflow output-review adapters: strict structured
  `AgentReviewer`, synchronous `RuleReviewer`, and deterministic
  `CompositeReviewer` composition with versioned rubrics and actionable
  findings.

## [0.8.2] - 2026-08-26

### Added

- Added explicit provider strictness variants for typed model requests and
  structured Agents, preserving local typed validation and bounded repair when
  a compatible endpoint requires non-strict provider enforcement.

### Fixed

- Compiled Schemars-generated schemas into the OpenAI-compatible strict wire
  subset before local preflight and transport. The adapter now removes root
  `$schema` metadata and numeric representation hints, closes object schemas,
  requires declared properties, and applies the same behavior to Responses,
  Chat Completions, and strict function Tools without mutating canonical
  requests.
- Kept the workflow budget supervisor's error return compact so the release
  gate remains warning-free on Rust and Clippy 1.98. Version 0.8.1 was tagged
  but not published after this newly introduced lint stopped its release job.

## [0.8.0] - 2026-08-26

### Added

- Added review-gated workflow generation with application-owned reviewers,
  bounded feedback-driven repair, independently attenuated generation/review
  capabilities, durable per-substage checkpoints, conservative in-flight
  recovery, and stable rejection/exhaustion failures.

### Changed

- Workflow checkpoint writers now emit schema v5. Readers remain compatible
  with schemas v3 and v4, but v0.7 workers cannot read checkpoints after a
  v0.8 worker advances them; drain old workers before upgrading.

## [0.7.2] - 2026-08-14

### Added

- Added an explicit OpenAI-versus-compatible Chat Completions dialect so the
  public OpenAI endpoint uses `max_completion_tokens` and requests streaming
  usage without imposing those fields on third-party compatible servers.
- Added an independent Responses lifecycle dialect: public OpenAI requires
  sequence numbers and explicit terminal statuses, while compatible endpoints
  validate those fields when present without guessing unsupported guarantees.
- Added atomic Chat Completions Complete decoding with the same canonical
  lifecycle, usage, refusal, reasoning, Tool-call, and finish validation as the
  streaming adapter.

### Fixed

- Corrected Responses image-tool streaming to read generated media from the
  completed output item, detect PNG/JPEG/WebP media types, and redact raw image
  payloads from provider events.
- Preserved nested `response.failed` diagnostics, normalized Chat refusal
  deltas, bounded SSE events and HTTP error bodies, and made function-tool
  strict mode an explicit locally validated contract instead of forcing it on
  arbitrary JSON Schemas.
- Preserved Responses Programmatic Tool Calling `caller` correlation across
  decoding, local Tool execution, and request replay.
- Hardened configuration URLs, headers, provider identity, and redacted debug
  output; retained status-derived failure classification for truncated HTTP
  error bodies; and made configured-provider metadata namespaces stable.
- Validated strict function and structured-output schemas recursively before
  transport, including supported keywords and formats, value types, closed
  objects, arrays, local references, nesting, and aggregate limits.
- Validated inline image base64, decoded size, supported media type, and file
  signature before sending native OpenAI image input.
- Encoded current public OpenAI Chat instructions with the `developer` role,
  preserved typed refusals, and rejected ambiguous multi-choice responses.

## [0.7.1] - 2026-08-14

### Fixed

- Stabilized the OpenAI media cancellation/deadline wire test by cancelling
  only after the cassette has observed the complete request and by reserving
  connection-establishment time separately from the delayed response body.

## [0.7.0] - 2026-08-14

### Added

- Added provider-neutral `ProviderRuntimeProfile` defaults. Concrete adapters
  publish their reviewed delivery, feature, retry, circuit, and request-option
  policy through `ProviderModel::runtime_profile`; `ProviderModelExt::runtime`
  applies it automatically, while `runtime_with_profile` is the explicit
  override boundary.
- Consolidated concrete Provider ownership in `runifold-providers`. OpenAI-
  compatible brands are named modules under the single `openai` protocol
  feature instead of facade or per-brand Cargo features, and Realtime-only
  transports are isolated behind `openai-realtime`.
- Added Hugging Face Inference Providers and explicit application-owned vLLM,
  llama.cpp, and llamafile constructors under the existing `openai` protocol
  feature, without adding brand Cargo features or hidden local-process policy.
- Exposed stable `AgentError::run_error_kind`, `retry_safety`, and
  `to_run_error` normalization so applications can consume the same failure
  taxonomy as Runifold observability without duplicating internal matches.
- Added `ProductionProfile`, `InteractiveProfile`, and `BatchProfile` as
  workload overlays that preserve Provider-owned safety settings, plus
  serializable capability audits and stable diagnostic codes/recommendations
  for one-shot failures.
- Productized deterministic fault scenarios, Model disconnects, named Tool
  failure injection, runtime reconstruction, and normalized golden traces in
  `runifold-testkit`.
- Added the read-only `runifold-ops` inspection model and `runifold` operations
  CLI for exported run inspection/tailing, side-effect-free replay evidence,
  value-free checkpoint diffs, budget explanation, and doctor checks.
- Added the provider-neutral `Reranker` and `RerankingRetriever` boundaries,
  plus the `runifold-retrieval-text` companion crate for bounded UTF-8 loading
  and stable Unicode/provenance-aware chunking.
- Added durable SQLite/PostgreSQL canonical journal paging and direct `run_id`
  CLI inspection with strictly read-only SQLite access.
- Added provider-neutral image generation, speech, and transcription tasks with
  bounded OpenAI adapters and offline wire-contract tests.
- Added exact per-model capability catalogs and typed OpenAI hosted-tool
  constructors for web/file search, Code Interpreter, image generation, and
  remote MCP.
- Added concurrent weighted reciprocal-rank hybrid retrieval, Markdown/JSON
  Lines ingestion, and a native Cohere v2 Rerank adapter behind `cohere`.

### Fixed

- Made `ResponseMode::Complete` validate the full canonical response before a
  route commits. Malformed Tool arguments and other terminal protocol failures
  can now participate in explicitly authorized retry and single-route circuit
  breaking without exposing partial output or executing a Tool.

## [0.6.1] - 2026-08-13

### Fixed

- Added the required `status: "completed"` field when replaying assistant
  messages through the Responses API, preventing OpenAI-compatible endpoints
  from rejecting repaired or continued conversations with a missing message
  status.
- Accepted `status: "incomplete"` message items only inside an incomplete
  terminal Responses envelope, preserving partial text and its canonical
  finish reason so Agent terminal repair can evaluate it instead of losing the
  invocation to a Provider protocol error. Incomplete responses containing
  function calls remain non-executable.

## [0.6.0] - 2026-08-12

### Fixed

- Preserved Responses `function_call` item identity and status across complete
  and streaming decode, canonical accumulation, checkpoint serialization, and
  subsequent request replay. Replayed calls now include `status: "completed"`
  for OpenAI-compatible endpoints, including Ark/Doubao.
- Treated `response.function_call_arguments.done` and
  `response.output_item.done` as authoritative completion events, so providers
  that omit argument deltas no longer produce an accidental empty `{}` call.
- Retained completed provider-native Responses items such as Ark web-search and
  reasoning calls as replayable opaque input items. Mixed native/function-tool
  Agent turns no longer discard provider context before the next model call.
- Rejected queued, in-progress, cancelled, incomplete, truncated, and
  status-mismatched Responses function calls before they can reach an Agent
  tool boundary. Agents now execute calls only from an explicit canonical
  `ToolCalls` terminal response.
- Made Responses streaming EOF fail closed unless `response.created` and one
  matching terminal event were observed with no unfinished function calls.
  Events arriving after completion are rejected instead of being silently
  appended.
- Applied the same post-terminal lifecycle guard to Anthropic, Gemini, and
  Ollama stream decoders, and normalized a provider `Stop` containing complete
  tool content to the canonical `ToolCalls` reason without hiding unknown or
  explicit failure reasons.
- Enforced Provider stream identity and lifecycle invariants: OpenAI Responses
  sequence numbers, complete message status and closed content blocks;
  Chat-Completions response/model and fragmented Tool identity; Gemini
  response/model identity; and Ollama model identity now fail closed on drift.
- Preserved Gemini thought signatures in both native GenerateContent and
  OpenAI-compatible `extra_content` history replay, including signed non-Tool
  parts. This prevents mandatory Gemini 3 signatures from disappearing between
  a Tool call and its result turn.
- Preserved Anthropic server Tool blocks for exact replay and continued
  `pause_turn` responses within the Agent's existing budgets. Known content
  blocks now retain non-empty start payloads, and terminal stop reasons cannot
  be duplicated.
- Classified OpenRouter-compatible errors embedded in successful HTTP streams
  as Provider failures instead of partial success, and rejected late content
  after the terminal Chat-Completions chunk while retaining usage-only tails.
- Corrected the built-in Perplexity Sonar endpoint from the retired
  `/chat/completions` path to the documented `/v1/sonar` path.
- Encoded Chat-Completions assistant Tool-call messages with protocol-correct
  `content: null` instead of an empty content array, and made Bedrock reject
  unsupported start/stop-only content blocks rather than inventing empty text.
- Bound Responses terminal envelopes to the response ID and model announced by
  `response.created`, rejecting cross-response stream contamination.
- Rejected blank model identities consistently at every HTTP Provider client
  boundary before constructing a URL or opening transport.

## [0.5.5] - 2026-08-12

- Added `CompletionRequirement` for Agent-level bounded recovery from empty
  provider terminal responses and locally invalid structured output, with all
  repair turns charged to the existing turn, Token, cost, duration, deadline,
  and cancellation budgets.
- Moved typed structured-output validation before terminal checkpoint and
  durable conversation commit; repair state and exhausted failures now survive
  checkpoint recovery without replaying completed Tool effects.
- Added safe terminal-repair events and improved Tool input-schema diagnostics
  with the Tool name, input and schema JSON Pointers, validation keyword,
  bounded scalar value, and allowed enum values.

## [0.5.4] - 2026-08-11

- Added `Agent::min_successful_tool_calls` and the matching fluent builder API,
  making successful local Tool use a fail-closed completion contract rather
  than a prompt-only convention.
- Dynamically use `ToolChoice::Required` until the execution-local minimum is
  satisfied, then restore `Auto`; failed results, delegations, provider-hosted
  Tools, and earlier conversation turns cannot satisfy the requirement.
- Reject impossible shared Tool-call budgets before model execution and retain
  correct requirement state across checkpoint effect replay without extending
  the public checkpoint schema.

## [0.5.3] - 2026-08-11

- Added first-class rich typed functions through `FunctionTool::new_rich` and
  `#[runifold::tool(output = "rich")]`, allowing ordinary async Tool handlers
  to return canonical images, audio, documents, resources, structured content,
  and application-error results without manually implementing `Tool`.
- Kept the existing JSON `FunctionTool::new` path source-compatible, exposed
  optional rich structured-output schema validation, and re-exported
  `ContentPart` from the facade for complete media construction ergonomics.

## [0.5.2] - 2026-08-10

- Isolated PostgreSQL tenant lease-limit concurrency verification from the
  multi-scenario workflow test, preventing unrelated globally claimable tasks
  from producing false failures during long reliability soaks.
- Added a mandatory, reproducible Rich Tool and durable Artifact CI gate with
  credential-free evidence across validation, Agent, MCP Sampling, native
  Provider projections, SQLite lifecycle semantics, and real PostgreSQL
  concurrent idempotency, expiration, and deletion.
- Updated the Rig comparison workspace to resolve the exact Runifold 0.5.2
  development packages.

## [0.5.1] - 2026-08-09

- Make durable MCP `tasks/update` review decisions provably idempotent: reject unknown or mismatched response keys, accept exact retries while the decision signal is retained, reject conflicting retries, surface stale/dead-lettered decisions, and fail closed after signal compaction removes the evidence needed to verify a replay.

- Reject malformed Base64 at both provider-neutral rich-content projection and
  native OpenAI, Anthropic, Gemini, and Ollama encoding boundaries instead of
  forwarding invalid inline media to Provider APIs.
- Reject zero MCP Task retention metadata consistently with task-creation
  policy, closing a client/server validation mismatch.
- Reject blank, control-character-bearing, and oversized MCP Task identities
  and input keys before invoking durable backends.
- Validate native Provider media URLs and MIME types, including Gemini's
  required MIME field, and reject relative, credential-bearing, fragmented,
  unsupported-scheme, or oversized references before transport.

## [0.5.0] - 2026-08-09

- Completed provider-neutral rich Tool-result projection across OpenAI,
  Anthropic, Gemini, Bedrock, and Ollama, with explicit lossless extension
  envelopes or typed rejection where a provider cannot represent a modality.
- Completed MCP Sampling context inclusion and Tool-enabled Sampling with
  bounded media validation, balanced Tool history, negotiated capabilities,
  cancellation, budget rollback, and exact terminal JSON-RPC errors.
- Added official durable task-augmented `sampling/createMessage` integration
  over `WorkflowStore`, including stable private-namespaced idempotency,
  persisted request binding, SQLite restart recovery, and approved-result
  replay.
- Added cross-instance response-approval leases using store-authoritative time,
  expiry takeover, stale-owner fencing, and compaction-protected durable
  control records for in-memory, SQLite, and PostgreSQL workflow stores.
- Expanded regression coverage for concurrent creation, reconnect, crash
  recovery, strict validation, rich media, approval non-bypass, signal
  retention, and no-default-features builds; updated provider and MCP RFCs to
  document remaining external-side-effect idempotency boundaries.

This release contains pre-1.0 breaking API changes in MCP Sampling and Tasks.

## [0.4.1] - 2026-08-06

- Allowed the OSI-approved MIT-0 license used by the `borrow-or-share`
  transitive dependency so the crates.io supply-chain gate accepts the
  verified release graph.
- Reissued the 0.4.0 rich Tool-result and Artifact release payload after its
  GitHub preflight stopped before creating a release or publishing any crate.

## [0.4.0] - 2026-08-06

- Replaced scalar Tool results with ordered rich content, separately validated
  structured output, application-error status, and host-only metadata across
  Agent, MCP, Provider, journal, and OpenTelemetry boundaries.
- Added scope-bound content-addressed artifacts with integrity verification,
  idempotent writes, bounded pagination, expiry purging, deletion, and durable
  SQLite/PostgreSQL adapters. Artifact bytes remain references in durable
  state and are resolved only at the Provider transport boundary.
- Bound scope deserialization, MIME values, idempotency keys, names, retention
  timestamps, and immutable metadata. Concurrent PostgreSQL writers now
  converge on one idempotency record without surfacing a storage race.
- Added canonical bounded binary stream events and native generated-media
  decoding for Gemini and OpenAI Responses. Provider observability payloads
  redact duplicated Base64 media.
- Added native Bedrock image and document Tool-result projection. Unsupported
  protocol combinations, including Bedrock audio and Ollama rich media, remain
  explicit errors rather than lossy stringification.

This release contains pre-1.0 breaking API changes.

## [0.3.2] - 2026-08-05

- Added a lightweight facade mode selected with `--no-default-features`, while
  preserving the complete Agent/Effect/Retrieval/Tool/Workflow runtime as the
  compatible default feature set.
- Completed the Ark Responses surface for strict tools, JSON Schema,
  reasoning, image/document input, native web search, complete and streamed
  delivery, Provider file references, and typed Files/Batch/Realtime control
  operations.
- Added PostgreSQL checkpoint and Effect CAS persistence plus an atomic
  `DurableConversationStore` commit covering transcript and terminal
  checkpoint state in one transaction. Real-container tests prove reconnect,
  idempotency conflicts, stale-checkpoint rollback, and transcript atomicity.
- Kept uncertain external-effect handler failures in `Started` state so remote
  reconciliation can resolve post-commit response loss without converting an
  ambiguous write into a false terminal failure.
- Added scheduled three-hour reliability soak and locked Rig comparison
  workflows with credential-free artifacts and aggregate non-regression gates.

## [0.3.1] - 2026-08-01

- Added stable identity reconstruction for every UUID-backed core identifier
  through `FromStr`, plus `AgentDescriptor::with_id`. The default constructor
  remains intentionally ephemeral and is now documented and regression-tested.
- Clarified that `ModelRouter` and `ProviderRuntime` are long-lived runtime
  state: clones share circuit-breaker state, while rebuilding either value
  creates a fresh circuit. A clone-sharing regression test now protects the
  contract.
- Strengthened SQLite crash-recovery evidence by synchronizing parent and child
  processes and terminating the child with `Child::kill` after the durable
  boundary. Completed effects, workflow leases, and reserved budgets recover
  without duplicate execution.
- Corrected SQLite documentation: `SqliteWorkflowStore` is a complete durable
  local `WorkflowStore`, and `SqliteStore` supports atomic durable Agent turns.
  Documented the native SQLite compatibility boundary with SQLx 0.9 and 0.8.
- Explicitly documented that PostgreSQL conversation and workflow adapters do
  not yet provide the combined atomic `DurableConversationStore` transaction.

## [0.3.0] - 2026-07-31

- `SqliteStore` now implements `ConversationStore` and the new
  `DurableConversationStore` boundary. `Agent::run_durable_conversation` and
  `resume_durable_conversation` use write-ahead Agent checkpoints, then commit
  the canonical transcript append and terminal checkpoint in one SQLite
  transaction. Reopen, idempotent completed resume, and rollback-on-conflict
  contracts are covered by tests.
- Added `SqliteWorkflowStore`, a complete durable local `WorkflowStore` using
  SQLite-authoritative time, immediate transactions, fenced lease takeover,
  persistent tenant budgets and projections, signals/HITL, cancellation,
  checkpoint history, and fork/replay state. Synchronous SQLite work runs on a
  Tokio blocking boundary; reopen, reservation takeover, concurrent claim,
  history/fork, and format-forward-safety contracts are covered by tests.

## [0.2.0] - 2026-07-31

- Raised the MSRV to Rust 1.88 and upgraded the Bedrock, time, and
  Testcontainers dependency families to remove vulnerable or unmaintained TLS,
  archive, and date-time implementations. Bedrock now selects only the modern
  AWS HTTPS client instead of also enabling its legacy Rustls transport.
- Split the MCP client, MCP server, Streamable HTTP adapter, durable workflow
  store/worker, and deterministic evaluation internals into focused private
  modules without changing their public APIs.
- Hardened the real HTTP cassette harness so an expected client timeout or
  cancellation cannot prevent later scripted exchanges from running, removing
  an order-dependent control-plane reliability test failure. A client closing
  after the complete scripted body also no longer turns the final HTTP chunk
  terminator into a false concurrent-test failure.
- Added typed OpenAI GA Realtime WebSocket sessions on native Rust and WASM,
  including validated session/text/audio/response commands, PCM24/PCMU/PCMA
  formats, bounded Base64 audio and output transcripts, lossless unknown
  events, strict response lifecycle state, bounded frames and browser receive
  queues, cancellation/deadlines, redacted short-lived client-secret creation,
  credential-free browser Gateway enforcement, and explicit ambiguous
  reconnect classification for in-flight responses.
- Added OpenAI GA Realtime WebRTC for browsers with microphone capture, remote
  autoplay attachment, a bounded `oai-events` transport reusing the canonical
  typed lifecycle, ephemeral-secret and credential-free Gateway negotiation,
  server-side multipart `/realtime/calls`, privacy-preserving safety
  identifiers, validated STUN/TURN and relay-only policy, redacted TURN
  credentials, observable Peer/ICE connectivity, phase-aware reconnect
  safety, pinned coturn relay-only connectivity, container-stop network
  partition coverage, and real pinned-Chrome SDP/media/backpressure/STUN
  coverage.
- Added a safety-first OpenAI Realtime reconnect controller with validated
  bounded exponential backoff, deterministic per-invocation jitter,
  cancellation and deadline truncation, fresh credential/SDP factory
  invocations, redacted observability events, exact attempt exhaustion, and
  mandatory stop on ambiguous in-flight responses or permanent failures.
  Browser Gateway recovery now recreates the Peer, SDP, data channel and media
  resources per attempt, retries only transient 408/429/5xx exchange statuses,
  and explicitly closes pending resources after every failed exchange.
- Added a manual-only live OpenAI Realtime canary that uses the official
  client-secret endpoint twice, verifies distinct `ek_` credentials and
  effective sessions without printing them, validates requested expiration,
  supplies the server-side safety identifier, rejects credential-shaped
  evidence, and uploads only redacted pass assertions.
- Added the stateless MCP Tasks extension with explicit capability negotiation,
  polymorphic Tool outcomes, `tasks/get`, `tasks/update`, `tasks/cancel`,
  deadline-bounded client polling, Task input handling, required Streamable
  HTTP routing headers, and an optional adapter that projects Runifold durable
  workflows without introducing a second task state machine.
- Added capability-gated `notifications/tasks` subscriptions with exact Task-ID
  filters, bounded IDs per stream, configurable refresh cadence, initial and
  reconnect snapshots, unchanged-state suppression, terminal detachment, and
  a typed client Task stream.
- Added Task lifecycle governance with strict RFC 3339 timestamp ordering,
  overflow-safe absolute retention, a typed `TaskExpired` client failure, and
  configurable minimum/maximum polling intervals that bound hostile server
  hints without misusing retention as workflow execution timeout.
- Added disposable PostgreSQL MCP Task fault injection covering durable create
  read-back, bounded outage failure, database restart and adapter
  reconstruction from `taskId`, eight concurrent state subscribers,
  idempotent cancellation, and convergent terminal snapshots.
- Added an optional fenced terminal Task retention control plane with
  tenant-scoped cleanup leases, monotonic takeover tokens, bounded
  `SKIP LOCKED` batches, atomic tombstone-plus-delete PostgreSQL CTEs,
  cursor-paginated immutable audit, active-Task protection, and stale-owner
  rejection.
- Added dynamically sharded terminal Task cleanup supervision with keyset
  tenant discovery, database-clock lease heartbeat, bounded per-tenant work
  and global concurrency, failure isolation, lock-free health snapshots, and
  identity-free OpenTelemetry cleanup metrics.
- Added optional Task tombstone lifecycle governance with auditable legal
  holds, monotonic external-export receipts, bounded prepared purge sets,
  independent four-eyes approval, late-hold revalidation, fenced crash
  takeover, atomic detailed deletion, and durable aggregate purge evidence.
- Added a fail-closed Task governance facade with tenant-scoped permissions,
  pluggable asynchronous authorization, authenticated-principal audit
  identity, lease-owner binding, idempotent archive batch delivery and crash
  replay, plus identity-free OpenTelemetry governance outcomes.
- Added a durable tenant purge-approval inbox with bounded discovery,
  independently claimed reviewer leases, fencing-token timeout recovery,
  durable rejection reasons, principal-bound decisions, and low-cardinality
  OpenTelemetry operations.
- Split the PostgreSQL tombstone adapter into private hold/export, approval,
  purge/evidence, and shared decoding boundaries without changing its public
  store contract or atomic SQL behavior.
- Added an optional S3-compatible tombstone archive with pre-signed least
  authority, stable conditional object creation, SHA-256 reconciliation,
  SSE/KMS protection, Object Lock retention, and real HTTP replay tests.
- Added a native, SDK-independent S3 SigV4 pre-signer with temporary-token
  support, custom/path-style endpoints, signed protection headers, complete
  credential redaction, and concurrent same-batch reconciliation tests.
- Added a mandatory real-MinIO CI gate for immutable tombstone archives,
  covering concurrent creation, process reconstruction, checksum conflict,
  COMPLIANCE Object Lock retention, and versioned-object verification without
  environment-gated test skips. PUT and reconciliation HEAD connection pools
  are isolated so early conditional responses cannot poison recovery.
- Added bounded S3 archive PUT/HEAD requests, stable configuration,
  authorization, timeout, unavailable, integrity, and ambiguous failure
  classes, plus real MinIO fault injection that drops a successful PUT
  response after commit and requires automatic checksum reconciliation.
- Added a mandatory MinIO reliability evidence gate with 32 four-writer
  conditional-create rounds, repeated post-commit response loss, pinned
  environment identities, bounded machine-readable JSON, and retained CI
  artifacts. A public reliability matrix distinguishes verified behavior from
  planned AWS, WASM, soak, and independent benchmark evidence.
- Added a mandatory Rust 1.88 WASM edge gate that compiles the provider-neutral
  facade for `wasm32-unknown-unknown`, executes UUID identity, authority
  attenuation, hierarchical cancellation, and atomic budget semantics under a
  pinned Node test runner, and retains a non-sensitive machine-readable CI
  artifact.
- Added a mandatory pinned-Chrome browser gate for OpenAI-compatible,
  Anthropic, Gemini and Ollama Agent streaming plus native embedding paths,
  OpenAI GA Realtime text/audio WebSocket and client-secret control plane,
  with real CORS, Fetch, fragmented SSE/NDJSON, credential-free gateway
  enforcement, in-flight cancellation, monotonic deadlines and retry-safe
  HTTP 429 classification. Browser futures retain honest single-threaded
  semantics, native futures remain `Send`, and the verified
  application-gateway path rejects bundled Authorization credentials.
- Added a typed OpenAI-compatible control plane for model discovery, bounded
  multipart file upload, and Batch create/inspect/cancel. Every operation
  preserves cancellation, monotonic deadlines, Provider diagnostics and the
  credential-free browser Gateway boundary.
- Workflow task inspection now exposes store-authoritative creation/update
  timestamps, definition identity, version, and safe terminal failure detail
  consistently across in-memory and PostgreSQL stores.
- Added transport-independent MCP response caching for the 2026-07-28
  cacheable operations, including explicit server TTL/scope policy, bounded
  client TTLs, private authorization partitions, opt-in public sharing,
  per-call use/refresh/bypass modes, independent pagination entries, exact
  Resource keys, and notification-driven invalidation.
- Added MCP 2026-07-28 Multi Round-Trip Request support with bounded
  whole-operation deadlines, fresh request IDs per attempt, opaque
  `requestState` echoing, host-controlled Sampling/Elicitation/Roots input
  resolution, per-request capability enforcement, and stateless Tool
  preflight gates that execute the canonical Tool only after input completion.
- Added modern `subscriptions/listen` over POST/SSE, stdio, and in-process
  transports with explicit filters, first-message acknowledgment, request-ID
  correlation, concurrent subscriptions, drop cancellation, exact Resource
  authorization, and no HTTP session allocation.
- Completed MCP 2026-07-28 schema-driven Tool parameter headers. Streamable
  HTTP clients compile nested `x-mcp-header` declarations, exclude malformed
  tools, safely encode `Mcp-Param-*` values, and cache rules for concurrent
  calls; servers independently validate header/body equality and return the
  protocol-defined `HeaderMismatch` response before Tool execution.
- Consolidated first-party HTTP model integrations into the feature-gated
  `runifold-providers` crate. OpenAI-compatible, Anthropic, Gemini, and Ollama
  retain their facade module paths while heavyweight future SDK integrations
  remain eligible for separate companion crates.
- Added Azure OpenAI v1 Responses support with resource API-key and
  application-provided Entra bearer authentication, optional preview
  selection, canonical provider identity, and real HTTP conformance coverage.
- Added a native Amazon Bedrock Converse Stream adapter backed by the AWS SDK,
  with `SigV4`, temporary-credential support, canonical Tools and reasoning,
  detailed usage, strict event lifecycle validation, cancellation, deadlines,
  and one Runifold-owned retry authority.
- Added real loopback HTTP Bedrock binary EventStream cassettes covering
  `SigV4`, temporary-credential redaction, fragmented frames, truncated
  streams, deadlines, and concurrent invocation isolation.
- Added a framework-neutral Provider benchmark contract with bounded
  concurrency, warmup, TTFT and total-latency distributions, throughput,
  normalized failure counts, reproducibility metadata, JSON reports, and
  explicit baseline regression policies.
- Added a standalone release-mode Rig 0.40 comparison executor using equivalent
  loopback OpenAI SSE cassettes, captured-request validation, alternating
  paired rounds, deterministic bootstrap confidence intervals, aggregate
  evidence gates, and timestamped raw JSON artifacts without affecting the
  main workspace dependency graph.
- Optimized the common Provider hot path by removing boxed cancellation races,
  retaining one cancellation listener across SSE chunks, fast-pathing
  text-only capability validation, directly encoding single-text messages,
  keeping common Chat decoder events inline, omitting redundant automatic Tool
  choice, and unifying the workspace on `reqwest` 0.13 without raising the Rust
  1.88 MSRV.
- `RunContext::child` now rejects capabilities absent from the parent instead
  of relying on each orchestration layer to enforce attenuation.
- `RunContext::child_reserved` now validates both capability authority and
  reservation ownership through the typed `ChildRunError` boundary.
- Added an asynchronous `WorkflowStore` control-plane contract with atomic
  claims, authoritative leases, heartbeats, delayed retries, and fencing.
- Added an optional PostgreSQL workflow-store adapter using database time and
  `FOR UPDATE SKIP LOCKED` task selection.
- Distributed workflow checkpoints now use lease-fenced asynchronous CAS, so
  a superseded worker cannot overwrite recovery progress.
- Added a definition registry and one-task worker runtime with automatic
  heartbeat supervision, lease-loss cancellation, checkpoint resume, and
  explicit failure policy.
- Added a production worker supervisor with bounded concurrency, exponential
  idle/error backoff, graceful shutdown draining, and lock-free operational
  metric snapshots.
- Added durable timer and external-signal workflow nodes with lease-free waits,
  store-authoritative wakeup, buffered idempotent signals, fenced recovery, and
  PostgreSQL persistence.
- Added durable signal-or-timeout races with typed outcomes, idempotent external
  cancellation, payload-safe signal inspection, dead-letter lifecycle, and
  retention compaction that never deletes pending delivery.
- Added durable human-in-the-loop interrupts with checkpointed prompts and
  proposals, inspectable pending state, typed approve/edit/reject decisions,
  idempotent delivery, tenant isolation, and PostgreSQL crash recovery.
- Added immutable workflow checkpoint history with bounded pagination, exact
  revision inspection, idempotent fork/replay, explicit ambiguous-step retry
  authority, durable lineage, isolated branch identities, and PostgreSQL
  history capture.
- Added a typed `ConversationStore` boundary with append-only canonical
  transcripts, optimistic turn commits, monotonic summaries, explicit
  summary-buffer backpressure, bounded windows, provenance-required
  cross-conversation semantic memory, and an in-memory reference adapter.
- Agents can now run bounded conversational turns that load prior context,
  inject summaries and semantic memory only as untrusted transient data,
  preserve successful outcomes on commit conflicts, and never mix retrieval
  context or execution-journal events into the durable transcript.
- Added a PostgreSQL `ConversationStore` with explicit schema setup, atomic
  transcript compare-and-swap, monotonic summaries, namespace isolation,
  provenance-validated semantic memory, lexical search, and reconnect/concurrent
  writer integration coverage against a real PostgreSQL container.
- Replaced silently environment-gated PostgreSQL integration tests with shared
  disposable pgvector containers, while retaining explicit URL overrides, and
  added bounded database-stop/restart fault injection that verifies typed
  outage failure and committed transcript recovery.
- Added `ConversationSummarizer`, an Agent-backed automatic summary path, and
  `AutomaticConversationSummary`. Summary generation shares the caller's
  cancellation, deadline, budget, authority, and journal context; transcript
  data is explicitly untrusted and stale summary commits fail by CAS.
- Conversation views now bound summary batches independently from live
  windows, expose the unloaded `summary_backlog`, and enforce an explicit
  automatic summary pass limit before the main model can run.
- PostgreSQL semantic memory can now use an explicitly configured embedding
  model, native pgvector storage, cosine HNSW search, atomic memory/vector
  upserts, retrieval-scoped cancellation and deadlines, and attributable
  embedding/database usage. The lexical path remains available without an
  embedder.
- Split the PostgreSQL conversation adapter into focused schema,
  transcript/summary, semantic-memory, trait-persistence, and codec/validation
  modules, reducing its public configuration facade from 926 to 107 lines
  without changing the `ConversationStore` API.
- Replaced the monolithic PostgreSQL crate root with a seven-line stable
  adapter facade and moved workflow budget representation/conversion plus
  validation and error normalization into focused internal modules without
  changing the public `PostgresWorkflowStore` API.
- Moved PostgreSQL workflow row decoding, task and budget snapshots, signal
  state mapping, and durable fork storage DTOs into a dedicated internal codec
  module.
- Split PostgreSQL workflow SQL into focused internal modules for core schema,
  tenant-budget tables and database functions, and claim/heartbeat/signal
  runtime statements, leaving a five-line SQL module facade.
- Isolated lease-fenced claim, heartbeat, suspend, retry, and terminal finish
  transitions in a dedicated workflow lifecycle module while retaining the
  object-safe `WorkflowStore` facade.
- Isolated durable signal publication, idempotent replay, cancellation,
  inspection, dead-lettering, retention compaction, and the signal-backed HITL
  delivery path in a dedicated internal module.
- Isolated workflow inspection, checkpoint history and revision lookup,
  fork/replay preparation, durable lineage, checkpoint loading, and
  lease-fenced compare-and-swap in a dedicated internal extension trait,
  bringing the PostgreSQL workflow orchestration root below 1,000 lines.
- Isolated PostgreSQL tenant-budget policy, audit, projection leases,
  reservation, and settlement in a dedicated internal control-plane module,
  reducing the workflow orchestration root to a 477-line queue facade.
- Fixed PostgreSQL signal suspension JSON typing and serialized same-tenant
  claim admission with transaction advisory locks, closing a real concurrent
  lease-limit race while retaining cross-tenant claim parallelism.
- Added explicit workflow tenant identities, tenant-scoped control-plane
  operations, atomic outstanding/concurrent admission limits, and fair
  cross-tenant claims for both in-memory and PostgreSQL stores.
- Added persistent tenant budget ledgers with pre-execution envelope
  reservation, actual-usage settlement, fenced crash takeover, conservative
  expiry/cancellation forfeiture, and atomic PostgreSQL concurrency control.
- Added cursor-paginated durable tenant-budget audit facts plus low-cardinality
  OpenTelemetry decision, resource, utilization, and reservation-age metrics,
  with Prometheus alerts and a Grafana budget panel.
- Added bounded restart-safe budget audit projection with named durable
  cursors, monotonic compare-and-set, explicit at-least-once delivery, and
  retention guards that protect the slowest registered projection.
- Added database-clock projection leases with heartbeats, fencing-token
  takeover, bounded continuous supervision, cancellation-safe release, and
  low-cardinality projection lease-loss telemetry.
- Split budget metrics, bounded projection, and lease supervision into focused
  modules, and added lock-free live supervisor health snapshots for readiness
  and control-plane inspection.
- Added stable paginated budget-tenant discovery and a deterministic sharded
  multi-tenant projection coordinator with bounded concurrency, dynamic
  rescans, isolated tenant failures, and lease-safe rebalancing.
- Added one-shot `AgentBuilder::prompt` and `prompt_text` golden paths that
  preserve typed build and runtime failures.
- Added automatic least-authority root contexts for ergonomic Agent prompts.
- Added canonical text extraction on model responses and Agent outcomes.
- Provider clients now expose concise validated constructors for common
  credentials and local endpoints without conflating configuration values
  with runtime clients.
- Added provider-neutral embedding and retrieval contracts plus a deterministic
  in-memory cosine index for tests, small datasets, and adapter conformance.
- Agents now support static and capability-gated dynamic context as explicitly
  untrusted data, with usage accounting, events, deadlines, cancellation, and
  checkpoint-safe recovery that never repeats a completed lookup.
- Added native batched embedding adapters for OpenAI-compatible endpoints,
  Gemini, and Ollama, including task-aware retrieval tuning, optional output
  dimensions, usage attribution, cancellation, deadlines, and real HTTP
  cassette coverage.
- Added a replaceable `VectorStore` boundary and `VectorRetriever` composition,
  plus optional Qdrant REST and PostgreSQL/pgvector adapters.
- Added deterministic retrieval evaluation with Precision@K, Recall@K, MRR,
  nDCG, usage evidence, and observed latency.

## [0.1.0] - 2026-07-27

- Initial typed runtime for model calls, tools, agents, durable workflows,
  native providers, MCP, persistence, evaluation, and OpenTelemetry.
- Release engineering gates for MSRV, public API compatibility, dependency
  security policy, CycloneDX SBOMs, package verification, and controlled
  crates.io publication.

[Unreleased]: https://github.com/ZYX121212/runifold/compare/v0.9.1...HEAD
[0.9.1]: https://github.com/ZYX121212/runifold/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/ZYX121212/runifold/compare/v0.8.2...v0.9.0
[0.1.0]: https://github.com/ZYX121212/runifold/releases/tag/v0.1.0
