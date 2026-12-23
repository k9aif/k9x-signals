# K9X Signals: design note (v0.1, for review)

Status: draft, 2026-12-15; scope decision 2026-12-21. Steps 1 to 3 of section 7 built in the framework
2026-12-23, k9-aif 1.40.0 (prepared; PyPI publish pending). Step 4, the app's first slice (ingest,
Overview, Trace), built 2026-12-23 as K9X Signals 1.0.0; steps 5 and 6 not built. Decisions B, C, D
and the hostname taken 2026-12-23 (section 8).

## 1. Purpose

An operational view of what applications built on K9-AIF actually do at run time. For one app
(das.k9x.ai first) or all of them: which routers, orchestrators, squads and agents ran, the LLM
calls they made, tokens and latency, what Shield and Guardian blocked, how many requests went to
HIL and how long people took to decide, and errors. Drill down to one request by `trace_id`.

k9x_dashboard answers "is it up?". k9x_fleet (planned) answers "is the GPU being abused?".
Signals answers "what did the agents do?".

**Scope of the first release (Ravi, 2026-12-21).** K9-AIF applications only: data comes from the
framework's own events (section 4). Ingest from apps not built on K9-AIF (OTel GenAI spans from
other frameworks, Kafka and log sources through mapping files) is a later expansion, not in the
first release. Generic LLM observability tools (Langfuse, Phoenix, OpenLIT, Grafana, ...) cover
traces, latency and cost for any framework; what none of them shows is K9-AIF's own structure and
governance (Router → Orchestrator → Squad → Agent, Shield and Guardian, Zero Trust, tool gate, HIL,
Model Router choices, tamper-evident reports). That is what Signals is for. The OTel export stays
in the first release, so K9-AIF traces can also open in those tools.

## 2. What exists (verified 2026-12-15)

| Piece | Where | State |
|---|---|---|
| Trace event bus | `k9_aif_abb/k9_utils/trace_events.py` | One callback; events `LLMCall`, `ShieldChain`, `ZeroTrust`, `ToolCallScreen`, `ToolResultScreen`, `OnBehalfOf`, `ModelIntegrity`, `EventGate`, `OriginConflict`, `LiveContext`, filter events. `trace_id` on every event inside `trace_scope()` (1.18.6). |
| `BaseMonitor` | `k9_monitoring/` | `PrometheusMonitor`, `OTelMonitor`: request/failure/latency only. `grafana_dashboard.json` has no panels. |
| DAS | `src/k9_dow/runtime/dow_orchestrator_process.py:108` | Registers a trace callback for UI progress only; nothing kept. |
| HIL | `handle_requires_hil()`, `hil.requests.<queue>` | Publishes the task; emits no trace event. |

## 3. Gaps

1. **No persistent sink.** Without an app callback every event is lost. No shared store. Sink closed 2026-12-23 (`BaseSignalSink`); the shared store is the app (step 4).
2. **One callback only.** `register_trace_callback` holds a single sink, so DAS's UI progress and a
   Signals sink cannot both be registered. Closed 2026-12-23 (`add_trace_sink`).
3. **HIL not traced.** No event for HIL raised, resumed, or the decision. Closed 2026-12-23.
4. **No lifecycle events.** No start/end/error for routers, orchestrators, squads and agents. Closed 2026-12-23.
5. **No token counts.** `LLMCall.tokens_in` / `tokens_out` are empty for every application: `BaseLLM.generate()`
   returns text only and no backend or router fills `InferenceResponse.token_usage`. Found 2026-12-23 on
   docling-granite. Closed in k9-aif 1.41.0 without changing the contract: backends return `LLMText`, a `str`
   with the server's counts; `LLMCall` also carries the routing decision, attempts, finish reason and, with
   catalog pricing, cost. Shown in Signals 1.1.0.
6. **Free text at `metadata`.** A Shield check's message quotes what it matched, and an exception's message can
   quote the document; both reached the sink. Found 2026-12-23 on docling-granite (a poisoned invoice's
   phrases in the record); closed in 1.40.0 before release (`TEXT_KEYS`, stripped at any depth).

7. **No projects or environments.** An organization runs many applications per project, each in prod and dev;
   Signals showed a flat list of applications. Closed 2026-12-23: k9-aif 1.42.0 stamps the labels an application
   declares in its `signals:` block (`project`, `team`, `env`) on every event; Signals 1.2.0 discovers them, groups
   applications by project, opens a project-wide Overview and filters by environment. No admin entry: the
   application declares what it is, as it declares its name. The K9X Enterprise Repository may later supply the
   mapping for applications that declare none. Topics stay per application, so names are unique organization-wide.

## 4. Framework changes (k9-aif 1.40.0, minor: new behaviour, opt-in)

Extend the existing bus; no parallel mechanism.

| Change | Where | Notes |
|---|---|---|
| Multiple sinks (built) | `trace_events.py` | `add_trace_sink(fn, name)` / `remove_trace_sink()` / `trace_sinks()`; `register_trace_callback` unchanged: still one default callback, and it never receives Lifecycle or HIL (`SINK_ONLY_TYPES`), so DAS's UI feed gets no new traffic. A failing receiver is logged and counted (`trace_sink_failures()`), never breaks the request. Each receiver gets its own copy. |
| Lifecycle events (built) | `BaseRouter.route()` (every subclass), `BaseOrchestrator.execute_squads()`, `BaseSquad.execute()` (every subclass), `BaseAgent` wrapper | `Lifecycle` `{level: router\|orchestrator\|squad\|agent, name, phase: start\|end\|error, duration_ms}`; error adds `kind: failure\|blocked\|hil`, `error_type`, `error` (300 chars). Router: `event_type`; orchestrator: `squads`, `parallel`. `route()`, not `deliver()`: `K9EventRouter` publishes without `deliver()` when messaging is on. Not built when no sink is attached. Not yet: `execute_stream()`. |
| HIL events (built) | `BaseHILOrchestrator.execute_flow()` (raised), `K9EventRouter._resume()` (resumed, replies and the recovery sweep) | `HIL` `{phase: raised, correlation_id, queue, source_orchestrator, reason, priority, task_type?, published}` and `{phase: resumed, correlation_id, decision, actor, actor_role, task_id, wait_ms}`; the reviewer's comment is never included. Framework pauses (`BaseHILAdapter`) go through the same path. Both under the run's trace id. |
| App identity (built) | every event | `ts` (UTC) and `app` from `set_trace_app()` or `$K9_APP_NAME`; no config key exists yet, step 3 adds `signals.app`. |
| Sink ABB and OOB sinks (built) | `BaseSignalSink` in `k9_core/signals/`; OOB in `k9_signals/` | `KafkaSignalSink` (topic `k9x.signals.<app>`, through `K9EventBus`), `OTelSignalSink` (one span per Lifecycle start/end, nested; `LLMCall` as `chat <model>` with OTel GenAI attributes; other events as span events; its own `TracerProvider`, so it does not reuse `OTelMonitor`, which sets the global one), `JsonlSignalSink` (local file, dev). The base: bounded queue + one worker thread (the request never waits; full queue drops, counts, logs), failed writes counted, queued events written at exit. Built by `SignalSinkFactory`. |
| Config (built) | app YAML | `signals: {enabled, app, sink: kafka\|otel\|jsonl\|own, capture, queue_size, kafka/otel/jsonl: {...}}`, off by default. `app` required (or `$K9_APP_NAME`). Attached by `BaseRouter` and `BaseOrchestrator` when built: no code. One configuration per process. A sink that cannot be built (broker down in production) stops start-up. |
| Capture (built: metadata only) | sink base | `capture: metadata` (default) strips content keys (`CONTENT_KEYS`) and free text (`error`, `message`, `reason`, at any depth) before writing: a Shield check message quotes what it matched, and an exception message can quote the document (found wiring docling-granite, 2026-12-23). No framework event carries content today. `redacted` and `full` (section 8b) are refused until the 8b instrumentation adds content. Replaces the earlier `redact:` flag. |
| Docs | CAPABILITIES.md row, CLAUDE.md, SKILLS.md recipe, test | Same commit (capability index test). Steps 1-2: CLAUDE.md "Trace events", CAPABILITIES.md, Developer Guide 15.4, capabilities.yaml, CHANGELOG, `tests/test_trace_sinks_1_40.py`. |
| No event switch (decided 2026-12-23) | config | No on/off for event types: it would leave gaps in the record (section 8b). What is configured is where events go (`signals.sink`) and how much of each is kept (`signals.capture`). |

Decision A (Ravi, 2026-12-23): `BaseSignalSink`, a new ABB, since a monitor records metrics while a sink
records events.

## 5. The app: `k9x_signals` (ecosystem)

Same shape as the other k9x apps: FastAPI backend + one static HTML/JS page, podman, k9x.ai palette.

- **Ingest (built):** consumer on `k9x.signals.*` (through `K9EventBus`) writes to PostgreSQL (schema
  `k9signals`, one `events` table, JSONB body, indexed on `app`, `trace_id`, `type`, `ts`) behind the
  `EventStore` interface; SQLite when no database URL is set. An event redelivered by Kafka is stored
  once (unique `event_hash`, SHA-256 of the canonical JSON); an event without `app`, `type` or `ts` is
  dead-lettered. Retention in `.env` (default 30 days), purged daily.
- **Counting rules (built):** a request's status is its worst outcome (failure, then blocked, then hil,
  then ok). A failure is counted once, where it began (the deepest level), not at every level it
  passed through. Events of one trace are ordered by `ts`, then the framework's `seq`.
- **Views:**
  - Overview per app: requests, LLM calls by model, tokens in/out, cost, truncated and retried calls (1.1.0),
    how models were chosen (1.1.0), p50/p95 latency, Shield blocks
    by check, HIL raised / pending / decided and median wait, errors. Time range picker.
  - Agents: table of agents with runs, error rate, mean duration, LLM calls per run (built as a table on
    the Overview in 1.0.0).
  - HIL: counts by queue and decision (read from events; deep link to k9x-hil for the task).
  - Trace: one `trace_id` as a timeline (router → orchestrator → squads → agents, with LLM, Shield
    and HIL events in place).
- **Read-only.** No actions on other apps; links open them in a new tab (k9x_dashboard rule).
- **Access:** signals.k9x.ai (Cloudflare tunnel to PowerAI port 8017, set up by Ravi 2026-12-23), with
  the app's own admin and optional viewer login (`.env`); never without sign-in, since traces show
  internal agent names. Keycloak (realm k9x) later.
- **Dashboard:** add to `apps.yaml` and the ecosystem catalog when deployed.

Question B (decided 2026-12-23): Kafka + own PostgreSQL behind a store interface, not an OTel
Collector + Grafana/Tempo. Kafka is already how K9X apps talk, and HIL/Origin are there. The OTel
sink stays available for anyone with an existing observability stack.

## 6. First consumer: DAS

1. Upgrade DAS to 1.40.0. Its progress callback stays on `register_trace_callback` (the UI feed); the Signals
   sink is attached beside it from config.
2. `signals.enabled: true, sink: kafka` in DAS config.
3. Run a job; confirm the overview counts match DAS logs and the HIL database (test, not a claim).

## 7. Order of work

1. Framework: multiple sinks + tests. Built 2026-12-23.
2. Framework: Lifecycle and HIL events + tests. Built 2026-12-23.
3. Framework: sinks + config + docs. Built 2026-12-23; release 1.40.0 (Ravi decides PyPI).
4. App: ingest + Overview + Trace views. Built 2026-12-23 (1.0.0); tested with stand-in buses, not yet
   against a live broker.
5. DAS wiring and the count check in section 6. First live application: docling-granite (k9-aif-examples),
   2026-12-23, its `signals:` block, run on the real Granite models, counts checked against the run.
6. Agents and HIL views; dashboard + catalog entries.

## 8a. Product scope: commercial grade (Ravi, 2026-12-15: "state of the art, like a commercial product")

Sections 4 to 7 are the foundation. The product on top matches what commercial agent / LLM
observability products offer, plus what only K9-AIF can show. Competitor feature claims are to be
checked against their own docs before any public comparison.

**Low-friction instrumentation (goal).** Getting data into Signals must take minutes, not code.
- Application built on K9-AIF: one config line, `signals: {enabled: true}`, with the sink and
  endpoint from environment defaults. No code change.
- Later expansion (not the first release, see section 1): other frameworks point their
  OpenTelemetry exporter at the Signals endpoint (one environment variable); Kafka and log sources
  use one mapping file per app or component, no code.
- Test: a new app built on K9-AIF shows up in Signals, with its agents and LLM calls, within five
  minutes of its first request, following only the README. Run it on DAS and on a second app built
  on K9-AIF before release; on an app not built on K9-AIF when the expansion ships.

**Standards first.** Events also export as OpenTelemetry spans using the OTel GenAI semantic
conventions, so Signals data opens in any OTel tool. Not a closed format. Ingesting OTel GenAI
spans from apps not built on K9-AIF (shown with less detail) is the later expansion.

| Area | Capability |
|---|---|
| Traces | Waterfall timeline per `trace_id` across processes (router → orchestrator → squads → agents), LLM, tool, Shield, HIL spans in place; payload view when not redacted; share link to one trace |
| Sessions | Group traces by user/session/job; replay a job step by step |
| Live tail | Streaming event view with filters (app, agent, type, blocked only) |
| Search | Full-text and field filters over events; saved views |
| Cost and tokens | Tokens and cost per app, agent, model, user; price table per model in config (local models priced by GPU time) |
| Performance | p50/p95/p99 latency per agent and model, throughput, error rate, SLOs with burn rate |
| Governance (K9 only) | Shield blocks by check and severity, Guardian verdicts, Zero Trust denies, tool-gate decisions, on-behalf-of calls, model integrity; trend and per-request reason |
| HIL (K9 only) | Funnel: raised → pending → approved/rejected → resumed; wait-time distribution per queue; deep link to k9x-hil |
| Model router (K9 only) | Which model the router picked and why, against the alternatives; feeds Arena |
| Quality / evals | Scores on traces: `K9PromptEvaluator`, LLM judge, human thumbs; run eval sets against datasets; compare two versions |
| Datasets | Save traces as test cases; export for k9x_testcases / Arena |
| Prompt and config versions | Each trace records agent YAML / prompt hash and framework version; compare before and after a change |
| Alerts | Rules on any metric (cost spike, block surge, HIL backlog, error rate, anomaly vs baseline) → Slack, email, or a K9X HIL task |
| Agent graph | Live map of agents and calls between them, coloured by error / block rate |
| Multi-app, access | All K9X apps in one place; Keycloak sign-in, roles (viewer, operator, admin), per-app scope; audit log of who viewed payloads |
| Privacy | Redaction on by default, PII masking via `SensitiveDataLossGuard`, retention per app, delete by trace or user |
| API and export | REST API, CSV/JSON export, OTel export, Grafana data source |
| Ops | Self-hosted, one `build-run.sh`, version display + updater (Inspector pattern), sink back-pressure never slows the app |

**Store (revises open question B).** At commercial volume, events belong in a column store
(ClickHouse is the usual choice for this workload) with Postgres for users, settings, alerts and
datasets, and Kafka in front for ingest. Start with Postgres alone for the MVP behind a store
interface, so ClickHouse can follow without changing the app.

**UI.** One modern web app (charts, waterfall, graph), k9x.ai palette, dark-mode option, fast on
millions of events. Front-end stack is a decision: plain JS (as other k9x apps) vs a built
framework (React) given the size of this UI. Decided 2026-12-23: plain JS, as the other k9x apps.

**Phases.**
1. MVP: foundation (sections 4 to 7), capture levels and instrumentation (8b), Overview, Traces, Live tail, Governance, HIL funnel, trace report, DAS wired.
   Built in slices (decision D): first ingest, Overview and Trace, wired to DAS with the count check;
   then Live tail, Governance and the HIL funnel.
2. Operations, governance and HIL reports, tamper evidence; cost, SLOs, alerts → HIL/Slack, agent graph, multi-app + roles.
3. Evals, datasets, version compare, model-router view, ClickHouse.
4. Expansion beyond K9-AIF: OTel ingest from other frameworks, Kafka and log sources by mapping file.

## 8b. Complete detail and reports (Ravi, 2026-12-15)

Goal: for any request, app or period, Signals can produce the complete record of what happened, and
a report from it on demand.

**Capture levels** (per app in config, `signals.capture`):

| Level | What is kept | Default |
|---|---|---|
| `metadata` | Every event's fields: who, what, when, duration, model, tokens, decisions, reasons | yes |
| `redacted` | Plus inputs and outputs of each agent, LLM call and tool call, after PII masking (`SensitiveDataLossGuard`) | |
| `full` | Plus the unmasked content, encrypted, readable only by the admin role; every read written to the audit log | |

Large content (documents, page images, long prompts) is stored through `BaseObjectStorage` and the
event carries a link and a hash, the framework's existing "large events travel as links" rule.

**Instrumentation to add (framework 1.40.0, with section 4)** so the record is complete:
- Agent lifecycle with inputs and outputs (per capture level), squad order and context enrichment
  between steps.
- Every LLM call: prompt and response (per level), model router decision with the candidates and
  the reason, retries and fallbacks.
- Every tool call: arguments and result (per level), tool gate decision, audit log id.
- Governance: every check with its input hash, result and reason; filters with what they changed.
- HIL: the task sent, who decided, the decision and comment, wait time, the resume.
- Errors: exception type, where it rose, and how it propagated (agent → squad → orchestrator).
- Versions on each trace: framework, app, agent YAML and prompt hashes, so a report can say exactly
  what ran.

**Tamper evidence.** Each app's events are hash-chained (each event carries the hash of the
previous), so a report can state that the record has not been altered since capture.

**Reports** (on demand from the UI, the API or a CLI; scheduled optional):

| Report | Scope | Contents |
|---|---|---|
| Trace report | one request / job | Full timeline, every step with inputs, outputs and decisions at the chosen level, versions, chain check |
| Operations report | app, period | Volumes, latency, errors, cost and tokens, top agents and models, SLOs |
| Governance and audit report | app, period | Every block, flag, deny, tool-gate decision and HIL decision with reasons; who read full content |
| HIL report | queue, period | Raised, decided, wait times, outcomes by reviewer |
| Change report | two versions | Before and after a framework, prompt or agent YAML change: quality, latency, cost, governance hits |

Output as HTML and PDF (same look as k9x.ai), plus CSV/JSON for the data behind each table. A
report states its scope, capture level, time of generation and the chain check result.

Optional narrative summary at the top, written by an agent in a squad built on K9-AIF itself, so it
runs under the same governance; the tables stay the source of truth.

Test: generate a trace report for a DAS job and check every step against DAS's own logs and the
HIL database; generate a governance report for a day and check the counts against Shield's events.

## 8. Decisions needed from Ravi

- A: decided 2026-12-23, `BaseSignalSink`.
- B: decided 2026-12-23, PostgreSQL behind the `EventStore` interface (ClickHouse later).
- C: decided 2026-12-23, plain JS.
- D: decided 2026-12-23, the MVP in slices: ingest, Overview and Trace first.
- E: default capture level for das.k9x.ai (`metadata` or `redacted`), and who may read `full`.
- Hostname: decided 2026-12-23, internal first; the same day Ravi put signals.k9x.ai on the tunnel
  (port 8017), so the first release is behind the app's own sign-in and Keycloak follows.
- Timing relative to the IEEE v12 work: v12 submitted 2026-12-21; work started 2026-12-23.
