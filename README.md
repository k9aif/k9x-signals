# K9X Signals

Operational observability for applications built on K9-AIF: which routers, orchestrators, squads
and agents ran, their LLM calls, what governance blocked, and the requests handed to people (HIL).
One request opens as a timeline by its trace id.

The data comes from the framework's own trace events (k9-aif 1.40.0 and later). An application
turns them on in its config, with no code change:

```yaml
signals:
  enabled: true
  app: das            # the name Signals shows; or $K9_APP_NAME
  sink: kafka         # topic k9x.signals.das
  capture: metadata   # structured fields only: never prompts, outputs or free text
  project: acquisitions   # optional (k9-aif 1.42.0): groups applications in Signals
  team: das-team          # optional: who owns it
  env: prod               # optional: prod, staging, dev, ...
```

Signals reads every `k9x.signals.<app>` topic and keeps the events in PostgreSQL (or SQLite for a
trial).

## Release status

1.3.1: a link to a request leads to that request, through sign-in too: a visitor who is not signed in lands on the page
the link names once they are. The sign-in page shows the demo login when it is made public.

1.3.0: Search requests. Paste a request's id, or part of it, above Recent requests; it is found in every application and
in all the history kept, whatever period or environment is chosen.

1.2.6: what stopped a request is named by the framework, not guessed from the last check that ran (k9-aif 1.51.0
`stopped_by`, `stopped_rule`): the Overview counts it once per request ("Stopped by Guardian: impersonation"), and a
rules agent's decisions get their own table ("declined", rule "more than the balance"; k9-aif 1.51.0 `Decision`), on
the Overview and on a request's page. With an older k9-aif both tables stay empty and the old guess still applies.

1.2.5: a request's timeline names each tool a connector ran (k9-aif 1.50.0 `ToolCall`: tool, connector, time, whether it answered).

1.2.4: the pane lines up each application's requests, blocked and to-a-person counts in columns under its project.

1.2.3: an event's full record opens directly under it, and each Guardian check shows what it looked for and its verdict.

1.2.2: a stopped request says why in plain words ("Stopped by Shield: prompt injection check", "Stopped by
Guardian: process manipulation") where it showed `PermissionError`, and the steps above it name the step that stopped.

1.2.1: every time names its zone (your own), and a request's events say "blocked" or "waits for a person" where they
said "error".

1.2.0 adds projects and environments. Signals discovers them from the events: each application declares its
`project`, `team` and `env` in its own `signals:` block (k9-aif 1.42.0 stamps them on every event), and there is
nothing to enter in Signals. The pane groups applications by project; a project opens one Overview for all its
applications, and the Environment filter narrows any view to prod, dev or another environment. Applications
that declare no project are listed under "No project declared", as before.
1.1.0 adds what each model call recorded (k9-aif 1.41.0): tokens, cost for priced models, calls that stopped at
their token limit or were retried, and how the router chose the model, on the Overview and each request's page.
1.0.0 was the first release. Stable here means:

- **Built and tested:** ingest from Kafka with duplicates stored once and invalid events
  dead-lettered; the Overview (requests by outcome, models with p50/p95 latency and tokens,
  governance blocks, HIL raised, decided and pending with median wait, failures counted where they
  began, agents); the Trace view (waterfall and every event); sign-in with an admin and an optional
  read-only login; retention. The tests drive five requests through a real Router, Orchestrator,
  Squad and Agent and check every count. Run on docling-granite against the real Granite models
  (2026-12-23): a clean invoice and a poisoned one, 31 events; the Overview showed 2 requests (1 ok,
  1 blocked by `PaymentDiversionCheck`), 6 model calls and both agents as run, and no document text.
- **Tokens and cost:** as the model server reported them, from applications on k9-aif 1.41.0 or later; events
  from older versions show "not reported", never 0. Cost appears only for models the application's catalog gives a
  price (`pricing:`). Signals itself runs on k9-aif 1.40.0 or later: it reads the events, whatever version sent them.
- **Access:** signals.k9x.ai (port 8017 behind the Cloudflare tunnel), with the app's own sign-in: set `SIGNALS_PASSWORD` and `SIGNALS_SESSION_SECRET` before it starts, since traces name internal agents. With no password the pages are off and only `/api/health` answers.

## Pages

`/` is the public landing page (what Signals shows, how it works, the demo login when made public). `/login`
shows that demo login too and leads on to the page that was asked for. `/app`, after sign-in: a pane with every application on the left, its Overview on the right. `/trace/<id>`: one request as a
timeline.

**Projects, teams and environments.** Discovered from the events, never entered by hand. The topic is per
application (`k9x.signals.<app>`), so applications never mix; an application's name must therefore be unique
across the organization, whatever project it belongs to. `/app?project=<name>` opens a project's Overview,
`&env=<name>` narrows to one environment.

## Run

```bash
cp .env.example .env              # set SIGNALS_PASSWORD, KAFKA_BROKER, SIGNALS_DB_URL
pip install -r requirements.txt
./run.sh                          # http://127.0.0.1:8017
```

Container (PowerAI): `ubuntu/build-run.sh all`. The container uses the host network, so
`KAFKA_BROKER` and `SIGNALS_DB_URL` name the broker and the database as the host sees them.

Tests: `pip install -r requirements-dev.txt && pytest tests -q`.

## API (read-only)

| Path | What |
|---|---|
| `GET /api/health` | Public: version, build, k9-aif version, ingest status |
| `GET /api/public` | Public: the demo login when `SIGNALS_DEMO_PUBLIC=on` (the read-only viewer, never the admin) |
| `GET /api/apps?hours=&env=` | Applications seen, with their project, team and environments; with `hours`, each one's requests in that period by outcome |
| `GET /api/overview?app=&project=&env=&hours=` | The Overview figures for one app or one project over a period (`app` or `project` required), optionally one environment |
| `GET /api/traces?app=&project=&env=&hours=&status=&limit=` | Recent requests of one app or project with their outcome, application and environment |
| `GET /api/search?q=&limit=` | Requests whose id contains `q` (3 characters or more, any case), newest first, in every application and all the history kept |
| `GET /api/trace/{trace_id}` | Every event of one request, in order |

License: Apache-2.0.
