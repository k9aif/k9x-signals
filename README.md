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
```

Signals reads every `k9x.signals.<app>` topic and keeps the events in PostgreSQL (or SQLite for a
trial).

## Release status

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
- **Not yet:** a live tail, the governance and HIL funnel views, the in-app
  updater.
- **Access:** signals.k9x.ai (port 8017 behind the Cloudflare tunnel), with the app's own sign-in: set `SIGNALS_PASSWORD` and `SIGNALS_SESSION_SECRET` before it starts, since traces name internal agents. With no password the pages are off and only `/api/health` answers. Keycloak sign-in is planned.

## Pages

`/` is the public landing page (what Signals shows, how it works, the demo login when made public). `/app`, after
sign-in: a pane with every application on the left, its Overview on the right. `/trace/<id>`: one request as a
timeline.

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
| `GET /api/apps?hours=` | Applications seen; with `hours`, each one's requests in that period by outcome |
| `GET /api/overview?app=&hours=` | The Overview figures for one app over a period (`app` required) |
| `GET /api/traces?app=&hours=&status=&limit=` | Recent requests of one app with their outcome |
| `GET /api/trace/{trace_id}` | Every event of one request, in order |

Design and decisions: [design.md](design.md).

License: Apache-2.0.
