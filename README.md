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
  capture: metadata   # field values only, never prompts or outputs
```

Signals reads every `k9x.signals.<app>` topic and keeps the events in PostgreSQL (or SQLite for a
trial).

## Release status

1.0.0 is the first release. Stable here means:

- **Built and tested:** ingest from Kafka with duplicates stored once and invalid events
  dead-lettered; the Overview (requests by outcome, models with p50/p95 latency and tokens,
  governance blocks, HIL raised, decided and pending with median wait, failures counted where they
  began, agents); the Trace view (waterfall and every event); sign-in with an admin and an optional
  read-only login; retention. The tests drive five requests through a real Router, Orchestrator,
  Squad and Agent and check every count.
- **Not yet:** a live tail, the governance and HIL funnel views, Keycloak sign-in, the in-app
  updater. Until k9-aif 1.40.0 is on PyPI, the container build cannot install it.
- **Access:** internal only (LAN, port 8132). Traces name internal agents; do not expose the port.

## Run

```bash
cp .env.example .env              # set SIGNALS_PASSWORD, KAFKA_BROKER, SIGNALS_DB_URL
pip install -r requirements.txt
./run.sh                          # http://127.0.0.1:8132
```

Container (PowerAI): `ubuntu/build-run.sh all`. The container uses the host network, so
`KAFKA_BROKER` and `SIGNALS_DB_URL` name the broker and the database as the host sees them.

Tests: `pip install -r requirements-dev.txt && pytest tests -q`.

## API (read-only)

| Path | What |
|---|---|
| `GET /api/health` | Public: version, build, k9-aif version, ingest status |
| `GET /api/apps` | Applications seen |
| `GET /api/overview?app=&hours=` | The Overview figures for one app over a period (`app` required) |
| `GET /api/traces?app=&hours=&status=&limit=` | Recent requests of one app with their outcome |
| `GET /api/trace/{trace_id}` | Every event of one request, in order |

Design and decisions: [design.md](design.md).

License: Apache-2.0.
