# CLAUDE.md — K9X Signals

Read `../CLAUDE.md` (ecosystem) and the framework's `CLAUDE.md` ("Trace events", `BaseSignalSink`)
first. Design and decisions: `k9x_signals/design.md` in the private scripts repo; nothing about plans goes in
this public repo.

## What this app is

The store and views for the trace events applications built on K9-AIF publish through the
framework's `KafkaSignalSink` (topic `k9x.signals.<app>`). It records and shows; it never acts on
another app. Not itself an application built on K9-AIF in the Router → Agent sense: it uses
`K9EventBus` to consume and `PermanentMessageError` to dead-letter, nothing else.

## Layout

| File | What |
|---|---|
| `signals/settings.py` | Every setting, from `.env` (`.env.example` lists them) |
| `signals/store.py` | `EventStore` interface and `SqlEventStore` (PostgreSQL JSONB in schema `k9signals`, or SQLite); all counting rules live here |
| `signals/ingest.py` | Kafka consumer → store; retention loop |
| `signals/auth.py` | Session cookie login (Inspector pattern) |
| `signals/api.py` | FastAPI: read-only API and the pages |
| `web/` | Plain JS pages: `landing.html` (`/`, public; `landing.css`, `hero.jpg`), `app.html` (`/app`: the applications pane and the Overview), `trace.html`, `login.html`; `app.css`, `app.js` |
| `ubuntu/` | `Containerfile`, `build-run.sh` (port 8017, host network; signals.k9x.ai through the tunnel) |

## Rules to keep

- **Counts are tested, not claimed.** `tests/test_signals.py` runs real framework requests through a
  stand-in bus into ingest and checks every figure. A new figure gets a test in the same change.
- A request's status is its worst outcome: failure > blocked > hil > ok.
- A failure is counted once, at the deepest level it reached (`LEVEL_DEPTH`), never per level.
- Events of one trace are ordered by `(ts, seq, id)`; `seq` comes from the framework.
- Search is by request id only, across every application and all the history kept; the store has no content to search.
- Duplicates are stored once (`event_hash`). An invalid event raises `PermanentMessageError`.
- No content in the store: the framework sink strips it at `capture: metadata`; do not add
  fields that carry prompts, outputs or HIL comments.
- Read-only API; links to other apps open in a new tab.
- The landing and the sign-in page show only the read-only demo login, and only with `SIGNALS_DEMO_PUBLIC=on`; never the admin's.
- Sign-in leads on to the page that was asked for (`next`), and only to this site's own pages (`own_page()`).
- Projects, teams and environments are discovered from the events (labels the application declares in its
  `signals:` block, k9-aif 1.42.0); never an admin list. Topics are per application, so an application name is
  unique organization-wide.
- Times are UTC in the store; the pages show the viewer's local time and name the zone (EST), through `K9.when`,
  `K9.clock` and `K9.zone` only.
- A step that passed on a block or a wait for a person is shown as that, never as "error" (`eventName`).
- Pages say why a step stopped in plain words (`K9.howEnded`), never a bare exception class such as
  `PermissionError`; the class stays in the event's JSON, and in brackets for a real failure.
- k9x.ai palette, all light, tables over cards. The one exception is the landing hero, which carries Ravi's image (made with Grok); nothing below it is dark.

## Tests

`pytest tests -q`. `tests/conftest.py` falls back to the sibling `../../k9-aif-framework` when the
installed k9-aif has no `BaseSignalSink` (before 1.40.0 is on PyPI).
