# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""Event store: the interface the app reads and writes through, and its SQL implementation.

``EventStore`` is the boundary decided in the design (decision B): PostgreSQL now, a column store
(ClickHouse) later without changing the API or the UI. ``SqlEventStore`` is SQLAlchemy Core and runs on
PostgreSQL (JSONB body, schema ``k9signals``) and SQLite (tests, development).

One table, ``events``: the fields views filter and group on as columns, the whole event as JSON.
Kafka delivers at least once, so each event is stored under ``event_hash`` (SHA-256 of its canonical
JSON) and a redelivery is ignored, never counted twice.
"""

from __future__ import annotations

import hashlib
import json
import statistics
import threading
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional

from sqlalchemy import (JSON, BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData, String,
                        Table, create_engine, delete, func, insert, inspect, select, text)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError

STATUS_ORDER = ("failure", "blocked", "hil", "ok")       # worst first: a request's status is its worst outcome
LEVEL_DEPTH = {"router": 1, "orchestrator": 2, "squad": 3, "agent": 4}


class InvalidEvent(ValueError):
    """An event the store refuses (not a dict, no type, no app, no usable ts)."""


def _utc(ts: Any) -> datetime:
    """Naive UTC datetime from an ISO 8601 string (the framework stamps UTC with an offset)."""
    if isinstance(ts, datetime):
        dt = ts
    else:
        try:
            dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        except ValueError as exc:
            raise InvalidEvent(f"ts {ts!r} is not ISO 8601") from exc
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def event_hash(event: Dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(event, sort_keys=True, default=str).encode()).hexdigest()


def _int(v: Any) -> Optional[int]:
    return int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _short(v: Any, n: int) -> Optional[str]:
    return None if v is None else str(v)[:n]


def row_for(event: Any) -> Dict[str, Any]:
    """The columns for one event. Raises ``InvalidEvent`` for one that cannot be stored."""
    if not isinstance(event, dict):
        raise InvalidEvent("an event is a JSON object")
    if not event.get("type"):
        raise InvalidEvent("event has no type")
    if not event.get("app"):
        raise InvalidEvent("event has no app (the framework's signals.app names it)")
    if not event.get("ts"):
        raise InvalidEvent("event has no ts")
    kind = event.get("type")
    duration = event.get("duration_ms") if kind == "Lifecycle" else event.get("latency_ms")
    allowed = event.get("allowed")
    return {
        "event_hash": event_hash(event),
        "app": _short(event["app"], 120),
        "trace_id": _short(event.get("trace_id"), 120),
        "type": _short(kind, 60),
        "ts": _utc(event["ts"]),
        "seq": _int(event.get("seq")),
        "level": _short(event.get("level"), 20),
        "name": _short(event.get("name") or event.get("agent"), 200),
        "phase": _short(event.get("phase"), 20),
        "kind": _short(event.get("kind"), 20),
        "error_type": _short(event.get("error_type"), 120),
        "model": _short(event.get("model") or event.get("model_alias"), 120),
        "tokens_in": _int(event.get("tokens_in")),
        "tokens_out": _int(event.get("tokens_out")),
        "duration_ms": _int(duration),
        # 1.2.6: a Lifecycle error names what stopped it (k9-aif 1.51.0 stopped_by)
        "blocked_by": _short(event.get("blocked_by") or (event.get("stopped_by") if kind == "Lifecycle" else None), 120),
        "allowed": allowed if isinstance(allowed, bool) else None,
        "queue": _short(event.get("queue"), 120),
        "decision": _short(event.get("decision"), 60),
        "wait_ms": _int(event.get("wait_ms")),
        "correlation_id": _short(event.get("correlation_id"), 120),
        # 1.2.0: the labels the application declared (k9-aif 1.42.0 signals: project, team, env)
        "project": _short(event.get("project"), 120),
        "team": _short(event.get("team"), 120),
        "env": _short(event.get("env"), 60),
        "body": event,
    }


def _pct(values: List[int], p: float) -> Optional[int]:
    if not values:
        return None
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round(p * (len(values) - 1)))))
    return values[k]


class EventStore(ABC):
    """What the app needs from storage. Times are naive UTC datetimes."""

    @abstractmethod
    def add(self, event: Dict[str, Any]) -> bool:
        """Store one event. False when it was already stored (a redelivery). Raises InvalidEvent."""

    @abstractmethod
    def apps(self, since: Optional[datetime] = None, until: Optional[datetime] = None,
             env: Optional[str] = None) -> List[Dict[str, Any]]:
        """Every application with events: name, event count, first and last event time, the project and team it
        last declared and the environments it ran in. With a period, also its requests in that period by status
        (``requests``: total, failure, blocked, hil, ok). ``env`` counts one environment only."""

    @abstractmethod
    def overview(self, app: Optional[str], since: datetime, until: datetime, *, project: Optional[str] = None,
                 env: Optional[str] = None) -> Dict[str, Any]:
        """Counts for one application, or every application of a project, over a period (requests, model calls,
        governance, HIL, agents), optionally in one environment."""

    @abstractmethod
    def traces(self, app: Optional[str], since: datetime, until: datetime, limit: int = 50,
               status: Optional[str] = None, *, project: Optional[str] = None,
               env: Optional[str] = None) -> List[Dict[str, Any]]:
        """The most recent requests of an application or a project, newest first, with their status."""

    @abstractmethod
    def search(self, text: str, limit: int = 50) -> List[Dict[str, Any]]:
        """Requests whose id contains ``text`` (any case), newest first, in the shape of ``traces()``: every
        application and everything still kept, since who has an id may not know where or when it ran."""

    @abstractmethod
    def trace(self, trace_id: str) -> List[Dict[str, Any]]:
        """Every event of one request, in order."""

    @abstractmethod
    def purge(self, before: datetime) -> int:
        """Delete events older than ``before``; returns how many."""


class SqlEventStore(EventStore):
    def __init__(self, url: str, schema: Optional[str] = None):
        self.engine = create_engine(url, future=True, pool_pre_ping=True)
        postgres = self.engine.dialect.name == "postgresql"
        self.schema = schema if postgres else None
        meta = MetaData(schema=self.schema)
        self.events = Table(
            "events", meta,
            Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
            Column("event_hash", String(64), nullable=False, unique=True),
            Column("app", String(120), nullable=False),
            Column("trace_id", String(120)),
            Column("type", String(60), nullable=False),
            Column("ts", DateTime, nullable=False),
            Column("seq", BigInteger().with_variant(Integer, "sqlite")),      # order within the same ms
            Column("level", String(20)),
            Column("name", String(200)),
            Column("phase", String(20)),
            Column("kind", String(20)),
            Column("error_type", String(120)),
            Column("model", String(120)),
            Column("tokens_in", Integer),
            Column("tokens_out", Integer),
            Column("duration_ms", Integer),
            Column("blocked_by", String(120)),
            Column("allowed", Boolean),
            Column("queue", String(120)),
            Column("decision", String(60)),
            Column("wait_ms", BigInteger().with_variant(Integer, "sqlite")),
            Column("correlation_id", String(120)),
            Column("project", String(120)),
            Column("team", String(120)),
            Column("env", String(60)),
            Column("body", JSON().with_variant(JSONB, "postgresql"), nullable=False),
            Index("ix_events_app_ts", "app", "ts"),
            Index("ix_events_trace", "trace_id", "ts"),
            Index("ix_events_type_ts", "type", "ts"),
        )
        with self.engine.begin() as conn:
            if self.schema:
                conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{self.schema}"'))
            meta.create_all(conn)
            self._add_label_columns(conn)
        self._lock = threading.Lock()

    def _add_label_columns(self, conn) -> None:
        """A store created before 1.2.0 has no label columns: add them (events stored before stay unlabelled)."""
        have = {c["name"] for c in inspect(conn).get_columns("events", schema=self.schema)}
        table = f'"{self.schema}".events' if self.schema else "events"
        for name, size in (("project", 120), ("team", 120), ("env", 60)):
            if name not in have:
                conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} VARCHAR({size})"))
        conn.execute(text(f"CREATE INDEX IF NOT EXISTS ix_events_project_ts ON {table} (project, ts)"))

    # ── write ──────────────────────────────────────────────────────────────
    def add(self, event: Dict[str, Any]) -> bool:
        row = row_for(event)
        try:
            with self.engine.begin() as conn:
                conn.execute(insert(self.events).values(**row))
            return True
        except IntegrityError:
            return False

    def purge(self, before: datetime) -> int:
        with self.engine.begin() as conn:
            return conn.execute(delete(self.events).where(self.events.c.ts < before)).rowcount or 0

    # ── read ───────────────────────────────────────────────────────────────
    def apps(self, since: Optional[datetime] = None, until: Optional[datetime] = None,
             env: Optional[str] = None) -> List[Dict[str, Any]]:
        e = self.events
        where = (e.c.env == env) if env else None
        q = select(e.c.app, func.count().label("events"), func.min(e.c.ts), func.max(e.c.ts))
        if where is not None:
            q = q.where(where)
        q = q.group_by(e.c.app).order_by(e.c.app)
        with self.engine.connect() as conn:
            out = [{"app": a, "events": n, "first": _iso(f), "last": _iso(l)} for a, n, f, l in conn.execute(q)]
            # 1.2.0: the project and team an application last declared, and every environment it ran in
            labels: Dict[str, Dict[str, Any]] = {}
            for app, project, team, envname, last in conn.execute(
                    select(e.c.app, e.c.project, e.c.team, e.c.env, func.max(e.c.ts))
                    .group_by(e.c.app, e.c.project, e.c.team, e.c.env)):
                lab = labels.setdefault(app, {"project": None, "team": None, "envs": set(), "_at": None})
                if envname:
                    lab["envs"].add(envname)
                if (project or team) and (lab["_at"] is None or last > lab["_at"]):
                    lab.update(project=project, team=team, _at=last)
            for row in out:
                lab = labels.get(row["app"], {})
                row["project"], row["team"] = lab.get("project"), lab.get("team")
                row["envs"] = sorted(lab.get("envs") or [])
                if since is not None and until is not None:
                    row["requests"] = self._requests(conn, self._window(row["app"], since, until, env=env))
        return out

    def _requests(self, conn, w) -> Dict[str, int]:
        """Requests in a window by their worst outcome."""
        e = self.events
        trace_ids = [t for (t,) in conn.execute(
            select(e.c.trace_id).where(w & (e.c.type == "Lifecycle") & e.c.trace_id.is_not(None)).distinct())]
        by_status = {s: 0 for s in STATUS_ORDER}
        for s in self._statuses(conn, trace_ids).values():
            by_status[s] += 1
        return {"total": len(trace_ids), **by_status}

    def _scope(self, app: Optional[str] = None, project: Optional[str] = None, env: Optional[str] = None):
        """Which events: one application, or every application of a project; optionally one environment."""
        e = self.events
        if not app and not project:
            raise ValueError("name an application or a project")
        cond = (e.c.app == app) if app else (e.c.project == project)
        if app and project:
            cond = cond & (e.c.project == project)
        if env:
            cond = cond & (e.c.env == env)
        return cond

    def _window(self, app, since, until, project: Optional[str] = None, env: Optional[str] = None):
        e = self.events
        return self._scope(app, project, env) & (e.c.ts >= since) & (e.c.ts < until)

    def _statuses(self, conn, trace_ids: Iterable[str]) -> Dict[str, str]:
        """Each request's worst outcome: failure > blocked > hil > ok."""
        ids = [t for t in trace_ids if t]
        out = {t: "ok" for t in ids}
        if not ids:
            return out
        e = self.events
        q = select(e.c.trace_id, e.c.kind).where(
            e.c.trace_id.in_(ids) & (e.c.type == "Lifecycle") & (e.c.phase == "error")).distinct()
        for tid, kind in conn.execute(q):
            kind = kind if kind in STATUS_ORDER else "failure"
            if STATUS_ORDER.index(kind) < STATUS_ORDER.index(out[tid]):
                out[tid] = kind
        return out

    def overview(self, app: Optional[str], since: datetime, until: datetime, *, project: Optional[str] = None,
                 env: Optional[str] = None) -> Dict[str, Any]:
        e = self.events
        w = self._window(app, since, until, project, env)
        with self.engine.connect() as conn:
            trace_ids = [t for (t,) in conn.execute(
                select(e.c.trace_id).where(w & (e.c.type == "Lifecycle") & e.c.trace_id.is_not(None)).distinct())]
            statuses = self._statuses(conn, trace_ids)
            by_status = {s: 0 for s in STATUS_ORDER}
            for s in statuses.values():
                by_status[s] += 1

            # Model calls. Token counts are what the model server reported (k9-aif 1.41.0 and later); a call
            # without them is counted in calls but not in "reported", so a total is never passed off as complete.
            models: Dict[str, Dict[str, Any]] = {}
            routing: Dict[tuple, int] = {}
            tokens_by_agent: Dict[str, int] = {}
            fallbacks = 0
            for model, tin, tout, ms, agent, body in conn.execute(
                    select(e.c.model, e.c.tokens_in, e.c.tokens_out, e.c.duration_ms, e.c.name, e.c.body)
                    .where(w & (e.c.type == "LLMCall"))):
                body = body if isinstance(body, dict) else {}
                m = models.setdefault(model or "unknown", {"calls": 0, "reported": 0, "tokens_in": 0, "tokens_out": 0,
                                                           "cost": {}, "truncated": 0, "retried": 0, "_lat": []})
                m["calls"] += 1
                if tin is not None or tout is not None:
                    m["reported"] += 1
                    tokens_by_agent[agent or "?"] = tokens_by_agent.get(agent or "?", 0) + (tin or 0) + (tout or 0)
                m["tokens_in"] += tin or 0
                m["tokens_out"] += tout or 0
                cost = body.get("cost")
                if isinstance(cost, (int, float)) and not isinstance(cost, bool):
                    cur = str(body.get("currency") or "USD")
                    m["cost"][cur] = m["cost"].get(cur, 0.0) + float(cost)
                if str(body.get("finish_reason") or "").lower() in TRUNCATED:
                    m["truncated"] += 1
                if (_int(body.get("attempts")) or 1) > 1:
                    m["retried"] += 1
                if ms is not None:
                    m["_lat"].append(ms)
                router = body.get("router")
                if router:
                    key = (str(router), str(body.get("route_strategy") or "–"), model or "unknown")
                    routing[key] = routing.get(key, 0) + 1
                if "no rule matched" in str(body.get("route_rationale") or ""):
                    fallbacks += 1
            llm = []
            for name, m in sorted(models.items(), key=lambda kv: -kv[1]["calls"]):
                lat = m.pop("_lat")
                m["cost"] = {c: round(v, 6) for c, v in m["cost"].items()}
                llm.append({"model": name, **m, "p50_ms": _pct(lat, 0.5), "p95_ms": _pct(lat, 0.95)})
            cost_total: Dict[str, float] = {}
            for m in llm:
                for cur, v in m["cost"].items():
                    cost_total[cur] = round(cost_total.get(cur, 0.0) + v, 6)

            shield = [{"check": c, "blocks": n} for c, n in conn.execute(
                select(e.c.blocked_by, func.count()).where(w & (e.c.type == "ShieldChain") & e.c.blocked_by.is_not(None))
                .group_by(e.c.blocked_by).order_by(func.count().desc()))]
            zero_trust_denies = conn.execute(select(func.count()).where(
                w & (e.c.type == "ZeroTrust") & (e.c.allowed == False))).scalar_one()          # noqa: E712
            # 1.2.6: what stopped each request, once per request (its outermost stop), and the rules agents'
            # decisions (k9-aif 1.51.0 stopped_by / stopped_rule and Decision events)
            outermost: Dict[str, Any] = {}
            for tid, kind_, by, body, seq in conn.execute(
                    select(e.c.trace_id, e.c.kind, e.c.blocked_by, e.c.body, e.c.seq).where(
                        w & (e.c.type == "Lifecycle") & (e.c.phase == "error") & e.c.blocked_by.is_not(None))
                    .order_by(e.c.ts, e.c.seq)):
                outermost[tid] = (kind_, by, (body or {}).get("stopped_rule"))
            stops: Dict[Any, int] = {}
            for key in outermost.values():
                stops[key] = stops.get(key, 0) + 1
            stopped = [{"kind": k, "by": b, "rule": r, "requests": n}
                       for (k, b, r), n in sorted(stops.items(), key=lambda kv: -kv[1])]
            rules: Dict[Any, int] = {}
            for name, body in conn.execute(select(e.c.name, e.c.body).where(w & (e.c.type == "Decision"))):
                body = body or {}
                key = (name or "–", str(body.get("decision") or "–"), body.get("rule"), str(body.get("by") or "rules"))
                rules[key] = rules.get(key, 0) + 1
            rules_decisions = [{"agent": a, "decision": d, "rule": r, "by": b, "count": n}
                               for (a, d, r, b), n in sorted(rules.items(), key=lambda kv: -kv[1])]
            agents_blocked = conn.execute(select(func.count()).where(
                w & (e.c.type == "Lifecycle") & (e.c.level == "agent") & (e.c.kind == "blocked"))).scalar_one()

            raised = {q or "default": n for q, n in conn.execute(
                select(e.c.queue, func.count()).where(w & (e.c.type == "HIL") & (e.c.phase == "raised")).group_by(e.c.queue))}
            decisions = {d or "unknown": n for d, n in conn.execute(
                select(e.c.decision, func.count()).where(w & (e.c.type == "HIL") & (e.c.phase == "resumed"))
                .group_by(e.c.decision))}
            waits = [ms for (ms,) in conn.execute(select(e.c.wait_ms).where(
                w & (e.c.type == "HIL") & (e.c.phase == "resumed") & e.c.wait_ms.is_not(None)))]
            raised_ids = {c for (c,) in conn.execute(select(e.c.correlation_id).where(
                w & (e.c.type == "HIL") & (e.c.phase == "raised")))}
            resumed_ids = {c for (c,) in conn.execute(select(e.c.correlation_id).where(
                self._scope(app, project, env) & (e.c.type == "HIL") & (e.c.phase == "resumed") & e.c.correlation_id.in_(raised_ids or {""})))}

            # A failure propagates (agent -> squad -> orchestrator -> router): count it once, where it began.
            origin: Dict[tuple, tuple] = {}
            for tid, lv, name, et in conn.execute(
                    select(e.c.trace_id, e.c.level, e.c.name, e.c.error_type).where(
                        w & (e.c.type == "Lifecycle") & (e.c.phase == "error") & (e.c.kind == "failure"))):
                key, depth = (tid, et), LEVEL_DEPTH.get(lv, 0)
                if key not in origin or depth > origin[key][0]:
                    origin[key] = (depth, lv, name)
            counted: Dict[tuple, int] = {}
            for (tid, et), (_, lv, name) in origin.items():
                counted[(et or "unknown", lv, name)] = counted.get((et or "unknown", lv, name), 0) + 1
            errors = [{"error_type": et, "level": lv, "name": name, "count": n}
                      for (et, lv, name), n in sorted(counted.items(), key=lambda kv: -kv[1])[:10]]

            agents = []
            for name, runs, fails, blocks, hils, mean in conn.execute(
                    select(e.c.name, func.count(),
                           func.sum(_case(e.c.kind == "failure")), func.sum(_case(e.c.kind == "blocked")),
                           func.sum(_case(e.c.kind == "hil")), func.avg(e.c.duration_ms))
                    .where(w & (e.c.type == "Lifecycle") & (e.c.level == "agent") & (e.c.phase.in_(("end", "error"))))
                    .group_by(e.c.name).order_by(func.count().desc())):
                agents.append({"agent": name, "runs": runs, "failures": int(fails or 0), "blocked": int(blocks or 0),
                               "hil": int(hils or 0), "mean_ms": int(mean) if mean is not None else None})
            llm_by_agent = dict(conn.execute(select(e.c.name, func.count()).where(w & (e.c.type == "LLMCall"))
                                             .group_by(e.c.name)).all())
            for a in agents:
                a["llm_calls"] = llm_by_agent.get(a["agent"], 0)
                a["tokens"] = tokens_by_agent.get(a["agent"])

        return {
            "app": app, "project": project, "env": env, "since": _iso(since), "until": _iso(until),
            "requests": {"total": len(trace_ids), **by_status},
            "llm": {"calls": sum(m["calls"] for m in llm), "reported": sum(m["reported"] for m in llm),
                    "tokens_in": sum(m["tokens_in"] for m in llm), "tokens_out": sum(m["tokens_out"] for m in llm),
                    "cost": cost_total, "truncated": sum(m["truncated"] for m in llm),
                    "retried": sum(m["retried"] for m in llm), "by_model": llm,
                    "routing": [{"router": r, "strategy": st, "model": mo, "calls": n}
                                for (r, st, mo), n in sorted(routing.items(), key=lambda kv: -kv[1])],
                    "default_fallbacks": fallbacks},
            "governance": {"shield_blocks": shield, "zero_trust_denies": zero_trust_denies,
                           "agents_blocked": agents_blocked, "stopped": stopped},
            "rules_decisions": rules_decisions,
            "hil": {"raised": sum(raised.values()), "by_queue": raised, "decided": sum(decisions.values()),
                    "decisions": decisions, "pending": len(raised_ids - resumed_ids),
                    "median_wait_ms": int(statistics.median(waits)) if waits else None},
            "errors": errors,
            "agents": agents,
        }

    def traces(self, app: Optional[str], since: datetime, until: datetime, limit: int = 50,
               status: Optional[str] = None, *, project: Optional[str] = None,
               env: Optional[str] = None) -> List[Dict[str, Any]]:
        return self._list(self._window(app, since, until, project, env), limit, status)

    def search(self, text: str, limit: int = 50) -> List[Dict[str, Any]]:
        # autoescape: an id may hold "_" or "%", which LIKE would read as wildcards
        return self._list(func.lower(self.events.c.trace_id).contains(text.lower(), autoescape=True), limit)

    def _list(self, where, limit: int, status: Optional[str] = None) -> List[Dict[str, Any]]:
        e = self.events
        w = where & e.c.trace_id.is_not(None)
        q = (select(e.c.trace_id, func.min(e.c.ts), func.max(e.c.ts), func.count(),
                    func.sum(_case(e.c.type == "LLMCall")),
                    func.sum(func.coalesce(e.c.tokens_in, 0) + func.coalesce(e.c.tokens_out, 0)),
                    func.sum(_case((e.c.type == "LLMCall") & (e.c.tokens_in.is_not(None) | e.c.tokens_out.is_not(None)))),
                    func.min(e.c.app), func.max(e.c.env))
             .where(w).group_by(e.c.trace_id).order_by(func.min(e.c.ts).desc())
             .limit(max(1, min(int(limit), 500)) * (4 if status else 1)))
        with self.engine.connect() as conn:
            rows = conn.execute(q).all()
            statuses = self._statuses(conn, [r[0] for r in rows])
            roots = {}
            if rows:
                for tid, level, name, ts in conn.execute(
                        select(e.c.trace_id, e.c.level, e.c.name, e.c.ts)
                        .where(e.c.trace_id.in_([r[0] for r in rows]) & (e.c.type == "Lifecycle")
                               & (e.c.phase == "start")).order_by(e.c.ts, e.c.seq, e.c.id)):
                    roots.setdefault(tid, f"{level} {name}")
        out = []
        for tid, first, last, n, llm, tokens, reported, app_name, env_name in rows:
            st = statuses.get(tid, "ok")
            if status and st != status:
                continue
            out.append({"trace_id": tid, "started": _iso(first), "duration_ms": int((last - first).total_seconds() * 1000),
                        "events": n, "llm_calls": int(llm or 0), "status": st, "root": roots.get(tid),
                        "tokens": int(tokens or 0) if reported else None, "app": app_name, "env": env_name})
        return out[:limit]

    def trace(self, trace_id: str) -> List[Dict[str, Any]]:
        e = self.events
        with self.engine.connect() as conn:
            return [b for (b,) in conn.execute(select(e.c.body).where(e.c.trace_id == trace_id)
                                               .order_by(e.c.ts, e.c.seq, e.c.id))]


# finish_reason values that mean the model stopped at its token limit, not at the end of its answer
TRUNCATED = frozenset({"length", "max_tokens", "max_new_tokens", "token_limit"})


def _case(cond):
    from sqlalchemy import case
    return case((cond, 1), else_=0)


def _iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.replace(tzinfo=timezone.utc).isoformat(timespec="milliseconds") if dt else None


def window(hours: float, now: Optional[datetime] = None):
    """(since, until) for the last ``hours``, naive UTC."""
    until = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(tzinfo=None) + timedelta(seconds=1)
    return until - timedelta(hours=hours), until
