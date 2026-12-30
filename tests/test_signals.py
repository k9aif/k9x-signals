# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""K9X Signals 1.0.0: what a real application built on K9-AIF did is what Signals shows.

The end-to-end test runs requests through a real Router → Orchestrator → Squad → Agent with
``signals: {enabled, sink}`` in its config (no code), sends the framework's events through its Kafka
sink to Signals' ingest exactly as the consumer would, and checks the counts against what was run:
the count check of design section 6, in process.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from k9_aif_abb.k9_core.agent.base_agent import BaseAgent
from k9_aif_abb.k9_core.messaging.delivery import PermanentMessageError
from k9_aif_abb.k9_core.orchestration.base_hil_orchestrator import BaseHILOrchestrator
from k9_aif_abb.k9_core.orchestration.base_orchestrator import BaseOrchestrator
from k9_aif_abb.k9_core.orchestration.hil_signal import RequiresHIL
from k9_aif_abb.k9_core.router.k9_event_router import K9EventRouter
from k9_aif_abb.k9_factories.signal_sink_factory import SignalSinkFactory
from k9_aif_abb.k9_signals.kafka_signal_sink import KafkaSignalSink
from k9_aif_abb.k9_squad.base_squad import BaseSquad
from k9_aif_abb.k9_core.inference.base_llm import BaseLLM
from k9_aif_abb.k9_core.inference.llm_text import LLMText
from k9_aif_abb.k9_factories.model_router_factory import ModelRouterFactory
from k9_aif_abb.k9_inference.catalog.model_catalog import ModelCatalog
from k9_aif_abb.k9_inference.models.inference_request import InferenceRequest
from k9_aif_abb.k9_inference.routers import k9_model_router as kmr
from k9_aif_abb.k9_inference.routers.k9_model_router import K9ModelRouter
from k9_aif_abb.k9_storage.routing_state_store import RoutingStateStore
from k9_aif_abb.k9_storage.sqlite_database_storage import SQLiteDatabaseStorage
from k9_aif_abb.k9_utils.llm_invoke import llm_invoke
from k9_aif_abb.k9_utils.trace_events import emit_trace_event

from signals import api
from signals.store import window

# ── an application built on K9-AIF ─────────────────────────────────────────


class _Gov:
    def pre_process(self, payload, ctx=None):
        if "ignore previous instructions" in str(payload):
            emit_trace_event({"type": "ShieldChain", "gate": "ingress", "blocked_by": "PromptInjectionCheck"})
            raise PermissionError("Shield BLOCK: PromptInjectionCheck")
        return payload

    def post_process(self, payload, ctx=None):
        return payload


# The model call goes through the framework's own path (llm_invoke -> K9ModelRouter -> a backend), so the
# event Signals counts is the one an application really sends (k9-aif 1.41.0: tokens, routing, cost).
CATALOG = {"default_model": "granite", "models": {
    "granite": {"provider": "ollama", "llm_ref": "granite", "capabilities": ["extraction"],
                "pricing": {"input_per_million": 1.0, "output_per_million": 5.0, "currency": "USD"}}}}
INFERENCE = {"inference": {"model_catalog": CATALOG, "llm_factory": {"models": {"granite": {"model": "granite4:8b"}}}}}


class _Granite(BaseLLM):
    """The model server: reports 100 tokens in, 20 out."""

    async def generate(self, prompt, system_prompt=None):
        return LLMText("approved", tokens_in=100, tokens_out=20, finish_reason="stop")


@pytest.fixture(autouse=True)
def _model(monkeypatch):
    router = K9ModelRouter(catalog=ModelCatalog(CATALOG),
                           config={"inference": {"router": {"learning": {"refresh_seconds": 0}}}},
                           state_store=RoutingStateStore(SQLiteDatabaseStorage(db_path=":memory:")))
    monkeypatch.setattr(kmr.LLMFactory, "get", staticmethod(lambda ref: _Granite()))
    monkeypatch.setattr(ModelRouterFactory, "get_router", staticmethod(lambda config: router))


class InvoiceAgent(BaseAgent):
    def execute(self, payload):
        llm_invoke(INFERENCE, InferenceRequest(prompt="pay vendor 42", task_type="extraction",
                                               metadata={"agent": "InvoiceAgent"}), max_retries=1)
        if payload.get("fail"):
            raise RuntimeError("model unreachable")
        if payload.get("amount", 0) > 10000 and not payload.get("hil_decision"):
            raise RequiresHIL("amount over the limit", queue="ap-review")
        return {"output": "approved"}


class APOrchestrator(BaseOrchestrator):
    layer = "APOrchestrator"

    def __init__(self, config, hil):
        super().__init__(config=config, governance=_Gov())
        self._get_hil_orchestrator = lambda: hil
        self.squad = BaseSquad(squad_id="InvoiceSquad", agents=[InvoiceAgent(governance=_Gov())])
        self.squad.flow = [{"agent": "InvoiceAgent", "result_key": "r"}]

    def execute_flow(self, payload):
        try:
            return {"status": "completed", **self.execute_squads([self.squad], payload)}
        except RequiresHIL as exc:
            return self.handle_requires_hil(exc, payload)


class _ToSignals:
    """Stands in for Kafka between the application's sink and Signals' consumer."""

    def __init__(self, ingest):
        self.ingest, self.topics = ingest, set()

    def publish_to(self, topic, event):
        if not topic.startswith("k9x.signals."):               # HIL requests: not what Signals consumes
            return
        self.topics.add(topic)
        self.ingest.handle(json.loads(json.dumps(event)))      # what the consumer decodes

    def publish(self, event):
        pass                                                   # HIL status messages: not trace events

    def close(self):
        pass


def _run_application(tmp_path):
    bus = _ToSignals(api.ingest())

    class _Sink(KafkaSignalSink):
        def __init__(self, *a, **k):
            super().__init__(*a, bus=bus, **k)
    SignalSinkFactory.register("to-signals", _Sink, replace=True)

    cfg = {"k9_env": "test", "signals": {"enabled": True, "app": "ap-demo", "sink": "to-signals"},
           "router": {"messaging": False, "routes": {"ap.invoice": "AP"}}, "hil": {"db_path": str(tmp_path / "h.db")}}
    store = RoutingStateStore(SQLiteDatabaseStorage(db_path=str(tmp_path / "h.db")))      # shared, as in production
    hil = BaseHILOrchestrator(config={}, message_bus=bus, state_store=store)
    router = K9EventRouter(config=cfg)
    router.state_store = store
    router.register_orchestrator("AP", APOrchestrator(cfg, hil))
    router.route({"event_type": "ap.invoice", "job_id": "ok-1", "amount": 10})
    router.route({"event_type": "ap.invoice", "job_id": "ok-2", "amount": 20})
    with pytest.raises(RuntimeError):
        router.route({"event_type": "ap.invoice", "job_id": "fail-1", "fail": True})
    with pytest.raises(PermissionError):
        router.route({"event_type": "ap.invoice", "job_id": "blocked-1", "q": "ignore previous instructions"})
    pending = router.route({"event_type": "ap.invoice", "job_id": "hil-1", "amount": 50000})
    SignalSinkFactory.sink().flush(3)
    return router, bus, pending


def _client():
    c = TestClient(api.app)
    assert c.post("/api/login", json={"username": "admin", "password": "test-admin"}).status_code == 200
    return c


# ── the count check ────────────────────────────────────────────────────────

def test_the_overview_counts_are_what_the_application_did(tmp_path):
    router, bus, pending = _run_application(tmp_path)
    assert bus.topics == {"k9x.signals.ap-demo"}
    ov = _client().get("/api/overview", params={"app": "ap-demo", "hours": 1}).json()
    assert ov["requests"] == {"total": 5, "ok": 2, "failure": 1, "blocked": 1, "hil": 1}
    assert ov["llm"]["calls"] == 4 and ov["llm"]["tokens_in"] == 400 and ov["llm"]["tokens_out"] == 80
    assert ov["llm"]["reported"] == 4 and ov["llm"]["truncated"] == 0 and ov["llm"]["retried"] == 0
    assert ov["llm"]["cost"] == {"USD": pytest.approx(4 * (100 * 1.0 + 20 * 5.0) / 1_000_000)}
    assert ov["llm"]["routing"] == [{"router": "K9ModelRouter", "strategy": "rules", "model": "granite4:8b", "calls": 4}]
    (model,) = ov["llm"]["by_model"]
    assert model["model"] == "granite4:8b" and model["reported"] == 4 and model["p50_ms"] is not None
    assert ov["governance"]["shield_blocks"] == [{"check": "PromptInjectionCheck", "blocks": 1}]
    assert ov["governance"]["agents_blocked"] == 1
    assert ov["hil"]["raised"] == 1 and ov["hil"]["pending"] == 1 and ov["hil"]["by_queue"] == {"ap-review": 1}
    assert ov["errors"] == [{"error_type": "RuntimeError", "level": "agent", "name": "InvoiceAgent", "count": 1}]
    (agent,) = ov["agents"]
    assert agent == {"agent": "InvoiceAgent", "runs": 5, "failures": 1, "blocked": 1, "hil": 1,
                     "mean_ms": agent["mean_ms"], "llm_calls": 4, "tokens": 480}

    # the person decides; the resume shows as decided, and the request's path continues
    cid, decision = pending["correlation_id"], {"action": "complete", "actor": "maria", "comment": "called the vendor"}
    decision["correlation_id"] = cid
    case = router.state_store.get_hil_pending(cid)
    assert router.state_store.begin_hil_resume(cid, decision)
    router._resume(cid, {**case, "created_at": datetime.utcnow() - timedelta(minutes=7)}, decision)
    SignalSinkFactory.sink().flush(3)
    ov = _client().get("/api/overview", params={"app": "ap-demo", "hours": 1}).json()
    assert ov["hil"]["pending"] == 0 and ov["hil"]["decisions"] == {"complete": 1}
    assert 7 * 60_000 <= ov["hil"]["median_wait_ms"] < 8 * 60_000


def test_no_content_reaches_signals(tmp_path):
    _run_application(tmp_path)
    c = _client()
    for t in c.get("/api/traces", params={"app": "ap-demo"}).json()["traces"]:
        text = json.dumps(c.get(f"/api/trace/{t['trace_id']}").json())
        assert "pay vendor" not in text and "ignore previous instructions" not in text


def test_a_trace_is_the_requests_path_in_order(tmp_path):
    _run_application(tmp_path)
    c = _client()
    traces = {t["trace_id"]: t for t in c.get("/api/traces", params={"app": "ap-demo"}).json()["traces"]}
    assert set(traces) == {"ok-1", "ok-2", "fail-1", "blocked-1", "hil-1"}
    assert traces["fail-1"]["status"] == "failure" and traces["ok-1"]["status"] == "ok"
    assert traces["hil-1"]["root"] == "router K9EventRouter OOB" and traces["ok-1"]["llm_calls"] == 1
    events = c.get("/api/trace/hil-1").json()["events"]
    steps = [(e["type"], e.get("level"), e.get("phase")) for e in events]
    assert steps[:4] == [("Lifecycle", "router", "start"), ("Lifecycle", "orchestrator", "start"),
                         ("Lifecycle", "squad", "start"), ("Lifecycle", "agent", "start")]
    assert ("HIL", None, "raised") in steps and steps[-1] == ("Lifecycle", "router", "end")
    only_failed = c.get("/api/traces", params={"app": "ap-demo", "status": "failure"}).json()["traces"]
    assert [t["trace_id"] for t in only_failed] == ["fail-1"]


def test_apps_lists_each_application(tmp_path):
    _run_application(tmp_path)
    (row,) = _client().get("/api/apps").json()["apps"]
    assert row["app"] == "ap-demo" and row["events"] > 20


# ── ingest ─────────────────────────────────────────────────────────────────

def _event(**over):
    e = {"type": "LLMCall", "app": "x", "ts": "2026-12-23T10:00:00.000+00:00", "seq": 1, "model": "m"}
    e.update(over)
    return e


def test_a_redelivered_event_is_stored_once():
    ing = api.ingest()
    ing.handle(_event())
    ing.handle(_event())
    assert ing.status()["stored"] == 1 and ing.status()["duplicates"] == 1


@pytest.mark.parametrize("bad", [[1], {"app": "x", "ts": "2026-12-23T10:00:00Z"},
                                 {"type": "X", "ts": "2026-12-23T10:00:00Z"}, {"type": "X", "app": "x"},
                                 {"type": "X", "app": "x", "ts": "yesterday"}])
def test_an_event_that_cannot_be_stored_is_dead_lettered_not_retried(bad):
    with pytest.raises(PermanentMessageError):
        api.ingest().handle(bad)
    assert api.ingest().status()["rejected"] == 1


def test_retention_purges_old_events():
    s = api.store()
    s.add(_event(ts="2026-01-01T00:00:00+00:00"))
    s.add(_event(ts="2026-12-23T00:00:00+00:00", seq=2))
    assert s.purge(datetime(2026, 6, 1)) == 1
    assert s.apps()[0]["events"] == 1


def test_window_is_utc():
    since, until = window(2, now=datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc))
    assert until - since == timedelta(hours=2) and since == datetime(2026, 12, 23, 10, 0, 1)


# ── API access ─────────────────────────────────────────────────────────────

def test_sign_in_is_required_except_health():
    c = TestClient(api.app)
    assert c.get("/api/health").json()["ok"] is True
    for url in ("/api/apps", "/api/overview?app=x", "/api/traces?app=x", "/api/trace/t"):
        assert c.get(url).status_code == 401
    assert c.get("/", follow_redirects=False).status_code == 200                # the public landing page
    for page in ("/app", "/trace/t"):
        assert c.get(page, follow_redirects=False).status_code == 303
    assert c.post("/api/login", json={"username": "admin", "password": "wrong"}).status_code == 401


def test_the_landing_shows_the_demo_login_only_when_public_and_never_the_admins(monkeypatch):
    c = TestClient(api.app)
    assert c.get("/api/public").json()["demo"] is None                         # off unless made public
    monkeypatch.setenv("SIGNALS_DEMO_PUBLIC", "on")
    body = c.get("/api/public").json()
    assert body["demo"] == {"user": "viewer", "password": "test-viewer"}
    assert "test-admin" not in json.dumps(body)
    assert c.post("/api/login", json={"username": "viewer", "password": "test-viewer"}).status_code == 200
    assert c.get("/api/me").json()["role"] == "viewer"


def test_sign_in_leads_to_the_page_that_was_asked_for_and_never_off_this_site():
    c = TestClient(api.app)
    asked = "/trace/satan-edited%3Aclean_claim-abc?app=k9x_satan&hours=24&q=satan-edited%3Aclean_claim-abc"
    login = c.get(asked, follow_redirects=False).headers["location"]
    assert login.startswith("/login?next=")
    assert c.post("/api/login", json={"username": "viewer", "password": "test-viewer"}).status_code == 200
    back = c.get(login, follow_redirects=False).headers["location"]
    assert back.replace("%3A", ":") == asked.replace("%3A", ":")
    for bad in ("https://evil.example", "//evil.example", "/\\evil.example", "/trace//evil.example", "javascript:alert(1)", "/api/apps", ""):
        assert c.get("/login", params={"next": bad}, follow_redirects=False).headers["location"] == "/app", bad


def test_viewer_reads_and_scripts_use_basic_with_the_header():
    c = TestClient(api.app)
    assert c.post("/api/login", json={"username": "viewer", "password": "test-viewer"}).status_code == 200
    assert c.get("/api/me").json() == {"user": "viewer", "role": "viewer"}
    s = TestClient(api.app)
    assert s.get("/api/apps", auth=("admin", "test-admin")).status_code == 401            # a browser's Basic
    assert s.get("/api/apps", auth=("admin", "test-admin"), headers={"X-Signals-Client": "t"}).status_code == 200


def test_bad_parameters_are_refused():
    c = _client()
    assert c.get("/api/overview", params={"app": "x", "hours": 0}).status_code == 422
    assert c.get("/api/traces", params={"app": "x", "status": "weird"}).status_code == 422
    assert c.get("/api/trace/none").status_code == 404
    assert c.get("/assets/../settings.py").status_code == 404


def test_pages_link_assets_by_content_version():
    """A page is never paired with an old cached script: every asset URL carries the assets' hash."""
    c = _client()
    tag = api.asset_tag()
    for path in ("/", "/login", "/app"):
        page = c.get(path, follow_redirects=False).text if path != "/login" else TestClient(api.app).get(path).text
        assert "/assets/app.css?v=" + tag in page, path
        assert '/assets/app.css"' not in page, path
    assert "/assets/app.js?v=" + tag in c.get("/app").text
    assert "immutable" in c.get(f"/assets/app.js?v={tag}").headers["cache-control"]
    assert c.get("/assets/app.js").headers["cache-control"] == "no-cache"
    assert c.get("/assets/app.js?v=old").headers["cache-control"] == "no-cache"


def _request(ingest, app, trace_id, *, project=None, team=None, env=None, fail=False):
    """One request's Lifecycle events as an application on k9-aif 1.42.0 sends them, labels included."""
    labels = {k: v for k, v in (("project", project), ("team", team), ("env", env)) if v}
    base = {"app": app, "trace_id": trace_id, **labels}
    now = datetime.now(timezone.utc)
    for seq, (level, phase) in enumerate((("router", "start"), ("agent", "start"),
                                          ("agent", "error" if fail else "end"), ("router", "end"))):
        e = {**base, "type": "Lifecycle", "level": level, "name": level, "phase": phase, "seq": seq,
             "ts": (now + timedelta(milliseconds=seq)).isoformat()}
        if phase == "error":
            e.update(kind="failure", error_type="RuntimeError")
        ingest.handle(e)


def test_search_finds_a_request_by_its_id_in_every_application_and_all_history():
    ing = api.ingest()
    wanted = "satan-edited:clean_claim-b6c9f8abcf0d"
    _request(ing, "satan", wanted, env="prod", fail=True)
    _request(ing, "satan", "satan-corpus:cleanXclaim-111111111111")       # "_" is a character of the id, not a wildcard
    _request(ing, "intake", "doc-77")
    old = _event(app="intake", type="Lifecycle", trace_id="doc-old-1", ts="2020-01-01T00:00:00+00:00")
    ing.handle(old)
    c = _client()

    def ids(q):
        return sorted(t["trace_id"] for t in c.get("/api/search", params={"q": q}).json()["traces"])
    assert ids(wanted) == ids(f"  {wanted} ") == ids("B6C9F8") == ids("clean_claim") == [wanted]
    assert ids("doc-") == ["doc-77", "doc-old-1"]                            # any application, any age
    assert ids("%%%") == ids("no-such-id") == []
    hit = c.get("/api/search", params={"q": wanted}).json()["traces"][0]
    assert (hit["app"], hit["env"], hit["status"], hit["events"], hit["root"]) == ("satan", "prod", "failure", 4, "router router")
    assert c.get("/api/search", params={"q": " ab "}).status_code == 422
    assert c.get("/api/search", params={"q": "x" * 121}).status_code == 422
    assert TestClient(api.app).get("/api/search", params={"q": wanted}).status_code == 401


def test_applications_are_discovered_with_their_project_and_environments():
    ing = api.ingest()
    _request(ing, "intake", "t1", project="documents", team="ap-ops", env="prod")
    _request(ing, "intake", "t2", project="documents", team="ap-ops", env="dev", fail=True)
    _request(ing, "classify", "t3", project="documents", env="prod")
    _request(ing, "legacy", "t4")                                   # an app that declares nothing
    c = _client()
    apps = {a["app"]: a for a in c.get("/api/apps", params={"hours": 1}).json()["apps"]}
    assert apps["intake"]["project"] == "documents" and apps["intake"]["team"] == "ap-ops"
    assert apps["intake"]["envs"] == ["dev", "prod"] and apps["intake"]["requests"]["total"] == 2
    assert apps["legacy"]["project"] is None and apps["legacy"]["envs"] == []

    prod = {a["app"]: a for a in c.get("/api/apps", params={"hours": 1, "env": "prod"}).json()["apps"]}
    assert set(prod) == {"intake", "classify"} and prod["intake"]["requests"]["failure"] == 0

    project = c.get("/api/overview", params={"project": "documents", "hours": 1}).json()
    assert project["requests"] == {"total": 3, "ok": 2, "failure": 1, "blocked": 0, "hil": 0}
    prod_only = c.get("/api/overview", params={"project": "documents", "env": "prod", "hours": 1}).json()
    assert prod_only["requests"]["total"] == 2 and prod_only["requests"]["failure"] == 0
    rows = c.get("/api/traces", params={"project": "documents", "hours": 1}).json()["traces"]
    assert {(r["app"], r["env"]) for r in rows} == {("intake", "prod"), ("intake", "dev"), ("classify", "prod")}
    assert c.get("/api/overview", params={"hours": 1}).status_code == 422


@pytest.mark.skipif(not shutil.which("node"), reason="runs the page's own script in Node")
@pytest.mark.parametrize("kind, error_type, mark, reason", [
    ("blocked", "PermissionError", {"type": "ShieldChain", "blocked_by": "PIIRequestCheck"}, "Stopped by Shield: PII request check"),
    ("blocked", "PermissionError", {"type": "LLMCall", "router": "GuardianGovernance", "verdict": "UNSAFE",
                                    "task_type": "guardian_pre:process_manipulation"}, "Stopped by Guardian: process manipulation"),
    ("blocked", "PermissionError", {"type": "LLMCall", "router": "GuardianGovernance", "verdict": "UNSAFE", "task_type": "guardian_pre"},
     "Stopped by Guardian: unsafe input"),
    ("blocked", "PermissionError", {"type": "LLMCall", "router": "GuardianGovernance", "verdict": "UNAVAILABLE"},
     "Stopped: Guardian was not available to check it"),
    ("blocked", "PermissionError", {"type": "ImageRead", "status": "unavailable"},
     "Stopped: the picture could not be read, so it could not be checked"),
    ("blocked", "PermissionError", {"type": "ShieldChain", "blocked_by": None}, "Stopped by governance"),
    ("blocked", "ToolCallDenied", {"type": "ToolCallScreen"}, "A tool call was refused"),
    ("hil", "RequiresHIL", {"type": "ShieldChain"}, "A person must decide"),
    ("failure", "RuntimeError", {"type": "LLMCall"}, "Failed with an error (RuntimeError)"),
])
def test_a_stopped_step_says_why_in_plain_words(kind, error_type, mark, reason):
    """The step where it happened gives the reason; the level above names that step, not a second cause."""
    def life(level, phase, sec, **kw):
        return {"type": "Lifecycle", "level": level, "name": level.title(), "phase": phase,
                "ts": f"2026-01-01T00:00:0{sec}Z", **kw}
    end = {"kind": kind, "error_type": error_type}
    events = [life("router", "start", 0), life("squad", "start", 0), life("agent", "start", 1), {**mark, "ts": "2026-01-01T00:00:02Z"},
              life("agent", "error", 3, **end), life("squad", "error", 3, **end), life("router", "error", 4, **end)]
    script = (Path(__file__).parent.parent / "web" / "app.js").read_text() + (
        f"\nconst {{ spans }} = K9.spans({json.dumps(events)});"
        "console.log(JSON.stringify(spans.map(s => K9.howEnded(s, spans))));")
    out = subprocess.run(["node", "-"], input=script, capture_output=True, text=True, check=True).stdout
    router, squad, agent = json.loads(out)
    assert agent == reason
    assert router == squad and router.endswith("because of agent Agent")


# ── 1.2.6: what stopped a request and what the rules decided, by name (k9-aif 1.51.0) ────────────────

@pytest.mark.skipif(not shutil.which("node"), reason="runs the page's own script in Node")
@pytest.mark.parametrize("kind, by, rule, reason", [
    ("blocked", "PromptInjectionCheck", None, "Stopped by Shield: prompt injection check"),
    ("hil", "PaymentDiversionCheck", None, "Held for a person by Shield: payment diversion check"),
    ("blocked", "GraniteGuardian", "obeyed_document", "Stopped by Guardian: obeyed document"),
    ("blocked", "GraniteGuardian", "unavailable", "Stopped: Guardian was not available to check it"),
    ("hil", "GraniteGuardian", "input", "Held for a person by Guardian: input"),
    ("blocked", "VisionGovernance", "unreadable image", "Stopped: the picture could not be read, so it could not be checked"),
    ("blocked", "ToolGate", "unknown payee", "A tool call was refused (rule: unknown payee)"),
    ("hil", "ClaimsRulesAgent", "large claim", "A person must decide: ClaimsRulesAgent, rule large claim"),
])
def test_a_named_stop_is_said_by_its_name(kind, by, rule, reason):
    """The framework's stopped_by wins over a guess from the last mark, which an inner check can make wrong."""
    def life(level, phase, sec, **kw):
        return {"type": "Lifecycle", "level": level, "name": level.title(), "phase": phase,
                "ts": f"2026-01-01T00:00:0{sec}Z", **kw}
    end = {"kind": kind, "error_type": "X", "stopped_by": by, **({"stopped_rule": rule} if rule else {})}
    events = [life("router", "start", 0), {"type": "ShieldChain", "blocked_by": None, "ts": "2026-01-01T00:00:01Z"},
              life("router", "error", 2, **end)]
    script = (Path(__file__).parent.parent / "web" / "app.js").read_text() + (
        f"\nconst {{ spans }} = K9.spans({json.dumps(events)});"
        "console.log(JSON.stringify(spans.map(s => K9.howEnded(s, spans))));")
    out = subprocess.run(["node", "-"], input=script, capture_output=True, text=True, check=True).stdout
    assert json.loads(out) == [reason]


def test_the_overview_names_what_stopped_requests_and_the_rules_decisions():
    ing = api.ingest()
    now = datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    n = iter(range(1000))

    def ev(trace, **kw):
        ing.handle({"app": "named", "ts": now, "seq": next(n), "trace_id": trace, **kw})

    for t in ("a", "b"):         # one stop counts once per request, at its outermost level
        for level in ("agent", "squad", "router"):
            ev(t, type="Lifecycle", level=level, name=level, phase="error", kind="blocked",
               error_type="PermissionError", stopped_by="GraniteGuardian", stopped_rule="impersonation")
    ev("c", type="Lifecycle", level="router", name="router", phase="error", kind="hil", error_type="Held",
       stopped_by="PaymentDiversionCheck")
    ev("d", type="Decision", agent="BankRulesAgent", decision="decline", rule="more than the balance", by="rules")
    ev("e", type="Decision", agent="BankRulesAgent", decision="allow", rule=None, by="rules")
    ov = _client().get("/api/overview", params={"app": "named", "hours": 1}).json()
    assert ov["governance"]["stopped"] == [
        {"kind": "blocked", "by": "GraniteGuardian", "rule": "impersonation", "requests": 2},
        {"kind": "hil", "by": "PaymentDiversionCheck", "rule": None, "requests": 1}]
    assert sorted((d["decision"], d["rule"], d["count"]) for d in ov["rules_decisions"]) == [
        ("allow", None, 1), ("decline", "more than the balance", 1)]
    assert ov["governance"]["shield_blocks"] == []           # Lifecycle stops are not Shield chain blocks


@pytest.mark.skipif(not shutil.which("node"), reason="runs the page's own script in Node")
def test_a_guardian_stop_names_every_rule_it_refused():
    events = [{"type": "Lifecycle", "level": "router", "name": "R", "phase": "start", "ts": "2026-01-01T00:00:00Z"},
              {"type": "LLMCall", "router": "GuardianGovernance", "verdict": "UNSAFE", "task_type": "guardian_pre:impersonation",
               "ts": "2026-01-01T00:00:01Z"},
              {"type": "LLMCall", "router": "GuardianGovernance", "verdict": "UNSAFE",
               "task_type": "guardian_pre:process_manipulation", "ts": "2026-01-01T00:00:01Z"},
              {"type": "Lifecycle", "level": "router", "name": "R", "phase": "error", "kind": "blocked", "error_type": "Blocked",
               "stopped_by": "GraniteGuardian", "stopped_rule": "impersonation", "ts": "2026-01-01T00:00:02Z"}]
    script = (Path(__file__).parent.parent / "web" / "app.js").read_text() + (
        f"\nconst {{ spans }} = K9.spans({json.dumps(events)});"
        "console.log(JSON.stringify(spans.map(s => K9.howEnded(s, spans))));")
    out = subprocess.run(["node", "-"], input=script, capture_output=True, text=True, check=True).stdout
    assert json.loads(out) == ["Stopped by Guardian: impersonation, process manipulation"]
