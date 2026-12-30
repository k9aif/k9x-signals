# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""K9X Signals web API and UI.

Read-only: Signals shows what applications built on K9-AIF did; it never acts on them. Everything but
/api/health, the sign-in page and its assets needs a login from .env (the admin, or the optional
read-only viewer; both see the same views in this release).

    GET /api/apps?hours=                applications with events (with hours: requests by status)
    GET /api/overview?app=&hours=24     counts for one application over a period
    GET /api/traces?app=&hours=&status= recent requests, newest first
    GET /api/search?q=                  requests by id, whole or part
    GET /api/trace/{trace_id}           every event of one request, in order
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import re
import logging
import os
from pathlib import Path
from typing import Optional
from urllib.parse import quote

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel

from signals import auth, settings
from signals.ingest import Ingest, retention_loop
from signals.store import STATUS_ORDER, EventStore, SqlEventStore, window

log = logging.getLogger("k9x.signals")
WEB = Path(__file__).resolve().parent.parent / "web"
SCRIPT_HEADER = "X-Signals-Client"
NO_STORE = {"Cache-Control": "no-store", "Vary": "Cookie"}
MAX_HOURS = 24 * 90

_state = {"store": None, "ingest": None}


def store() -> EventStore:
    if _state["store"] is None:
        _state["store"] = SqlEventStore(settings.db_url(), settings.db_schema())
        _state["ingest"] = Ingest(_state["store"])
    return _state["store"]


def ingest() -> Ingest:
    store()
    return _state["ingest"]


@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    tasks = []
    s = store()
    if settings.ingest_enabled():
        tasks.append(asyncio.create_task(ingest().run()))
    tasks.append(asyncio.create_task(retention_loop(s)))
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title="K9X Signals", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
_basic = HTTPBasic(auto_error=False)


def _client(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def current_user(request: Request, basic: Optional[HTTPBasicCredentials] = Depends(_basic)) -> Optional[str]:
    if not settings.accounts():
        raise HTTPException(503, "Set SIGNALS_PASSWORD in .env to enable the UI")
    user = auth.verify(request.cookies.get(auth.COOKIE))
    if user:
        return user
    if basic is not None and request.headers.get(SCRIPT_HEADER):
        addr = _client(request)
        if auth.locked(addr):
            raise HTTPException(429, "Too many failed sign-ins; try again in a few minutes")
        if auth.check_password(basic.username, basic.password):
            auth.record_success(addr)
            return basic.username
        auth.record_failure(addr)
    return None


def login(user: Optional[str] = Depends(current_user)) -> str:
    if not user:
        raise HTTPException(401, "Sign in required")
    return user


def _hours(hours: float) -> float:
    if not 0 < hours <= MAX_HOURS:
        raise HTTPException(422, f"hours must be between 0 and {MAX_HOURS}")
    return hours


def _framework_version() -> Optional[str]:
    try:
        from importlib.metadata import version
        return version("k9-aif")
    except Exception:
        return None


# ── public ────────────────────────────────────────────────────────────────────
@app.get("/api/health")
def health():
    return {"ok": True, "version": settings.version(), "commit": os.environ.get("SIGNALS_COMMIT", "unknown"),
            "built": os.environ.get("SIGNALS_BUILT", "unknown"), "k9_aif": _framework_version(),
            "ingest": ingest().status()}


@app.get("/api/public")
def public():
    """What the public landing page shows: the demo login (read-only viewer), when it is made public."""
    return {"demo": settings.demo_login(), "version": settings.version()}


# ── read ──────────────────────────────────────────────────────────────────────
@app.get("/api/me")
def me(user: str = Depends(login)):
    return {"user": user, "role": auth.role(user)}


@app.get("/api/apps")
def apps(hours: Optional[float] = None, env: Optional[str] = None, user: str = Depends(login)):
    """Applications with events, their project, team and environments (discovered from the events: each
    application declares them in its own signals: block); with ``hours``, each one's requests in that period."""
    if hours is None:
        return {"apps": store().apps(env=env)}
    since, until = window(_hours(hours))
    return {"apps": store().apps(since, until, env=env)}


def _target(app_name: Optional[str], project: Optional[str]):
    if not app_name and not project:
        raise HTTPException(422, "name an application (app=) or a project (project=)")


@app.get("/api/overview")
def overview(app_name: Optional[str] = Query(None, alias="app"), project: Optional[str] = None,
             env: Optional[str] = None, hours: float = 24, user: str = Depends(login)):
    _target(app_name, project)
    since, until = window(_hours(hours))
    return store().overview(app_name, since, until, project=project, env=env)


@app.get("/api/traces")
def traces(app_name: Optional[str] = Query(None, alias="app"), project: Optional[str] = None,
           env: Optional[str] = None, hours: float = 24, limit: int = 50,
           status: Optional[str] = None, user: str = Depends(login)):
    _target(app_name, project)
    if status and status not in STATUS_ORDER:
        raise HTTPException(422, f"status must be one of {STATUS_ORDER}")
    since, until = window(_hours(hours))
    return {"traces": store().traces(app_name, since, until, limit=limit, status=status,
                                     project=project, env=env)}


@app.get("/api/search")
def search(q: str, limit: int = 50, user: str = Depends(login)):
    """Requests by id, whole or part of it, in every application and all the history kept."""
    text = q.strip()
    if not 3 <= len(text) <= 120:
        raise HTTPException(422, "Type at least 3 characters of the request id" if len(text) < 3
                            else "A request id has at most 120 characters")
    return {"traces": store().search(text, limit=limit)}


@app.get("/api/trace/{trace_id}")
def trace(trace_id: str, user: str = Depends(login)):
    events = store().trace(trace_id)
    if not events:
        raise HTTPException(404, "No events for this trace id")
    return {"trace_id": trace_id, "events": events}


# ── sign in ───────────────────────────────────────────────────────────────────
class SignIn(BaseModel):
    username: str
    password: str


@app.post("/api/login")
def sign_in(body: SignIn, request: Request):
    addr = _client(request)
    wait = auth.locked(addr)
    if wait:
        raise HTTPException(429, f"Too many failed sign-ins. Try again in {int(wait) // 60 + 1} min.")
    if not auth.check_password(body.username.strip(), body.password):
        auth.record_failure(addr)
        raise HTTPException(401, "Wrong username or password")
    auth.record_success(addr)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(auth.COOKIE, auth.issue(body.username.strip()), max_age=auth.TTL_S, httponly=True,
                    samesite="lax", secure=request.headers.get("x-forwarded-proto", request.url.scheme) == "https", path="/")
    return resp


@app.post("/api/logout")
def sign_out():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(auth.COOKIE, path="/")
    return resp


# ── pages ─────────────────────────────────────────────────────────────────────
ASSETS = ("app.css", "app.js", "landing.css", "hero.jpg")
_ASSET_URL = re.compile(r'(/assets/(?:%s))(?=["\')])' % "|".join(re.escape(a) for a in ASSETS))
_asset_tag: Optional[str] = None


def asset_tag() -> str:
    """A hash of the assets' contents: every page links them as ``/assets/<name>?v=<tag>``, so a browser or a
    CDN never pairs a new page with an old script (1.1.0: Cloudflare kept app.js for 4 hours, and the new
    Overview called functions the cached copy did not have, leaving the page blank)."""
    global _asset_tag
    if _asset_tag is None:
        h = hashlib.sha256()
        for name in ASSETS:
            h.update((WEB / name).read_bytes())
        _asset_tag = h.hexdigest()[:12]
    return _asset_tag


def _html(name: str) -> HTMLResponse:
    text = (WEB / name).read_text(encoding="utf-8")
    return HTMLResponse(_ASSET_URL.sub(lambda m: f"{m.group(1)}?v={asset_tag()}", text), headers=NO_STORE)


_OWN_PAGE = re.compile(r"/(app|trace/[^/\\?]+)(\?.*)?")


def own_page(target: Optional[str]) -> str:
    """Where to go after signing in: the page asked for when it is one of this site's own, else the Overview."""
    return target if target and _OWN_PAGE.fullmatch(target) else "/app"


def _page(name: str, user: Optional[str], request: Request):
    if not user:
        asked = quote(request.url.path, safe="/") + (f"?{request.url.query}" if request.url.query else "")
        return RedirectResponse(f"/login?next={quote(asked, safe='')}", status_code=303, headers=NO_STORE)
    return _html(name)


@app.get("/")
def landing():
    """The public landing page: what Signals is, how it works, the demo login."""
    return _html("landing.html")


@app.get("/app")
def overview_page(request: Request, user: Optional[str] = Depends(current_user)):
    return _page("app.html", user, request)


@app.get("/trace/{trace_id}")
def trace_page(trace_id: str, request: Request, user: Optional[str] = Depends(current_user)):
    return _page("trace.html", user, request)


@app.get("/login")
def login_page(next: Optional[str] = None, user: Optional[str] = Depends(current_user)):
    if user:
        return RedirectResponse(own_page(next), status_code=303, headers=NO_STORE)
    return _html("login.html")


@app.get("/assets/{name}")
def asset(name: str, v: Optional[str] = None):
    if name not in ASSETS:
        raise HTTPException(404)
    # A versioned URL never changes content, so it may be kept; an unversioned one is checked every time.
    cache = "public, max-age=31536000, immutable" if v and v == asset_tag() else "no-cache"
    return FileResponse(WEB / name, headers={"Cache-Control": cache})
