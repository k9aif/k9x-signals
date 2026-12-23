# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""Configuration for K9X Signals, all from .env (see .env.example)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, Optional

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

for _k, _v in list(os.environ.items()):          # podman --env-file keeps quotes; dotenv strips them
    if len(_v) >= 2 and _v[0] == _v[-1] and _v[0] in "'\"":
        os.environ[_k] = _v[1:-1]

REPO_URL = "https://github.com/k9aif/k9x-signals"


def env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def version() -> str:
    try:
        return (ROOT / "VERSION").read_text().strip()
    except OSError:
        return "unknown"


def credentials() -> Dict[str, str]:
    """The admin login. No password = UI disabled (health only)."""
    return {"user": env("SIGNALS_USER", "admin"), "password": env("SIGNALS_PASSWORD")}


def viewer_credentials() -> Dict[str, str]:
    """Optional read-only login (SIGNALS_VIEWER_PASSWORD set = enabled)."""
    return {"user": env("SIGNALS_VIEWER_USER", "viewer"), "password": env("SIGNALS_VIEWER_PASSWORD")}


def demo_login() -> Optional[Dict[str, str]]:
    """The read-only login shown on the public landing page, when SIGNALS_DEMO_PUBLIC is on and the viewer
    login is set. Never the admin login."""
    viewer = viewer_credentials()
    if env("SIGNALS_DEMO_PUBLIC", "off").lower() in ("on", "true", "1", "yes") and viewer["password"]:
        return {"user": viewer["user"], "password": viewer["password"]}
    return None


def accounts() -> Dict[str, Dict[str, str]]:
    out: Dict[str, Dict[str, str]] = {}
    viewer = viewer_credentials()
    if viewer["password"]:
        out[viewer["user"]] = {"password": viewer["password"], "role": "viewer"}
    admin = credentials()
    if admin["password"]:
        out[admin["user"]] = {"password": admin["password"], "role": "admin"}
    return out


def db_url() -> str:
    """SIGNALS_DB_URL (PostgreSQL in production), else a SQLite file under runtime/."""
    url = env("SIGNALS_DB_URL")
    if url:
        return url
    path = Path(env("SIGNALS_DB_PATH", str(ROOT / "runtime" / "signals.db")))
    path.parent.mkdir(parents=True, exist_ok=True)
    return f"sqlite:///{path}"


def db_schema() -> str:
    """PostgreSQL schema for the tables (default k9signals); ignored for SQLite."""
    return env("SIGNALS_DB_SCHEMA", "k9signals")


def broker() -> str:
    return env("KAFKA_BROKER", "localhost:9092")


def topic_pattern() -> str:
    """Topics to read: every application's k9x.signals.<app> (framework 1.40.0 KafkaSignalSink)."""
    return env("SIGNALS_TOPIC_PATTERN", r"k9x\.signals\..*")


def group_id() -> str:
    return env("SIGNALS_GROUP_ID", "k9x-signals-ingest")


def ingest_enabled() -> bool:
    """Run the Kafka consumer in this process (off for tests and for a read-only replica)."""
    return env("SIGNALS_INGEST", "on").lower() in ("on", "true", "1", "yes")


def retention_days() -> int:
    """Events older than this are deleted once a day (0 = keep everything)."""
    return int(env("SIGNALS_RETENTION_DAYS", "30"))
