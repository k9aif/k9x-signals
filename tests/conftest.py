# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""Tests run offline: SQLite in a temporary folder, no Kafka consumer, the framework in test mode.

k9-aif 1.41.0 is required (trace sinks; token counts and routing on model calls). Until it is on PyPI, the sibling checkout
``../../k9-aif-framework`` is used when the installed one is older (ecosystem sys.path pattern)."""

import os
import sys
from pathlib import Path

_FRAMEWORK = Path(__file__).resolve().parents[3] / "k9-aif-framework"
try:
    from k9_aif_abb.k9_core.inference.llm_text import LLMText  # noqa: F401  (1.41.0)
except ImportError:
    if _FRAMEWORK.is_dir():
        sys.path.insert(0, str(_FRAMEWORK))

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("K9_ENV", "test")
# Every setting a test depends on is set here, so a local .env (load_dotenv never overrides) cannot leak in.
os.environ["SIGNALS_INGEST"] = "off"
os.environ["SIGNALS_USER"] = "admin"
os.environ["SIGNALS_PASSWORD"] = "test-admin"
os.environ["SIGNALS_VIEWER_USER"] = "viewer"
os.environ["SIGNALS_VIEWER_PASSWORD"] = "test-viewer"
os.environ["SIGNALS_DEMO_PUBLIC"] = "off"
os.environ["SIGNALS_DB_URL"] = ""

import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def _fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGNALS_DB_PATH", str(tmp_path / "signals.db"))
    from signals import api
    api._state.update({"store": None, "ingest": None})
    from k9_aif_abb.k9_factories import reset_all
    reset_all()
    yield
    reset_all()
