# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""Ingest: every application's ``k9x.signals.<app>`` topic into the event store.

The consumer is the framework's own ``K9EventBus.subscribe_async(pattern=...)``: an offset is committed
only after the event is stored or dead-lettered (k9-aif 1.23 delivery), so a crash never skips an
event. An event the store refuses (no type, app or ts) is permanent: dead-lettered to
``<topic>.dlq``, never retried. A redelivered event is ignored by the store (``event_hash``).
"""

from __future__ import annotations

import asyncio
import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from k9_aif_abb.k9_core.messaging.delivery import PermanentMessageError

from signals import settings
from signals.store import EventStore, InvalidEvent

log = logging.getLogger("k9x.signals.ingest")


class Ingest:
    """Stores events from the bus; counts what it did for /api/health."""

    def __init__(self, store: EventStore):
        self.store = store
        self._lock = threading.Lock()
        self.counts = {"stored": 0, "duplicates": 0, "rejected": 0}
        self.last_event_at: Optional[str] = None
        self.running = False
        self.error: Optional[str] = None

    def _count(self, key: str) -> None:
        with self._lock:
            self.counts[key] += 1

    def handle(self, event: Any) -> None:
        """One event from the bus. Raises PermanentMessageError for an event that cannot be stored."""
        try:
            stored = self.store.add(event)
        except InvalidEvent as exc:
            self._count("rejected")
            raise PermanentMessageError(f"not a K9-AIF trace event: {exc}") from exc
        self._count("stored" if stored else "duplicates")
        self.last_event_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    async def handle_async(self, event: Any) -> None:
        await asyncio.to_thread(self.handle, event)

    def status(self) -> Dict[str, Any]:
        with self._lock:
            counts = dict(self.counts)
        return {"enabled": settings.ingest_enabled(), "running": self.running, "error": self.error,
                "pattern": settings.topic_pattern(), "last_event_at": self.last_event_at, **counts}

    async def run(self) -> None:
        """Consume until cancelled; on a broker error wait and connect again."""
        from k9_aif_abb.k9_core.messaging.k9_event_bus import K9EventBus
        while True:
            try:
                bus = K9EventBus(broker_url=settings.broker(), topic="k9x.signals", group_id=settings.group_id())
                self.running, self.error = True, None
                log.info("[ingest] consuming %s from %s", settings.topic_pattern(), settings.broker())
                await bus.subscribe_async(self.handle_async, pattern=settings.topic_pattern())
                self.running = False
                self.error = "consumer stopped"
            except asyncio.CancelledError:
                self.running = False
                raise
            except Exception as exc:
                self.running, self.error = False, str(exc)[:300]
                log.error("[ingest] consumer failed, retrying in 15s: %s", exc)
            await asyncio.sleep(15)


async def retention_loop(store: EventStore) -> None:
    """Once a day, delete events older than SIGNALS_RETENTION_DAYS (0 keeps everything)."""
    while True:
        days = settings.retention_days()
        if days > 0:
            before = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=days)
            try:
                removed = await asyncio.to_thread(store.purge, before)
                log.info("[retention] %d events older than %d days removed", removed, days)
            except Exception as exc:
                log.error("[retention] purge failed (retried tomorrow): %s", exc)
        await asyncio.sleep(24 * 3600)
