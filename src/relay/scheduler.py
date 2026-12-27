"""Cron schedules and the lease reaper.

Any number of scheduler processes can run. Each due schedule row is locked
with ``FOR UPDATE SKIP LOCKED`` and its job is enqueued with the idempotency
key ``cron:<name>:<fire time>``, so a firing happens exactly once even when
several schedulers race or one crashes mid-tick.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime
from typing import Any

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .core import JobSpec, Relay
from .cron import Cron

log = logging.getLogger("relay.scheduler")


async def upsert_schedule(
    relay: Relay,
    name: str,
    cron: str,
    kind: str,
    payload: dict[str, Any] | None = None,
    queue: str = "default",
    now: datetime | None = None,
) -> datetime:
    first = Cron.parse(cron).next_after(now or datetime.now(UTC))
    async with relay.pool.connection() as conn:
        await conn.execute(
            """INSERT INTO relay_schedules (name, cron, queue, kind, payload, next_run_at)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (name) DO UPDATE
                  SET cron = EXCLUDED.cron, queue = EXCLUDED.queue, kind = EXCLUDED.kind,
                      payload = EXCLUDED.payload, next_run_at = EXCLUDED.next_run_at,
                      enabled = true""",
            (name, cron, queue, kind, Jsonb(payload or {}), first),
        )
    return first


async def fire_due(relay: Relay, now: datetime | None = None) -> int:
    """Enqueue one job per due schedule. Missed runs are not replayed (no storms)."""
    now = now or datetime.now(UTC)
    fired = 0
    async with relay.pool.connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """SELECT * FROM relay_schedules
                    WHERE enabled AND next_run_at <= %s
                    FOR UPDATE SKIP LOCKED""",
                (now,),
            )
            due = await cur.fetchall()
        for s in due:
            fire_at: datetime = s["next_run_at"]
            await relay.enqueue(
                JobSpec(
                    kind=s["kind"],
                    queue=s["queue"],
                    payload={**s["payload"], "scheduled_for": fire_at.isoformat()},
                    idempotency_key=f"cron:{s['name']}:{fire_at.isoformat()}",
                ),
                conn=conn,
            )
            nxt = Cron.parse(s["cron"]).next_after(max(fire_at, now))
            await conn.execute(
                "UPDATE relay_schedules SET next_run_at = %s WHERE name = %s", (nxt, s["name"])
            )
            fired += 1
    return fired


async def run_maintenance(
    relay: Relay, interval_s: float = 5.0, stop: asyncio.Event | None = None
) -> None:
    """Fire cron schedules and reap expired leases until ``stop`` is set."""
    stop = stop or asyncio.Event()
    while not stop.is_set():
        try:
            fired = await fire_due(relay)
            reaped = await relay.reap_expired()
            if fired or reaped:
                log.info("fired %d schedules, requeued %d expired jobs", fired, reaped)
        except Exception:
            log.exception("maintenance tick failed")
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), interval_s)
