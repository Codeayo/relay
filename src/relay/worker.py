"""Async worker: claims jobs, runs handlers, heartbeats leases, shuts down cleanly."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
import os
import socket
import traceback
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection

from .core import Job, Relay

log = logging.getLogger("relay.worker")

Handler = Callable[[Job], Awaitable[Any] | Any]


class PermanentError(Exception):
    """Raise from a handler to skip remaining retries and dead-letter the job."""


@dataclass
class WorkerStats:
    claimed: int = 0
    succeeded: int = 0
    retried: int = 0
    dead: int = 0
    fenced: int = 0


class Worker:
    def __init__(
        self,
        relay: Relay,
        handlers: dict[str, Handler],
        queues: list[str] | None = None,
        concurrency: int = 8,
        lease_s: float = 30.0,
        poll_s: float = 1.0,
        dsn: str | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.relay = relay
        self.handlers = handlers
        self.queues = queues or ["default"]
        self.concurrency = concurrency
        self.lease_s = lease_s
        self.poll_s = poll_s
        self.dsn = dsn  # enables LISTEN/NOTIFY wakeups when set
        self.id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.stats = WorkerStats()
        self._running: dict[int, asyncio.Task[None]] = {}
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    async def run(self) -> None:
        """Run until ``stop()``; in-flight jobs are allowed to finish."""
        self._tasks = [asyncio.create_task(self._heartbeat_loop())]
        if self.dsn:
            self._tasks.append(asyncio.create_task(self._listen_loop()))
        try:
            while not self._stopping.is_set():
                free = self.concurrency - len(self._running)
                jobs = (
                    await self.relay.claim(self.queues, self.id, free, self.lease_s)
                    if free > 0
                    else []
                )
                for job in jobs:
                    self.stats.claimed += 1
                    task = asyncio.create_task(self._execute(job))
                    self._running[job.id] = task
                    task.add_done_callback(functools.partial(self._on_done, job.id))
                if jobs and len(jobs) == free:
                    continue  # more work may be waiting: claim again immediately
                self._wake.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), self.poll_s)
        finally:
            if self._running:
                await asyncio.gather(*self._running.values(), return_exceptions=True)
            for t in self._tasks:
                t.cancel()
            for t in self._tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await t

    def stop(self) -> None:
        self._stopping.set()
        self._wake.set()

    def _on_done(self, job_id: int, _task: asyncio.Task[None]) -> None:
        self._running.pop(job_id, None)
        self._wake.set()  # a slot freed up

    async def _execute(self, job: Job) -> None:
        handler = self.handlers.get(job.kind)
        try:
            if handler is None:
                raise PermanentError(f"no handler registered for kind {job.kind!r}")
            outcome = handler(job)
            if inspect.isawaitable(outcome):
                result = await asyncio.wait_for(outcome, job.timeout_s)
            else:
                result = outcome
        except Exception as e:
            retryable = not isinstance(e, PermanentError)
            if isinstance(e, asyncio.TimeoutError):
                err = f"timed out after {job.timeout_s}s"
            else:
                err = "".join(traceback.format_exception_only(e)).strip()
            status = await self.relay.fail(job, err, retryable=retryable)
            if status is None:
                self.stats.fenced += 1
            elif status == "dead":
                self.stats.dead += 1
                log.warning("job %s (%s) dead: %s", job.id, job.kind, err)
            else:
                self.stats.retried += 1
            return
        if await self.relay.complete(job, result):
            self.stats.succeeded += 1
        else:
            self.stats.fenced += 1
            log.warning("job %s finished after its lease was taken over; result dropped", job.id)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.lease_s / 3)
            try:
                await self.relay.heartbeat(self.id, list(self._running), self.lease_s)
            except Exception:
                log.exception("heartbeat failed")

    async def _listen_loop(self) -> None:
        assert self.dsn is not None
        while True:
            try:
                conn = await AsyncConnection.connect(self.dsn, autocommit=True)
                async with conn:
                    await conn.execute("LISTEN relay_jobs")
                    async for note in conn.notifies():
                        if note.payload in self.queues:
                            self._wake.set()
            except Exception:
                log.exception("LISTEN connection lost")
                await asyncio.sleep(1)
