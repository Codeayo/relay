"""Relay's job lifecycle, expressed as small SQL transactions.

    waiting --deps done--> queued --claim--> running --ok--> succeeded
                             ^                 |  \\
                             |   retry with    |   \\--lease expired (reaper)--> queued
                             +---- backoff ----+
                                               |--attempts exhausted--> dead
                                                    (dependents -> cancelled)

Delivery is at-least-once. A crashed worker's job comes back after its
lease expires. ``attempts`` doubles as a fencing token: completing or failing
a job requires the attempt number you claimed, so a "zombie" worker that wakes
up after its lease was reassigned cannot overwrite the new attempt's outcome.
"""

from __future__ import annotations

import builtins
import random
import uuid
from dataclasses import dataclass
from datetime import datetime
from importlib import resources
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

TERMINAL = ("succeeded", "dead", "cancelled")


@dataclass(frozen=True)
class Job:
    id: int
    queue: str
    kind: str
    payload: dict[str, Any]
    status: str
    priority: int
    attempts: int
    max_attempts: int
    timeout_s: float
    run_at: datetime
    lease_until: datetime | None
    worker_id: str | None
    idempotency_key: str | None
    workflow_id: uuid.UUID | None
    pending_deps: int
    result: Any
    last_error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    @staticmethod
    def from_row(row: dict[str, Any]) -> Job:
        return Job(**row)

    def to_dict(self) -> dict[str, Any]:
        out = dict(self.__dict__)
        for k, v in out.items():
            if isinstance(v, datetime):
                out[k] = v.isoformat()
            elif isinstance(v, uuid.UUID):
                out[k] = str(v)
        return out


@dataclass(frozen=True)
class JobSpec:
    kind: str
    payload: dict[str, Any] | None = None
    queue: str = "default"
    priority: int = 0
    max_attempts: int = 5
    timeout_s: float = 300.0
    delay_s: float = 0.0
    idempotency_key: str | None = None


class WorkflowError(ValueError):
    pass


def backoff_seconds(
    attempt: int, base: float = 1.0, cap: float = 600.0, rng: random.Random | None = None
) -> float:
    """Exponential backoff with full jitter (AWS architecture blog, 2015)."""
    r = rng or random
    return r.uniform(0, min(cap, base * 2 ** (attempt - 1)))


async def migrate(conn: AsyncConnection[Any]) -> None:
    sql = resources.files("relay").joinpath("schema.sql").read_text(encoding="utf-8")
    async with conn.transaction():
        # Serialise concurrent migrations from several processes starting at once.
        await conn.execute("SELECT pg_advisory_xact_lock(7262521)")
        await conn.execute(sql)


_INSERT = """
INSERT INTO relay_jobs (queue, kind, payload, status, priority, max_attempts, timeout_s,
                        run_at, idempotency_key, workflow_id, pending_deps)
VALUES (%(queue)s, %(kind)s, %(payload)s, %(status)s, %(priority)s, %(max_attempts)s,
        %(timeout_s)s, now() + make_interval(secs => %(delay_s)s), %(idem)s,
        %(workflow_id)s, %(pending_deps)s)
ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING *
"""


class Relay:
    """Producer and admin API. Workers live in ``relay.worker``."""

    def __init__(
        self,
        pool: AsyncConnectionPool[AsyncConnection[Any]],
        backoff_base: float = 1.0,
        backoff_cap: float = 600.0,
    ) -> None:
        self.pool = pool
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap

    # ---------------------------------------------------------------- enqueue
    async def enqueue(self, spec: JobSpec, conn: AsyncConnection[Any] | None = None) -> Job:
        """Add a job. Pass ``conn`` to enqueue inside your own transaction.

        Enqueuing in the caller's transaction is the transactional-outbox
        pattern: the job exists if and only if the business write committed.
        """
        if conn is not None:
            return await self._enqueue(conn, spec, "queued", None, 0)
        async with self.pool.connection() as c, c.transaction():
            return await self._enqueue(c, spec, "queued", None, 0)

    async def _enqueue(
        self,
        conn: AsyncConnection[Any],
        spec: JobSpec,
        status: str,
        workflow_id: uuid.UUID | None,
        pending_deps: int,
    ) -> Job:
        params = {
            "queue": spec.queue,
            "kind": spec.kind,
            "payload": Jsonb(spec.payload or {}),
            "status": status,
            "priority": spec.priority,
            "max_attempts": spec.max_attempts,
            "timeout_s": spec.timeout_s,
            "delay_s": spec.delay_s,
            "idem": spec.idempotency_key,
            "workflow_id": workflow_id,
            "pending_deps": pending_deps,
        }
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_INSERT, params)
            row = await cur.fetchone()
            if row is None:  # idempotency key already used: return the original
                await cur.execute(
                    "SELECT * FROM relay_jobs WHERE queue = %s AND idempotency_key = %s",
                    (spec.queue, spec.idempotency_key),
                )
                row = await cur.fetchone()
                assert row is not None
            return Job.from_row(row)

    async def enqueue_workflow(
        self, steps: dict[str, tuple[JobSpec, list[str]]]
    ) -> tuple[uuid.UUID, dict[str, Job]]:
        """Enqueue a DAG atomically. ``steps`` maps name -> (spec, names it depends on)."""
        order = _topological_order({k: deps for k, (_, deps) in steps.items()})
        workflow_id = uuid.uuid4()
        created: dict[str, Job] = {}
        async with self.pool.connection() as conn, conn.transaction():
            for name in order:
                spec, deps = steps[name][0], sorted(set(steps[name][1]))
                status = "waiting" if deps else "queued"
                job = await self._enqueue(conn, spec, status, workflow_id, len(deps))
                created[name] = job
                for d in deps:
                    await conn.execute(
                        "INSERT INTO relay_job_deps (job_id, depends_on) VALUES (%s, %s)",
                        (job.id, created[d].id),
                    )
        return workflow_id, created

    # -------------------------------------------------------------- worker side
    async def claim(
        self, queues: list[str], worker_id: str, limit: int, lease_s: float
    ) -> list[Job]:
        """Atomically take up to ``limit`` runnable jobs.

        ``FOR UPDATE SKIP LOCKED`` lets many workers dequeue concurrently
        without blocking on, or double-claiming, the same rows.
        """
        sql = """
        WITH next AS (
            SELECT id FROM relay_jobs
            WHERE status = 'queued' AND queue = ANY(%(queues)s) AND run_at <= now()
            ORDER BY priority DESC, run_at, id
            FOR UPDATE SKIP LOCKED
            LIMIT %(limit)s
        )
        UPDATE relay_jobs j
           SET status = 'running', attempts = j.attempts + 1, worker_id = %(worker)s,
               lease_until = now() + make_interval(secs => %(lease)s),
               started_at = now()
          FROM next WHERE j.id = next.id
        RETURNING j.*
        """
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                sql, {"queues": queues, "limit": limit, "worker": worker_id, "lease": lease_s}
            )
            rows = await cur.fetchall()
        return sorted((Job.from_row(r) for r in rows), key=lambda j: (-j.priority, j.id))

    async def heartbeat(self, worker_id: str, job_ids: list[int], lease_s: float) -> int:
        if not job_ids:
            return 0
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                """UPDATE relay_jobs SET lease_until = now() + make_interval(secs => %s)
                   WHERE id = ANY(%s) AND worker_id = %s AND status = 'running'""",
                (lease_s, job_ids, worker_id),
            )
            return cur.rowcount

    async def complete(self, job: Job, result: Any = None) -> bool:
        """Mark succeeded and release dependents. False if our lease was lost."""
        async with self.pool.connection() as conn, conn.transaction():
            cur = await conn.execute(
                """UPDATE relay_jobs
                      SET status = 'succeeded', result = %s, finished_at = now(),
                          lease_until = NULL, last_error = NULL
                    WHERE id = %s AND status = 'running' AND attempts = %s""",
                (Jsonb(result), job.id, job.attempts),
            )
            if cur.rowcount != 1:
                return False
            await conn.execute(
                """UPDATE relay_jobs j
                      SET pending_deps = j.pending_deps - 1,
                          status = CASE WHEN j.pending_deps = 1 THEN 'queued' ELSE j.status END
                     FROM relay_job_deps d
                    WHERE d.depends_on = %s AND j.id = d.job_id AND j.status = 'waiting'""",
                (job.id,),
            )
            return True

    async def fail(self, job: Job, error: str, retryable: bool = True) -> str | None:
        """Record a failed attempt. Returns the new status, or None if fenced off."""
        dead = not retryable or job.attempts >= job.max_attempts
        delay = 0.0 if dead else backoff_seconds(job.attempts, self.backoff_base, self.backoff_cap)
        async with self.pool.connection() as conn, conn.transaction():
            cur = await conn.execute(
                """UPDATE relay_jobs
                      SET status = %(status)s, last_error = %(error)s, lease_until = NULL,
                          worker_id = NULL,
                          run_at = now() + make_interval(secs => %(delay)s),
                          finished_at = CASE WHEN %(dead)s THEN now() END
                    WHERE id = %(id)s AND status = 'running' AND attempts = %(attempts)s""",
                {
                    "status": "dead" if dead else "queued",
                    "error": error[:4000],
                    "delay": delay,
                    "dead": dead,
                    "id": job.id,
                    "attempts": job.attempts,
                },
            )
            if cur.rowcount != 1:
                return None
            if dead:
                await _cancel_descendants(conn, job.id, f"upstream job {job.id} died")
            return "dead" if dead else "queued"

    async def reap_expired(self) -> int:
        """Return jobs whose worker vanished (lease expired) to the queue."""
        async with self.pool.connection() as conn, conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """UPDATE relay_jobs
                          SET status = CASE WHEN attempts >= max_attempts
                                            THEN 'dead' ELSE 'queued' END,
                              finished_at = CASE WHEN attempts >= max_attempts
                                                 THEN now() END,
                              worker_id = NULL, lease_until = NULL, run_at = now(),
                              last_error = 'lease expired (worker crashed or stalled)'
                        WHERE id IN (SELECT id FROM relay_jobs
                                     WHERE status = 'running' AND lease_until < now()
                                     FOR UPDATE SKIP LOCKED)
                    RETURNING id, status"""
                )
                rows = await cur.fetchall()
            for r in rows:
                if r["status"] == "dead":
                    await _cancel_descendants(conn, r["id"], f"upstream job {r['id']} died")
        return len(rows)

    # ------------------------------------------------------------------- admin
    async def get(self, job_id: int) -> Job | None:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM relay_jobs WHERE id = %s", (job_id,))
            row = await cur.fetchone()
        return Job.from_row(row) if row else None

    async def list(
        self, status: str | None = None, queue: str | None = None, limit: int = 50
    ) -> list[Job]:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """SELECT * FROM relay_jobs
                    WHERE (%(status)s::text IS NULL OR status = %(status)s)
                      AND (%(queue)s::text IS NULL OR queue = %(queue)s)
                    ORDER BY id DESC LIMIT %(limit)s""",
                {"status": status, "queue": queue, "limit": limit},
            )
            return [Job.from_row(r) for r in await cur.fetchall()]

    async def cancel(self, job_id: int) -> bool:
        async with self.pool.connection() as conn, conn.transaction():
            cur = await conn.execute(
                """UPDATE relay_jobs SET status = 'cancelled', finished_at = now()
                    WHERE id = %s AND status IN ('waiting', 'queued')""",
                (job_id,),
            )
            if cur.rowcount:
                await _cancel_descendants(conn, job_id, f"upstream job {job_id} cancelled")
            return cur.rowcount == 1

    async def retry_dead(self, job_id: int) -> bool:
        """Give a dead job a fresh set of attempts (manual replay from the DLQ)."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                """UPDATE relay_jobs
                      SET status = 'queued', attempts = 0, run_at = now(), finished_at = NULL
                    WHERE id = %s AND status = 'dead'""",
                (job_id,),
            )
            return cur.rowcount == 1

    async def stats(self) -> dict[str, Any]:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT queue, status, count(*) AS n FROM relay_jobs GROUP BY 1, 2 ORDER BY 1, 2"
            )
            counts = await cur.fetchall()
            await cur.execute(
                """SELECT count(*) FILTER (WHERE status = 'succeeded') AS succeeded_1m,
                          count(*) FILTER (WHERE status = 'dead') AS dead_1m,
                          percentile_cont(0.5) WITHIN GROUP (
                              ORDER BY extract(epoch FROM finished_at - created_at))
                              FILTER (WHERE status = 'succeeded') AS p50_latency_s,
                          percentile_cont(0.95) WITHIN GROUP (
                              ORDER BY extract(epoch FROM finished_at - created_at))
                              FILTER (WHERE status = 'succeeded') AS p95_latency_s
                     FROM relay_jobs WHERE finished_at > now() - interval '1 minute'"""
            )
            recent = await cur.fetchone()
            await cur.execute(
                """SELECT extract(epoch FROM now() - min(run_at))::float8 AS oldest_ready_s
                     FROM relay_jobs WHERE status = 'queued' AND run_at <= now()"""
            )
            lag = await cur.fetchone()
        queues: dict[str, dict[str, int]] = {}
        for r in counts:
            queues.setdefault(r["queue"], {})[r["status"]] = r["n"]
        return {
            "queues": queues,
            "last_minute": recent,
            "oldest_ready_age_s": (lag or {}).get("oldest_ready_s"),
        }

    async def throughput(
        self, minutes: int = 15, bucket_s: int = 30
    ) -> builtins.list[dict[str, Any]]:
        """Finished jobs per time bucket, with empty buckets included (no gaps)."""
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """WITH buckets AS (
                       SELECT generate_series(
                           date_bin(make_interval(secs => %(b)s),
                                    now() - make_interval(mins => %(m)s),
                                    timestamptz '2000-01-01'),
                           now(), make_interval(secs => %(b)s)) AS t
                   )
                   SELECT b.t,
                          count(j.id) FILTER (WHERE j.status = 'succeeded') AS succeeded,
                          count(j.id) FILTER (WHERE j.status = 'dead') AS dead
                     FROM buckets b
                     LEFT JOIN relay_jobs j
                       ON j.finished_at >= b.t
                      AND j.finished_at < b.t + make_interval(secs => %(b)s)
                    GROUP BY b.t ORDER BY b.t""",
                {"m": minutes, "b": bucket_s},
            )
            rows = await cur.fetchall()
        return [
            {"t": r["t"].isoformat(), "succeeded": r["succeeded"], "dead": r["dead"]} for r in rows
        ]


async def _cancel_descendants(conn: AsyncConnection[Any], job_id: int, reason: str) -> None:
    await conn.execute(
        """WITH RECURSIVE down(id) AS (
               SELECT job_id FROM relay_job_deps WHERE depends_on = %s
               UNION
               SELECT d.job_id FROM relay_job_deps d JOIN down ON d.depends_on = down.id
           )
           UPDATE relay_jobs SET status = 'cancelled', finished_at = now(), last_error = %s
            WHERE id IN (SELECT id FROM down) AND status IN ('waiting', 'queued')""",
        (job_id, reason),
    )


def _topological_order(graph: dict[str, list[str]]) -> list[str]:
    """Kahn's algorithm; raises WorkflowError on unknown deps or cycles."""
    for name, deps in graph.items():
        for d in deps:
            if d not in graph:
                raise WorkflowError(f"step {name!r} depends on unknown step {d!r}")
    indegree = {k: len(set(v)) for k, v in graph.items()}
    children: dict[str, list[str]] = {k: [] for k in graph}
    for k, deps in graph.items():
        for d in set(deps):
            children[d].append(k)
    ready = sorted(k for k, n in indegree.items() if n == 0)
    order: list[str] = []
    while ready:
        k = ready.pop(0)
        order.append(k)
        for c in sorted(children[k]):
            indegree[c] -= 1
            if indegree[c] == 0:
                ready.append(c)
    if len(order) != len(graph):
        cyclic = sorted(k for k, n in indegree.items() if n > 0)
        raise WorkflowError(f"workflow has a cycle among {cyclic}")
    return order
