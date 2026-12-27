import asyncio
from collections import Counter

import pytest

from relay import JobSpec, PermanentError, Relay, Worker, WorkflowError


async def run_until(worker: Worker, cond, timeout: float = 15.0) -> None:
    task = asyncio.create_task(worker.run())
    try:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while not await cond():
            if loop.time() > end:
                raise AssertionError("condition not reached in time")
            await asyncio.sleep(0.02)
    finally:
        worker.stop()
        await task


async def all_finished(relay: Relay) -> bool:
    jobs = await relay.list(limit=100_000)
    return all(j.status in ("succeeded", "dead", "cancelled") for j in jobs)


# ------------------------------------------------------------------ basics
async def test_enqueue_claim_complete(relay: Relay):
    job = await relay.enqueue(JobSpec("email", {"to": "a@example.com"}))
    assert job.status == "queued"
    [claimed] = await relay.claim(["default"], "w1", 10, lease_s=30)
    assert claimed.id == job.id and claimed.attempts == 1 and claimed.status == "running"
    assert await relay.complete(claimed, {"sent": True})
    done = await relay.get(job.id)
    assert done and done.status == "succeeded" and done.result == {"sent": True}


async def test_priority_then_fifo_order(relay: Relay):
    low = await relay.enqueue(JobSpec("t", priority=0))
    high = await relay.enqueue(JobSpec("t", priority=10))
    low2 = await relay.enqueue(JobSpec("t", priority=0))
    claimed = await relay.claim(["default"], "w", 3, 30)
    assert [j.id for j in claimed] == [high.id, low.id, low2.id]


async def test_delayed_jobs_wait_for_run_at(relay: Relay):
    await relay.enqueue(JobSpec("t", delay_s=60))
    assert await relay.claim(["default"], "w", 10, 30) == []


async def test_queues_are_isolated(relay: Relay):
    await relay.enqueue(JobSpec("t", queue="emails"))
    assert await relay.claim(["default"], "w", 10, 30) == []
    assert len(await relay.claim(["emails"], "w", 10, 30)) == 1


async def test_idempotency_key_dedupes_enqueue(relay: Relay):
    a = await relay.enqueue(JobSpec("charge", {"amount": 5}, idempotency_key="order-42"))
    b = await relay.enqueue(JobSpec("charge", {"amount": 5}, idempotency_key="order-42"))
    assert a.id == b.id
    assert len(await relay.list()) == 1


async def test_transactional_enqueue_rolls_back_with_the_business_write(relay: Relay):
    class Boom(Exception):
        pass

    with pytest.raises(Boom):
        async with relay.pool.connection() as conn, conn.transaction():
            await relay.enqueue(JobSpec("welcome_email"), conn=conn)
            raise Boom  # e.g. the user insert failed
    assert await relay.list() == []


# ---------------------------------------------------- concurrency safety
async def test_many_workers_never_run_a_job_twice(relay: Relay):
    n = 600
    for i in range(0, n, 100):
        async with relay.pool.connection() as conn, conn.transaction():
            for j in range(i, i + 100):
                await relay.enqueue(JobSpec("work", {"n": j}), conn=conn)

    async def handler(job):
        async with relay.pool.connection() as conn:
            await conn.execute(
                "INSERT INTO processed (job_id, attempt) VALUES (%s, %s)", (job.id, job.attempts)
            )
        await asyncio.sleep(0)

    workers = [Worker(relay, {"work": handler}, concurrency=8, poll_s=0.05) for _ in range(6)]
    tasks = [asyncio.create_task(w.run()) for w in workers]
    try:
        for _ in range(750):
            stats = await relay.stats()
            if stats["queues"]["default"].get("succeeded") == n:
                break
            await asyncio.sleep(0.02)
    finally:
        for w in workers:
            w.stop()
        await asyncio.gather(*tasks)
    async with relay.pool.connection() as conn:
        rows = await (await conn.execute("SELECT job_id FROM processed")).fetchall()
    counts = Counter(r[0] for r in rows)
    assert len(counts) == n, "every job ran"
    assert max(counts.values()) == 1, "no job ran twice"
    assert sum(w.stats.claimed for w in workers) == n
    assert sum(1 for w in workers if w.stats.claimed) > 1, "work was spread across workers"


# ---------------------------------------------------- retries and failure
async def test_retries_with_backoff_then_succeeds(relay: Relay):
    job = await relay.enqueue(JobSpec("flaky", max_attempts=5))
    calls = []

    async def flaky(j):
        calls.append(j.attempts)
        if j.attempts < 3:
            raise ConnectionError("upstream 503")
        return "ok"

    w = Worker(relay, {"flaky": flaky}, poll_s=0.02)
    await run_until(w, lambda: all_finished(relay))
    done = await relay.get(job.id)
    assert done and done.status == "succeeded" and done.attempts == 3
    assert calls == [1, 2, 3]
    assert w.stats.retried == 2


async def test_exhausted_attempts_go_to_the_dead_letter_state(relay: Relay):
    job = await relay.enqueue(JobSpec("broken", max_attempts=2))

    def broken(_j):
        raise ValueError("bad input")

    await run_until(Worker(relay, {"broken": broken}, poll_s=0.02), lambda: all_finished(relay))
    dead = await relay.get(job.id)
    assert dead and dead.status == "dead" and dead.attempts == 2
    assert "ValueError: bad input" in (dead.last_error or "")
    assert await relay.retry_dead(job.id)
    replay = await relay.get(job.id)
    assert replay and replay.status == "queued" and replay.attempts == 0


async def test_permanent_error_skips_retries(relay: Relay):
    job = await relay.enqueue(JobSpec("validate", max_attempts=10))

    def handler(_j):
        raise PermanentError("invalid email address")

    await run_until(Worker(relay, {"validate": handler}, poll_s=0.02), lambda: all_finished(relay))
    dead = await relay.get(job.id)
    assert dead and dead.status == "dead" and dead.attempts == 1


async def test_handler_timeout_counts_as_a_failed_attempt(relay: Relay):
    job = await relay.enqueue(JobSpec("slow", timeout_s=0.05, max_attempts=1))

    async def slow(_j):
        await asyncio.sleep(5)

    await run_until(Worker(relay, {"slow": slow}, poll_s=0.02), lambda: all_finished(relay))
    dead = await relay.get(job.id)
    assert dead and dead.status == "dead" and "timed out" in (dead.last_error or "")


# ------------------------------------------------- crash recovery, fencing
async def test_crashed_worker_lease_expires_and_job_is_retried(relay: Relay):
    job = await relay.enqueue(JobSpec("work"))
    [zombie_claim] = await relay.claim(["default"], "crashed-worker", 1, lease_s=0.05)
    await asyncio.sleep(0.15)  # the worker died without completing
    assert await relay.reap_expired() == 1

    [fresh] = await relay.claim(["default"], "healthy-worker", 1, lease_s=30)
    assert fresh.id == job.id and fresh.attempts == 2
    assert await relay.complete(fresh, "from healthy worker")

    # The zombie wakes up and tries to report; the fencing token rejects it.
    assert not await relay.complete(zombie_claim, "from zombie")
    assert await relay.fail(zombie_claim, "late failure") is None
    final = await relay.get(job.id)
    assert final and final.status == "succeeded" and final.result == "from healthy worker"


async def test_heartbeats_keep_a_long_job_leased(relay: Relay):
    job = await relay.enqueue(JobSpec("long"))
    reaped = []

    async def long(_j):
        for _ in range(6):
            await asyncio.sleep(0.1)
            reaped.append(await relay.reap_expired())
        return "done"

    await run_until(
        Worker(relay, {"long": long}, lease_s=0.3, poll_s=0.02), lambda: all_finished(relay)
    )
    assert sum(reaped) == 0
    done = await relay.get(job.id)
    assert done and done.status == "succeeded" and done.attempts == 1


# -------------------------------------------------------------- workflows
async def test_diamond_workflow_runs_in_dependency_order(relay: Relay):
    order: list[str] = []

    async def step(job):
        order.append(job.payload["name"])

    _, jobs = await relay.enqueue_workflow(
        {
            "fetch": (JobSpec("step", {"name": "fetch"}), []),
            "resize": (JobSpec("step", {"name": "resize"}), ["fetch"]),
            "transcribe": (JobSpec("step", {"name": "transcribe"}), ["fetch"]),
            "publish": (JobSpec("step", {"name": "publish"}), ["resize", "transcribe"]),
        }
    )
    assert jobs["publish"].status == "waiting" and jobs["publish"].pending_deps == 2
    await run_until(
        Worker(relay, {"step": step}, concurrency=4, poll_s=0.02), lambda: all_finished(relay)
    )
    assert order[0] == "fetch" and order[-1] == "publish"
    assert sorted(order[1:3]) == ["resize", "transcribe"]


async def test_failed_step_cancels_everything_downstream(relay: Relay):
    def step(job):
        if job.payload["name"] == "b":
            raise PermanentError("b failed")

    _, jobs = await relay.enqueue_workflow(
        {
            "a": (JobSpec("step", {"name": "a"}), []),
            "b": (JobSpec("step", {"name": "b"}), ["a"]),
            "c": (JobSpec("step", {"name": "c"}), ["b"]),
            "d": (JobSpec("step", {"name": "d"}), ["c"]),
            "side": (JobSpec("step", {"name": "side"}), ["a"]),
        }
    )
    await run_until(Worker(relay, {"step": step}, poll_s=0.02), lambda: all_finished(relay))
    status = {k: (await relay.get(j.id)).status for k, j in jobs.items()}  # type: ignore[union-attr]
    assert status == {
        "a": "succeeded",
        "b": "dead",
        "c": "cancelled",
        "d": "cancelled",
        "side": "succeeded",
    }


async def test_workflow_cycles_and_unknown_steps_are_rejected(relay: Relay):
    with pytest.raises(WorkflowError, match="cycle"):
        await relay.enqueue_workflow({"a": (JobSpec("x"), ["b"]), "b": (JobSpec("x"), ["a"])})
    with pytest.raises(WorkflowError, match="unknown"):
        await relay.enqueue_workflow({"a": (JobSpec("x"), ["ghost"])})
    assert await relay.list() == []


async def test_cancel_only_affects_jobs_not_yet_started(relay: Relay):
    queued = await relay.enqueue(JobSpec("t"))
    running = await relay.enqueue(JobSpec("t"))
    await relay.claim(["default"], "w", 1, 30)  # claims `queued` (lower id)
    assert not await relay.cancel(queued.id)
    assert await relay.cancel(running.id)
