"""``relay api | worker | bench | demo``"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time
from typing import Any

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from .core import Job, JobSpec, Relay, migrate
from .scheduler import run_maintenance
from .worker import Worker

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


async def _pool(dsn: str, size: int = 10) -> AsyncConnectionPool[AsyncConnection[Any]]:
    async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
        await migrate(conn)
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        dsn, min_size=1, max_size=size, open=False
    )
    await pool.open()
    return pool


async def _demo_handler(job: Job) -> dict[str, Any]:
    await asyncio.sleep(float(job.payload.get("sleep", 0.05)))
    if job.payload.get("fail_until", 0) >= job.attempts:
        raise RuntimeError(f"simulated failure on attempt {job.attempts}")
    return {"echo": job.payload}


async def _worker(args: argparse.Namespace) -> None:
    pool = await _pool(args.dsn, args.concurrency + 4)
    relay = Relay(pool)
    worker = Worker(
        relay,
        {"demo": _demo_handler, "noop": lambda _j: None},
        queues=args.queues.split(","),
        concurrency=args.concurrency,
        dsn=args.dsn,
    )
    stop = asyncio.Event()
    maint = asyncio.create_task(run_maintenance(relay, stop=stop))
    try:
        await worker.run()
    finally:
        stop.set()
        await maint
        await pool.close()


async def _bench(args: argparse.Namespace) -> None:
    pool = await _pool(args.dsn, args.workers * args.concurrency + 8)
    relay = Relay(pool)
    async with pool.connection() as conn:
        await conn.execute("DELETE FROM relay_jobs WHERE queue = 'bench'")
    t0 = time.perf_counter()
    for start in range(0, args.jobs, 500):
        async with pool.connection() as conn, conn.transaction():
            for i in range(start, min(start + 500, args.jobs)):
                await relay.enqueue(JobSpec("noop", {"i": i}, queue="bench"), conn=conn)
    enq = time.perf_counter() - t0
    workers = [
        Worker(
            relay,
            {"noop": lambda _j: None},
            queues=["bench"],
            concurrency=args.concurrency,
            poll_s=0.05,
        )
        for _ in range(args.workers)
    ]
    t1 = time.perf_counter()
    tasks = [asyncio.create_task(w.run()) for w in workers]
    while sum(w.stats.succeeded for w in workers) < args.jobs:
        await asyncio.sleep(0.05)
    dt = time.perf_counter() - t1
    for w in workers:
        w.stop()
    await asyncio.gather(*tasks)
    await pool.close()
    print(
        f"enqueued {args.jobs} jobs in {enq:.2f}s ({args.jobs / enq:.0f}/s); "
        f"processed in {dt:.2f}s ({args.jobs / dt:.0f} jobs/s) with "
        f"{args.workers} workers x {args.concurrency} slots"
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="relay")
    p.add_argument("--dsn", default=os.environ.get("RELAY_DSN", "postgresql://localhost/relay"))
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("api")
    a.add_argument("--host", default="127.0.0.1")
    a.add_argument("--port", type=int, default=8080)
    w = sub.add_parser("worker")
    w.add_argument("--queues", default="default")
    w.add_argument("--concurrency", type=int, default=8)
    b = sub.add_parser("bench")
    b.add_argument("--jobs", type=int, default=10_000)
    b.add_argument("--workers", type=int, default=4)
    b.add_argument("--concurrency", type=int, default=16)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if args.cmd == "api":
        import uvicorn

        from .api import create_app

        # Serve on asyncio.run() (selector loop on Windows, set above) rather than
        # uvicorn.run(), which forces the Proactor loop psycopg cannot use.
        config = uvicorn.Config(create_app(args.dsn), host=args.host, port=args.port)
        asyncio.run(uvicorn.Server(config).serve())
    elif args.cmd == "worker":
        asyncio.run(_worker(args))
    else:
        asyncio.run(_bench(args))
    return 0


if __name__ == "__main__":
    sys.exit(main())
