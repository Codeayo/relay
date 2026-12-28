"""Run the Relay dashboard with live demo traffic until stopped.

One process runs everything (embedded Postgres via pgserver, the API, a worker
and a traffic generator), so stopping it stops it all. Postgres data lives in
``.demo-pg/`` and is reused on the next start.

    python scripts/dashboard_demo.py [--port 8088]
"""

from __future__ import annotations

import argparse
import asyncio
import random
import sys
from pathlib import Path
from typing import Any

import pgserver
import uvicorn
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relay import JobSpec
from relay.api import create_app
from relay.cli import _demo_handler
from relay.core import Job, Relay, migrate
from relay.scheduler import run_maintenance
from relay.worker import Worker

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

DATA_DIR = Path(__file__).resolve().parent.parent / ".demo-pg"


async def _invoice(job: Job) -> dict[str, Any]:
    await asyncio.sleep(0.3)
    raise RuntimeError(f"payment gateway timeout for invoice {job.payload.get('invoice')}")


async def _traffic(relay: Relay) -> None:
    while True:
        if random.random() < 0.01:
            await relay.enqueue_workflow(
                {
                    "fetch": (JobSpec("demo", {"step": "fetch", "sleep": 2}, queue="media"), []),
                    "transcribe": (
                        JobSpec("demo", {"step": "transcribe", "sleep": 20}, queue="media"),
                        ["fetch"],
                    ),
                    "publish": (
                        JobSpec("demo", {"step": "publish"}, queue="media"),
                        ["transcribe"],
                    ),
                }
            )
        r = random.random()
        if r < 0.55:
            spec = JobSpec("demo", {"sleep": random.uniform(0.2, 1.5)})
        elif r < 0.8:
            spec = JobSpec(
                "demo", {"sleep": random.uniform(0.5, 3), "to": "user@example.com"}, queue="emails"
            )
        elif r < 0.92:
            spec = JobSpec("demo", {"sleep": random.uniform(1, 6)}, queue="media")
        elif r < 0.97:
            spec = JobSpec("demo", {"fail_until": 1})
        else:
            spec = JobSpec("send_invoice", {"invoice": random.randint(1000, 9999)}, max_attempts=2)
        await relay.enqueue(spec)
        await asyncio.sleep(random.uniform(0.1, 0.5))


async def main(port: int) -> None:
    DATA_DIR.mkdir(exist_ok=True)
    srv = pgserver.get_server(str(DATA_DIR), cleanup_mode=None)
    dsn = srv.get_uri()
    async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
        await migrate(conn)
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        dsn, min_size=1, max_size=12, open=False
    )
    await pool.open()
    relay = Relay(pool)
    worker = Worker(
        relay,
        {"demo": _demo_handler, "send_invoice": _invoice},
        queues=["default", "emails", "media"],
        concurrency=6,
        dsn=dsn,
    )
    server = uvicorn.Server(uvicorn.Config(create_app(dsn), host="127.0.0.1", port=port))
    stop = asyncio.Event()
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(run_maintenance(relay, stop=stop)),
        asyncio.create_task(_traffic(relay)),
    ]
    print(f"Relay dashboard: http://127.0.0.1:{port}/", flush=True)
    try:
        await server.serve()
    finally:
        stop.set()
        worker.stop()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await pool.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8088)
    asyncio.run(main(ap.parse_args().port))
