"""Example: a short-video pipeline as a Relay workflow.

    fetch_footage --> transcribe ----+
                 \\-> make_thumbnail -+--> render --> publish

Run against any PostgreSQL:

    RELAY_DSN=postgresql://localhost/relay python examples/video_pipeline.py

Step handlers here just sleep and print. In a real pipeline each one would
call Whisper, FFmpeg or an upload API. The point is what Relay supplies:
ordering, retries with backoff, crash recovery and one place to see status.
"""

from __future__ import annotations

import asyncio
import os
import random
import sys

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relay import Job, JobSpec, Relay, Worker, migrate

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


async def step(job: Job) -> dict[str, str]:
    name = job.payload["step"]
    await asyncio.sleep(random.uniform(0.1, 0.4))
    if name == "publish" and job.attempts == 1:
        raise ConnectionError("upload API returned 503")  # retried automatically
    print(f"  {name:<15} done (attempt {job.attempts})")
    return {"step": name}


async def main() -> None:
    dsn = os.environ.get("RELAY_DSN", "postgresql://localhost/relay")
    async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
        await migrate(conn)
    async with AsyncConnectionPool(dsn, open=False) as pool:
        relay = Relay(pool, backoff_base=0.5)

        def spec(name: str) -> JobSpec:
            return JobSpec("video_step", {"step": name, "video": "bir-tawil"}, queue="video")

        wf, jobs = await relay.enqueue_workflow(
            {
                "fetch_footage": (spec("fetch_footage"), []),
                "transcribe": (spec("transcribe"), ["fetch_footage"]),
                "make_thumbnail": (spec("make_thumbnail"), ["fetch_footage"]),
                "render": (spec("render"), ["transcribe", "make_thumbnail"]),
                "publish": (spec("publish"), ["render"]),
            }
        )
        print(f"workflow {wf} enqueued ({len(jobs)} steps)")
        worker = Worker(relay, {"video_step": step}, queues=["video"], poll_s=0.1)
        run = asyncio.create_task(worker.run())
        last = jobs["publish"].id
        while (j := await relay.get(last)) and j.status not in ("succeeded", "dead"):
            await asyncio.sleep(0.1)
        worker.stop()
        await run
        print(f"publish finished: {j.status if j else '?'}")


if __name__ == "__main__":
    asyncio.run(main())
