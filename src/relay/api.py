"""HTTP API, Prometheus metrics and a live dashboard (FastAPI)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from .core import JobSpec, Relay, WorkflowError, migrate


class EnqueueRequest(BaseModel):
    kind: str = Field(min_length=1, max_length=200)
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str = "default"
    priority: int = 0
    max_attempts: int = Field(5, ge=1, le=100)
    timeout_s: float = Field(300, gt=0)
    delay_s: float = Field(0, ge=0)
    idempotency_key: str | None = Field(None, max_length=500)

    def spec(self) -> JobSpec:
        return JobSpec(**self.model_dump())


class WorkflowStep(EnqueueRequest):
    depends_on: list[str] = Field(default_factory=list)

    def spec(self) -> JobSpec:
        return JobSpec(**self.model_dump(exclude={"depends_on"}))


class WorkflowRequest(BaseModel):
    steps: dict[str, WorkflowStep] = Field(min_length=1, max_length=1000)


def create_app(dsn: str) -> FastAPI:
    state: dict[str, Relay] = {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
            await migrate(conn)
        pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
            dsn, min_size=1, max_size=10, open=False
        )
        await pool.open()
        state["relay"] = Relay(pool)
        yield
        await pool.close()

    app = FastAPI(title="Relay", version="0.1.0", lifespan=lifespan)

    def relay() -> Relay:
        return state["relay"]

    @app.post("/jobs", status_code=201)
    async def enqueue(req: EnqueueRequest) -> dict[str, Any]:
        return (await relay().enqueue(req.spec())).to_dict()

    @app.post("/workflows", status_code=201)
    async def workflow(req: WorkflowRequest) -> dict[str, Any]:
        try:
            wf, jobs = await relay().enqueue_workflow(
                {name: (s.spec(), s.depends_on) for name, s in req.steps.items()}
            )
        except WorkflowError as e:
            raise HTTPException(422, str(e)) from e
        return {"workflow_id": str(wf), "jobs": {k: j.to_dict() for k, j in jobs.items()}}

    @app.get("/jobs/{job_id}")
    async def get_job(job_id: int) -> dict[str, Any]:
        job = await relay().get(job_id)
        if job is None:
            raise HTTPException(404, "job not found")
        return job.to_dict()

    @app.get("/jobs")
    async def list_jobs(
        status: str | None = None, queue: str | None = None, limit: int = Query(50, ge=1, le=500)
    ) -> list[dict[str, Any]]:
        return [j.to_dict() for j in await relay().list(status, queue, limit)]

    @app.post("/jobs/{job_id}/cancel")
    async def cancel(job_id: int) -> dict[str, bool]:
        if not await relay().cancel(job_id):
            raise HTTPException(409, "only waiting or queued jobs can be cancelled")
        return {"cancelled": True}

    @app.post("/jobs/{job_id}/retry")
    async def retry(job_id: int) -> dict[str, bool]:
        if not await relay().retry_dead(job_id):
            raise HTTPException(409, "only dead jobs can be retried")
        return {"requeued": True}

    @app.get("/stats")
    async def stats() -> dict[str, Any]:
        return await relay().stats()

    @app.get("/stats/throughput")
    async def throughput(
        minutes: int = Query(15, ge=1, le=1440), bucket_s: int = Query(30, ge=5, le=3600)
    ) -> list[dict[str, Any]]:
        return await relay().throughput(minutes, bucket_s)

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> str:
        s = await relay().stats()
        lines = ["# HELP relay_jobs Jobs by queue and status.", "# TYPE relay_jobs gauge"]
        for queue, by_status in s["queues"].items():
            for status, n in by_status.items():
                lines.append(f'relay_jobs{{queue="{queue}",status="{status}"}} {n}')
        lines += [
            "# HELP relay_oldest_ready_age_seconds Age of the oldest runnable job.",
            "# TYPE relay_oldest_ready_age_seconds gauge",
            f"relay_oldest_ready_age_seconds {s['oldest_ready_age_s'] or 0}",
        ]
        return "\n".join(lines) + "\n"

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        async with relay().pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.get("/", response_class=HTMLResponse)
    async def dashboard() -> str:
        return resources.files("relay").joinpath("static/dashboard.html").read_text("utf-8")

    return app
