# Relay

A durable **job queue and workflow engine built on PostgreSQL**. Relay does
background jobs, retries, cron and multi-step pipelines, much like Celery,
Sidekiq or a slim Temporal, with no broker to run beyond the database you
already have.

```python
job = await relay.enqueue(JobSpec("send_receipt", {"order": 42},
                                  idempotency_key="receipt-42"))

await relay.enqueue_workflow({
    "fetch":      (JobSpec("fetch_footage"), []),
    "transcribe": (JobSpec("transcribe"),    ["fetch"]),
    "thumbnail":  (JobSpec("thumbnail"),     ["fetch"]),
    "publish":    (JobSpec("publish"),       ["transcribe", "thumbnail"]),
})
```

![Relay dashboard](docs/dashboard-light.jpg)

<details><summary>Dark mode</summary>

![Relay dashboard, dark mode](docs/dashboard-dark.jpg)
</details>

## Features

- **Concurrent workers, no double-claims**: dequeue with `FOR UPDATE SKIP LOCKED`.
- **At-least-once delivery**: leases and heartbeats; a reaper requeues jobs from crashed workers.
- **Fencing tokens**: a stalled "zombie" worker can't overwrite a newer attempt's result.
- **Retries**: exponential backoff with full jitter, permanent errors and a dead-letter state with replay.
- **Transactional enqueue** (outbox pattern): the job commits only if your business write commits.
- **Idempotency keys**: retried enqueue calls return the original job.
- **DAG workflows**: dependency tracking, a failure cancels downstream steps, cycles are rejected.
- **Cron schedules**: exactly-once firing across any number of schedulers, with no backlog storm after downtime.
- **LISTEN/NOTIFY**: idle workers wake instantly; polling is only a fallback.
- **Ops**: REST API (FastAPI), Prometheus `/metrics` and `/healthz`.
- **Live dashboard**: throughput chart with hover details and a table view, queue backlogs,
  filterable job list, a job detail drawer (timeline, payload, error, retry or cancel),
  an enqueue form, light and dark themes, mobile layout. One dependency-free HTML file.

## Performance

Measured on a laptop with embedded PostgreSQL 16, 20,000 no-op jobs, and 4 workers × 16 slots:

| | rate |
|---|---|
| Enqueue (batched in transactions) | 3,626 jobs/s |
| Claim → run → complete | 2,408 jobs/s |

## Quick start

```bash
pip install -e ".[dev]"
export RELAY_DSN=postgresql://localhost/relay     # or: docker compose up -d db

relay api                       # REST API + dashboard on http://127.0.0.1:8080
relay worker --concurrency 16   # also fires cron schedules and reaps expired leases
curl -X POST localhost:8080/jobs -H 'content-type: application/json' \
     -d '{"kind": "demo", "payload": {"fail_until": 1}}'
python examples/video_pipeline.py
relay bench --jobs 20000
```

Or run everything with `docker compose up`.

### API

| Method | Path | |
|---|---|---|
| `POST` | `/jobs` | enqueue (`kind`, `payload`, `queue`, `priority`, `max_attempts`, `delay_s`, `idempotency_key`) |
| `POST` | `/workflows` | enqueue a DAG: `{"steps": {"name": {"kind": ..., "depends_on": [...]}}}` |
| `GET` | `/jobs`, `/jobs/{id}` | list/filter, inspect |
| `POST` | `/jobs/{id}/cancel`, `/jobs/{id}/retry` | cancel queued jobs, replay dead ones |
| `GET` | `/stats`, `/stats/throughput` | counts, latency, finished jobs per time bucket |
| `GET` | `/metrics`, `/healthz`, `/` | Prometheus, health, dashboard |

## Testing

```bash
pytest -q
```

40 tests, all against a **real PostgreSQL**. Locally that's an embedded
server via `pgserver`; in CI it's a Postgres service container. They cover
concurrent workers never running a job twice, crash recovery with fencing,
heartbeats, transactional rollback, racing cron schedulers, DAG ordering and
failure cascades, and cron edge cases (leap days, day-of-month OR day-of-week).

How it works and the trade-offs: [docs/DESIGN.md](docs/DESIGN.md).

## Layout

| Path | |
|---|---|
| `src/relay/schema.sql` | tables, partial indexes, NOTIFY trigger |
| `src/relay/core.py` | enqueue, claim, complete, fail, reap, workflows |
| `src/relay/worker.py` | async worker: concurrency, heartbeats, timeouts, graceful stop |
| `src/relay/scheduler.py`, `cron.py` | cron parser and exactly-once scheduler |
| `src/relay/api.py` | FastAPI app, metrics, dashboard |

## License

MIT
