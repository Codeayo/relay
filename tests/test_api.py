import httpx
import pytest

from relay import JobSpec
from relay.api import create_app


@pytest.fixture
async def client(dsn, pool):  # `pool` resets the schema
    app = create_app(dsn)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://relay") as c:
            yield c


async def test_enqueue_get_list_cancel(client):
    r = await client.post("/jobs", json={"kind": "email", "payload": {"to": "x"}})
    assert r.status_code == 201
    job = r.json()
    assert (await client.get(f"/jobs/{job['id']}")).json()["status"] == "queued"
    assert len((await client.get("/jobs?status=queued")).json()) == 1
    assert (await client.post(f"/jobs/{job['id']}/cancel")).status_code == 200
    assert (await client.post(f"/jobs/{job['id']}/cancel")).status_code == 409
    assert (await client.get("/jobs/999999")).status_code == 404


async def test_validation_errors_are_422(client):
    assert (await client.post("/jobs", json={"kind": ""})).status_code == 422
    assert (await client.post("/jobs", json={"kind": "x", "max_attempts": 0})).status_code == 422


async def test_workflow_endpoint_and_cycle_detection(client):
    ok = await client.post(
        "/workflows", json={"steps": {"a": {"kind": "x"}, "b": {"kind": "x", "depends_on": ["a"]}}}
    )
    assert ok.status_code == 201
    assert ok.json()["jobs"]["b"]["status"] == "waiting"
    bad = await client.post(
        "/workflows",
        json={
            "steps": {
                "a": {"kind": "x", "depends_on": ["b"]},
                "b": {"kind": "x", "depends_on": ["a"]},
            }
        },
    )
    assert bad.status_code == 422 and "cycle" in bad.json()["detail"]


async def test_stats_metrics_health_dashboard(client):
    await client.post("/jobs", json={"kind": "x", "queue": "media"})
    stats = (await client.get("/stats")).json()
    assert stats["queues"]["media"]["queued"] == 1
    metrics = (await client.get("/metrics")).text
    assert 'relay_jobs{queue="media",status="queued"} 1' in metrics
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    assert "<title>Relay dashboard</title>" in (await client.get("/")).text


async def test_throughput_series_has_no_gaps(client, relay):
    job = await relay.enqueue(JobSpec("x"))
    [claimed] = await relay.claim(["default"], "w", 1, 30)
    await relay.complete(claimed)
    series = (await client.get("/stats/throughput?minutes=5&bucket_s=30")).json()
    assert 10 <= len(series) <= 12
    assert sum(b["succeeded"] for b in series) == 1
    assert series[-1]["succeeded"] == 1 or series[-2]["succeeded"] == 1
    assert job.id
