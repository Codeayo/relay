"""Tests run against a real PostgreSQL.

CI provides one through ``RELAY_TEST_DSN`` (a service container). Locally,
with no DSN set, an embedded PostgreSQL is started via ``pgserver``.
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from collections.abc import AsyncIterator, Iterator

import pytest
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relay import Relay, migrate

if sys.platform == "win32":
    # psycopg's async driver needs the selector event loop on Windows.
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest.fixture(scope="session")
def dsn() -> Iterator[str]:
    env = os.environ.get("RELAY_TEST_DSN")
    if env:
        yield env
        return
    import pgserver  # type: ignore[import-untyped]

    srv = pgserver.get_server(tempfile.mkdtemp(prefix="relay-pg-"), cleanup_mode="stop")
    yield srv.get_uri()
    srv.cleanup()


@pytest.fixture
async def pool(dsn: str) -> AsyncIterator[AsyncConnectionPool[AsyncConnection]]:
    async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute(
            "DROP TABLE IF EXISTS relay_job_deps, relay_jobs, relay_schedules, processed CASCADE"
        )
        await migrate(conn)
        await conn.execute(
            "CREATE TABLE processed (job_id bigint, attempt int, worker text, "
            "at timestamptz DEFAULT clock_timestamp())"
        )
    p = AsyncConnectionPool(dsn, min_size=2, max_size=20, open=False)
    await p.open()
    yield p
    await p.close()


@pytest.fixture
async def relay(pool: AsyncConnectionPool[AsyncConnection]) -> Relay:
    return Relay(pool, backoff_base=0.01, backoff_cap=0.05)
