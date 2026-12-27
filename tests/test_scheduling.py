import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from relay import Relay
from relay.cron import Cron, CronError
from relay.scheduler import fire_due, upsert_schedule

T0 = datetime(2026, 3, 14, 9, 26, 30, tzinfo=UTC)  # a Saturday


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("* * * * *", datetime(2026, 3, 14, 9, 27, tzinfo=UTC)),
        ("*/15 * * * *", datetime(2026, 3, 14, 9, 30, tzinfo=UTC)),
        ("0 * * * *", datetime(2026, 3, 14, 10, 0, tzinfo=UTC)),
        ("@daily", datetime(2026, 3, 15, 0, 0, tzinfo=UTC)),
        ("30 8 * * 1-5", datetime(2026, 3, 16, 8, 30, tzinfo=UTC)),  # next weekday
        ("0 0 1 * *", datetime(2026, 4, 1, 0, 0, tzinfo=UTC)),
        ("0 12 29 2 *", datetime(2028, 2, 29, 12, 0, tzinfo=UTC)),  # leap day
        ("0 0 13 * 5", datetime(2026, 3, 20, 0, 0, tzinfo=UTC)),  # 13th OR Friday
        ("0 0 * * 7", datetime(2026, 3, 15, 0, 0, tzinfo=UTC)),  # 7 is Sunday too
    ],
)
def test_cron_next_after(expr, expected):
    assert Cron.parse(expr).next_after(T0) == expected


@pytest.mark.parametrize(
    "bad", ["* * * *", "60 * * * *", "*/0 * * * *", "a * * * *", "5-1 * * * *", "0 0 31 2 *"]
)
def test_cron_rejects_invalid_expressions(bad):
    with pytest.raises(CronError):
        Cron.parse(bad).next_after(T0)


async def test_schedule_fires_once_and_advances(relay: Relay):
    first = await upsert_schedule(relay, "digest", "*/5 * * * *", "send_digest", now=T0)
    assert first == datetime(2026, 3, 14, 9, 30, tzinfo=UTC)
    assert await fire_due(relay, now=first) == 1
    assert await fire_due(relay, now=first) == 0  # not due again yet
    [job] = await relay.list()
    assert job.kind == "send_digest" and job.payload["scheduled_for"] == first.isoformat()
    assert await fire_due(relay, now=first + timedelta(minutes=5)) == 1


async def test_racing_schedulers_fire_each_slot_exactly_once(relay: Relay):
    await upsert_schedule(relay, "report", "* * * * *", "report", now=T0)
    due = T0 + timedelta(minutes=1)
    results = await asyncio.gather(*(fire_due(relay, now=due) for _ in range(8)))
    assert sum(results) == 1
    assert len(await relay.list()) == 1


async def test_missed_runs_are_not_replayed_as_a_storm(relay: Relay):
    await upsert_schedule(relay, "tick", "* * * * *", "tick", now=T0)
    much_later = T0 + timedelta(hours=6)
    assert await fire_due(relay, now=much_later) == 1
    assert await fire_due(relay, now=much_later) == 0
