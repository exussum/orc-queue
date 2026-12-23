from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from conftest import at, now

from orc_queue import Event, Job, ManualCoordinator, on, schedule

NY = ZoneInfo("America/New_York")


def test_runs_due_jobs_in_slot_order_across_queues_each_at_its_slot(two_queues, freezegun_clock):
    a, b = two_queues
    seen = []

    def record(payload):
        seen.append((payload, now().replace(microsecond=0)))

    with a.coordinator_lock:
        a.add(Job(at(14), None, record, "a-14"))
        b.add(Job(at(13), None, record, "b-13"))
        a.add(Job(at(16), None, record, "a-16"))
    ManualCoordinator(a, b).run_until(at(15), tick=freezegun_clock.move_to)

    assert seen == [("b-13", at(13)), ("a-14", at(14))]
    assert now().replace(microsecond=0) == at(15)
    with a.coordinator_lock:
        assert [job.payload for job in a.jobs()] == ["a-16"]


def test_skips_paused_queues_respawns_crons_and_reports_failures(two_queues, events, freezegun_clock):
    a, b = two_queues
    ran, errors = [], []
    on(events, Event.FAILED, lambda queue, job, error: errors.append(job.payload))

    def boom(payload):
        raise ValueError(payload)

    with a.coordinator_lock:
        a.add(Job(at(13), None, boom, "fails"))
        a.add(schedule("0 * * * *", at(12).tzinfo, lambda ctx: ran.append(ctx), id_template="hourly"))
        b.add(Job(at(13), None, lambda: ran.append("held"), "held"))
        b.pause()
    ManualCoordinator(a, b, context="ctx").run_until(at(14) + timedelta(minutes=30), tick=freezegun_clock.move_to)

    assert errors == ["fails"]
    assert ran == ["ctx", "ctx"]
    with a.coordinator_lock:
        assert [job.id for job in a.jobs()] == ["hourly"] and a.jobs()[0].run_at == at(15)
        assert [job.payload for job in b.jobs()] == ["held"]


def test_manual_running_precedes_each_job(two_queues, events, freezegun_clock):
    a, b = two_queues
    seen = []
    for event in (Event.SUBMITTED, Event.RUNNING, Event.SUCCEEDED):
        on(events, event, lambda queue, job, event=event: seen.append(event))
    with a.coordinator_lock:
        a.add(Job(at(13), None, lambda: seen.append("job")))
    ManualCoordinator(a, b).run_until(at(14), tick=freezegun_clock.move_to)
    assert seen == [Event.SUBMITTED, Event.RUNNING, "job", Event.SUCCEEDED]


@pytest.mark.parametrize(
    "start, first, second",
    [
        # clocks go back: 1:45 EDT (05:45 UTC) is before 1:15 EST (06:15 UTC)
        (at(4), datetime(2026, 11, 1, 1, 45, tzinfo=NY), datetime(2026, 11, 1, 1, 15, fold=1, tzinfo=NY)),
        # clocks go forward: 3:10 EDT (07:10 UTC) is before the skipped 2:30 (07:30 UTC)
        (datetime(2026, 3, 8, 5, tzinfo=timezone.utc), datetime(2026, 3, 8, 3, 10, tzinfo=NY), datetime(2026, 3, 8, 2, 30, tzinfo=NY)),
    ],
    ids=["dst_end", "dst_start"],
)
def test_runs_in_utc_order_across_dst(two_queues, freezegun_clock, start, first, second):
    a, b = two_queues
    seen = []

    def record(payload):
        seen.append(payload)

    freezegun_clock.move_to(start)
    with a.coordinator_lock:
        a.add(Job(first, None, record, "first"))
        b.add(Job(second, None, record, "second"))
    ManualCoordinator(a, b).run_until(start + timedelta(hours=4), tick=freezegun_clock.move_to)
    assert seen == ["first", "second"]
