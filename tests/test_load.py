from datetime import datetime, timedelta, timezone

import pytest

from load.common import event
from load.run import is_sustained
from meridian.mappings import MappingSpec, apply_mapping, seed_rows
from simulators.voltra import Vehicle

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
PASSING = {"target": 1000, "achieved": 990, "failures": 0, "sent": 100,
           "stored": 100, "drain_s": 1.0, "p99_ms": 400}


def test_load_events_are_readable_and_keep_sub_second_times():
    [spec] = [s for oem, _, s in seed_rows() if oem == "voltra"]
    spec = MappingSpec.model_validate(spec)
    times = [NOW, NOW + timedelta(milliseconds=100)]
    events = [
        apply_mapping(spec, 1, "voltra", event(Vehicle(1, 0), "x", i, ts).encode(), ts)
        for i, ts in enumerate(times)
    ]
    assert [e.ts for e in events] == times


def test_a_step_that_meets_every_limit_is_sustained():
    assert is_sustained(PASSING)


@pytest.mark.parametrize(
    "change",
    [{"achieved": 900}, {"failures": 1}, {"stored": 99}, {"drain_s": 9.6},
     {"p99_ms": 8426}],
)
def test_missing_any_one_limit_is_not_sustained(change):
    assert not is_sustained({**PASSING, **change})
