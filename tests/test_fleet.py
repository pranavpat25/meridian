import io
import random
import urllib.error

import pytest

from simulators import fleet
from simulators.voltra import Vehicle


class Choose:
    """A random source that always injects the given fault."""

    def __init__(self, fault):
        self.fault = fault

    def random(self):
        return 0.0

    def choice(self, options):
        return self.fault


def test_no_faults_by_default():
    assert fleet.inject(["a", "b"], [], random.Random(1), 0.0) == ["a", "b"]


def test_duplicates_and_corrupt_copies_keep_the_original():
    assert fleet.inject(["abcd"], [], Choose("duplicate"), 1) == ["abcd", "abcd"]
    assert fleet.inject(["abcd"], [], Choose("corrupt"), 1) == ["abcd", "ab"]


def test_late_payloads_arrive_on_the_next_tick():
    held = []
    assert fleet.inject(["a"], held, Choose("late"), 1) == []
    assert fleet.inject(["b"], held, random.Random(1), 0.0) == ["b", "a"]
    assert held == []


def test_fuel_glitch_drops_the_level():
    vehicle = Vehicle(1, 1)
    before = vehicle.battery_pct
    fleet.glitch(vehicle, Choose("fuel"))
    assert vehicle.battery_pct == pytest.approx(before - 25)


def responses(monkeypatch, *outcomes):
    calls = []

    def urlopen(url, data, timeout):
        calls.append(data)
        outcome = outcomes[len(calls) - 1]
        if outcome != 202:
            raise urllib.error.HTTPError(url, outcome, "no", {}, None)
        return io.BytesIO()

    monkeypatch.setattr(fleet.urllib.request, "urlopen", urlopen)
    return calls


def test_post_retries_the_whole_batch_until_accepted(monkeypatch):
    calls = responses(monkeypatch, 503, 503, 202)
    fleet.post("http://x", ["a", "b"], sleep=lambda _: None)
    assert calls == [b"a\nb"] * 3


@pytest.mark.parametrize("outcomes, attempts", [((400,), 5), ((503, 503), 2)])
def test_post_gives_up_loudly(monkeypatch, outcomes, attempts):
    calls = responses(monkeypatch, *outcomes)
    with pytest.raises(urllib.error.HTTPError):
        fleet.post("http://x", ["a"], attempts=attempts, sleep=lambda _: None)
    assert len(calls) == len(outcomes)
