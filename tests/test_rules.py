import pytest

from meridian import analyzer, rules
from tests.test_analyzer import db, event  # noqa: F401 (db is a fixture)


def kinds(second, **changes):
    previous = analyzer.next_state(None, event(0, speed_kmh=40, battery_pct=80))
    return [k for k, _ in rules.check(previous, event(second, **changes))]


def test_normal_driving_raises_nothing():
    assert kinds(2, speed_kmh=48, battery_pct=79.9, lat=12.9702) == []


@pytest.mark.parametrize(
    "changes, kind",
    [
        ({"speed_kmh": 190}, "speed_jump"),
        ({"battery_pct": 55}, "level_drop"),
        ({"lat": 13.0}, "teleport"),
    ],
)
def test_each_rule(changes, kind):
    assert kinds(2, **{"speed_kmh": 40, "battery_pct": 80, **changes}) == [kind]


def test_slow_changes_are_not_flagged():
    # The same differences spread over an hour are ordinary.
    assert kinds(3600, speed_kmh=120, battery_pct=40, lat=13.0) == []


def test_missing_readings_are_skipped():
    assert kinds(2, speed_kmh=None, battery_pct=None, lat=None, lon=None) == []


@pytest.mark.integration
def test_alerts_are_stored_once(db):  # noqa: F811
    batch = [event(0), event(2, battery_pct=20)]
    analyzer.analyze(db, batch)
    analyzer.analyze(db, batch)
    rows = db.execute("SELECT kind, detail FROM alerts").fetchall()
    assert rows == [("level_drop", "battery 80% → 20%")]


@pytest.mark.integration
def test_silence_is_flagged_once_and_cleared_by_new_data(db):  # noqa: F811
    analyzer.analyze(db, [event(0)])
    assert analyzer.flag_stale(db, 60) == 0
    db.execute("UPDATE vehicle_state SET updated_at = now() - interval '2 minutes'")
    assert analyzer.flag_stale(db, 60) == 1
    assert analyzer.flag_stale(db, 60) == 0
    analyzer.analyze(db, [event(300)])
    assert db.execute("SELECT stale FROM vehicle_state").fetchone() == (False,)
