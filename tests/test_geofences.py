import pytest
from fastapi.testclient import TestClient

from meridian import analyzer, api
from meridian.analyzer import crossings
from tests.test_analyzer import db, event  # noqa: F401 (db is a fixture)

HEADERS = {"X-Meridian": "1"}
DEPOT = {"name": "Depot", "lat": 12.0, "lon": 77.0, "radius_m": 500}
INSIDE = {"lat": 12.001, "lon": 77.0}
OUTSIDE = {"lat": 12.02, "lon": 77.0}


def test_crossings_ignore_deleted_zones():
    assert crossings([1, 2], [3], {1: "a", 3: "c"}) == [
        ("geofence_enter", "entered c", "3"),
        ("geofence_exit", "left a", "1"),
    ]


@pytest.fixture
def client(db):  # noqa: F811
    app = api.create_app()
    app.dependency_overrides[api.database] = lambda: db
    return TestClient(app)


def kinds(client):
    return [(a["kind"], a["detail"]) for a in reversed(client.get("/api/alerts").json())]


@pytest.mark.integration
def test_entering_and_leaving_raise_one_alert_each(client, db):  # noqa: F811
    assert client.post("/api/geofences", json=DEPOT, headers=HEADERS).status_code == 201
    # 2 km in 200 s: slow enough not to count as a teleport.
    events = [event(0, **OUTSIDE), event(200, **INSIDE), event(210, **INSIDE),
              event(220, lat=None, lon=None), event(420, **OUTSIDE)]
    for one in events:
        analyzer.analyze(db, [one])
    analyzer.analyze(db, events)  # redelivery
    assert kinds(client) == [
        ("geofence_enter", "entered Depot"),
        ("geofence_exit", "left Depot"),
    ]


@pytest.mark.integration
def test_first_position_inside_is_not_an_entry(client, db):  # noqa: F811
    client.post("/api/geofences", json=DEPOT, headers=HEADERS)
    analyzer.analyze(db, [event(0, **INSIDE)])
    assert kinds(client) == []


@pytest.mark.integration
def test_a_zone_drawn_around_a_vehicle_is_not_an_entry(client, db):  # noqa: F811
    analyzer.analyze(db, [event(0, **INSIDE), event(0, vehicle_id="v2", **OUTSIDE)])
    client.post("/api/geofences", json=DEPOT, headers=HEADERS)
    analyzer.analyze(db, [event(5, **INSIDE)])
    assert kinds(client) == []

    # Leaving it still counts, and so does really driving into the new zone.
    analyzer.analyze(db, [event(205, **OUTSIDE)])
    analyzer.analyze(db, [event(200, vehicle_id="v2", **INSIDE)])
    assert kinds(client) == [
        ("geofence_exit", "left Depot"),
        ("geofence_enter", "entered Depot"),
    ]


@pytest.mark.integration
def test_create_list_and_delete(client):
    zone_id = client.post("/api/geofences", json=DEPOT, headers=HEADERS).json()["id"]
    assert client.post("/api/geofences", json=DEPOT, headers=HEADERS).status_code == 409
    [zone] = client.get("/api/geofences").json()
    assert zone["name"] == "Depot" and zone["area"]["type"] == "Polygon"
    url = f"/api/geofences/{zone_id}"
    assert client.delete(url).status_code == 403
    assert client.delete(url, headers=HEADERS).status_code == 200
    assert client.delete(url, headers=HEADERS).status_code == 404


@pytest.mark.parametrize("changes", [{"radius_m": 1}, {"name": ""}, {"lat": 100}])
def test_bad_zones_are_refused(changes):
    app = api.create_app()
    app.dependency_overrides[api.database] = lambda: None
    response = TestClient(app).post(
        "/api/geofences", json={**DEPOT, **changes}, headers=HEADERS
    )
    assert response.status_code == 422
