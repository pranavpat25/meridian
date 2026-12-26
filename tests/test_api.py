import pytest
from fastapi.testclient import TestClient

from meridian import api, providers
from meridian.migrate import migrate
from tests.test_agent import ZephyrVehicle, lines, park

HEADERS = {"X-Meridian": "1"}


@pytest.fixture
def client(empty_db, monkeypatch):
    migrate(empty_db)
    monkeypatch.setattr(api, "get_provider", providers.FakeProvider)
    app = api.create_app()
    app.dependency_overrides[api.database] = lambda: empty_db
    return TestClient(app)


@pytest.mark.parametrize(
    "path", ["/api/quarantine/x/propose", "/api/proposals/1/approve",
             "/api/proposals/1/reject"]
)
def test_changes_need_the_dashboard_header(path):
    assert TestClient(api.create_app()).post(path).status_code == 403


def test_unknown_host_is_refused():
    response = TestClient(api.create_app()).get(
        "/api/proposals", headers={"host": "evil.example"}
    )
    assert response.status_code == 400


@pytest.mark.integration
def test_propose_approve_through_the_api(client, empty_db):
    park(empty_db, lines(ZephyrVehicle))
    [summary] = client.get("/api/quarantine").json()
    assert (summary["oem"], summary["pending"]) == ("zephyr", 90)
    assert len(summary["samples"]) == 3

    url = "/api/quarantine/zephyr/propose"
    proposal_id = client.post(url, headers=HEADERS).json()["id"]
    [proposal] = client.get("/api/proposals").json()
    assert proposal["report"]["passed"] and "fake" in proposal["provider"]

    url = f"/api/proposals/{proposal_id}/approve"
    assert client.post(url, headers=HEADERS).json() == {"mapping_version": 1}
    assert client.post(url, headers=HEADERS).status_code == 409


@pytest.mark.integration
def test_asking_about_an_oem_with_nothing_parked(client):
    response = client.post("/api/quarantine/none/propose", headers=HEADERS)
    assert response.status_code == 409
    assert "nothing is quarantined" in response.json()["detail"]
