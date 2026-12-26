from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from meridian import agent, baseline, providers, quarantine
from meridian.mappings import MappingSpec
from meridian.migrate import migrate
from meridian.proposal_tests import test_spec as run_spec
from simulators.mystery import DuneVehicle, ZephyrVehicle
from simulators.voltra import encode, simulate
from tests.test_normalizer import FakePublisher, RawMessage

START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
LATER = START + timedelta(hours=1)


def lines(vehicle_class, ticks=30):
    return [encode(p) for p in simulate(3, ticks, 5, 1, START, vehicle_class)]


def samples(vehicle_class):
    return [(line.encode(), LATER) for line in lines(vehicle_class)]


@pytest.mark.parametrize("cls", [ZephyrVehicle, DuneVehicle])
def test_fake_provider_reads_the_demo_formats(cls):
    spec = MappingSpec.model_validate(providers.FakeProvider().propose(lines(cls)))
    report = run_spec(spec, "x", samples(cls))
    assert report["passed"], report["checks"]
    assert report["parse_rate"] == 1


@pytest.mark.parametrize(
    "target, check_name",
    [("speed_kmh", "speed agrees with GPS"),
     ("odometer_km", "odometer agrees with GPS")],
)
def test_a_missed_unit_conversion_is_caught(target, check_name):
    spec = providers.FakeProvider().propose(lines(ZephyrVehicle))
    del spec["fields"][target]["unit"]
    report = run_spec(MappingSpec.model_validate(spec), "x", samples(ZephyrVehicle))
    failed = [c["name"] for c in report["checks"] if not c["ok"]]
    assert check_name in failed and not report["passed"]


def test_wrong_path_fails_on_parse_rate():
    spec = providers.FakeProvider().propose(lines(ZephyrVehicle))
    spec["fields"]["lat"]["path"] = "gps.nope"
    report = run_spec(MappingSpec.model_validate(spec), "x", samples(ZephyrVehicle))
    assert report["parse_rate"] == 0 and not report["passed"] and report["errors"]


def test_baseline_maps_obvious_names_only():
    spec = baseline.propose(['{"latitude": 1, "gps": {"lon": 2}, "xq": 3}'])
    assert spec["fields"]["lat"] == {"path": "latitude"}
    assert spec["fields"]["lon"] == {"path": "gps.lon"}
    assert set(spec["fields"]) == {"lat", "lon"}


def test_baseline_cannot_name_headerless_csv():
    assert baseline.propose(["1,2,3"])["fields"] == {}


def test_provider_is_fake_without_a_key(monkeypatch):
    monkeypatch.delenv("MERIDIAN_ANTHROPIC_API_KEY", raising=False)
    assert isinstance(providers.get_provider(), providers.FakeProvider)
    monkeypatch.setenv("MERIDIAN_ANTHROPIC_API_KEY", "not-a-real-key")
    assert isinstance(providers.get_provider(), providers.ClaudeProvider)


class FakeClient:
    """Stands in for the Anthropic client; records the request."""

    def __init__(self, stop_reason="end_turn", output=None):
        response = SimpleNamespace(stop_reason=stop_reason, parsed_output=output)
        self.requests = []
        parse = lambda **kwargs: self.requests.append(kwargs) or response
        self.beta = SimpleNamespace(messages=SimpleNamespace(parse=parse))


def test_claude_provider_converts_the_reply_to_a_spec():
    reply = providers.Proposal(
        format="json",
        columns=None,
        fields=[
            {"target": "ts", "path": "t", "unit": None,
             "time_format": "epoch_s", "percent_of": None}
        ],
    )
    client = FakeClient(output=reply)
    spec = providers.ClaudeProvider(client).propose(["x" * 5000] * 50)
    assert spec["fields"] == {"ts": {"path": "t", "time_format": "epoch_s"}}
    [request] = client.requests
    assert request["model"] == providers.MODEL
    assert len(request["messages"][0]["content"]) < 10 * 2001 + 40


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_claude_provider_refuses_an_incomplete_reply(stop_reason):
    with pytest.raises(RuntimeError, match=stop_reason):
        providers.ClaudeProvider(FakeClient(stop_reason)).propose(["{}"])


@pytest.fixture
def db(empty_db):
    migrate(empty_db)
    return empty_db


def park(conn, payloads):
    headers = [("oem", b"zephyr"), ("received_at", LATER.isoformat().encode())]
    quarantine.store(
        conn,
        [RawMessage(p.encode(), headers, offset=i) for i, p in enumerate(payloads)],
    )


@pytest.mark.integration
def test_quarantine_to_approval_to_replay(db):
    park(db, lines(ZephyrVehicle))
    proposal = agent.create_proposal(db, "zephyr", providers.FakeProvider())

    # Nothing changes until a person approves.
    assert quarantine.replay(db, FakePublisher(), "canon") == 0
    assert agent.approve(db, proposal) == 1

    publisher = FakePublisher()
    assert quarantine.replay(db, publisher, "canon") == 90
    assert len(publisher.published) == 90
    with pytest.raises(agent.ProposalError, match="no pending"):
        agent.approve(db, proposal)


@pytest.mark.integration
def test_rejected_or_failing_proposals_add_no_mapping(db):
    park(db, lines(ZephyrVehicle))
    good = providers.FakeProvider().propose(lines(ZephyrVehicle))
    bad = {**good, "fields": {**good["fields"], "speed_kmh": {"path": "velocity_mph"}}}
    wrong = SimpleNamespace(name="wrong", propose=lambda _: bad)

    failing = agent.create_proposal(db, "zephyr", wrong)
    with pytest.raises(agent.ProposalError, match="failed its tests"):
        agent.approve(db, failing)
    agent.reject(db, failing)
    assert db.execute("SELECT count(*) FROM mappings").fetchone()[0] == 0


@pytest.mark.integration
def test_no_samples_or_unusable_answer_is_an_error(db):
    with pytest.raises(agent.ProposalError, match="nothing is quarantined"):
        agent.create_proposal(db, "zephyr", providers.FakeProvider())
    park(db, ["garbage"])
    with pytest.raises(agent.ProposalError, match="no usable mapping"):
        agent.create_proposal(db, "zephyr", providers.FakeProvider())
