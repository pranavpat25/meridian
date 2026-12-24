import psycopg
import pytest
from confluent_kafka import KafkaException
from dotenv import load_dotenv

from scripts import healthcheck

# Nothing listens on port 1, so connections are refused.
UNUSED_PORT = "1"


def fail():
    raise RuntimeError("down")


def test_postgres_check_fails_when_unreachable(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", UNUSED_PORT)
    monkeypatch.setenv("POSTGRES_USER", "x")
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")
    monkeypatch.setenv("POSTGRES_DB", "x")
    with pytest.raises(psycopg.OperationalError):
        healthcheck.check_postgres()


def test_redpanda_check_fails_when_unreachable(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", f"localhost:{UNUSED_PORT}")
    monkeypatch.setattr(healthcheck, "TIMEOUT_SECONDS", 1)
    with pytest.raises(KafkaException):
        healthcheck.check_redpanda()


@pytest.mark.parametrize(
    "postgres, redpanda, exit_code",
    [
        (lambda: "up", lambda: "up", 0),
        (fail, lambda: "up", 1),
        (lambda: "up", fail, 1),
    ],
)
def test_exit_code(monkeypatch, postgres, redpanda, exit_code):
    monkeypatch.setattr(healthcheck, "check_postgres", postgres)
    monkeypatch.setattr(healthcheck, "check_redpanda", redpanda)
    assert healthcheck.main() == exit_code


@pytest.mark.integration
def test_postgres_is_healthy():
    load_dotenv()
    assert "postgis" in healthcheck.check_postgres()


@pytest.mark.integration
def test_redpanda_is_healthy():
    load_dotenv()
    assert healthcheck.check_redpanda() == "produced and consumed one message"
