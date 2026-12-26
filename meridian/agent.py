"""The mapping agent: propose from quarantined samples, test, await a person."""

from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb

from meridian.mappings import MappingSpec
from meridian.proposal_tests import test_spec

MAX_TEST_SAMPLES = 200


class ProposalError(Exception):
    """Shown to the person who asked."""


def pending_samples(conn, oem: str) -> list[tuple[bytes, datetime]]:
    """The newest pending payloads, oldest first so movement checks work."""
    rows = conn.execute(
        "SELECT payload, received_at FROM quarantine "
        "WHERE status = 'pending' AND oem = %s ORDER BY id DESC LIMIT %s",
        (oem, MAX_TEST_SAMPLES),
    ).fetchall()
    return [(bytes(payload), received_at) for payload, received_at in reversed(rows)]


def create_proposal(conn: psycopg.Connection, oem: str, provider) -> int:
    samples = pending_samples(conn, oem)
    if not samples:
        raise ProposalError(f"nothing is quarantined for {oem}")
    texts = [raw.decode(errors="replace") for raw, _ in samples]
    try:
        spec = MappingSpec.model_validate(provider.propose(texts))
    except Exception as error:  # an invalid proposal is a normal outcome
        raise ProposalError(f"{provider.name} gave no usable mapping: {error}")
    report = test_spec(spec, oem, samples)
    return conn.execute(
        "INSERT INTO proposals (oem, spec, report, provider) "
        "VALUES (%s, %s, %s, %s) RETURNING id",
        (oem, Jsonb(spec.model_dump(exclude_none=True)), Jsonb(report), provider.name),
    ).fetchone()[0]


def lock_pending(conn, proposal_id: int):
    row = conn.execute(
        "SELECT oem, spec, report FROM proposals "
        "WHERE id = %s AND status = 'pending' FOR UPDATE",
        (proposal_id,),
    ).fetchone()
    if not row:
        raise ProposalError("no pending proposal with that id")
    return row


def approve(conn: psycopg.Connection, proposal_id: int) -> int:
    """Turn a proposal into the OEM's next mapping version."""
    with conn.transaction():
        oem, spec, report = lock_pending(conn, proposal_id)
        if not report["passed"]:
            raise ProposalError("the proposal failed its tests; reject it")
        version = conn.execute(
            "INSERT INTO mappings (oem, version, spec) "
            "SELECT %(oem)s, coalesce(max(version), 0) + 1, %(spec)s "
            "FROM mappings WHERE oem = %(oem)s RETURNING version",
            {"oem": oem, "spec": Jsonb(spec)},
        ).fetchone()[0]
        conn.execute(
            "UPDATE proposals SET status = 'approved', decided_at = now(), "
            "mapping_version = %s WHERE id = %s",
            (version, proposal_id),
        )
    return version


def reject(conn: psycopg.Connection, proposal_id: int) -> None:
    with conn.transaction():
        lock_pending(conn, proposal_id)
        conn.execute(
            "UPDATE proposals SET status = 'rejected', decided_at = now() "
            "WHERE id = %s",
            (proposal_id,),
        )
