import psycopg
import pytest
from psycopg import sql

from meridian.canonical import CanonicalEvent
from meridian.migrate import migrate
from tests.test_canonical import event_data

pytestmark = pytest.mark.integration


def test_applies_once(empty_db):
    assert migrate(empty_db) == [
        "001_canonical_events.sql",
        "002_mappings.sql",
        "003_quarantine.sql",
        "004_proposals.sql",
        "005_vehicle_state.sql",
        "006_postgis.sql",
        "007_geofences_alerts.sql",
        "008_stale.sql",
        "009_vehicle_history_index.sql",
    ]
    assert migrate(empty_db) == []


def test_failed_migration_leaves_nothing(empty_db, tmp_path):
    (tmp_path / "001_bad.sql").write_text("CREATE TABLE half (x int); SELECT 1/0;")
    with pytest.raises(psycopg.errors.DivisionByZero):
        migrate(empty_db, tmp_path)
    assert empty_db.execute("SELECT to_regclass('half')").fetchone()[0] is None
    assert empty_db.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 0


def test_table_is_a_hypertable(empty_db):
    migrate(empty_db)
    rows = empty_db.execute(
        "SELECT hypertable_name FROM timescaledb_information.hypertables"
    ).fetchall()
    assert rows == [("canonical_events",)]


def test_columns_match_model(empty_db):
    migrate(empty_db)
    columns = dict(
        empty_db.execute(
            "SELECT column_name, is_nullable = 'YES' "
            "FROM information_schema.columns WHERE table_name = 'canonical_events'"
        ).fetchall()
    )
    # A column is nullable exactly when the model field has a default of None.
    fields = {
        name: not field.is_required()
        for name, field in CanonicalEvent.model_fields.items()
    }
    assert columns == fields


def test_same_event_is_stored_once(empty_db):
    migrate(empty_db)
    row = CanonicalEvent(**event_data()).model_dump()
    insert = sql.SQL(
        "INSERT INTO canonical_events ({}) VALUES ({}) ON CONFLICT DO NOTHING"
    ).format(
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(map(sql.Placeholder, row)),
    )
    assert empty_db.execute(insert, row).rowcount == 1
    assert empty_db.execute(insert, row).rowcount == 0
    count = empty_db.execute("SELECT count(*) FROM canonical_events").fetchone()[0]
    assert count == 1
