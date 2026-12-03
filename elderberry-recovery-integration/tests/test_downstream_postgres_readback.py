import sqlite3

from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.services import downstream_postgres_readback as module


@pytest.fixture
def context(monkeypatch):
    now = datetime.now(timezone.utc)

    request = SimpleNamespace(
        event_id="event-1",
        incident_id="incident-1",
        operation_id="write-1",
    )

    write = SimpleNamespace(
        event_id="event-1",
        incident_id="incident-1",
        operation_id="write-1",
        fencing_operation_id="fencing-1",
        promotion_operation_id="promotion-1",
        cluster_uid="cluster-1",
        primary_instance="primary-1",
        database_target_id="database-1",
    )

    manual = SimpleNamespace(
        operation=SimpleNamespace(
            operation_id="fencing-1"
        ),
        baseline_id="baseline-1",
        confirmed_at=now,
    )

    write_evidence = SimpleNamespace(request=write)

    evidence = {
        "manual_fencing_evidence": manual,
        "postgres_write_evidence": write_evidence,
    }

    baseline = SimpleNamespace(
        recorded_at=(now - timedelta(seconds=5)).isoformat(),
        system_identifier="123456789",
    )

    connection = sqlite3.connect(":memory:")
    connection.execute("""
        CREATE TABLE recovery_postgres_lineage_baselines (
            baseline_id TEXT,
            fencing_target_id TEXT,
            cluster_uid TEXT,
            database_target_id TEXT
        )
    """)
    connection.execute(
        "INSERT INTO recovery_postgres_lineage_baselines "
        "VALUES (?, ?, ?, ?)",
        ("baseline-1", "target-1", "cluster-1", "database-1"),
    )
    connection.commit()

    lock = SimpleNamespace(
        assert_owned=Mock()
    )

    repository = Mock()
    repository.load.return_value = baseline

    monkeypatch.setattr(
        module,
        "PostgresLineageRepository",
        Mock(return_value=repository),
    )

    monkeypatch.setattr(
        module,
        "load_downstream_journal_context",
        Mock(return_value=evidence),
    )

    observation = {
        "event_id": "event-1",
        "incident_id": "incident-1",
        "operation_id": "write-1",
        "observed_operation_id": "write-1",
        "promotion_operation_id": "promotion-1",
        "fencing_operation_id": "fencing-1",
        "cluster_uid": "cluster-1",
        "primary_instance": "primary-1",
        "database_target_id": "database-1",
        "system_identifier": "123456789",
        "primary_role_confirmed": True,
        "read_only_transaction_confirmed": True,
        "probe_record_confirmed": True,
        "server_identity_confirmed": True,
        "journal_verified": False,
        "write_authorized": False,
        "next_stage_authorized": False,
        "retry_authorized": False,
        "lock_release_authorized": False,
        "checked_at": now,
    }

    readback = Mock(
        side_effect=lambda **kwargs: {
            **observation,
            "checked_at": datetime.now(timezone.utc),
        }
    )

    monkeypatch.setattr(
        module,
        "observe_live_write_readback",
        readback,
    )

    yield {
        "request": request,
        "write": write,
        "connection": connection,
        "lock": lock,
        "repository": repository,
        "evidence": evidence,
        "baseline": baseline,
        "observation": observation,
        "readback": readback,
    }

    connection.close()


def execute(c):
    return module.observe_downstream_postgres(
        connection=c["connection"],
        process_lock=c["lock"],
        request=c["request"],
    )


def test_valid_readback(context):
    c = context
    result = execute(c)

    assert result["system_identifier"] == "123456789"
    assert result["primary_role_confirmed"] is True
    assert result["database_identity_confirmed"] is True
    assert result["durable_write_evidence_confirmed"] is True
    assert result["probe_readback_confirmed"] is True
    assert result["new_write_performed"] is False
    assert result["execution_authorized"] is False
    assert result["next_stage_authorized"] is False

    c["readback"].assert_called_once_with(
        request=c["write"],
        expected_system_identifier="123456789",
    )

    assert c["lock"].assert_owned.call_count >= 3


def test_invalid_historical_system_identifier(context):
    context["baseline"].system_identifier = "invalid"

    with pytest.raises(PermissionError):
        execute(context)

    context["readback"].assert_not_called()


def test_missing_historical_baseline(context):
    context["connection"].execute(
        "DELETE FROM recovery_postgres_lineage_baselines"
    )
    context["connection"].commit()

    with pytest.raises(PermissionError):
        execute(context)

    context["readback"].assert_not_called()


def test_wrong_historical_cluster(context):
    context["connection"].execute(
        "UPDATE recovery_postgres_lineage_baselines "
        "SET cluster_uid = 'different-cluster'"
    )
    context["connection"].commit()

    with pytest.raises(PermissionError):
        execute(context)

    context["readback"].assert_not_called()


def test_wrong_fencing_predecessor(context):
    context["evidence"]["manual_fencing_evidence"].operation.operation_id = (
        "different-fencing"
    )

    with pytest.raises(PermissionError):
        execute(context)

    context["readback"].assert_not_called()


def test_write_identity_mismatch(context):
    context["observation"]["operation_id"] = "different-write"

    with pytest.raises(PermissionError):
        execute(context)


def test_readback_authority_escalation(context):
    context["observation"]["next_stage_authorized"] = True

    with pytest.raises(PermissionError):
        execute(context)


def test_readback_missing_probe(context):
    context["observation"]["probe_record_confirmed"] = False

    with pytest.raises(PermissionError):
        execute(context)


def test_journal_changed_during_readback(context, monkeypatch):
    changed = dict(context["evidence"])
    changed["journal_chain_matched"] = False

    monkeypatch.setattr(
        module,
        "load_downstream_journal_context",
        Mock(side_effect=[
            context["evidence"],
            changed,
        ]),
    )

    with pytest.raises(PermissionError):
        execute(context)


def test_lock_loss(context):
    context["lock"].assert_owned.side_effect = [
        None,
        PermissionError("Synthetic lock loss"),
    ]

    with pytest.raises(PermissionError):
        execute(context)

    context["readback"].assert_not_called()
