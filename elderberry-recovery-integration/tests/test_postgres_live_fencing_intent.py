import sqlite3
from unittest.mock import Mock

import pytest

from app.services import (
    postgres_live_fencing_intent as live,
)


def arguments(connection, lock):
    return {
        "connection": connection,
        "process_lock": lock,
        "max_baseline_age_seconds": 30,
        "event_id": "isolated-event",
        "incident_id": "isolated-incident",
        "lock_acquired_at": "isolated-lock-time",
        "baseline_id": "isolated-baseline",
        "fencing_target_id": "isolated-aws",
        "cluster_uid": "isolated-cluster",
        "database_target_id": "isolated-database",
        "operation_id": "isolated-operation",
        "attempt_id": "isolated-attempt",
    }


def test_standby_observation_forwarded(monkeypatch):
    service = Mock()
    factory = Mock(return_value=service)
    observation = object()
    collect = Mock(return_value=observation)
    lock = Mock(unsafe=True)

    monkeypatch.setattr(
        live, "PreFencingIntentService", factory
    )
    monkeypatch.setattr(
        live, "observe_live_replication", collect
    )

    with sqlite3.connect(":memory:") as connection:
        args = arguments(connection, lock)

        result = live.record_live_fencing_intent(
            **args
        )

        assert result is service.record_intent.return_value

        collect.assert_called_once_with("onprem")

        expected = dict(args)

        for key in (
            "connection",
            "process_lock",
            "max_baseline_age_seconds",
        ):
            expected.pop(key)

        expected["onprem"] = observation

        service.record_intent.assert_called_once_with(
            **expected
        )

        assert lock.assert_owned.call_count == 2


def test_observation_failure_prevents_intent(
    monkeypatch
):
    service = Mock()
    factory = Mock(return_value=service)
    collect = Mock(
        side_effect=ConnectionError("Unavailable")
    )

    monkeypatch.setattr(
        live, "PreFencingIntentService", factory
    )
    monkeypatch.setattr(
        live, "observe_live_replication", collect
    )

    with sqlite3.connect(":memory:") as connection:
        with pytest.raises(ConnectionError):
            live.record_live_fencing_intent(
                **arguments(
                    connection,
                    Mock(unsafe=True),
                )
            )

    service.record_intent.assert_not_called()


def test_active_transaction_blocks_collection(
    monkeypatch
):
    collect = Mock()

    monkeypatch.setattr(
        live, "observe_live_replication", collect
    )

    with sqlite3.connect(":memory:") as connection:
        connection.execute("BEGIN")

        with pytest.raises(PermissionError):
            live.record_live_fencing_intent(
                **arguments(
                    connection,
                    Mock(unsafe=True),
                )
            )

        connection.rollback()

    collect.assert_not_called()
