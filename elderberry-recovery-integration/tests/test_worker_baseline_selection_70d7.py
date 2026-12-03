
import sqlite3
import textwrap
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import app.services.postgres_lineage_selection as selector


@pytest.fixture
def runtime(monkeypatch):
    connection = sqlite3.connect(":memory:")

    connection.executescript("""
        CREATE TABLE recovery_events (
            event_id TEXT,
            incident_id TEXT,
            detected_at TEXT,
            incident_status TEXT
        );

        CREATE TABLE diagnosis_event_history (
            recovery_event_id TEXT,
            incident_id TEXT,
            detected_at TEXT,
            received_at TEXT,
            status TEXT
        );

        INSERT INTO recovery_events VALUES (
            'event-1', 'incident-1',
            '2026-11-30T02:00:00+00:00',
            'OPEN'
        );

        INSERT INTO diagnosis_event_history VALUES (
            'event-1', 'incident-1',
            '2026-11-30T02:00:00+00:00',
            '2026-11-30 02:00:01',
            'firing'
        );
    """)

    candidate = SimpleNamespace(
        event_id="event-1",
        incident_id="incident-1",
        lock_acquired_at=datetime(
            2026, 11, 30, 2, 0, 2,
            tzinfo=timezone.utc,
        ),
    )

    choose = Mock(
        return_value=SimpleNamespace(
            baseline_id="baseline-1"
        )
    )

    monkeypatch.setattr(
        selector, "select_lineage_baseline", choose
    )

    worker = Mock()
    worker.select.return_value.candidate = candidate

    namespace = {
        "connection": connection,
        "candidate": candidate,
        "lock": Mock(spec_set=["assert_owned"]),
        "self": worker,
        "baseline_id": None,
        "configured_target_id": "aws-target",
        "cluster_uid": "cluster-1",
        "database_target_id": "database-1",
        "max_baseline_age_seconds": 60,
        "datetime": datetime,
        "timezone": timezone,
    }

    source = Path(
        "app/services/automatic_recovery_worker.py"
    ).read_text()

    start = source.index(
        "    def prepare_fencing_stage("
    )

    begin = source.index(
        "            if baseline_id is None:",
        start,
    )

    end = source.index(
        "            service = PreFencingIntentService(",
        begin,
    )

    code = compile(
        textwrap.dedent(source[begin:end]),
        "<baseline-selection>",
        "exec",
    )

    try:
        yield namespace, choose, code
    finally:
        connection.close()


def test_valid_selection(runtime):
    namespace, choose, code = runtime

    exec(code, namespace)

    assert namespace["baseline_id"] == "baseline-1"

    choose.assert_called_once()

    kwargs = choose.call_args.kwargs

    assert kwargs["received_at"].tzinfo == timezone.utc
    assert kwargs["detected_at"].tzinfo == timezone.utc
    assert kwargs["max_baseline_age_seconds"] == 60

    namespace["lock"].assert_owned.assert_called_once()


@pytest.mark.parametrize("sql,reason", [
    (
        "DELETE FROM diagnosis_event_history",
        "AMBIGUOUS_LINEAGE_INCIDENT_TIMESTAMPS",
    ),
    (
        "INSERT INTO diagnosis_event_history "
        "SELECT * FROM diagnosis_event_history",
        "AMBIGUOUS_LINEAGE_INCIDENT_TIMESTAMPS",
    ),
    (
        "UPDATE recovery_events "
        "SET incident_status='CLOSED'",
        "AMBIGUOUS_LINEAGE_INCIDENT_TIMESTAMPS",
    ),
    (
        "UPDATE diagnosis_event_history "
        "SET status='resolved'",
        "AMBIGUOUS_LINEAGE_INCIDENT_TIMESTAMPS",
    ),
    (
        "UPDATE recovery_events "
        "SET detected_at='2026-11-30 02:00:00'",
        "NAIVE_DETECTION_TIMESTAMP",
    ),
    (
        "UPDATE diagnosis_event_history "
        "SET detected_at='2026-11-30T02:00:03+00:00'",
        "LINEAGE_DETECTION_TIMESTAMP_MISMATCH",
    ),
])
def test_invalid_incident(runtime, sql, reason):
    namespace, choose, code = runtime

    namespace["connection"].execute(sql)

    with pytest.raises(PermissionError, match=reason):
        exec(code, namespace)

    choose.assert_not_called()


def test_no_eligible_baseline(runtime):
    namespace, choose, code = runtime

    choose.side_effect = PermissionError(
        "ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE"
    )

    with pytest.raises(
        PermissionError,
        match="ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE",
    ):
        exec(code, namespace)

    assert namespace["baseline_id"] is None


def test_candidate_changed(runtime):
    namespace, choose, code = runtime

    namespace["self"].select.return_value.candidate = None

    with pytest.raises(
        PermissionError,
        match="LINEAGE_RECOVERY_CANDIDATE_CHANGED",
    ):
        exec(code, namespace)
