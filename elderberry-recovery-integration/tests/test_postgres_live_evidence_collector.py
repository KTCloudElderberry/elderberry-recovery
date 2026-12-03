import sqlite3
from copy import deepcopy
from datetime import datetime, timezone, timedelta
from unittest.mock import Mock

import pytest

from test_postgres_live_readback import request_data

from app.services import (
    postgres_live_evidence_collector as service,
)


@pytest.fixture
def collector_context(request_data, monkeypatch):
    request = request_data

    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    lock = Mock(spec_set=["assert_owned"])

    trust = Mock()
    trust.resolve_for_safety.return_value = "123456789"

    monkeypatch.setattr(
        service,
        "JournalPostgresTrustProvider",
        Mock(return_value=trust),
    )

    primary = {
        "cluster_uid": request.cluster_uid,
        "primary_instance": request.primary_instance,
        "pod_uid": "synthetic-pod-uid",
        "server_address": "192.0.2.10",
        "server_port": 5432,
        "generation": 1,
        "resource_version": "100",
    }

    primary_observer = Mock(
        side_effect=lambda: deepcopy(primary)
    )

    monkeypatch.setattr(
        service,
        "observe_live_primary_identity",
        primary_observer,
    )

    common = {
        field: getattr(request, field)
        for field in (
            "event_id",
            "incident_id",
            "operation_id",
            "cluster_uid",
            "primary_instance",
            "database_target_id",
        )
    }

    common.update({
        "system_identifier": "123456789",
        "primary_identity": deepcopy(primary),
        "read_only_transaction_confirmed": True,
        "write_authorized": False,
        "execution_authorized": False,
    })

    sql = {
        **common,
        "database": request.database_name,
        "server_address": primary["server_address"],
        "server_port": primary["server_port"],
        "primary_role_confirmed": True,
        "database_identity_confirmed": True,
    }

    monitor = {
        **deepcopy(sql),
        "monitor_identity_confirmed": True,
    }

    writer = {
        **deepcopy(sql),
        "writer_identity_confirmed": True,
    }

    probe = {
        **deepcopy(common),
        "probe_schema": request.probe_schema,
        "probe_table": request.probe_table,
        "probe_table_exists": True,
        "schema_usage_confirmed": True,
        "select_privilege_confirmed": True,
        "insert_privilege_confirmed": True,
        "actual_write_verified": False,
    }

    def observe(payload):
        return {
            **deepcopy(payload),
            "checked_at": datetime.now(timezone.utc),
        }

    observers = {}

    for name, payload in (
        ("monitor", monitor),
        ("writer", writer),
        ("probe", probe),
    ):
        observers[name] = Mock(
            side_effect=lambda payload=payload, **kwargs:
                observe(payload)
        )

    monkeypatch.setattr(
        service,
        "observe_live_monitor_identity",
        observers["monitor"],
    )

    monkeypatch.setattr(
        service,
        "observe_live_writer_identity",
        observers["writer"],
    )

    monkeypatch.setattr(
        service,
        "observe_live_probe_target",
        observers["probe"],
    )

    manual = object()

    manual_context = Mock(return_value=manual)

    site_check = Mock()

    monkeypatch.setattr(
        service.PostgresLiveEvidenceCollector,
        "_manual_context",
        manual_context,
    )

    monkeypatch.setattr(
        service.PostgresLiveEvidenceCollector,
        "_assert_recovery_site",
        site_check,
    )

    collector = service.PostgresLiveEvidenceCollector(
        connection=connection,
        process_lock=lock,
        provider_id="live:postgres-safety:test",
    )

    try:
        yield {
            "request": request,
            "connection": connection,
            "lock": lock,
            "trust": trust,
            "primary": primary,
            "primary_observer": primary_observer,
            "monitor": monitor,
            "writer": writer,
            "probe": probe,
            "observers": observers,
            "collector": collector,
            "manual": manual,
            "manual_context": manual_context,
            "site_check": site_check,
            "execute": lambda: collector(request),
        }
    finally:
        connection.close()


def test_valid_collector(collector_context):
    c = collector_context

    before = tuple(c["connection"].iterdump())

    result = c["execute"]()

    assert type(result) is service.PostgresPostPromotionEvidence
    assert result.request == c["request"]
    assert result.provider == "live:postgres-safety:test"

    assert result.evidence_reference.startswith(
        "live:postgres-safety:"
    )

    for field in (
        "recovery_site_ready",
        "primary_role_confirmed",
        "operator_state_confirmed",
        "database_identity_confirmed",
        "probe_target_confirmed",
    ):
        assert getattr(result, field) is True

    assert result.persistent_fencing_confirmed is False

    assert c["trust"].resolve_for_safety.call_count == 2
    assert c["primary_observer"].call_count == 2

    for observer in c["observers"].values():
        observer.assert_called_once_with(
            request=c["request"],
            expected_system_identifier="123456789",
        )

    assert tuple(c["connection"].iterdump()) == before
    assert not c["connection"].in_transaction


@pytest.mark.parametrize(
    "identity",
    [None, "", "0", "-1", 123, "invalid"],
)
def test_invalid_lineage(collector_context, identity):
    c = collector_context

    c["trust"].resolve_for_safety.return_value = identity

    with pytest.raises(PermissionError):
        c["execute"]()

    c["primary_observer"].assert_not_called()


def test_lineage_changed(collector_context):
    c = collector_context

    c["trust"].resolve_for_safety.side_effect = [
        "123456789",
        "987654321",
    ]

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "observer",
    ["monitor", "writer", "probe"],
)
@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", "other"),
        ("incident_id", "other"),
        ("operation_id", "other"),
        ("cluster_uid", "other"),
        ("primary_instance", "other"),
        ("database_target_id", "other"),
        ("system_identifier", "987654321"),
        ("write_authorized", True),
        ("execution_authorized", True),
        ("read_only_transaction_confirmed", False),
    ],
)
def test_observation_mismatch(
    collector_context,
    observer,
    field,
    value,
):
    c = collector_context

    c[observer][field] = value

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "observer,field",
    [
        ("monitor", "monitor_identity_confirmed"),
        ("monitor", "primary_role_confirmed"),
        ("monitor", "database_identity_confirmed"),
        ("writer", "writer_identity_confirmed"),
        ("writer", "primary_role_confirmed"),
        ("writer", "database_identity_confirmed"),
        ("probe", "probe_table_exists"),
        ("probe", "schema_usage_confirmed"),
        ("probe", "select_privilege_confirmed"),
        ("probe", "insert_privilege_confirmed"),
    ],
)
@pytest.mark.parametrize("value", [False, None, 1])
def test_required_checks(
    collector_context,
    observer,
    field,
    value,
):
    c = collector_context

    c[observer][field] = value

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "observer",
    ["monitor", "writer"],
)
@pytest.mark.parametrize(
    "field,value",
    [
        ("database", "other"),
        ("server_address", "192.0.2.99"),
        ("server_port", 5433),
    ],
)
def test_sql_server_mismatch(
    collector_context,
    observer,
    field,
    value,
):
    c = collector_context

    c[observer][field] = value

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "field,value",
    [
        ("probe_schema", "public"),
        ("probe_table", "other"),
        ("actual_write_verified", True),
    ],
)
def test_probe_mismatch(
    collector_context,
    field,
    value,
):
    c = collector_context

    c["probe"][field] = value

    with pytest.raises(PermissionError):
        c["execute"]()


def test_primary_replacement(collector_context):
    c = collector_context

    c["primary_observer"].side_effect = [
        deepcopy(c["primary"]),
        {
            **c["primary"],
            "pod_uid": "replacement",
        },
    ]

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "observer",
    ["monitor", "writer", "probe"],
)
def test_observation_primary_changed(
    collector_context,
    observer,
):
    c = collector_context

    c[observer]["primary_identity"]["pod_uid"] = (
        "replacement"
    )

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "seconds",
    [-60, 60],
)
def test_invalid_timestamp(
    collector_context,
    seconds,
):
    c = collector_context

    c["observers"]["monitor"].side_effect = None

    c["observers"]["monitor"].return_value = {
        **c["monitor"],
        "checked_at": (
            datetime.now(timezone.utc)
            + timedelta(seconds=seconds)
        ),
    }

    with pytest.raises(PermissionError):
        c["execute"]()


def test_expired_collection(
    collector_context,
    monkeypatch,
):
    c = collector_context

    values = iter((100.0, 131.0))

    monkeypatch.setattr(
        service,
        "monotonic",
        lambda: next(values),
    )

    with pytest.raises(TimeoutError):
        c["execute"]()


def test_lock_lost(collector_context):
    c = collector_context

    c["lock"].assert_owned.side_effect = PermissionError(
        "Synthetic lock loss"
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["primary_observer"].assert_not_called()


def test_active_transaction(collector_context):
    c = collector_context

    c["connection"].execute("BEGIN")

    try:
        with pytest.raises(PermissionError):
            c["execute"]()
    finally:
        c["connection"].rollback()


def test_foreign_keys_required(collector_context):
    c = collector_context

    c["connection"].execute("PRAGMA foreign_keys=OFF")

    with pytest.raises(PermissionError):
        c["execute"]()


@pytest.mark.parametrize(
    "observer",
    ["monitor", "writer", "probe"],
)
def test_observer_failure(
    collector_context,
    observer,
):
    c = collector_context

    c["observers"][observer].side_effect = RuntimeError(
        "Synthetic observation failure"
    )

    with pytest.raises(RuntimeError):
        c["execute"]()

    assert not c["connection"].in_transaction


def test_manual_context_required(collector_context):
    c = collector_context

    c["manual_context"].side_effect = PermissionError(
        "Manual context unavailable"
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["primary_observer"].assert_not_called()


def test_recovery_site_required(collector_context):
    c = collector_context

    c["site_check"].side_effect = PermissionError(
        "Recovery site unavailable"
    )

    with pytest.raises(PermissionError):
        c["execute"]()

    c["primary_observer"].assert_not_called()


def test_manual_context_changed(collector_context):
    c = collector_context

    c["manual_context"].side_effect = [
        c["manual"],
        object(),
    ]

    with pytest.raises(PermissionError):
        c["execute"]()


def test_final_recovery_site_failure(collector_context):
    c = collector_context

    c["site_check"].side_effect = [
        None,
        PermissionError("Recovery site lost"),
    ]

    with pytest.raises(PermissionError):
        c["execute"]()


def test_safety_boundaries_rechecked(collector_context):
    c = collector_context

    evidence = c["execute"]()

    assert evidence.recovery_site_ready is True
    assert evidence.persistent_fencing_confirmed is False

    assert c["manual_context"].call_count == 2
    assert c["site_check"].call_count == 2
