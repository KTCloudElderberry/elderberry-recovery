import pytest

from app.services.postgres_periodic_lineage import (
    PeriodicLineageCollector,
)
from test_postgres_lineage_repository import (
    context,
    TARGET,
)


def create(context, **kwargs):
    values = {
        "connection": context[1],
        "process_lock": context[2],
        **TARGET,
    }
    values.update(kwargs)
    return PeriodicLineageCollector(**values)


@pytest.mark.parametrize("value", [
    True, 0, 14, 61, None, "15",
])
def test_invalid_interval(context, value):
    with pytest.raises(ValueError):
        create(context, interval=value)


@pytest.mark.parametrize("field", [
    "max_bytes", "min_free_bytes",
])
@pytest.mark.parametrize("value", [
    True, 0, -1, None, "100",
])
def test_invalid_storage(context, field, value):
    with pytest.raises(ValueError):
        create(context, **{field: value})


def test_interval(context, monkeypatch):
    service = create(context)

    monkeypatch.setattr(
        service, "_blocked", lambda: "ACTIVE_RECOVERY"
    )

    assert service.tick() == "ACTIVE_RECOVERY"
    assert service.tick() == "NOT_DUE"


def test_busy(context):
    service = create(context)
    service.running = True

    assert service.tick() == "COLLECTION_BUSY"


def test_observation_failure(context, monkeypatch):
    def unavailable():
        raise TimeoutError()

    service = create(
        context, collector=unavailable
    )

    monkeypatch.setattr(
        service, "_blocked", lambda: None
    )

    before = tuple(context[1].iterdump())

    assert service.tick() == "OBSERVATION_UNAVAILABLE"
    assert tuple(context[1].iterdump()) == before
    assert not service.running
    assert service.tick() == "NOT_DUE"


def test_unhealthy_replication(context, monkeypatch):
    service = create(
        context,
        collector=lambda: ({}, {}),
    )

    monkeypatch.setattr(
        service, "_blocked", lambda: None
    )

    before = tuple(context[1].iterdump())

    assert service.tick() == "REPLICATION_NOT_HEALTHY"
    assert tuple(context[1].iterdump()) == before


def test_incident_during_collection(
    context, monkeypatch,
):
    service = create(
        context,
        collector=lambda: (
            {
                "in_recovery": False,
                "current_wal_timeline": 3,
                "cross_site_replica": {
                    "state": "streaming",
                },
            },
            {
                "in_recovery": True,
                "receiver_status": "streaming",
                "receiver_timeline": 3,
            },
        ),
    )

    results = iter([None, "ACTIVE_RECOVERY"])

    monkeypatch.setattr(
        service, "_blocked", lambda: next(results)
    )

    before = tuple(context[1].iterdump())

    assert service.tick() == "ACTIVE_RECOVERY"
    assert tuple(context[1].iterdump()) == before


@pytest.mark.parametrize("reason", [
    "ACTIVE_RECOVERY",
    "STORAGE_LIMIT",
    "DISK_RESERVE",
])
def test_blocked_before_network(
    context, monkeypatch, reason,
):
    def forbidden():
        pytest.fail("Collector must not be called")

    service = create(
        context, collector=forbidden
    )

    monkeypatch.setattr(
        service, "_blocked", lambda: reason
    )

    assert service.tick() == reason


def test_active_transaction(context):
    service = create(context)
    connection = context[1]

    connection.execute("BEGIN")

    try:
        with pytest.raises(RuntimeError):
            service.tick()
    finally:
        connection.rollback()


from app.services.postgres_periodic_lineage import (
    validate_streaming_positions,
)


def streaming_pair():
    return (
        {
            "primary_lsn": "0/62000000",
            "cross_site_replica": {
                "application_name": "example-db-onprem",
                "sent_lsn": "0/62000000",
                "write_lsn": "0/62000000",
                "flush_lsn": "0/62000000",
                "replay_lsn": "0/62000000",
            },
        },
        {
            "receive_lsn": "0/62000000",
            "replay_lsn": "0/62000000",
        },
    )


def test_valid_streaming_positions():
    aws, onprem = streaming_pair()
    assert validate_streaming_positions(aws, onprem)


@pytest.mark.parametrize("value", [
    None, "", "invalid", -1, True,
])
def test_invalid_primary_lsn(value):
    aws, onprem = streaming_pair()
    aws["primary_lsn"] = value
    assert not validate_streaming_positions(
        aws, onprem
    )


def test_invalid_replay_order():
    aws, onprem = streaming_pair()
    onprem["replay_lsn"] = "0/63000000"
    assert not validate_streaming_positions(
        aws, onprem
    )


def test_wrong_replication_identity():
    aws, onprem = streaming_pair()
    aws["cross_site_replica"][
        "application_name"
    ] = "unknown-replica"
    assert not validate_streaming_positions(
        aws, onprem
    )


def test_missing_replication_positions():
    aws, onprem = streaming_pair()
    del aws["cross_site_replica"]["flush_lsn"]
    assert not validate_streaming_positions(
        aws, onprem
    )
