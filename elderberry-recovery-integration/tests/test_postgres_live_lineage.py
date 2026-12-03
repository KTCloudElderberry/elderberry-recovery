from datetime import datetime, timezone

import pytest

from app.services import postgres_live_lineage as live
from app.services.postgres_lineage_validation import (
    PostgresLineageError,
)


def observation(site):
    now = datetime.now(timezone.utc).isoformat()

    return {
        "site": site,
        "database": "coupon",
        "in_recovery": site == "onprem",
        "transaction_read_only": True,
        "replication_authorized": False,
        "promotion_authorized": False,
        "server_address": (
            "192.0.2.1"
            if site == "aws"
            else "192.0.2.2"
        ),
        "server_port": 5432,
        "system_identifier": "123456789",
        "started_at": now,
        "checked_at": now,
        "checkpoint_timeline": 1,
    }


def test_collect_valid_pair(monkeypatch):
    calls = []

    def collect(site):
        calls.append(site)
        return observation(site)

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        collect,
    )

    aws, onprem = live.collect_live_lineage()

    assert calls == ["aws", "onprem"]
    assert aws["in_recovery"] is False
    assert onprem["in_recovery"] is True


@pytest.mark.parametrize("key,value", [
    ("system_identifier", "987654321"),
    ("in_recovery", False),
    ("transaction_read_only", False),
    ("promotion_authorized", True),
    ("replication_authorized", True),
    ("server_address", "192.0.2.1"),
    ("checkpoint_timeline", 0),
])
def test_invalid_pair_blocked(
    monkeypatch, key, value
):
    def collect(site):
        result = observation(site)

        if site == "onprem":
            result[key] = value

        return result

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        collect,
    )

    with pytest.raises(PostgresLineageError):
        live.collect_live_lineage()


def test_connection_failure_propagated(monkeypatch):
    def unavailable(site):
        raise ConnectionError("Unavailable")

    monkeypatch.setattr(
        live,
        "observe_live_replication",
        unavailable,
    )

    with pytest.raises(ConnectionError):
        live.collect_live_lineage()
