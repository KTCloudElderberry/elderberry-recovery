from dataclasses import replace
from datetime import datetime, timezone, timedelta

import pytest

from app.services.external_service_https_backend import (
    HTTPSServiceObservation,
    assess_service_observation,
    TARGETS,
)


@pytest.fixture
def observation():
    now = datetime.now(timezone.utc)

    return HTTPSServiceObservation(
        target="PUBLIC",
        hostname=TARGETS["PUBLIC"],
        started_at=now - timedelta(milliseconds=100),
        checked_at=now,
        http_status=200,
        tls_verified=True,
        redirect_free=True,
        json_valid=True,
        observed_site="onprem",
        observed_db_role="primary",
        cache_status="DYNAMIC",
        age_status="ABSENT",
        elapsed_ms=100,
        reason="RESPONSE_OBSERVED",
    )


def assess(observation):
    return assess_service_observation(
        observation,
        phase="RECOVERY",
        expected_target="PUBLIC",
    )


def test_valid_http_is_not_origin_proof(observation):
    result = assess(observation)

    assert result.accepted is True
    assert result.origin_identity_proven is False
    assert result.origin_freshness_proven is False


@pytest.mark.parametrize(
    "changes",
    [
        {"tls_verified": False},
        {"redirect_free": False},
        {"http_status": 301},
        {"http_status": 302},
        {"http_status": 307},
        {"http_status": 308},
        {"http_status": 503},
        {"json_valid": False},
        {"cache_status": "HIT"},
        {"cache_status": "MISS"},
        {"cache_status": "STALE"},
        {"cache_status": "EXPIRED"},
        {"cache_status": "UPDATING"},
        {"cache_status": "REVALIDATED"},
        {"cache_status": "ABSENT"},
        {"cache_status": "UNKNOWN"},
        {"age_status": "POSITIVE"},
        {"age_status": "INVALID"},
        {"observed_site": "aws"},
        {"observed_db_role": "replica"},
        {"observed_db_role": "unreachable"},
        {"hostname": TARGETS["AWS"]},
        {"target": "AWS"},
        {"elapsed_ms": 5001},
        {"elapsed_ms": -1},
        {"elapsed_ms": float("nan")},
        {"elapsed_ms": float("inf")},
    ],
)
def test_invalid_http_evidence_blocked(
    observation, changes
):
    result = assess(replace(observation, **changes))

    assert result.accepted is False
    assert result.origin_identity_proven is False
    assert result.origin_freshness_proven is False


@pytest.mark.parametrize(
    "cache_status, age_status",
    [
        ("DYNAMIC", "ABSENT"),
        ("DYNAMIC", "ZERO"),
        ("BYPASS", "ABSENT"),
        ("BYPASS", "ZERO"),
    ],
)
def test_cache_bypass_is_not_freshness_proof(
    observation, cache_status, age_status
):
    result = assess(replace(
        observation,
        cache_status=cache_status,
        age_status=age_status,
    ))

    assert result.accepted is True
    assert result.origin_identity_proven is False
    assert result.origin_freshness_proven is False


@pytest.mark.parametrize("offset", [-60, 60])
def test_stale_or_future_observation_blocked(
    observation, offset
):
    delta = timedelta(seconds=offset)

    result = assess(replace(
        observation,
        started_at=observation.started_at + delta,
        checked_at=observation.checked_at + delta,
    ))

    assert result.accepted is False


def test_naive_timestamp_blocked(observation):
    result = assess(replace(
        observation,
        checked_at=observation.checked_at.replace(
            tzinfo=None
        ),
    ))

    assert result.accepted is False


def test_reversed_timestamp_blocked(observation):
    result = assess(replace(
        observation,
        started_at=observation.checked_at
            + timedelta(seconds=1),
    ))

    assert result.accepted is False
