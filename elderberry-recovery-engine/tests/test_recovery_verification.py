import pytest

from app.core.recovery_verification import (
    evaluate_recovery_verification,
)
from app.models.verification import (
    RecoveryVerificationInput,
    VerificationStatus,
)


@pytest.mark.parametrize(
    "overrides, expected",
    [
        ({}, VerificationStatus.UNKNOWN),
        (
            {
                "k3s_nodes_ready": True,
                "cnpg_cluster_healthy": True,
                "postgres_connection_success": True,
                "postgres_read_query_success": True,
            },
            VerificationStatus.VERIFIED,
        ),
        (
            {
                "k3s_nodes_ready": False,
                "cnpg_cluster_healthy": True,
                "postgres_connection_success": True,
                "postgres_read_query_success": True,
            },
            VerificationStatus.FAILED,
        ),
        (
            {
                "k3s_nodes_ready": True,
                "cnpg_cluster_healthy": False,
                "postgres_connection_success": True,
                "postgres_read_query_success": True,
            },
            VerificationStatus.FAILED,
        ),
        (
            {
                "k3s_nodes_ready": True,
                "cnpg_cluster_healthy": True,
                "postgres_connection_success": False,
                "postgres_read_query_success": True,
            },
            VerificationStatus.FAILED,
        ),
        (
            {
                "k3s_nodes_ready": True,
                "cnpg_cluster_healthy": True,
                "postgres_connection_success": True,
                "postgres_read_query_success": False,
            },
            VerificationStatus.FAILED,
        ),
    ],
)
def test_recovery_verification_status(overrides, expected):
    verification = RecoveryVerificationInput(**overrides)

    result = evaluate_recovery_verification(verification)

    assert result.status == expected
    assert result.verified is (expected == VerificationStatus.VERIFIED)


def test_unknown_when_one_check_is_missing():
    verification = RecoveryVerificationInput(
        k3s_nodes_ready=True,
        cnpg_cluster_healthy=True,
        postgres_connection_success=None,
        postgres_read_query_success=True,
    )

    result = evaluate_recovery_verification(verification)

    assert result.status == VerificationStatus.UNKNOWN
    assert result.verified is False
    assert result.reasons


def test_failure_takes_precedence_over_unknown():
    verification = RecoveryVerificationInput(
        k3s_nodes_ready=False,
        cnpg_cluster_healthy=None,
        postgres_connection_success=True,
        postgres_read_query_success=True,
    )

    result = evaluate_recovery_verification(verification)

    assert result.status == VerificationStatus.FAILED
    assert result.verified is False
    assert len(result.reasons) == 2
