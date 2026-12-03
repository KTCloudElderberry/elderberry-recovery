from app.models.verification import (
    RecoveryVerificationInput,
    RecoveryVerificationResult,
    VerificationStatus,
)


def evaluate_recovery_verification(
    verification: RecoveryVerificationInput,
) -> RecoveryVerificationResult:
    """Evaluate post-recovery health evidence using fail-closed rules."""

    checks = {
        "K3s nodes are not ready": verification.k3s_nodes_ready,
        "CNPG cluster is not healthy": verification.cnpg_cluster_healthy,
        "PostgreSQL connection failed": (
            verification.postgres_connection_success
        ),
        "PostgreSQL read query failed": (
            verification.postgres_read_query_success
        ),
    }

    failures = [
        reason
        for reason, value in checks.items()
        if value is False
    ]

    unknowns = [
        f"{reason}: verification data unavailable"
        for reason, value in checks.items()
        if value is None
    ]

    if failures:
        return RecoveryVerificationResult(
            status=VerificationStatus.FAILED,
            verified=False,
            reasons=failures + unknowns,
        )

    if unknowns:
        return RecoveryVerificationResult(
            status=VerificationStatus.UNKNOWN,
            verified=False,
            reasons=unknowns,
        )

    return RecoveryVerificationResult(
        status=VerificationStatus.VERIFIED,
        verified=True,
        reasons=["All recovery verification checks passed"],
    )
