import math
from app.models.readiness import (
    ReadinessStatus,
    StandbyReadinessInput,
    StandbyReadinessResult,
)


def check_standby_readiness(
    data: StandbyReadinessInput,
    max_replication_lag_seconds: float = 5.0,
) -> StandbyReadinessResult:
    """Evaluate mock standby readiness without infrastructure changes."""

    if not math.isfinite(max_replication_lag_seconds) or max_replication_lag_seconds < 0:
        raise ValueError("Replication lag threshold must be finite and non-negative")

    failures = []
    unknowns = []

    checks = {
        "K3s nodes": data.k3s_nodes_ready,
        "CloudNativePG cluster": data.cnpg_cluster_healthy,
        "Replication": data.replication_healthy,
    }

    for name, value in checks.items():
        if value is False:
            failures.append(f"{name} is not healthy")
        elif value is None:
            unknowns.append(f"{name} status is unknown")

    if data.replication_lag_seconds is None:
        unknowns.append("Replication lag is unknown")
    elif data.replication_lag_seconds > max_replication_lag_seconds:
        failures.append(
            "Replication lag exceeds threshold: "
            f"{data.replication_lag_seconds}s > "
            f"{max_replication_lag_seconds}s"
        )

    if failures:
        return StandbyReadinessResult(
            status=ReadinessStatus.NOT_READY,
            ready=False,
            reasons=failures + unknowns,
        )

    if unknowns:
        return StandbyReadinessResult(
            status=ReadinessStatus.UNKNOWN,
            ready=False,
            reasons=unknowns,
        )

    return StandbyReadinessResult(
        status=ReadinessStatus.READY,
        ready=True,
        reasons=["All mock standby readiness checks passed"],
    )
