from app.core.recovery_verification import (
    evaluate_recovery_verification,
)
from app.models.verification import (
    RecoveryVerificationInput,
    RecoveryVerificationResult,
)
from app.services.k3s_collector import collect_k3s_node_readiness
from app.services.cnpg_collector import collect_cnpg_cluster_health
from app.services.postgres_verifier import verify_postgres_readonly


def verify_recovery_from_collectors(
    core_v1_api,
    custom_objects_api,
    connection_factory,
    namespace: str,
    cluster_name: str,
    timeout_seconds: int = 5,
) -> RecoveryVerificationResult:
    """Collect read-only infrastructure evidence after recovery."""

    k3s_ready = collect_k3s_node_readiness(
        core_v1_api,
        timeout_seconds=timeout_seconds,
    )

    cnpg_healthy = collect_cnpg_cluster_health(
        custom_objects_api,
        namespace=namespace,
        cluster_name=cluster_name,
        timeout_seconds=timeout_seconds,
    )

    postgres_connected, postgres_query_success = (
        verify_postgres_readonly(connection_factory)
    )

    verification = RecoveryVerificationInput(
        k3s_nodes_ready=k3s_ready,
        cnpg_cluster_healthy=cnpg_healthy,
        postgres_connection_success=postgres_connected,
        postgres_read_query_success=postgres_query_success,
    )

    return evaluate_recovery_verification(verification)
