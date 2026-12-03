"""Explicitly bound recovery worker entrypoint."""

from app.services.recovery_live_gate_factory import (
    build_bound_live_runtime,
)
from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)
from tools.run_recovery_worker import main as worker_main


def run_bound_worker(
    *,
    runtime_config,
    provider,
    write_evidence_provider,
    dns_evidence_provider,
    external_evidence_provider,
    probe,
    approved=False,
):
    if approved is not True:
        raise PermissionError(
            "Explicit worker startup approval required"
        )

    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    dependencies = {
        "provider": provider,
        "write_evidence_provider": write_evidence_provider,
        "dns_evidence_provider": dns_evidence_provider,
        "external_evidence_provider": external_evidence_provider,
        "probe": probe,
    }

    for name, dependency in dependencies.items():
        if dependency is None:
            raise PermissionError(
                f"Missing runtime dependency: {name}"
            )

    for name in (
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
    ):
        if not callable(dependencies[name]):
            raise TypeError(
                f"Invalid evidence provider: {name}"
            )

    bound = build_bound_live_runtime(
        runtime_config=runtime_config,
        **dependencies,
    )

    return worker_main(**bound.main_kwargs())



def build_live_lineage_factory(*, runtime_config):
    """Bind lineage collection to trusted runtime identities."""

    from app.services.postgres_periodic_lineage import (
        PeriodicLineageCollector,
    )

    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    write = runtime_config.external_safety_config.dns_config.write_config
    promotion = write.promotion_config

    target = {
        "fencing_target_id": promotion.primary_target_id,
        "cluster_uid": promotion.cluster_uid,
        "database_target_id": write.database_target_id,
    }

    def factory(*, connection, process_lock):
        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Idle worker connection required")

        return PeriodicLineageCollector(
            connection=connection,
            process_lock=process_lock,
            **target,
        )

    return factory


def run_downstream_bound_worker(
    *,
    runtime_config,
    provider,
    recovery_ingress_observer=None,
    external_origin_observer=None,
    probe=None,
    write_evidence_provider=None,
    lineage_collector_factory=None,
    approved=False,
    retry_provider=None,
):
    """Run the explicitly approved downstream runtime."""

    if retry_provider is not None:
        if not callable(retry_provider):
            raise TypeError("Invalid retry provider")

    if approved is not True:
        raise PermissionError(
            "Explicit worker startup approval required"
        )

    from app.services.recovery_downstream_runtime_factory import (
        build_downstream_runtime,
    )

    bound = build_downstream_runtime(
        runtime_config=runtime_config,
        provider=provider,
        write_evidence_provider=write_evidence_provider,
        recovery_ingress_observer=recovery_ingress_observer,
        external_origin_observer=external_origin_observer,
        probe=probe,
    )

    if lineage_collector_factory is None:
        lineage_collector_factory = build_live_lineage_factory(
            runtime_config=runtime_config,
        )

    if not callable(lineage_collector_factory):
        raise PermissionError(
            "Live lineage collector factory required"
        )

    retry_options = {}

    if retry_provider is not None:
        retry_options["retry_provider"] = retry_provider

    return worker_main(
        **bound.main_kwargs(),
        lineage_collector_factory=lineage_collector_factory,
        **retry_options,
    )


def run_configured_live_worker(
    *,
    previous_record,
    desired_record,
    external_target,
    environ=None,
    approved=False,
    retry_provider=None,
):
    """Assemble the configured live recovery runtime."""

    if retry_provider is not None:
        if not callable(retry_provider):
            raise TypeError("Invalid retry provider")

    if approved is not True:
        raise PermissionError(
            "Explicit worker startup approval required"
        )

    from app.services.recovery_live_env import (
        load_live_runtime_config,
    )
    from app.services.live_infrastructure_provider import (
        build_live_provider,
    )

    runtime_config = load_live_runtime_config(
        previous_record=previous_record,
        desired_record=desired_record,
        external_target=external_target,
        environ=environ,
    )

    if not runtime_config.external_safety_config.target.service_health_only:
        raise PermissionError(
            "Explicit service-health policy required"
        )

    provider = build_live_provider()

    retry_options = {}

    if retry_provider is not None:
        retry_options["retry_provider"] = retry_provider

    return run_downstream_bound_worker(
        runtime_config=runtime_config,
        provider=provider,
        approved=True,
        **retry_options,
    )


def main(*, retry_provider=None):
    if retry_provider is not None:
        if not callable(retry_provider):
            raise TypeError("Invalid retry provider")

    import argparse
    import sys

    from app.models.cloudflare_dns import DNSRecordSnapshot
    from app.models.external_service_verification import (
        ExternalServiceTarget,
        SERVICE_HEALTH_ONLY,
    )
    from app.services.recovery_live_env import (
        load_live_runtime_config,
    )

    parser = argparse.ArgumentParser(
        description="Elderberry bound recovery worker",
    )

    mode = parser.add_mutually_exclusive_group(required=True)

    mode.add_argument(
        "--check-config",
        action="store_true",
    )

    mode.add_argument(
        "--approve-live-startup",
        action="store_true",
    )

    parser.add_argument(
        "--service-id",
        required=True,
    )

    args, worker_args = parser.parse_known_args()

    common = {
        "zone_id": "11111111111111111111111111111111",
        "record_id": "22222222222222222222222222222222",
        "name": "service.example.invalid",
        "record_type": "CNAME",
        "proxied": True,
        "ttl": 1,
    }

    previous_record = DNSRecordSnapshot(
        **common,
        content="aws.example.invalid",
    )

    desired_record = DNSRecordSnapshot(
        **common,
        content="onprem.example.invalid",
    )

    external_target = ExternalServiceTarget(
        service_id=args.service_id,
        hostname="service.example.invalid",
        health_path="/api/coupons/status",
        expected_recovery_site_id="onprem",
        expected_origin_id=SERVICE_HEALTH_ONLY,
        expected_http_status=200,
        cloudflare_proxied=True,
    )

    configuration = {
        "previous_record": previous_record,
        "desired_record": desired_record,
        "external_target": external_target,
    }

    if args.check_config:
        if retry_provider is not None:
            raise PermissionError(
                "Retry provider forbidden in configuration mode"
            )
        if worker_args:
            parser.error("Unexpected worker arguments")

        runtime_config = load_live_runtime_config(
            **configuration,
        )

        if not runtime_config.external_safety_config.target.service_health_only:
            raise PermissionError("Service-health policy required")

        from app.services.recovery_downstream_runtime_factory import (
            build_downstream_runtime,
        )
        from app.services.live_infrastructure_provider import (
            build_live_provider,
        )
        from app.services.recovery_bound_runtime import (
            BoundRuntimeProvider,
        )

        bound = build_downstream_runtime(
            runtime_config=runtime_config,
            provider=build_live_provider(),
        )

        if type(bound) is not BoundRuntimeProvider:
            raise PermissionError("Invalid bound runtime")

        kwargs = bound.main_kwargs()

        if (
            kwargs.get("runtime_config") is not runtime_config
            or kwargs.get("dispatch_provider") is not bound
        ):
            raise PermissionError("Runtime binding mismatch")

        lineage_factory = build_live_lineage_factory(
            runtime_config=runtime_config,
        )

        if not callable(lineage_factory):
            raise PermissionError("Lineage factory unavailable")

        print("PASS: Runtime configuration validated")
        print("PASS: Bound runtime assembled")
        print("PASS: Lineage factory assembled")
        print("Worker startup: NONE")
        print("Infrastructure mutations: NONE")

        return 0

    original_argv = sys.argv[:]

    try:
        sys.argv = [original_argv[0], *worker_args]

        retry_options = {}

        if retry_provider is not None:
            retry_options["retry_provider"] = retry_provider

        return run_configured_live_worker(
            **configuration,
            approved=True,
            **retry_options,
        )

    finally:
        sys.argv = original_argv



if __name__ == "__main__":
    main()
