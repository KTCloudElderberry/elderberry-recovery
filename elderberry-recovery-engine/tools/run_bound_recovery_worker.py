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


def main():
    raise SystemExit(
        "BLOCKED: Authoritative live dependencies "
        "and explicit startup approval required"
    )


if __name__ == "__main__":
    main()
