"""Explicit dependency assembly for recovery runtime."""

from app.services.recovery_runtime_assembly import (
    build_runtime_assembly,
)

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)

from tools.run_recovery_worker import (
    main as worker_main,
)


def prepare_runtime(*, runtime_config, dependencies):
    if type(runtime_config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    if type(dependencies) is not dict:
        raise TypeError("Invalid runtime dependencies")

    required = {
        "configured_fencing_target_id",
        "provider",
        "promotion_gate",
        "write_gate",
        "dns_gate",
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_gate",
        "external_evidence_provider",
        "probe",
        "postgres_identity_provider",
        "dns_execution_provider",
    }

    if set(dependencies) != required:
        raise ValueError("Incomplete runtime dependencies")

    return build_runtime_assembly(
        runtime_config=runtime_config,
        **dependencies,
    )


def main():
    raise SystemExit(
        "BLOCKED: authoritative live dependencies "
        "and approved production startup required"
    )


if __name__ == "__main__":
    main()
