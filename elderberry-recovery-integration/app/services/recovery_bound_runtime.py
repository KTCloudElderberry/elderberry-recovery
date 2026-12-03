"""Bind durable verification providers to the worker context."""

import sqlite3

from app.services.recovery_runtime_assembly import (
    build_runtime_assembly,
)
from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)
from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)
from app.services.recovery_runtime_dns_evidence import (
    RuntimeDNSEvidenceProvider,
)


class BoundRuntimeProvider:

    REQUIRED = frozenset({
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
    })

    def __init__(self, *, runtime_config, dependencies):

        if type(runtime_config) is not RecoveryRuntimeConfig:
            raise TypeError("Invalid runtime configuration")

        if type(dependencies) is not dict:
            raise TypeError("Invalid runtime dependencies")

        if set(dependencies) != self.REQUIRED:
            raise ValueError("Incomplete runtime dependencies")

        if any(value is None for value in dependencies.values()):
            raise ValueError("Missing runtime dependency")

        self._runtime_config = runtime_config
        self._dependencies = dict(dependencies)

    def __call__(self, *, successor, connection, process_lock):

        process_lock.assert_owned()

        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid worker connection")

        if connection.in_transaction:
            raise RuntimeError("Idle worker connection required")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise RuntimeError("Foreign keys required")

        postgres_provider = JournalPostgresTrustProvider(
            connection=connection,
            process_lock=process_lock,
        )

        dns_provider = RuntimeDNSEvidenceProvider(
            connection=connection,
            process_lock=process_lock,
        )

        dependencies = dict(self._dependencies)

        for name in (
            "write_evidence_provider",
            "dns_evidence_provider",
            "external_evidence_provider",
        ):
            dependency = dependencies[name]

            binder = getattr(
                type(dependency),
                "bind_worker_context",
                None,
            )

            if binder is None:
                continue

            if not callable(binder):
                raise TypeError(
                    "Invalid evidence context binder"
                )

            process_lock.assert_owned()

            bound_provider = dependency.bind_worker_context(
                connection=connection,
                process_lock=process_lock,
            )

            if not callable(bound_provider):
                raise TypeError(
                    "Invalid bound evidence provider"
                )

            process_lock.assert_owned()

            if connection.in_transaction:
                raise RuntimeError(
                    "Unexpected evidence binding transaction"
                )

            dependencies[name] = bound_provider

        assembly = build_runtime_assembly(
            runtime_config=self._runtime_config,
            postgres_identity_provider=postgres_provider,
            dns_execution_provider=dns_provider,
            **dependencies,
        )

        result = assembly.dispatch_provider(
            successor=successor,
            connection=connection,
            process_lock=process_lock,
        )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected runtime transaction")

        return result

    def main_kwargs(self):
        return {
            "runtime_config": self._runtime_config,
            "dispatch_provider": self,
        }
