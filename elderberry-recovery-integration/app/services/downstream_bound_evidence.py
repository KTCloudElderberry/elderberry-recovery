"""Bind downstream observations to the active worker."""

import sqlite3

from app.services.downstream_postgres_readback import (
    observe_downstream_postgres,
)


class DownstreamBoundEvidenceProvider:

    def __init__(self, *, collector):
        if not callable(collector):
            raise TypeError("Invalid downstream collector")

        self._collector = collector

    def __call__(self, request):
        raise PermissionError(
            "Worker context binding required"
        )

    def bind_worker_context(
        self,
        *,
        connection,
        process_lock,
    ):
        def guard():
            process_lock.assert_owned()

            if type(connection) is not sqlite3.Connection:
                raise TypeError("Invalid worker connection")

            if connection.in_transaction:
                raise PermissionError(
                    "Idle connection required"
                )

            if connection.execute(
                "PRAGMA foreign_keys"
            ).fetchone()[0] != 1:
                raise PermissionError(
                    "Foreign keys required"
                )

        guard()

        def observe(request):
            guard()

            postgres = observe_downstream_postgres(
                connection=connection,
                process_lock=process_lock,
                request=request,
            )

            if (
                postgres.get("event_id") != request.event_id
                or postgres.get("incident_id") != request.incident_id
                or postgres.get("operation_id") != request.operation_id
                or postgres.get("write_operation_id")
                    != request.write_operation_id
                or postgres.get("primary_role_confirmed") is not True
                or postgres.get("database_identity_confirmed") is not True
                or postgres.get("durable_write_evidence_confirmed") is not True
                or postgres.get("probe_readback_confirmed") is not True
                or postgres.get("new_write_performed") is not False
                or postgres.get("execution_authorized") is not False
            ):
                raise PermissionError(
                    "Downstream PostgreSQL evidence rejected"
                )

            guard()

            result = self._collector(
                request=request,
                connection=connection,
                process_lock=process_lock,
                postgres_evidence=postgres,
            )

            guard()

            return result

        return observe
