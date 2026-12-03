"""Bind PostgreSQL live evidence to the worker context."""

import sqlite3

from app.services.postgres_live_evidence_collector import (
    PostgresLiveEvidenceCollector,
)


class PostgresBoundEvidenceProvider:

    def __init__(self, *, provider_id):
        if (
            type(provider_id) is not str
            or not provider_id
            or provider_id != provider_id.strip()
            or provider_id.startswith("internal:")
        ):
            raise ValueError("Invalid provider identity")

        self._provider_id = provider_id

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
        process_lock.assert_owned()

        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid worker connection")

        if connection.in_transaction:
            raise PermissionError(
                "Idle worker connection required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

        collector = PostgresLiveEvidenceCollector(
            connection=connection,
            process_lock=process_lock,
            provider_id=self._provider_id,
        )

        if not callable(collector):
            raise TypeError(
                "Invalid PostgreSQL collector"
            )

        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError(
                "Unexpected binding transaction"
            )

        return collector
