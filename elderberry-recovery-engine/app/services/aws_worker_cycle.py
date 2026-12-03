"""Connect AWS submission and polling to the existing worker.

This cycle does not authorize live mutation, promotion,
retry, finalization or lock release.
"""

import os

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


class AWSWorkerCycle:

    def __init__(self, *, worker):
        if type(worker) is not AutomaticRecoveryWorker:
            raise TypeError("AutomaticRecoveryWorker required")

        self._worker = worker

    def _assert_context(self):
        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeError(
                "Automatic recovery disabled"
            )

        self._worker._process_lock.assert_owned()

        if self._worker._connection.in_transaction:
            raise RuntimeError(
                "Unexpected active transaction"
            )

    def submit_prepared(
        self,
        *,
        request,
        plan,
        dispatch,
        stage_service,
        mutation_client,
    ):
        self._assert_context()

        result = self._worker.submit_aws_fencing(
            request=request,
            plan=plan,
            dispatch=dispatch,
            stage_service=stage_service,
            mutation_client=mutation_client,
        )

        self._assert_context()

        return result

    def resume_submission(
        self,
        *,
        operation_id,
        read_clients,
        timeout_seconds=120,
        interval_seconds=5,
        max_attempts=30,
    ):
        self._assert_context()

        result = self._worker.poll_aws_submission(
            operation_id=operation_id,
            read_clients=read_clients,
            timeout_seconds=timeout_seconds,
            interval_seconds=interval_seconds,
            max_attempts=max_attempts,
        )

        self._assert_context()

        return result

    def hold_unverified(self, *, operation_id):
        self._assert_context()

        result = self._worker.hold_unverified_aws_fencing(
            operation_id=operation_id,
        )

        self._assert_context()

        return result
