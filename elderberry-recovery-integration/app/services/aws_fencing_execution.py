"""Offline AWS fencing execution integration.

The execution adapter deliberately has no live AWS
mutation transport. It exercises the durable execution
boundaries using explicitly synthetic AWS responses.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import copy
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)
from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
)
from app.db.aws_submission_guard import (
    AWSSubmissionGuard,
)

from app.models.primary_fencing import FencingRequest
from app.models.recovery_execution_journal import (
    JournalStatus,
)
from app.services.aws_fencing_plan import (
    AWSFencingPlan,
)
from app.services.aws_fencing_receipt import (
    parse_submission_response,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)


class AWSFencingExecutionError(RuntimeError):
    pass


@dataclass(frozen=True)
class AWSFencingExecutionDecision:

    reason: str
    update_id: str | None = None
    receipt_persisted: bool = False
    journal_result_persisted: bool = False
    reconcile_required: bool = False

    @property
    def live_mutation_authorized(self):
        return False

    @property
    def retry_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


def validate_execution_plan(*, request, plan):

    if type(request) is not FencingRequest:
        raise AWSFencingExecutionError(
            "Invalid fencing request"
        )

    if type(plan) is not AWSFencingPlan:
        raise AWSFencingExecutionError(
            "Invalid fencing plan"
        )

    if FencingRequest.model_validate(
        request.model_dump()
    ) != request:
        raise AWSFencingExecutionError(
            "Invalid request roundtrip"
        )

    if (
        request.operation_id != plan.operation_id
        or request.target_id != plan.nodegroup_arn
    ):
        raise AWSFencingExecutionError(
            "Plan identity mismatch"
        )

    now = datetime.now(timezone.utc)

    if (
        request.requested_at.tzinfo is None
        or plan.planned_at.tzinfo is None
        or not request.requested_at
            <= plan.planned_at <= now
        or (
            now - request.requested_at
        ).total_seconds() > 30
    ):
        raise AWSFencingExecutionError(
            "Stale execution plan"
        )

    parameters = plan.parameters

    if (
        parameters.get("clusterName")
            != "example-eks-cluster"
        or parameters.get("nodegroupName")
            != plan.nodegroup_name
        or parameters.get("scalingConfig") != {
            "minSize": 0,
            "maxSize": plan.original_max_size,
            "desiredSize": 0,
        }
        or parameters.get("clientRequestToken")
            != plan.client_request_token
    ):
        raise AWSFencingExecutionError(
            "Invalid execution parameters"
        )

    return copy.deepcopy(parameters)


def record_synthetic_submission(*, connection, process_lock, stage_service, request, plan, dispatch, synthetic_response):
    """Preserve the existing offline execution interface."""

    def submit(parameters):
        return synthetic_response
    return _submit_with_durable_guard(connection=connection, process_lock=process_lock, stage_service=stage_service, request=request, plan=plan, dispatch=dispatch, submit=submit)


def _submit_with_durable_guard(*, connection, process_lock, stage_service, request, plan, dispatch, submit):
    """Exercise the durable submission boundary with an isolated test transport only."""
    if not callable(submit):
        raise AWSFencingExecutionError('Invalid isolated submission transport')
    if type(connection) is not sqlite3.Connection:
        raise AWSFencingExecutionError('Invalid database connection')
    if type(process_lock) is not RecoveryProcessLock:
        raise AWSFencingExecutionError('Invalid process lock')
    if type(stage_service) is not RecoveryStageExecutionService:
        raise AWSFencingExecutionError('Invalid stage service')
    if stage_service._connection is not connection or stage_service._process_lock is not process_lock:
        raise AWSFencingExecutionError('Stage execution context mismatch')
    if connection.in_transaction:
        raise AWSFencingExecutionError('Unexpected active transaction')
    if connection.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
        raise AWSFencingExecutionError('Foreign keys disabled')
    from pathlib import Path
    dbs = connection.execute('PRAGMA database_list').fetchall()
    main = [row[2] for row in dbs if row[1] == 'main']
    if len(main) != 1 or not main[0]:
        raise AWSFencingExecutionError('Missing isolated database')
    path = Path(main[0]).resolve()
    if not path.is_relative_to(Path('/tmp')) or not any((part.startswith('pytest-') for part in path.parts)):
        raise AWSFencingExecutionError('Non-test database prohibited')
    process_lock.assert_owned()
    validate_execution_plan(request=request, plan=plan)
    stage_service.assert_dispatch_context(request=request, dispatch=dispatch)
    if dispatch.status is not JournalStatus.DISPATCHING:
        raise AWSFencingExecutionError('Dispatch not recorded')
    aws = AWSFencingRecordRepository(connection)
    record = aws.load(operation_id=request.operation_id)
    if record['state'] != 'PREPARED':
        raise AWSFencingExecutionError('Submission already recorded')
    if record['plan']['operation_id'] != request.operation_id:
        raise AWSFencingExecutionError('Persisted plan identity mismatch')
    from dataclasses import asdict
    import json
    expected_plan = json.loads(json.dumps(asdict(plan), default=lambda value: value.isoformat()))
    if record['plan'] != expected_plan:
        raise AWSFencingExecutionError('Persisted plan changed')
    if FencingRequest.model_validate(record['request']) != request:
        raise AWSFencingExecutionError('Persisted request changed')
    submission_guard = AWSSubmissionGuard(connection=connection, process_lock=process_lock)
    submission_guard.install_schema()
    submission_guard.begin_submission(operation_id=request.operation_id)
    try:
        process_lock.assert_owned()
        if connection.in_transaction:
            raise AWSFencingExecutionError('Submission guard transaction not committed')
        guard_record = submission_guard.load(operation_id=request.operation_id)
        if guard_record is None or guard_record['state'] != 'SUBMISSION_STARTED' or guard_record['update_id'] is not None:
            raise AWSFencingExecutionError('Durable submission guard not established')
        parameters = validate_execution_plan(request=request, plan=plan)
        stage_service.assert_dispatch_context(request=request, dispatch=dispatch)
        process_lock.assert_owned()
        response = submit(parameters)
        process_lock.assert_owned()
        receipt = parse_submission_response(request=request, plan=plan, response=response, dispatch_recorded_at=dispatch.recorded_at)
    except Exception:
        submission_guard.require_reconciliation(operation_id=request.operation_id)
        raise
    connection.execute('BEGIN IMMEDIATE')
    try:
        process_lock.assert_owned()
        aws.record_receipt(receipt=receipt)
        process_lock.assert_owned()
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    if receipt.reconcile_required:
        submission_guard.require_reconciliation(operation_id=request.operation_id)
        return reconcile_unknown_submission(connection=connection, process_lock=process_lock, operation_id=request.operation_id)
    submission_guard.confirm_receipt(operation_id=request.operation_id, update_id=receipt.update_id)
    operation = dispatch.operation
    try:
        process_lock.assert_owned()
        stage_service._journal.record_result(request=request, attempt_id=operation.attempt_id, lock_acquired_at=operation.lock_acquired_at, result=receipt.result, expected_executor='aws:eks-fencing', execution_evidence_reference=receipt.evidence_reference)
    except Exception:
        return AWSFencingExecutionDecision(reason='JOURNAL_RESULT_REPAIR_REQUIRED', update_id=receipt.update_id, receipt_persisted=True, reconcile_required=True)
    process_lock.assert_owned()
    latest = stage_service._repository.get_latest(request.operation_id)
    if latest is None or latest.status is not JournalStatus.RESULT_RECORDED or latest.execution_evidence_reference != receipt.evidence_reference:
        return AWSFencingExecutionDecision(reason='JOURNAL_RESULT_REPAIR_REQUIRED', update_id=receipt.update_id, receipt_persisted=True, reconcile_required=True)
    return AWSFencingExecutionDecision(reason='SYNTHETIC_SUBMISSION_RECORDED', update_id=receipt.update_id, receipt_persisted=True, journal_result_persisted=True)

def reconcile_unknown_submission(
    *,
    connection,
    process_lock,
    operation_id,
):
    """Reconcile a durable unknown submission.

    Never resubmit an AWS mutation.
    Retain the global recovery lock.
    """

    from pathlib import Path
    from datetime import datetime

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    from app.db.recovery_orchestration_repository import (
        RecoveryOrchestrationRepository,
    )

    from app.services.recovery_execution_journal import (
        RecoveryExecutionJournalService,
        build_journal_operation,
    )

    from app.models.recovery import RecoveryStatus

    from app.models.recovery_execution_journal import (
        STAGE_ORDER,
    )

    if type(connection) is not sqlite3.Connection:
        raise AWSFencingExecutionError(
            "Invalid database connection"
        )

    if type(process_lock) is not RecoveryProcessLock:
        raise AWSFencingExecutionError(
            "Invalid process lock"
        )

    if connection.in_transaction:
        raise AWSFencingExecutionError(
            "Unexpected transaction"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise AWSFencingExecutionError(
            "Foreign keys disabled"
        )

    main = [
        row[2]
        for row in connection.execute(
            "PRAGMA database_list"
        )
        if row[1] == "main"
    ]

    if len(main) != 1 or not main[0]:
        raise AWSFencingExecutionError(
            "Missing isolated database"
        )

    path = Path(main[0]).resolve()

    if (
        not path.is_relative_to(Path("/tmp"))
        or not any(
            part.startswith("pytest-")
            for part in path.parts
        )
    ):
        raise AWSFencingExecutionError(
            "Non-test database prohibited"
        )

    process_lock.assert_owned()

    aws = AWSFencingRecordRepository(connection)

    repository = RecoveryExecutionJournalRepository(
        connection=connection
    )

    journal = RecoveryExecutionJournalService(
        repository=repository
    )

    states = RecoveryOrchestrationRepository(
        connection=connection,
        process_lock=process_lock,
    )

    record = aws.load(
        operation_id=operation_id
    )

    if record["state"] != "RECONCILE_REQUIRED":
        raise AWSFencingExecutionError(
            "Unknown submission not established"
        )

    request = FencingRequest.model_validate(
        record["request"]
    )

    latest = repository.get_latest(operation_id)

    if latest is None:
        raise AWSFencingExecutionError(
            "Missing journal operation"
        )

    operation = latest.operation

    expected = build_journal_operation(
        request=request,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    )

    if (
        operation != expected
        or operation.operation_id != operation_id
        or operation.stage != STAGE_ORDER[0]
    ):
        raise AWSFencingExecutionError(
            "Journal operation mismatch"
        )

    def active_status():

        process_lock.assert_owned()

        row = connection.execute("""
            SELECT e.incident_id,
                   e.incident_status,
                   e.failure_type,
                   e.status,
                   l.acquired_at
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
        """, (operation.event_id,)).fetchone()

        if (
            row is None
            or row[0] != operation.incident_id
            or row[1] != "OPEN"
            or row[2] != "SITE_OUTAGE"
            or datetime.fromisoformat(row[4])
                != operation.lock_acquired_at
        ):
            raise AWSFencingExecutionError(
                "Recovery context changed"
            )

        return RecoveryStatus(row[3])

    current = active_status()

    reason = "AWS_SUBMISSION_OUTCOME_UNKNOWN"

    if latest.status is JournalStatus.DISPATCHING:

        if current is not RecoveryStatus.VALIDATING:
            raise AWSFencingExecutionError(
                "Unexpected recovery state"
            )

        journal.record_reconcile_required(
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
            reason=reason,
        )

    elif latest.status is JournalStatus.RECONCILE_REQUIRED:

        if current not in (
            RecoveryStatus.VALIDATING,
            RecoveryStatus.HOLD,
        ):
            raise AWSFencingExecutionError(
                "Invalid reconciliation state"
            )

    else:
        raise AWSFencingExecutionError(
            "Unsupported journal state"
        )

    latest = repository.get_latest(operation_id)

    if (
        latest.operation != operation
        or latest.status
            is not JournalStatus.RECONCILE_REQUIRED
    ):
        raise AWSFencingExecutionError(
            "Reconciliation not persisted"
        )

    current = active_status()

    if current is RecoveryStatus.VALIDATING:

        states.transition_owned(
            event_id=operation.event_id,
            incident_id=operation.incident_id,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
            expected_status=RecoveryStatus.VALIDATING,
            new_status=RecoveryStatus.HOLD,
            reason=reason,
        )

    if active_status() is not RecoveryStatus.HOLD:
        raise AWSFencingExecutionError(
            "HOLD not persisted"
        )

    process_lock.assert_owned()

    return AWSFencingExecutionDecision(
        reason=reason,
        update_id=record["update_id"],
        receipt_persisted=True,
        reconcile_required=True,
    )



def record_sdk_submission(
    *,
    connection,
    process_lock,
    stage_service,
    request,
    plan,
    dispatch,
    mutation_client,
):
    """Connect the SDK transport to the isolated durable boundary.

    Live AWS mutation remains prohibited in this entry point.
    """
    from app.services.aws_fencing_mutation_client import (
        AWSFencingMutationClient,
    )
    from botocore.stub import Stubber

    if type(mutation_client) is not AWSFencingMutationClient:
        raise AWSFencingExecutionError(
            "Invalid AWS mutation client"
        )

    process_lock.assert_owned()

    parameters = validate_execution_plan(
        request=request,
        plan=plan,
    )

    if (
        parameters["nodegroupName"]
        != mutation_client._nodegroup_name
    ):
        raise AWSFencingExecutionError(
            "AWS mutation target mismatch"
        )

    # A stubbed SDK is mandatory until the production
    # mutation boundary is explicitly authorized.
    from app.services.postgres_fencing_dispatch_trust import (
        FencingDispatchTrustValidator,
    )

    validator = FencingDispatchTrustValidator(
        connection=connection,
        process_lock=process_lock,
    )

    trust_before = validator.validate(
        request=request,
        stage_service=stage_service,
        expected_status=JournalStatus.DISPATCHING,
    )

    def guarded_submit(actual_parameters):
        process_lock.assert_owned()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        trust_now = validator.validate(
            request=request,
            stage_service=stage_service,
            expected_status=JournalStatus.DISPATCHING,
        )

        if trust_now != trust_before:
            raise AWSFencingExecutionError(
                "PostgreSQL trust changed before AWS submission"
            )

        if actual_parameters != validate_execution_plan(
            request=request,
            plan=plan,
        ):
            raise AWSFencingExecutionError(
                "AWS submission parameters changed"
            )

        process_lock.assert_owned()

        return mutation_client.submit(
            actual_parameters
        )

    handlers = mutation_client._eks.meta.events

    def deny_live_request(**kwargs):
        raise AWSFencingExecutionError(
            "Live AWS mutation prohibited"
        )

    handlers.register_first(
        "before-send.eks.UpdateNodegroupConfig",
        deny_live_request,
    )

    try:
        return _submit_with_durable_guard(
            connection=connection,
            process_lock=process_lock,
            stage_service=stage_service,
            request=request,
            plan=plan,
            dispatch=dispatch,
            submit=guarded_submit,
        )
    finally:
        handlers.unregister(
            "before-send.eks.UpdateNodegroupConfig",
            deny_live_request,
        )


def record_approved_live_submission(
    *,
    connection,
    process_lock,
    stage_service,
    request,
    plan,
    dispatch,
    mutation_client,
    approval_path,
):
    """One-time approved AWS integration test.

    Preserve the existing durable submission boundary.
    Never authorize promotion or automatic resubmission.
    """
    raise AWSFencingExecutionError(
        "LIVE_AWS_SUBMISSION_REQUIRES_AUTHORITATIVE_TRUST"
    )

    import os
    import json
    import stat
    from pathlib import Path
    from dataclasses import replace
    from datetime import datetime, timezone

    from app.services.aws_fencing_mutation_client import (
        AWSFencingMutationClient,
    )

    if os.environ.get(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
    ) != "true":
        raise AWSFencingExecutionError(
            "Automatic recovery disabled"
        )

    if type(mutation_client) is not AWSFencingMutationClient:
        raise AWSFencingExecutionError(
            "Invalid mutation client"
        )

    process_lock.assert_owned()

    parameters = validate_execution_plan(
        request=request,
        plan=plan,
    )

    stage_service.assert_dispatch_context(
        request=request,
        dispatch=dispatch,
    )

    approval = Path(approval_path)

    if not approval.is_absolute():
        raise AWSFencingExecutionError(
            "Absolute approval path required"
        )

    if approval.is_symlink():
        raise AWSFencingExecutionError(
            "Approval symlink prohibited"
        )

    metadata = approval.stat()

    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_uid != os.getuid()
        or stat.S_IMODE(metadata.st_mode) != 0o600
    ):
        raise AWSFencingExecutionError(
            "Unsafe approval file"
        )

    data = json.loads(approval.read_text())

    expected_keys = {
        "operation_id",
        "cluster_name",
        "nodegroup_name",
        "nodegroup_arn",
        "scaling",
        "expires_at",
        "approved",
    }

    if set(data) != expected_keys:
        raise AWSFencingExecutionError(
            "Invalid approval format"
        )

    expires = datetime.fromisoformat(
        data["expires_at"]
    )

    remaining = (
        expires - datetime.now(timezone.utc)
    ).total_seconds()

    if not 0 < remaining <= 300:
        raise AWSFencingExecutionError(
            "Approval expired or invalid"
        )

    if (
        data["approved"] is not True
        or data["operation_id"] != request.operation_id
        or data["cluster_name"] != "example-eks-cluster"
        or data["nodegroup_name"]
            != "example-eks-nodegroup"
        or data["nodegroup_arn"] != plan.nodegroup_arn
        or plan.nodegroup_name != data["nodegroup_name"]
        or mutation_client._nodegroup_name
            != data["nodegroup_name"]
        or data["scaling"] != {
            "minSize": 0,
            "maxSize": 2,
            "desiredSize": 0,
        }
        or parameters["scalingConfig"] != data["scaling"]
    ):
        raise AWSFencingExecutionError(
            "Approval target mismatch"
        )

    # Recheck the actual target before submission.
    actual = mutation_client._eks.describe_nodegroup(
        clusterName="example-eks-cluster",
        nodegroupName=data["nodegroup_name"],
    )["nodegroup"]

    if (
        actual["nodegroupArn"] != data["nodegroup_arn"]
        or actual["status"] != "ACTIVE"
        or actual["scalingConfig"] != {
            "minSize": 0,
            "maxSize": 2,
            "desiredSize": 2,
        }
    ):
        raise AWSFencingExecutionError(
            "Actual AWS baseline changed"
        )

    process_lock.assert_owned()

    def submit(actual_parameters):
        process_lock.assert_owned()

        if actual_parameters != parameters:
            raise AWSFencingExecutionError(
                "Approved parameters changed"
            )

        if datetime.now(timezone.utc) >= expires:
            raise AWSFencingExecutionError(
                "Approval expired before submission"
            )

        # Consume approval before sending the mutation.
        # A consumed approval cannot be reused.
        consumed = approval.with_name(
            approval.name + ".consumed"
        )

        os.link(approval, consumed)
        approval.unlink()

        directory_fd = os.open(
            approval.parent,
            os.O_RDONLY | os.O_DIRECTORY,
        )

        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

        return mutation_client.submit(
            actual_parameters
        )

    decision = _submit_with_durable_guard(
        connection=connection,
        process_lock=process_lock,
        stage_service=stage_service,
        request=request,
        plan=plan,
        dispatch=dispatch,
        submit=submit,
    )

    if decision.reason == "SYNTHETIC_SUBMISSION_RECORDED":
        decision = replace(
            decision,
            reason="LIVE_SUBMISSION_RECORDED",
        )

    return decision
