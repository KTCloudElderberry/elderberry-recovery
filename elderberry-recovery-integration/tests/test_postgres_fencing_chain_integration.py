from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import boto3
import pytest

from botocore.stub import Stubber

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)
from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
)
from app.db.aws_submission_guard import (
    AWSSubmissionGuard,
)
from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)
from app.models.recovery_execution_journal import (
    JournalStatus,
)
from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.services.aws_fencing_mutation_client import (
    AWSFencingMutationClient,
)
from app.services.aws_fencing_plan import (
    AWSFencingPlan,
)
from app.services.postgres_fencing_dispatch_trust import (
    FencingDispatchTrustValidator,
)
from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from test_postgres_worker_prefencing_behavior import tmp_path, observations, worker_context, run_worker, assert_intent, assert_lock




# Test-local target, selected before DB setup.
CHAIN_TARGET = (
    "arn:aws:eks:ap-northeast-2:123456789012:"
    "nodegroup/example-eks-cluster/synthetic-group/"
    + str(uuid4())
)


import test_postgres_atomic_fencing_intent as _atomic_context_module

_atomic_context_globals = dict(
    vars(_atomic_context_module)
)
_atomic_context_globals["CHAIN_TARGET"] = CHAIN_TARGET

exec(
    compile('def atomic_context(tmp_path, monkeypatch):\n    lock_dir = tmp_path / "lock"\n    lock_dir.mkdir(mode=0o700)\n    lock_dir.chmod(0o700)\n\n    lock = RecoveryProcessLock(lock_dir)\n    lock.acquire()\n\n    path = tmp_path / "recovery.sqlite3"\n    connection = None\n\n    try:\n        # Match the existing application initialization\n        # contract while keeping the database isolated.\n        assert path.is_absolute()\n        assert path.resolve().is_relative_to(\n            Path("/tmp").resolve()\n        )\n        assert any(\n            part.startswith("pytest-")\n            for part in path.resolve().parts\n        )\n        assert path.parent.resolve() == tmp_path.resolve()\n        assert not path.exists()\n        assert not path.is_symlink()\n\n        monkeypatch.setattr(\n            database,\n            "DB_PATH",\n            path,\n        )\n\n        assert database.DB_PATH == path\n\n        database.init_db()\n\n        assert path.is_file()\n        assert not path.is_symlink()\n\n        connection = database.get_connection()\n\n        main_path = next(\n            row[2]\n            for row in connection.execute(\n                "PRAGMA database_list"\n            )\n            if row[1] == "main"\n        )\n\n        assert Path(main_path).resolve() == path.resolve()\n\n        assert connection.execute(\n            "PRAGMA foreign_keys"\n        ).fetchone()[0] == 1\n\n        assert not connection.in_transaction\n\n        init_worker_runtime_schema(\n            connection=connection,\n            process_lock=lock,\n        )\n\n        assert not connection.in_transaction\n\n        trust = PostgresTrustRepository(\n            connection=connection,\n            process_lock=lock,\n        )\n\n        trust.install_schema()\n\n        # Initialize the actual durable request store.\n        # This initializer does not own the transaction.\n        lock.assert_owned()\n\n        assert not connection.in_transaction\n\n        connection.execute("BEGIN IMMEDIATE")\n\n        try:\n            install_request_store(connection)\n\n            assert connection.in_transaction\n\n            lock.assert_owned()\n\n            connection.commit()\n\n        except BaseException:\n            if connection.in_transaction:\n                connection.rollback()\n            raise\n\n        assert not connection.in_transaction\n\n        required_storage = {\n            "recovery_postgres_trust_evidence",\n            "recovery_execution_operations",\n            "recovery_execution_requests",\n            "recovery_execution_journal",\n        }\n\n        actual_storage = {\n            row[0]\n            for row in connection.execute(\n                """\n                SELECT name\n                FROM main.sqlite_master\n                WHERE type = \'table\'\n                """\n            )\n        }\n\n        assert required_storage <= actual_storage, (\n            "Missing atomic persistence tables",\n            required_storage - actual_storage,\n        )\n\n        for table in sorted(required_storage):\n            assert connection.execute(\n                f"SELECT COUNT(*) FROM main.{table}"\n            ).fetchone()[0] == 0\n\n        lock.assert_owned()\n\n        journal = RecoveryExecutionJournalRepository(\n            connection=connection,\n        )\n\n        # Actual application schema, not replacement\n        # CREATE TABLE declarations.\n        required = {\n            "recovery_events": {\n                "event_id",\n                "incident_id",\n                "incident_status",\n                "failure_type",\n                "status",\n            },\n            "recovery_execution_locks": {\n                "lock_name",\n                "event_id",\n                "acquired_at",\n            },\n            "diagnosis_event_history": {\n                "recovery_event_id",\n                "incident_id",\n                "status",\n            },\n            "recovery_execution_operations": {\n                "operation_id",\n                "event_id",\n            },\n        }\n\n        for table, expected in required.items():\n            columns = {\n                row[1]\n                for row in connection.execute(\n                    f"PRAGMA main.table_info({table})"\n                )\n            }\n\n            assert expected <= columns, (\n                table,\n                expected - columns,\n            )\n\n        acquired = datetime.now(timezone.utc)\n        event_id = str(uuid4())\n        incident_id = str(uuid4())\n\n        # Populate only an isolated test event.\n        values = {\n            "event_id": event_id,\n            "incident_id": incident_id,\n            "incident_status": "OPEN",\n            "failure_type": "SITE_OUTAGE",\n            "status": "VALIDATING",\n            "created_at": acquired.isoformat(),\n            "updated_at": acquired.isoformat(),\n            "detected_at": acquired.isoformat(),\n            "occurred_at": acquired.isoformat(),\n            "severity": "CRITICAL",\n            "source": "isolated-test",\n            "reason": "Synthetic atomic intent test",\n            "description": "Synthetic isolated event",\n            "message": "Synthetic isolated event",\n            "title": "Synthetic isolated event",\n        }\n\n        columns = connection.execute(\n            "PRAGMA main.table_info(recovery_events)"\n        ).fetchall()\n\n        selected = {\n            row[1]: values[row[1]]\n            for row in columns\n            if row[1] in values\n        }\n\n        # Fail rather than invent values for unknown\n        # required application columns.\n        missing = [\n            row[1]\n            for row in columns\n            if row[3]\n            and row[4] is None\n            and row[1] not in selected\n            and not (\n                row[5]\n                and row[2].upper() == "INTEGER"\n            )\n        ]\n\n        assert not missing, (\n            "Unmapped required event columns",\n            missing,\n        )\n\n        names = ", ".join(selected)\n        placeholders = ", ".join(\n            "?" for _ in selected\n        )\n\n        connection.execute(\n            f"""\n            INSERT INTO main.recovery_events\n                ({names})\n            VALUES ({placeholders})\n            """,\n            tuple(selected.values()),\n        )\n\n        connection.execute(\n            """\n            INSERT INTO main.recovery_execution_locks\n                (lock_name, event_id, acquired_at)\n            VALUES (?, ?, ?)\n            """,\n            (\n                "GLOBAL_RECOVERY",\n                event_id,\n                acquired.isoformat(),\n            ),\n        )\n\n        connection.commit()\n\n        observed = datetime.now(timezone.utc)\n        recorded = datetime.now(timezone.utc)\n\n        operation_id = str(uuid4())\n        attempt_id = str(uuid4())\n\n        evidence = PostgresTrustEvidence(\n            event_id=event_id,\n            incident_id=incident_id,\n            attempt_id=attempt_id,\n            fencing_operation_id=operation_id,\n            lock_acquired_at=acquired,\n            cluster_uid=str(uuid4()),\n            database_target_id="isolated-postgres",\n            system_identifier="123456789",\n            observed_at=observed,\n            recorded_at=recorded,\n            evidence_reference=(\n                "isolated:postgres-lineage:"\n                + str(uuid4())\n            ),\n        )\n\n        request = FencingRequest(\n            event_id=event_id,\n            incident_id=incident_id,\n            operation_id=operation_id,\n            target_id=CHAIN_TARGET,\n            requested_at=datetime.now(timezone.utc),\n        )\n\n        validator = PreFencingContextValidator(\n            connection=connection,\n            process_lock=lock,\n        )\n\n        validator.validate(\n            event_id=event_id,\n            incident_id=incident_id,\n            lock_acquired_at=acquired,\n        )\n\n        service = AtomicFencingIntentService(\n            connection=connection,\n            process_lock=lock,\n        )\n\n        yield {\n            "connection": connection,\n            "path": path,\n            "lock": lock,\n            "trust": trust,\n            "journal": journal,\n            "service": service,\n            "request": request,\n            "evidence": evidence,\n        }\n\n    finally:\n        try:\n            if connection is not None:\n                if connection.in_transaction:\n                    connection.rollback()\n\n                connection.close()\n        finally:\n            lock.release()',
            "<isolated-atomic_context>",
            "exec"),
    _atomic_context_globals,
)

atomic_context = pytest.fixture(
    _atomic_context_globals["atomic_context"]
)


import test_postgres_prefencing_intent as _integrated_context_module

_integrated_context_globals = dict(
    vars(_integrated_context_module)
)
_integrated_context_globals["CHAIN_TARGET"] = CHAIN_TARGET

exec(
    compile('def integrated_context(\n    atomic_context,\n    observations,\n):\n    data = atomic_context\n\n    connection = data["connection"]\n    lock = data["lock"]\n\n    repository = PostgresLineageRepository(\n        connection=connection,\n        process_lock=lock,\n    )\n\n    repository.install_schema()\n\n    targets = {\n        "fencing_target_id": CHAIN_TARGET,\n        "cluster_uid": data["evidence"].cluster_uid,\n        "database_target_id": "isolated-postgres",\n    }\n\n    aws, onprem = observations\n\n    baseline = repository.record_pair(\n        aws=aws,\n        onprem=onprem,\n        **targets,\n    )\n\n    # Synthetic test chronology:\n    # baseline must precede the incident lock generation.\n    acquired = datetime.now(timezone.utc)\n\n    assert type(baseline.recorded_at) is str\n\n    baseline_recorded_at = datetime.fromisoformat(\n        baseline.recorded_at\n    )\n\n    assert baseline_recorded_at.tzinfo is not None\n\n    assert (\n        baseline_recorded_at.utcoffset()\n        == timedelta(0)\n    )\n\n    assert baseline_recorded_at < acquired\n\n    result = connection.execute(\n        """\n        UPDATE main.recovery_execution_locks\n        SET acquired_at = ?\n        WHERE lock_name = \'GLOBAL_RECOVERY\'\n          AND event_id = ?\n        """,\n        (\n            acquired.isoformat(),\n            data["request"].event_id,\n        ),\n    )\n\n    assert result.rowcount == 1\n    connection.commit()\n\n    current = dict(onprem)\n\n    current["started_at"] = (\n        datetime.now(timezone.utc).isoformat()\n    )\n\n    current["checked_at"] = (\n        datetime.now(timezone.utc).isoformat()\n    )\n\n    arguments = {\n        "event_id": data["request"].event_id,\n        "incident_id": data["request"].incident_id,\n        "lock_acquired_at": acquired,\n        "baseline_id": baseline.baseline_id,\n        "onprem": current,\n        **targets,\n    }\n\n    service = PreFencingIntentService(\n        connection=connection,\n        process_lock=lock,\n        max_baseline_age_seconds=60,\n    )\n\n    data.update(\n        integrated_service=service,\n        arguments=arguments,\n        baseline=baseline,\n    )\n\n    assert counts(data) == (0, 0, 0, 0)\n\n    return data',
            "<isolated-integrated_context>",
            "exec"),
    _integrated_context_globals,
)

integrated_context = pytest.fixture(
    _integrated_context_globals["integrated_context"]
)

@pytest.fixture
def fencing_chain(worker_context, monkeypatch):

    data = worker_context

    assert data["request"].target_id == CHAIN_TARGET

    assert data["arguments"][
        "fencing_target_id"
    ] == CHAIN_TARGET

    arguments = data["worker_arguments"]

    assert arguments[
        "configured_target_id"
    ] == CHAIN_TARGET

    safety = arguments["safety_service"]

    assert safety._fencing_target == CHAIN_TARGET
    assert safety._connection is data["connection"]
    assert safety._process_lock is data["lock"]

    prepared = run_worker(data)

    assert_intent(data, prepared)

    assert prepared["request"].target_id == CHAIN_TARGET

    request = prepared["request"]
    intent = prepared["intent"]
    stage = prepared["stage_service"]

    connection = data["connection"]
    lock = data["lock"]

    trust = PostgresTrustRepository(
        connection=connection,
        process_lock=lock,
    )

    evidence = trust.load(
        fencing_operation_id=request.operation_id,
    )

    assert evidence is not None

    worker = AutomaticRecoveryWorker(
        connection=connection,
        process_lock=lock,
    )

    authorization = RecoveryExecutionAuthorization(
        process_lock=lock,
        repository=stage._repository,
        attempt_id=intent.operation.attempt_id,
        lock_acquired_at=(
            intent.operation.lock_acquired_at
        ),
    )

    calls = []

    def isolated_safety(**kwargs):

        assert kwargs["request"] == request

        calls.append("safety")

        now = datetime.now(timezone.utc)

        return SimpleNamespace(
            checked_at=now,
            result=SimpleNamespace(
                status=SimpleNamespace(
                    value="PASSED",
                ),
                checked_at=now,
            ),
        )

    # Replace only the infrastructure assessment.
    # Keep dispatch authorization and persistence real.

    monkeypatch.setattr(
        stage,
        "assess_intent_safety",
        isolated_safety,
    )

    validator = FencingDispatchTrustValidator(
        connection=connection,
        process_lock=lock,
    )

    assert validator.validate(
        request=request,
        stage_service=stage,
        expected_status=JournalStatus.INTENT_RECORDED,
    ) == evidence

    data.update(
        chain_worker=worker,
        chain_request=request,
        chain_intent=intent,
        chain_stage=stage,
        chain_trust=trust,
        chain_evidence=evidence,
        chain_authorization=authorization,
        chain_validator=validator,
        chain_calls=calls,
        chain_safety=(
            data["worker_arguments"]["safety_service"]
        ),
    )

    assert_lock(data)

    return data


def history(data):

    return data["chain_stage"]._repository.get_history(
        data["chain_request"].operation_id
    )


def assert_continuity(data):

    request = data["chain_request"]
    intent = data["chain_intent"]
    evidence = data["chain_evidence"]
    stage = data["chain_stage"]

    entries = history(data)

    assert entries[0] == intent

    assert all(
        entry.operation == intent.operation
        for entry in entries
    )

    assert [
        entry.revision for entry in entries
    ] == list(range(len(entries)))

    assert data["chain_trust"].load(
        fencing_operation_id=request.operation_id,
    ) == evidence

    operation, payload = (
        stage._repository.load_durable_request(
            operation_id=request.operation_id,
        )
    )

    assert operation == intent.operation

    assert restore_journal_request(
        operation=operation,
        request_json=payload,
    ) == request

    assert evidence.event_id == request.event_id
    assert evidence.incident_id == request.incident_id

    assert evidence.attempt_id == (
        operation.attempt_id
    )

    assert evidence.lock_acquired_at == (
        operation.lock_acquired_at
    )

    assert evidence.fencing_operation_id == (
        operation.operation_id
    )

    assert tuple(
        stage._repository.list_locked_operations()
    ) == (entries[-1],)

    connection = data["connection"]

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert_lock(data)


def prepare_dispatch(data):

    prepared = data[
        "chain_worker"
    ].prepare_fencing_dispatch(
        request=data["chain_request"],
        stage_service=data["chain_stage"],
        safety_service=data["chain_safety"],
        authorization=data["chain_authorization"],
    )

    assert prepared is not None

    assessment, dispatch = prepared

    assert dispatch.status is JournalStatus.DISPATCHING
    assert dispatch.revision == 1

    assert history(data) == (
        data["chain_intent"],
        dispatch,
    )

    assert data["chain_validator"].validate(
        request=data["chain_request"],
        stage_service=data["chain_stage"],
        expected_status=JournalStatus.DISPATCHING,
    ) == data["chain_evidence"]

    assert data["chain_calls"] == ["safety"]

    assert_continuity(data)

    return dispatch


def test_atomic_intent_to_worker_dispatch(fencing_chain):

    data = fencing_chain

    prepare_dispatch(data)

    assert_continuity(data)


def test_duplicate_dispatch_preserves_original_trust(
    fencing_chain,
):

    data = fencing_chain

    prepare_dispatch(data)

    before = tuple(
        data["connection"].iterdump()
    )

    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorkerError,
    )

    with pytest.raises(
        AutomaticRecoveryWorkerError,
        match="Fresh fencing intent required",
    ):

        data["chain_worker"].prepare_fencing_dispatch(
            request=data["chain_request"],
            stage_service=data["chain_stage"],
            safety_service=data["chain_safety"],
            authorization=data["chain_authorization"],
        )

    assert tuple(
        data["connection"].iterdump()
    ) == before

    assert data["chain_calls"] == ["safety"]

    assert_continuity(data)


def test_worker_recreation_preserves_dispatch(
    fencing_chain,
):

    data = fencing_chain

    dispatch = prepare_dispatch(data)

    recreated = AutomaticRecoveryWorker(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorkerError,
    )

    with pytest.raises(
        AutomaticRecoveryWorkerError,
        match="Fresh fencing intent required",
    ):

        recreated.prepare_fencing_dispatch(
            request=data["chain_request"],
            stage_service=data["chain_stage"],
            safety_service=data["chain_safety"],
            authorization=data["chain_authorization"],
        )

    assert history(data)[-1] == dispatch

    assert data["chain_calls"] == ["safety"]

    assert_continuity(data)


def test_atomic_trust_to_aws_durable_receipt(
    fencing_chain,
):

    data = fencing_chain

    request = data["chain_request"]
    stage = data["chain_stage"]

    connection = data["connection"]
    lock = data["lock"]

    arn = request.target_id

    # Do not replace the target identity after INTENT.
    # A non-AWS fixture target must be reviewed.

    assert arn.startswith("arn:aws:eks:"), (
        "Existing pre-fencing fixture requires "
        "an AWS-compatible target before INTENT"
    )

    prefix, resource = arn.split(":nodegroup/", 1)

    cluster_name, nodegroup_name, _ = (
        resource.split("/", 2)
    )

    now = datetime.now(timezone.utc)

    plan = AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=(
            prefix + ":cluster/" + cluster_name
        ),
        cluster_created_at=now-timedelta(days=1),
        nodegroup_arn=arn,
        nodegroup_name=nodegroup_name,
        original_max_size=2,
        original_instance_ids=("i-synthetic",),
        asg_names=("synthetic-asg",),
        client_request_token="a"*64,
        planned_at=now,
    )

    aws = AWSFencingRecordRepository(connection)

    lock.assert_owned()
    assert not connection.in_transaction

    connection.execute("BEGIN IMMEDIATE")

    try:
        aws.install_schema()

        assert connection.in_transaction
        lock.assert_owned()

        connection.commit()

    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise

    assert not connection.in_transaction

    guard = AWSSubmissionGuard(
        connection=connection,
        process_lock=lock,
    )

    guard.install_schema()

    connection.execute("BEGIN IMMEDIATE")

    try:

        aws.save_plan(
            request=request,
            plan=plan,
        )

        connection.commit()

    except BaseException:

        connection.rollback()
        raise

    dispatch = prepare_dispatch(data)

    update_id = str(uuid4())

    response = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "update": {
            "id": update_id,
            "type": "ConfigUpdate",
            "status": "InProgress",
            "errors": [],
        },
    }

    session = boto3.session.Session(
        aws_access_key_id="example-test-credential-not-for-production",
        aws_secret_access_key="example-test-credential-not-for-production",
        aws_session_token="example-test-credential-not-for-production",
        region_name="ap-northeast-2",
    )

    transport = AWSFencingMutationClient(
        session=session,
        nodegroup_name=nodegroup_name,
    )

    try:

        with Stubber(transport._eks) as stub:

            stub.add_response(
                "update_nodegroup_config",
                response,
                plan.parameters,
            )

            decision = data[
                "chain_worker"
            ].submit_aws_fencing(
                request=request,
                plan=plan,
                dispatch=dispatch,
                stage_service=stage,
                mutation_client=transport,
            )

            stub.assert_no_pending_responses()

        assert decision is not None

        record = aws.load(
            operation_id=request.operation_id,
        )

        guard_record = guard.load(
            operation_id=request.operation_id,
        )

        assert record["state"] == "RECEIPT_RECORDED"

        assert record["update_id"] == update_id

        assert record["receipt"]["update_id"] == (
            update_id
        )

        assert guard_record["state"] == (
            "RECEIPT_CONFIRMED"
        )

        assert guard_record["update_id"] == update_id

        entries = history(data)

        assert tuple(
            entry.status for entry in entries
        ) == (
            JournalStatus.INTENT_RECORDED,
            JournalStatus.DISPATCHING,
            JournalStatus.RESULT_RECORDED,
        )

        assert entries[-1].revision == 2

        for key in (
            "dispatch_authorized",
            "retry_authorized",
            "promotion_authorized",
            "lock_release_authorized",
        ):
            assert record[key] is False

        assert guard_record["retry_authorized"] is False

        assert guard_record[
            "live_mutation_authorized"
        ] is False

        assert_continuity(data)

        reopened = PostgresTrustRepository(
            connection=connection,
            process_lock=lock,
        )

        assert reopened.load(
            fencing_operation_id=request.operation_id,
        ) == data["chain_evidence"]

        assert_continuity(data)

    finally:

        transport.close()


def test_atomic_trust_to_durable_polling_evidence(
    fencing_chain,
):

    data = fencing_chain

    request = data["chain_request"]
    stage = data["chain_stage"]

    connection = data["connection"]
    lock = data["lock"]

    arn = request.target_id

    # Do not replace the target identity after INTENT.
    # A non-AWS fixture target must be reviewed.

    assert arn.startswith("arn:aws:eks:"), (
        "Existing pre-fencing fixture requires "
        "an AWS-compatible target before INTENT"
    )

    prefix, resource = arn.split(":nodegroup/", 1)

    cluster_name, nodegroup_name, _ = (
        resource.split("/", 2)
    )

    now = datetime.now(timezone.utc)

    plan = AWSFencingPlan(
        operation_id=request.operation_id,
        cluster_arn=(
            prefix + ":cluster/" + cluster_name
        ),
        cluster_created_at=now-timedelta(days=1),
        nodegroup_arn=arn,
        nodegroup_name=nodegroup_name,
        original_max_size=2,
        original_instance_ids=("i-synthetic",),
        asg_names=("synthetic-asg",),
        client_request_token="a"*64,
        planned_at=now,
    )

    aws = AWSFencingRecordRepository(connection)

    lock.assert_owned()
    assert not connection.in_transaction

    connection.execute("BEGIN IMMEDIATE")

    try:
        aws.install_schema()

        assert connection.in_transaction
        lock.assert_owned()

        connection.commit()

    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise

    assert not connection.in_transaction

    guard = AWSSubmissionGuard(
        connection=connection,
        process_lock=lock,
    )

    guard.install_schema()

    connection.execute("BEGIN IMMEDIATE")

    try:

        aws.save_plan(
            request=request,
            plan=plan,
        )

        connection.commit()

    except BaseException:

        connection.rollback()
        raise

    dispatch = prepare_dispatch(data)

    update_id = str(uuid4())

    response = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "update": {
            "id": update_id,
            "type": "ConfigUpdate",
            "status": "InProgress",
            "errors": [],
        },
    }

    session = boto3.session.Session(
        aws_access_key_id="example-test-credential-not-for-production",
        aws_secret_access_key="example-test-credential-not-for-production",
        aws_session_token="example-test-credential-not-for-production",
        region_name="ap-northeast-2",
    )

    transport = AWSFencingMutationClient(
        session=session,
        nodegroup_name=nodegroup_name,
    )

    try:

        with Stubber(transport._eks) as stub:

            stub.add_response(
                "update_nodegroup_config",
                response,
                plan.parameters,
            )

            decision = data[
                "chain_worker"
            ].submit_aws_fencing(
                request=request,
                plan=plan,
                dispatch=dispatch,
                stage_service=stage,
                mutation_client=transport,
            )

            stub.assert_no_pending_responses()

        assert decision is not None

        record = aws.load(
            operation_id=request.operation_id,
        )

        guard_record = guard.load(
            operation_id=request.operation_id,
        )

        assert record["state"] == "RECEIPT_RECORDED"

        assert record["update_id"] == update_id

        assert record["receipt"]["update_id"] == (
            update_id
        )

        assert guard_record["state"] == (
            "RECEIPT_CONFIRMED"
        )

        assert guard_record["update_id"] == update_id

        entries = history(data)

        assert tuple(
            entry.status for entry in entries
        ) == (
            JournalStatus.INTENT_RECORDED,
            JournalStatus.DISPATCHING,
            JournalStatus.RESULT_RECORDED,
        )

        assert entries[-1].revision == 2

        for key in (
            "dispatch_authorized",
            "retry_authorized",
            "promotion_authorized",
            "lock_release_authorized",
        ):
            assert record[key] is False

        assert guard_record["retry_authorized"] is False

        assert guard_record[
            "live_mutation_authorized"
        ] is False

        assert_continuity(data)

        reopened = PostgresTrustRepository(
            connection=connection,
            process_lock=lock,
        )

        assert reopened.load(
            fencing_operation_id=request.operation_id,
        ) == data["chain_evidence"]

        assert_continuity(data)


        from app.db.aws_polling_repository import (
            AWSPollingRepository,
        )

        from app.services.aws_fencing_polling import poll_persisted_update

        from app.services.aws_polling_completion import complete_polling

        from app.services.aws_durable_fencing_evidence import (
            assess_durable_fencing_evidence,
        )

        operation_id = request.operation_id

        journal = stage._repository

        original_history = history(data)

        submitted = original_history[-1]

        assert submitted.status is (
            JournalStatus.RESULT_RECORDED
        )

        assert submitted.revision == 2

        original_record = aws.load(
            operation_id=operation_id,
        )

        original_guard = guard.load(
            operation_id=operation_id,
        )

        original_trust = reopened.load(
            fencing_operation_id=operation_id,
        )

        assert original_trust == data["chain_evidence"]

        polling = AWSPollingRepository(connection)

        lock.assert_owned()
        assert not connection.in_transaction

        connection.execute("BEGIN IMMEDIATE")

        try:
            polling.install_schema()
            lock.assert_owned()
            connection.commit()

        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

        assert not connection.in_transaction

        assert polling.load(
            operation_id=operation_id,
        ) is None

        calls = []

        class IsolatedReadClient:

            def describe_update(
                self,
                *,
                nodegroup_name,
                update_id,
            ):

                assert nodegroup_name == plan.nodegroup_name

                assert update_id == original_record[
                    "update_id"
                ]

                lock.assert_owned()

                calls.append(update_id)

                return {
                    "ResponseMetadata": {
                        "HTTPStatusCode": 200,
                    },
                    "update": {
                        "id": update_id,
                        "type": "ConfigUpdate",
                        "status": "Successful",
                        "errors": [],
                    },
                }

        def context_guard():

            lock.assert_owned()

            if connection.in_transaction:
                return False

            if history(data) != original_history:
                return False

            if aws.load(
                operation_id=operation_id,
            ) != original_record:
                return False

            if guard.load(
                operation_id=operation_id,
            ) != original_guard:
                return False

            if reopened.load(
                fencing_operation_id=operation_id,
            ) != original_trust:
                return False

            assert_continuity(data)

            return True

        assert context_guard() is True

        outcome = poll_persisted_update(
            aws_repository=aws,
            journal_repository=journal,
            operation_id=operation_id,
            read_clients=IsolatedReadClient(),
            process_lock=lock,
            context_guard=context_guard,
            timeout_seconds=5,
            interval_seconds=1,
            max_attempts=1,
        )

        assert calls == [update_id]

        assert outcome.update_id == update_id

        assert outcome.update_status == "Successful"

        assert outcome.attempts == 1

        assert outcome.verification_candidate is True

        assert outcome.reconcile_required is False

        assert outcome.promotion_authorized is False

        assert outcome.lock_release_authorized is False

        assert outcome.reason == (
            "INDEPENDENT_FENCING_VERIFICATION_REQUIRED"
        )

        assert history(data) == original_history

        assert polling.load(
            operation_id=operation_id,
        ) is None

        completion = complete_polling(
            connection=connection,
            process_lock=lock,
            operation_id=operation_id,
            decision=outcome,
        )

        assert completion.outcome_persisted is True

        assert completion.verification_candidate is True

        assert completion.reason == (
            "INDEPENDENT_FENCING_VERIFICATION_REQUIRED"
        )

        assert polling.load(
            operation_id=operation_id,
        ) == outcome

        assert context_guard() is True

        evidence = assess_durable_fencing_evidence(
            connection=connection,
            process_lock=lock,
            operation_id=operation_id,
            observation_checked_at=datetime.now(
                timezone.utc
            ),
            context_guard=context_guard,
        )

        assert evidence.valid is True, evidence.reason

        assert evidence.update_id == update_id

        assert evidence.reason == (
            "AWS_DURABLE_EVIDENCE_VALID"
        )

        assert history(data)[-1] == submitted

        assert submitted.status is (
            JournalStatus.RESULT_RECORDED
        )

        assert submitted.revision == 2

        reopened_polling = AWSPollingRepository(
            connection
        )

        assert reopened_polling.load(
            operation_id=operation_id,
        ) == outcome

        before = tuple(connection.iterdump())

        repeated = complete_polling(
            connection=connection,
            process_lock=lock,
            operation_id=operation_id,
            decision=outcome,
        )

        assert repeated.outcome_persisted is True

        assert repeated.verification_candidate is True

        assert tuple(connection.iterdump()) == before

        assert calls == [update_id]

        assert context_guard() is True

        assert_continuity(data)

    finally:

        transport.close()


@pytest.mark.parametrize('readback_case', ['success', 'wrong_update_id', 'read_failure', 'changed_snapshot', 'additional_group', 'missing_instance'])
def test_atomic_trust_to_independent_readback(fencing_chain, readback_case):
    data = fencing_chain
    request = data['chain_request']
    stage = data['chain_stage']
    connection = data['connection']
    lock = data['lock']
    arn = request.target_id
    assert arn.startswith('arn:aws:eks:'), 'Existing pre-fencing fixture requires an AWS-compatible target before INTENT'
    prefix, resource = arn.split(':nodegroup/', 1)
    cluster_name, nodegroup_name, _ = resource.split('/', 2)
    now = datetime.now(timezone.utc)
    plan = AWSFencingPlan(operation_id=request.operation_id, cluster_arn=prefix + ':cluster/' + cluster_name, cluster_created_at=now - timedelta(days=1), nodegroup_arn=arn, nodegroup_name=nodegroup_name, original_max_size=2, original_instance_ids=('i-synthetic',), asg_names=('synthetic-asg',), client_request_token='a' * 64, planned_at=now)
    aws = AWSFencingRecordRepository(connection)
    lock.assert_owned()
    assert not connection.in_transaction
    connection.execute('BEGIN IMMEDIATE')
    try:
        aws.install_schema()
        assert connection.in_transaction
        lock.assert_owned()
        connection.commit()
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
    assert not connection.in_transaction
    guard = AWSSubmissionGuard(connection=connection, process_lock=lock)
    guard.install_schema()
    connection.execute('BEGIN IMMEDIATE')
    try:
        aws.save_plan(request=request, plan=plan)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    dispatch = prepare_dispatch(data)
    update_id = str(uuid4())
    response = {'ResponseMetadata': {'HTTPStatusCode': 200}, 'update': {'id': update_id, 'type': 'ConfigUpdate', 'status': 'InProgress', 'errors': []}}
    session = boto3.session.Session(aws_access_key_id='example-test-credential-not-for-production', aws_secret_access_key='example-test-credential-not-for-production', aws_session_token='example-test-credential-not-for-production', region_name='ap-northeast-2')
    transport = AWSFencingMutationClient(session=session, nodegroup_name=nodegroup_name)
    try:
        with Stubber(transport._eks) as stub:
            stub.add_response('update_nodegroup_config', response, plan.parameters)
            decision = data['chain_worker'].submit_aws_fencing(request=request, plan=plan, dispatch=dispatch, stage_service=stage, mutation_client=transport)
            stub.assert_no_pending_responses()
        assert decision is not None
        record = aws.load(operation_id=request.operation_id)
        guard_record = guard.load(operation_id=request.operation_id)
        assert record['state'] == 'RECEIPT_RECORDED'
        assert record['update_id'] == update_id
        assert record['receipt']['update_id'] == update_id
        assert guard_record['state'] == 'RECEIPT_CONFIRMED'
        assert guard_record['update_id'] == update_id
        entries = history(data)
        assert tuple((entry.status for entry in entries)) == (JournalStatus.INTENT_RECORDED, JournalStatus.DISPATCHING, JournalStatus.RESULT_RECORDED)
        assert entries[-1].revision == 2
        for key in ('dispatch_authorized', 'retry_authorized', 'promotion_authorized', 'lock_release_authorized'):
            assert record[key] is False
        assert guard_record['retry_authorized'] is False
        assert guard_record['live_mutation_authorized'] is False
        assert_continuity(data)
        reopened = PostgresTrustRepository(connection=connection, process_lock=lock)
        assert reopened.load(fencing_operation_id=request.operation_id) == data['chain_evidence']
        assert_continuity(data)
        from app.db.aws_polling_repository import AWSPollingRepository
        from app.services.aws_fencing_polling import poll_persisted_update
        from app.services.aws_polling_completion import complete_polling
        from app.services.aws_durable_fencing_evidence import assess_durable_fencing_evidence
        operation_id = request.operation_id
        journal = stage._repository
        original_history = history(data)
        submitted = original_history[-1]
        assert submitted.status is JournalStatus.RESULT_RECORDED
        assert submitted.revision == 2
        original_record = aws.load(operation_id=operation_id)
        original_guard = guard.load(operation_id=operation_id)
        original_trust = reopened.load(fencing_operation_id=operation_id)
        assert original_trust == data['chain_evidence']
        polling = AWSPollingRepository(connection)
        lock.assert_owned()
        assert not connection.in_transaction
        connection.execute('BEGIN IMMEDIATE')
        try:
            polling.install_schema()
            lock.assert_owned()
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        assert not connection.in_transaction
        assert polling.load(operation_id=operation_id) is None
        calls = []

        class IsolatedReadClient:

            def describe_update(self, *, nodegroup_name, update_id):
                assert nodegroup_name == plan.nodegroup_name
                assert update_id == original_record['update_id']
                lock.assert_owned()
                calls.append(update_id)
                return {'ResponseMetadata': {'HTTPStatusCode': 200}, 'update': {'id': update_id, 'type': 'ConfigUpdate', 'status': 'Successful', 'errors': []}}

        def context_guard():
            lock.assert_owned()
            if connection.in_transaction:
                return False
            if history(data) != original_history:
                return False
            if aws.load(operation_id=operation_id) != original_record:
                return False
            if guard.load(operation_id=operation_id) != original_guard:
                return False
            if reopened.load(fencing_operation_id=operation_id) != original_trust:
                return False
            assert_continuity(data)
            return True
        assert context_guard() is True
        outcome = poll_persisted_update(aws_repository=aws, journal_repository=journal, operation_id=operation_id, read_clients=IsolatedReadClient(), process_lock=lock, context_guard=context_guard, timeout_seconds=5, interval_seconds=1, max_attempts=1)
        assert calls == [update_id]
        assert outcome.update_id == update_id
        assert outcome.update_status == 'Successful'
        assert outcome.attempts == 1
        assert outcome.verification_candidate is True
        assert outcome.reconcile_required is False
        assert outcome.promotion_authorized is False
        assert outcome.lock_release_authorized is False
        assert outcome.reason == 'INDEPENDENT_FENCING_VERIFICATION_REQUIRED'
        assert history(data) == original_history
        assert polling.load(operation_id=operation_id) is None
        completion = complete_polling(connection=connection, process_lock=lock, operation_id=operation_id, decision=outcome)
        assert completion.outcome_persisted is True
        assert completion.verification_candidate is True
        assert completion.reason == 'INDEPENDENT_FENCING_VERIFICATION_REQUIRED'
        assert polling.load(operation_id=operation_id) == outcome
        assert context_guard() is True
        evidence = assess_durable_fencing_evidence(connection=connection, process_lock=lock, operation_id=operation_id, observation_checked_at=datetime.now(timezone.utc), context_guard=context_guard)
        assert evidence.valid is True, evidence.reason
        assert evidence.update_id == update_id
        assert evidence.reason == 'AWS_DURABLE_EVIDENCE_VALID'
        assert history(data)[-1] == submitted
        assert submitted.status is JournalStatus.RESULT_RECORDED
        assert submitted.revision == 2
        reopened_polling = AWSPollingRepository(connection)
        assert reopened_polling.load(operation_id=operation_id) == outcome
        before = tuple(connection.iterdump())
        repeated = complete_polling(connection=connection, process_lock=lock, operation_id=operation_id, decision=outcome)
        assert repeated.outcome_persisted is True
        assert repeated.verification_candidate is True
        assert tuple(connection.iterdump()) == before
        assert calls == [update_id]
        assert context_guard() is True
        assert_continuity(data)
        from dataclasses import replace
        from types import SimpleNamespace
        from app.services.aws_resource_discovery import ClusterIdentity, NodeGroupObservation, InstanceObservation, ASGObservation
        from app.services.aws_fencing_readback import collect_aws_fencing_readback
        cluster = ClusterIdentity(name=plan.cluster_arn.rsplit('/', 1)[-1], arn=plan.cluster_arn, created_at=plan.cluster_created_at, status='ACTIVE')
        group = NodeGroupObservation(name=plan.nodegroup_name, arn=plan.nodegroup_arn, status='ACTIVE', min_size=0, max_size=plan.original_max_size, desired_size=0, asg_names=plan.asg_names)
        instances = tuple((InstanceObservation(instance_id=instance_id, state='terminated', availability_zone='ap-northeast-2a') for instance_id in plan.original_instance_ids))
        asgs = tuple((ASGObservation(name=name, min_size=0, max_size=plan.original_max_size, desired_capacity=0, instances=()) for name in plan.asg_names))
        assert instances
        assert asgs
        read_calls = []
        snapshot_calls = []

        class IndependentReadClient:

            def describe_update(self, *, nodegroup_name, update_id):
                lock.assert_owned()
                assert context_guard() is True
                assert nodegroup_name == plan.nodegroup_name
                assert update_id == original_record['update_id']
                read_calls.append(update_id)
                if readback_case == 'read_failure':
                    raise RuntimeError('Isolated AWS read failure')
                response_id = update_id
                if readback_case == 'wrong_update_id':
                    response_id = str(uuid4())
                return {'ResponseMetadata': {'HTTPStatusCode': 200}, 'update': {'id': response_id, 'type': 'ConfigUpdate', 'status': 'Successful', 'errors': []}}

            def discovery(self):
                lock.assert_owned()
                assert context_guard() is True
                snapshot_calls.append(len(snapshot_calls) + 1)
                current_cluster = cluster
                if readback_case == 'changed_snapshot' and len(snapshot_calls) == 2:
                    current_cluster = replace(cluster, created_at=cluster.created_at + timedelta(seconds=1))
                current_groups = (group,)
                if readback_case == 'additional_group':
                    current_groups = (group, group)
                current_instances = instances
                if readback_case == 'missing_instance':
                    current_instances = ()

                def observe_instances(target):
                    assert target == group
                    return current_instances

                def observe_asgs(target):
                    assert target == group
                    return asgs
                return SimpleNamespace(cluster=lambda: current_cluster, nodegroups=lambda: current_groups, instances=observe_instances, autoscaling_groups=observe_asgs)
        assert context_guard() is True
        snapshot_before = tuple(connection.iterdump())
        readback_started_at = datetime.now(timezone.utc)
        result = collect_aws_fencing_readback(plan=plan, update_id=update_id, read_clients=IndependentReadClient(), process_lock=lock, context_guard=context_guard)
        readback_finished_at = datetime.now(timezone.utc)
        assert read_calls == [update_id]
        assert readback_started_at <= result.checked_at <= readback_finished_at
        assert readback_finished_at - readback_started_at <= timedelta(seconds=30)
        if readback_case == 'success':
            assert result.update_successful is True
            assert result.capacity_zero_observed is True
            assert result.original_instances_terminated is True
            assert result.asg_empty_observed is True
            assert snapshot_calls == [1, 2]
        elif readback_case == 'missing_instance':
            assert result.original_instances_terminated is False
            assert snapshot_calls == [1, 2]
        else:
            assert result.update_successful is False
            assert result.capacity_zero_observed is False
            assert result.original_instances_terminated is False
            assert result.asg_empty_observed is False
            expected_reasons = {'wrong_update_id': 'AWS_READBACK_UNAVAILABLE', 'read_failure': 'AWS_READBACK_UNAVAILABLE', 'changed_snapshot': 'AWS_RESOURCE_STATE_CHANGED', 'additional_group': 'AWS_READBACK_UNAVAILABLE'}
            assert result.reason == expected_reasons[readback_case]
            expected_snapshots = {'wrong_update_id': [], 'read_failure': [], 'changed_snapshot': [1, 2], 'additional_group': [1]}
            assert snapshot_calls == expected_snapshots[readback_case]
        assert result.persistent_fence_confirmed is False
        assert result.write_block_confirmed is False
        assert result.promotion_authorized is False
        assert result.lock_release_authorized is False
        assert history(data) == original_history
        assert history(data)[-1] == submitted
        assert submitted.status is JournalStatus.RESULT_RECORDED
        assert submitted.revision == 2
        assert polling.load(operation_id=operation_id) == outcome
        assert aws.load(operation_id=operation_id) == original_record
        assert guard.load(operation_id=operation_id) == original_guard
        assert reopened.load(fencing_operation_id=operation_id) == original_trust
        assert tuple(connection.iterdump()) == snapshot_before
        assert calls == [update_id]
        assert context_guard() is True
        assert_continuity(data)
        lock.assert_owned()
        assert not connection.in_transaction


        # SUCCESSOR_BOUNDARY_TEST
        #
        # Resource observations must not authorize
        # a successor while fencing is unverified.

        from app.services.persistent_fencing_interlock import (
            require_persistent_fencing,
        )

        worker = data["chain_worker"]

        assert worker._connection is connection

        assert worker._process_lock is lock

        stage_service = data["chain_stage"]

        assert stage_service._repository.get_latest(
            operation_id
        ) == submitted

        assert submitted.status is (
            JournalStatus.RESULT_RECORDED
        )

        assert submitted.revision == 2

        target_fields = {
            "kubernetes_cluster_id":
                "isolated-kubernetes",
            "namespace":
                "database",
            "cluster_name":
                "example-db-onprem",
            "cluster_uid":
                original_trust.cluster_uid,
        }

        import os as boundary_os

        assert boundary_os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) == "true"

        assert boundary_os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) == "true"

        assert boundary_os.environ.get(
            "ELDERBERRY_ADMIN_MUTATIONS_ENABLED"
        ) == "false"

        before_successor = tuple(
            connection.iterdump()
        )

        # Exercise the actual successor entry point.

        with pytest.raises(
            PermissionError,
            match="^LIVE_STAGE_NOT_VERIFIED$",
        ):

            worker.run_verified_successor_cycle(
                request=request,
                stage_service=stage_service,
                target_fields=target_fields,
            )

        assert tuple(
            connection.iterdump()
        ) == before_successor

        # Exercise direct advancement as well.
        # It must reject the unverified predecessor
        # before evaluating the successor request.

        with pytest.raises(
            PermissionError,
            match="^LIVE_STAGE_NOT_VERIFIED$",
        ):

            worker.advance_verified_live_stage(
                request=request,
                stage_service=stage_service,
            )

        assert tuple(
            connection.iterdump()
        ) == before_successor

        # Confirm that environment flags cannot
        # substitute for persistent fencing evidence.

        for reason in (
            "LIVE_FENCING_INTERLOCK_REQUIRED",
            "POSTGRES_LIVE_INTERLOCK_REQUIRED",
            "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
            "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):

            with pytest.raises(
                PermissionError,
                match="^" + reason + "$",
            ):

                require_persistent_fencing(
                    reason=reason,
                )

        with pytest.raises(
            PermissionError,
            match="^PERSISTENT_FENCING_CONTEXT_INVALID$",
        ):

            require_persistent_fencing(
                reason="UNTRUSTED_FENCING_CONTEXT",
            )

        # Repeat the successor attempt.
        # No new intent or authority may appear.

        with pytest.raises(
            PermissionError,
            match="^LIVE_STAGE_NOT_VERIFIED$",
        ):

            worker.run_verified_successor_cycle(
                request=request,
                stage_service=stage_service,
                target_fields=target_fields,
            )

        assert tuple(
            connection.iterdump()
        ) == before_successor

        assert history(data) == original_history

        assert tuple(
            stage_service._repository.list_locked_operations()
        ) == (submitted,)

        assert polling.load(
            operation_id=operation_id,
        ) == outcome

        assert aws.load(
            operation_id=operation_id,
        ) == original_record

        assert guard.load(
            operation_id=operation_id,
        ) == original_guard

        assert reopened.load(
            fencing_operation_id=operation_id,
        ) == original_trust

        assert calls == [update_id]

        assert result.persistent_fence_confirmed is False

        assert result.write_block_confirmed is False

        assert result.promotion_authorized is False

        assert result.lock_release_authorized is False

        assert_continuity(data)

        lock.assert_owned()

        assert not connection.in_transaction
    finally:
        transport.close()


@pytest.mark.parametrize('hold_case', ['normal', 'interrupted'])
def test_atomic_trust_to_persistent_fencing_hold(fencing_chain, monkeypatch, hold_case):
    data = fencing_chain
    request = data['chain_request']
    stage = data['chain_stage']
    connection = data['connection']
    lock = data['lock']
    arn = request.target_id
    assert arn.startswith('arn:aws:eks:'), 'Existing pre-fencing fixture requires an AWS-compatible target before INTENT'
    prefix, resource = arn.split(':nodegroup/', 1)
    cluster_name, nodegroup_name, _ = resource.split('/', 2)
    now = datetime.now(timezone.utc)
    plan = AWSFencingPlan(operation_id=request.operation_id, cluster_arn=prefix + ':cluster/' + cluster_name, cluster_created_at=now - timedelta(days=1), nodegroup_arn=arn, nodegroup_name=nodegroup_name, original_max_size=2, original_instance_ids=('i-synthetic',), asg_names=('synthetic-asg',), client_request_token='a' * 64, planned_at=now)
    aws = AWSFencingRecordRepository(connection)
    lock.assert_owned()
    assert not connection.in_transaction
    connection.execute('BEGIN IMMEDIATE')
    try:
        aws.install_schema()
        assert connection.in_transaction
        lock.assert_owned()
        connection.commit()
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
    assert not connection.in_transaction
    guard = AWSSubmissionGuard(connection=connection, process_lock=lock)
    guard.install_schema()
    connection.execute('BEGIN IMMEDIATE')
    try:
        aws.save_plan(request=request, plan=plan)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    dispatch = prepare_dispatch(data)
    update_id = str(uuid4())
    response = {'ResponseMetadata': {'HTTPStatusCode': 200}, 'update': {'id': update_id, 'type': 'ConfigUpdate', 'status': 'InProgress', 'errors': []}}
    session = boto3.session.Session(aws_access_key_id='example-test-credential-not-for-production', aws_secret_access_key='example-test-credential-not-for-production', aws_session_token='example-test-credential-not-for-production', region_name='ap-northeast-2')
    transport = AWSFencingMutationClient(session=session, nodegroup_name=nodegroup_name)
    try:
        with Stubber(transport._eks) as stub:
            stub.add_response('update_nodegroup_config', response, plan.parameters)
            decision = data['chain_worker'].submit_aws_fencing(request=request, plan=plan, dispatch=dispatch, stage_service=stage, mutation_client=transport)
            stub.assert_no_pending_responses()
        assert decision is not None
        record = aws.load(operation_id=request.operation_id)
        guard_record = guard.load(operation_id=request.operation_id)
        assert record['state'] == 'RECEIPT_RECORDED'
        assert record['update_id'] == update_id
        assert record['receipt']['update_id'] == update_id
        assert guard_record['state'] == 'RECEIPT_CONFIRMED'
        assert guard_record['update_id'] == update_id
        entries = history(data)
        assert tuple((entry.status for entry in entries)) == (JournalStatus.INTENT_RECORDED, JournalStatus.DISPATCHING, JournalStatus.RESULT_RECORDED)
        assert entries[-1].revision == 2
        for key in ('dispatch_authorized', 'retry_authorized', 'promotion_authorized', 'lock_release_authorized'):
            assert record[key] is False
        assert guard_record['retry_authorized'] is False
        assert guard_record['live_mutation_authorized'] is False
        assert_continuity(data)
        reopened = PostgresTrustRepository(connection=connection, process_lock=lock)
        assert reopened.load(fencing_operation_id=request.operation_id) == data['chain_evidence']
        assert_continuity(data)
        from app.db.aws_polling_repository import AWSPollingRepository
        from app.services.aws_fencing_polling import poll_persisted_update
        from app.services.aws_polling_completion import complete_polling
        from app.services.aws_durable_fencing_evidence import assess_durable_fencing_evidence
        operation_id = request.operation_id
        journal = stage._repository
        original_history = history(data)
        submitted = original_history[-1]
        assert submitted.status is JournalStatus.RESULT_RECORDED
        assert submitted.revision == 2
        original_record = aws.load(operation_id=operation_id)
        original_guard = guard.load(operation_id=operation_id)
        original_trust = reopened.load(fencing_operation_id=operation_id)
        assert original_trust == data['chain_evidence']
        polling = AWSPollingRepository(connection)
        lock.assert_owned()
        assert not connection.in_transaction
        connection.execute('BEGIN IMMEDIATE')
        try:
            polling.install_schema()
            lock.assert_owned()
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        assert not connection.in_transaction
        assert polling.load(operation_id=operation_id) is None
        calls = []

        class IsolatedReadClient:

            def describe_update(self, *, nodegroup_name, update_id):
                assert nodegroup_name == plan.nodegroup_name
                assert update_id == original_record['update_id']
                lock.assert_owned()
                calls.append(update_id)
                return {'ResponseMetadata': {'HTTPStatusCode': 200}, 'update': {'id': update_id, 'type': 'ConfigUpdate', 'status': 'Successful', 'errors': []}}

        def context_guard():
            lock.assert_owned()
            if connection.in_transaction:
                return False
            if history(data) != original_history:
                return False
            if aws.load(operation_id=operation_id) != original_record:
                return False
            if guard.load(operation_id=operation_id) != original_guard:
                return False
            if reopened.load(fencing_operation_id=operation_id) != original_trust:
                return False
            assert_continuity(data)
            return True
        assert context_guard() is True
        outcome = poll_persisted_update(aws_repository=aws, journal_repository=journal, operation_id=operation_id, read_clients=IsolatedReadClient(), process_lock=lock, context_guard=context_guard, timeout_seconds=5, interval_seconds=1, max_attempts=1)
        assert calls == [update_id]
        assert outcome.update_id == update_id
        assert outcome.update_status == 'Successful'
        assert outcome.attempts == 1
        assert outcome.verification_candidate is True
        assert outcome.reconcile_required is False
        assert outcome.promotion_authorized is False
        assert outcome.lock_release_authorized is False
        assert outcome.reason == 'INDEPENDENT_FENCING_VERIFICATION_REQUIRED'
        assert history(data) == original_history
        assert polling.load(operation_id=operation_id) is None
        completion = complete_polling(connection=connection, process_lock=lock, operation_id=operation_id, decision=outcome)
        assert completion.outcome_persisted is True
        assert completion.verification_candidate is True
        assert completion.reason == 'INDEPENDENT_FENCING_VERIFICATION_REQUIRED'
        assert polling.load(operation_id=operation_id) == outcome
        assert context_guard() is True
        evidence = assess_durable_fencing_evidence(connection=connection, process_lock=lock, operation_id=operation_id, observation_checked_at=datetime.now(timezone.utc), context_guard=context_guard)
        assert evidence.valid is True, evidence.reason
        assert evidence.update_id == update_id
        assert evidence.reason == 'AWS_DURABLE_EVIDENCE_VALID'
        assert history(data)[-1] == submitted
        assert submitted.status is JournalStatus.RESULT_RECORDED
        assert submitted.revision == 2
        reopened_polling = AWSPollingRepository(connection)
        assert reopened_polling.load(operation_id=operation_id) == outcome
        before = tuple(connection.iterdump())
        repeated = complete_polling(connection=connection, process_lock=lock, operation_id=operation_id, decision=outcome)
        assert repeated.outcome_persisted is True
        assert repeated.verification_candidate is True
        assert tuple(connection.iterdump()) == before
        assert calls == [update_id]
        assert context_guard() is True
        assert_continuity(data)
        from app.db.recovery_orchestration_repository import RecoveryOrchestrationRepository
        from app.models.recovery import RecoveryStatus
        worker = data['chain_worker']
        reason = 'AWS_PERSISTENT_FENCING_UNVERIFIED'
        operation = submitted.operation
        saved_polling = polling.load(operation_id=operation_id)
        assert saved_polling is not None
        assert reopened_polling.load(operation_id=operation_id) == saved_polling
        assert saved_polling.verification_candidate is True
        assert saved_polling.reconcile_required is False
        assert saved_polling.persistent_fence_confirmed is False

        def active_event_status():
            return connection.execute('\n        SELECT status\n        FROM main.recovery_events\n        WHERE event_id = ?\n        ', (operation.event_id,)).fetchone()[0]

        def assert_durable_records():
            lock.assert_owned()
            assert not connection.in_transaction
            assert aws.load(operation_id=operation_id) == original_record
            assert guard.load(operation_id=operation_id) == original_guard
            assert polling.load(operation_id=operation_id) == saved_polling
            assert reopened_polling.load(operation_id=operation_id) == saved_polling
            assert reopened.load(fencing_operation_id=operation_id) == original_trust
            assert connection.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert connection.execute('PRAGMA foreign_key_check').fetchall() == []
            lock_row = connection.execute("\n        SELECT event_id, acquired_at\n        FROM main.recovery_execution_locks\n        WHERE lock_name = 'GLOBAL_RECOVERY'\n        ").fetchone()
            assert lock_row is not None
            assert lock_row[0] == operation.event_id
            assert datetime.fromisoformat(lock_row[1]) == operation.lock_acquired_at

        def assert_reconciliation():
            latest = journal.get_latest(operation_id)
            assert latest.operation == operation
            assert latest.status is JournalStatus.RECONCILE_REQUIRED
            assert latest.revision == 3
            assert latest.reason == reason
            entries = tuple(journal.get_history(operation_id))
            assert entries[:3] == tuple(original_history)
            assert len(entries) == 4
            assert entries[-1] == latest
            assert tuple(journal.list_locked_operations()) == (latest,)
            assert not any((entry.status is JournalStatus.VERIFIED for entry in entries))
            assert_durable_records()
            return latest
        assert active_event_status() == 'VALIDATING'
        assert journal.get_latest(operation_id) == submitted
        if hold_case == 'interrupted':
            original_transition = RecoveryOrchestrationRepository.transition_owned
            interrupted = []

            def interrupt_before_hold(repository, *args, **kwargs):
                assert kwargs['new_status'] is RecoveryStatus.HOLD
                assert kwargs['reason'] == reason
                assert_reconciliation()
                assert active_event_status() == 'VALIDATING'
                interrupted.append(True)
                raise RuntimeError('Injected interruption before event HOLD')
            with monkeypatch.context() as patch:
                patch.setattr(RecoveryOrchestrationRepository, 'transition_owned', interrupt_before_hold)
                with pytest.raises(RuntimeError, match='Injected interruption before event HOLD'):
                    worker.hold_unverified_aws_fencing(operation_id=operation_id)
            assert interrupted == [True]
            assert RecoveryOrchestrationRepository.transition_owned is original_transition
            saved_reconciliation = assert_reconciliation()
            assert active_event_status() == 'VALIDATING'
            worker = object.__new__(type(worker))
            worker._connection = connection
            worker._process_lock = lock
            assert journal.get_latest(operation_id) == saved_reconciliation
        result = worker.hold_unverified_aws_fencing(operation_id=operation_id)
        assert result.reason == reason
        assert result.update_id == update_id
        assert result.receipt_persisted is True
        assert result.journal_result_persisted is True
        assert result.reconcile_required is True
        assert active_event_status() == 'HOLD'
        saved = assert_reconciliation()
        if hold_case == 'interrupted':
            assert saved == saved_reconciliation
        before_repeat = tuple(connection.iterdump())
        repeated = worker.hold_unverified_aws_fencing(operation_id=operation_id)
        assert repeated == result
        assert tuple(connection.iterdump()) == before_repeat
        assert assert_reconciliation() == saved
        assert active_event_status() == 'HOLD'
        assert_durable_records()
    finally:
        transport.close()
