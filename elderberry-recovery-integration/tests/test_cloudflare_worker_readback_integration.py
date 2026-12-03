from datetime import datetime, timedelta, timezone

import pytest

from test_cloudflare_durable_journal_integration import (
    context,
    scenario,
    durable_dns,
    persist_result,
    snapshot,
)

from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation

from test_recovery_runtime_verifier_factory import (
    trusted_runtime_config,
    service_scenario,
    service_target,
)

from test_cloudflare_runtime_hold_integration import (
    runtime_dns,
    assert_hold_boundary,
    event_status,
)

from app.models.cloudflare_dns import (
    CloudflareDNSVerificationResult,
    CloudflareDNSVerificationStatus,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.cloudflare_runtime_backend import (
    CloudflareRuntimeBackend,
)

from app.services.cloudflare_live_adapter import (
    CloudflareLiveAdapter,
)

from app.services.recovery_runtime_verifier_factory import (
    RuntimeVerificationProvider,
)

from app.services.recovery_dispatch_context import (
    verify_dispatched_successor,
)



@pytest.fixture
def canonical_runtime_dns(runtime_dns, monkeypatch):

    import os
    import sqlite3

    from pathlib import Path
    from tempfile import TemporaryDirectory

    from app.db import database

    from app.db.cloudflare_submission_store import (
        CloudflareSubmissionStore,
    )

    from app.services.recovery_runtime_dns_evidence import (
        RuntimeDNSEvidenceProvider,
    )

    from app.core.recovery_runtime_database import (
        validate_execution_database,
    )

    original_data = runtime_dns
    original_ctx = original_data["context"]

    original = original_ctx["connection"]
    lock = original_ctx["lock"]

    lock.assert_owned()

    assert not original.in_transaction

    original_path = Path(
        next(
            row[2]
            for row in original.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )
    ).resolve(strict=True)

    assert original_path.is_relative_to(
        Path("/tmp")
    )

    assert any(
        part.startswith("pytest-")
        for part in original_path.parts
    )

    assert original_path.name == "atomic-evidence.db"

    assert original_path.stat().st_uid == os.geteuid()

    original_snapshot = tuple(
        original.iterdump()
    )

    with TemporaryDirectory(
        prefix="pytest-elderberry-dns-readback-",
        dir="/tmp",
    ) as directory:

        root = Path(directory).resolve()

        assert root.parent == Path("/tmp")

        root.chmod(0o700)

        path = root / "recovery.sqlite3"

        connection = sqlite3.connect(path)

        try:
            path.chmod(0o600)

            original.backup(connection)

            connection.row_factory = original.row_factory

            connection.execute(
                "PRAGMA foreign_keys=ON"
            )

            assert not connection.in_transaction

            assert tuple(
                connection.iterdump()
            ) == original_snapshot

            monkeypatch.setattr(
                database,
                "DB_PATH",
                path,
            )

            monkeypatch.setenv(
                "ELDERBERRY_DB_PATH",
                str(path),
            )

            authorized = validate_execution_database(
                connection=connection,
                process_lock=lock,
            )

            assert authorized == path

            # Rebind every persistence dependency to
            # the same canonical isolated database.
            journal = type(original_ctx["journal"])(
                connection=connection,
            )

            repository = type(original_ctx["repository"])(
                connection=connection,
                process_lock=lock,
            )

            ctx = dict(original_ctx)

            ctx.update(
                path=path,
                connection=connection,
                journal=journal,
                repository=repository,
            )

            data = dict(original_data)

            worker = object.__new__(
                AutomaticRecoveryWorker
            )

            worker._connection = connection
            worker._process_lock = lock

            store = CloudflareSubmissionStore(
                connection=connection,
            )

            provider = RuntimeDNSEvidenceProvider(
                connection=connection,
                process_lock=lock,
            )

            data.update(
                context=ctx,
                worker=worker,
                store=store,
                provider=provider,
            )

            operation_id = data["request"].operation_id

            assert journal.get_history(
                operation_id
            ) == (
                data["intent"],
                data["dispatch"],
            )

            for predecessor in data["predecessors"]:

                predecessor_id = (
                    predecessor.operation.operation_id
                )

                assert journal.get_latest(
                    predecessor_id
                ) == predecessor

                assert repository.load(
                    predecessor_id
                ) is not None

            assert store.read(
                operation_id=operation_id
            ) is None

            lock.assert_owned()

            yield data

        finally:
            try:
                assert tuple(
                    original.iterdump()
                ) == original_snapshot

                assert not original.in_transaction

                lock.assert_owned()

            finally:
                connection.close()


@pytest.fixture
def readback_context(
    canonical_runtime_dns,
    trusted_runtime_config,
    monkeypatch,
):

    data = canonical_runtime_dns
    submitted = persist_result(data, "confirmed")

    def unexpected_postgres(*args, **kwargs):
        pytest.fail("Unexpected PostgreSQL verification")

    provider = RuntimeVerificationProvider(
        runtime_config=trusted_runtime_config,
        postgres_identity_provider=unexpected_postgres,
        dns_execution_provider=data["provider"],
    )

    dependencies = provider(
        successor=data["intent"],
        submitted=submitted,
        dispatch_result={
            "operation_id": data["request"].operation_id,
            "stage": submitted.operation.stage.value,
            "processed_action": "PREPARE_STAGE",
            "automatic_retry_authorized": False,
        },
    )

    calls = []

    def fencing_boundary(self, *, request):

        assert request == data["request"]

        data["context"]["lock"].assert_owned()

        calls.append("fencing")

    monkeypatch.setattr(
        AutomaticRecoveryWorker,
        "_assert_external_service_live_interlock",
        fencing_boundary,
    )

    monkeypatch.setattr(
        CloudflareRuntimeBackend,
        "_assert_persistent_fencing_interlock",
        fencing_boundary,
    )

    data["submitted"] = submitted
    data["dependencies"] = dependencies
    data["calls"] = calls

    return data


def install_readback(data, monkeypatch, mode):

    request = data["request"]
    execution = data["dependencies"]["execution"]
    calls = data["calls"]

    def adapter_init(self, *args, **kwargs):
        calls.append("adapter_init")

    def adapter_close(self):
        calls.append("adapter_close")

    def readback(self, *, request):

        assert request == data["request"]

        calls.append("readback")

        if mode == "query_error":
            raise RuntimeError(
                "Isolated DNS query failure"
            )

        values = {
            "request": request,
            "status":
                CloudflareDNSVerificationStatus.VERIFIED,
            "verifier": "live:cloudflare-dns-readback",
            "checked_at": datetime.now(timezone.utc),
            "reason": "Isolated independent DNS observation",
            "observed_record": request.desired_record,
            "independent_query_confirmed": True,
            "record_identity_confirmed": True,
            "desired_record_confirmed": True,
            "evidence_reference":
                "isolated:dns-readback:" + request.operation_id,
        }

        result = CloudflareDNSVerificationResult(
            **values
        )

        if mode == "stale":
            result = result.model_copy(
                update={
                    "checked_at":
                        execution.completed_at
                        - timedelta(seconds=1)
                }
            )

        elif mode == "wrong_record":
            result = result.model_copy(
                update={
                    "observed_record":
                        request.previous_record
                }
            )

        elif mode == "same_actor":
            result = result.model_copy(
                update={
                    "verifier": execution.executor
                }
            )

        elif mode == "missing_evidence":
            result = result.model_copy(
                update={
                    "evidence_reference": None
                }
            )

        elif mode == "unconfirmed":
            result = result.model_copy(
                update={
                    "independent_query_confirmed": False
                }
            )

        return result

    monkeypatch.setattr(
        CloudflareLiveAdapter,
        "__init__",
        adapter_init,
    )

    monkeypatch.setattr(
        CloudflareLiveAdapter,
        "close",
        adapter_close,
    )

    monkeypatch.setattr(
        CloudflareLiveAdapter,
        "verify_live_record",
        readback,
    )


def verify(data):

    ctx = data["context"]

    return verify_dispatched_successor(
        worker=data["worker"],
        successor=data["intent"],
        repository=ctx["journal"],
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        **data["dependencies"],
    )


def assert_receipt_unchanged(data, before):

    assert data["store"].read(
        operation_id=data["request"].operation_id
    ) == before


def test_worker_records_independent_dns_verification(
    readback_context,
    monkeypatch,
):

    data = readback_context
    ctx = data["context"]
    journal = ctx["journal"]

    install_readback(
        data,
        monkeypatch,
        "confirmed",
    )

    receipt = data["store"].read(
        operation_id=data["request"].operation_id
    )

    result = verify(data)

    latest = journal.get_latest(
        data["request"].operation_id
    )

    assert latest.status is JournalStatus.VERIFIED
    assert latest.revision == 3

    assert latest.executor == "live:cloudflare-dns"

    assert latest.verifier == (
        "live:cloudflare-dns-readback"
    )

    assert latest.verifier != latest.executor

    assert latest.verified_at >= (
        data["submitted"].execution_completed_at
    )

    assert latest.verification_evidence_reference

    assert journal.get_history(
        data["request"].operation_id
    ) == (
        data["intent"],
        data["dispatch"],
        data["submitted"],
        latest,
    )

    assert ctx["repository"].load(
        data["request"].operation_id
    ) is not None

    for predecessor in data["predecessors"]:

        assert journal.get_latest(
            predecessor.operation.operation_id
        ) == predecessor

    assert len(
        journal.list_locked_operations()
    ) == 4

    assert event_status(data) == "RECOVERING"

    assert result["automatic_retry_authorized"] is False

    assert data["calls"].count("readback") == 1
    assert data["calls"].count("adapter_close") == 1

    assert (
        data["calls"].index("fencing")
        < data["calls"].index("readback")
    )

    assert_receipt_unchanged(data, receipt)

    ctx["lock"].assert_owned()

    assert not ctx["connection"].in_transaction

    assert ctx["connection"].execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not ctx["connection"].execute(
        "PRAGMA foreign_key_check"
    ).fetchall()


@pytest.mark.parametrize(
    "mode",
    [
        "query_error",
        "stale",
        "wrong_record",
        "same_actor",
        "missing_evidence",
        "unconfirmed",
    ],
)
def test_invalid_independent_readback_requires_hold(
    readback_context,
    monkeypatch,
    mode,
):

    data = readback_context

    install_readback(
        data,
        monkeypatch,
        mode,
    )

    receipt = data["store"].read(
        operation_id=data["request"].operation_id
    )

    with pytest.raises(
        (RuntimeError, PermissionError, ValueError)
    ):
        verify(data)

    assert_hold_boundary(data)

    assert data["calls"].count("readback") == 1
    assert data["calls"].count("adapter_close") == 1

    assert_receipt_unchanged(data, receipt)


def test_verified_dns_cannot_be_verified_again(
    readback_context,
    monkeypatch,
):

    data = readback_context

    install_readback(
        data,
        monkeypatch,
        "confirmed",
    )

    verify(data)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        verify(data)

    assert snapshot(data) == before

    assert data["calls"].count("readback") == 1
