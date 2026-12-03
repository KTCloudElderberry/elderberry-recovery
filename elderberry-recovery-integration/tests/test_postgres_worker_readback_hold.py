"""PostgreSQL independent readback failure boundaries.

Actual isolated journal, receipt, trust and evidence storage.
No live infrastructure operations.
"""

from datetime import timedelta

import pytest

from app.services.recovery_stage_execution import (
    StageExecutionError,
)

from test_postgres_worker_readback_integration import (
    context,
    trust_context,
    runtime_context,
    durable_receipt,
    readback_context,
    install_readback,
    verify,
    database_snapshot,
    now,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services import postgres_live_readback


def assert_hold_boundary(data):
    request = data["request"]
    connection = data["connection"]
    journal = data["journal"]

    latest = journal.get_latest(
        request.operation_id
    )

    assert latest.operation == (
        data["submitted"].operation
    )

    assert latest.status is JournalStatus.HOLD

    history = journal.get_history(
        request.operation_id
    )

    assert history[:3][-1] == data["submitted"]

    assert all(
        entry.status is not JournalStatus.VERIFIED
        for entry in history
    )

    assert any(
        entry.status is JournalStatus.RECONCILE_REQUIRED
        for entry in history
    )

    locked = journal.list_locked_operations()

    assert locked == (
        data["data"]["fencing"],
        data["data"]["promotion"],
        latest,
    )

    for predecessor in locked[:2]:

        assert predecessor.status is (
            JournalStatus.VERIFIED
        )

        assert predecessor.revision == 3

        assert data["evidence_repository"].load(
            predecessor.operation.operation_id
        ) is not None

    evidence_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (request.operation_id,),
    ).fetchone()[0]

    assert evidence_count == 0

    row = connection.execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()

    assert row is not None
    assert row[0] == "HOLD"

    state, execution = data["repository"].load(
        request=request,
    )

    assert state == "RECONCILE_REQUIRED"

    assert execution == data["execution"]

    data["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    return latest


def assert_duplicate_blocked(data):
    before = database_snapshot(data)

    count = data["calls"].count("readback")

    with pytest.raises(
        StageExecutionError,
        match=r"^Active recovery context changed$",
    ):
        verify(data)

    assert database_snapshot(data) == before

    assert data["calls"].count(
        "readback"
    ) == count


@pytest.mark.parametrize(
    "field,value",
    [
        (
            "system_identifier",
            "999999999999999999",
        ),
        (
            "primary_instance",
            "untrusted-primary",
        ),
        (
            "observed_probe_token",
            "f" * 64,
        ),
        (
            "observed_operation_id",
            "untrusted-operation",
        ),
        (
            "read_only_transaction_confirmed",
            False,
        ),
        (
            "probe_record_confirmed",
            False,
        ),
        (
            "server_identity_confirmed",
            False,
        ),
        (
            "primary_role_confirmed",
            False,
        ),
        (
            "next_stage_authorized",
            True,
        ),
        (
            "journal_verified",
            True,
        ),
    ],
)
def test_invalid_readback_requires_hold(
    readback_context,
    monkeypatch,
    field,
    value,
):
    data = readback_context

    install_readback(data, monkeypatch)

    original = (
        postgres_live_readback.observe_live_write_readback
    )

    def invalid_observation(**kwargs):

        observation = original(**kwargs)

        assert observation[field] != value

        observation[field] = value

        return observation

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        invalid_observation,
    )

    with pytest.raises(
        (PermissionError, ValueError, RuntimeError)
    ):
        verify(data)

    assert data["calls"].count("readback") == 1

    latest = assert_hold_boundary(data)

    assert_duplicate_blocked(data)

    assert assert_hold_boundary(data) == latest


@pytest.mark.parametrize(
    "mode",
    [
        "before_commit",
        "before_journal",
        "future",
    ],
)
def test_invalid_readback_chronology(
    readback_context,
    monkeypatch,
    mode,
):
    data = readback_context

    install_readback(data, monkeypatch)

    original = (
        postgres_live_readback.observe_live_write_readback
    )

    def invalid_observation(**kwargs):

        observation = original(**kwargs)

        if mode == "before_commit":

            checked_at = (
                data["execution"].completed_at
                - timedelta(seconds=1)
            )

        elif mode == "before_journal":

            checked_at = (
                data["execution"].completed_at
            )

            assert checked_at < (
                data["submitted"].recorded_at
            )

        else:

            checked_at = (
                now() + timedelta(seconds=60)
            )

        observation["checked_at"] = (
            checked_at.isoformat()
        )

        return observation

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        invalid_observation,
    )

    with pytest.raises(PermissionError):
        verify(data)

    assert data["calls"].count("readback") == 1

    assert_hold_boundary(data)

    assert_duplicate_blocked(data)


def test_readback_query_failure(
    readback_context,
    monkeypatch,
):
    data = readback_context

    def failed_readback(**kwargs):

        data["lock"].assert_owned()

        data["calls"].append("readback")

        raise RuntimeError(
            "ISOLATED_POSTGRES_QUERY_FAILURE"
        )

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        failed_readback,
    )

    with pytest.raises(
        RuntimeError,
        match="ISOLATED_POSTGRES_QUERY_FAILURE",
    ):
        verify(data)

    assert data["calls"].count("readback") == 1

    assert_hold_boundary(data)

    assert_duplicate_blocked(data)


def test_trust_resolution_failure(
    readback_context,
    monkeypatch,
):
    from app.services.postgres_journal_trust_provider import (
        JournalPostgresTrustProvider,
    )

    data = readback_context

    def denied_trust(self, *, request):

        raise PermissionError(
            "ISOLATED_TRUST_RESOLUTION_FAILURE"
        )

    def forbidden_readback(**kwargs):

        pytest.fail(
            "Readback must not run without trusted identity"
        )

    monkeypatch.setattr(
        JournalPostgresTrustProvider,
        "resolve",
        denied_trust,
    )

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        forbidden_readback,
    )

    with pytest.raises(PermissionError):
        verify(data)

    assert data["calls"].count("readback") == 0

    assert_hold_boundary(data)

    assert_duplicate_blocked(data)


def test_reconcile_receipt_blocks_readback(
    readback_context,
    monkeypatch,
):
    data = readback_context

    data["repository"].mark_reconcile_required(
        request=data["request"],
    )

    def forbidden_readback(**kwargs):

        pytest.fail(
            "Uncertain receipt must not authorize readback"
        )

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        forbidden_readback,
    )

    with pytest.raises(PermissionError):
        verify(data)

    assert data["calls"].count("readback") == 0

    assert_hold_boundary(data)

    assert_duplicate_blocked(data)


@pytest.mark.parametrize(
    "mode",
    [
        "missing_receipt",
        "receipt_update_failure",
        "receipt_load_failure",
    ],
)
def test_receipt_failure_still_requires_hold(
    readback_context,
    monkeypatch,
    mode,
):
    data = readback_context

    request = data["request"]
    connection = data["connection"]
    repository = data["repository"]
    journal = data["journal"]

    submitted = data["submitted"]

    receipt_before = repository.load(
        request=request,
    )

    assert receipt_before == (
        "COMMIT_RECORDED",
        data["execution"],
    )

    predecessors = tuple(
        journal.list_locked_operations()[:2]
    )

    predecessor_evidence = tuple(
        data["evidence_repository"].load(
            entry.operation.operation_id
        )
        for entry in predecessors
    )

    assert all(
        evidence is not None
        for evidence in predecessor_evidence
    )

    history_before = tuple(
        journal.get_history(
            request.operation_id
        )
    )

    lock_before = connection.execute(
        """
        SELECT *
        FROM main.recovery_execution_locks
        """
    ).fetchall()

    assert lock_before

    def forbidden_readback(**kwargs):
        pytest.fail(
            "Invalid receipt must not authorize readback"
        )

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        forbidden_readback,
    )

    if mode == "missing_receipt":

        cursor = connection.execute(
            """
            DELETE FROM main.postgres_write_submissions
            WHERE operation_id = ?
            """,
            (request.operation_id,),
        )

        assert cursor.rowcount == 1

        connection.commit()

        assert repository.load(
            request=request,
        ) is None

        expected_receipt = None

    else:

        expected_receipt = receipt_before

    def failed_update(self, *, request):

        data["lock"].assert_owned()

        assert request == data["request"]

        data["calls"].append(
            "injected_receipt_update_failure"
        )

        raise RuntimeError(
            "ISOLATED_RECEIPT_UPDATE_FAILURE"
        )

    def failed_load(self, *, request):

        raise RuntimeError(
            "ISOLATED_RECEIPT_LOAD_FAILURE"
        )

    with monkeypatch.context() as patch:

        if mode == "receipt_update_failure":

            def failed_readback(**kwargs):

                data["lock"].assert_owned()

                assert kwargs["request"] == request

                data["calls"].append(
                    "injected_readback_failure"
                )

                raise RuntimeError(
                    "ISOLATED_READBACK_FAILURE"
                )

            patch.setattr(
                postgres_live_readback,
                "observe_live_write_readback",
                failed_readback,
            )

            patch.setattr(
                type(repository),
                "mark_reconcile_required",
                failed_update,
            )

        elif mode == "receipt_load_failure":

            patch.setattr(
                type(repository),
                "load",
                failed_load,
            )

        with pytest.raises(
            (PermissionError, RuntimeError)
        ) as error:

            verify(data)

        expected_errors = {
            "missing_receipt":
                "Durable commit evidence unavailable",
            "receipt_update_failure":
                "ISOLATED_RECEIPT_UPDATE_FAILURE",
            "receipt_load_failure":
                "ISOLATED_RECEIPT_LOAD_FAILURE",
        }

        assert expected_errors[mode] in str(
            error.value
        )

    if mode == "receipt_update_failure":

        assert data["calls"].count(
            "injected_readback_failure"
        ) == 1

        assert data["calls"].count(
            "injected_receipt_update_failure"
        ) == 1

    latest = journal.get_latest(
        request.operation_id
    )

    assert latest.operation == submitted.operation

    assert latest.status is JournalStatus.HOLD

    history = tuple(
        journal.get_history(
            request.operation_id
        )
    )

    assert history[:3] == history_before

    assert any(
        entry.status is JournalStatus.RECONCILE_REQUIRED
        for entry in history
    )

    assert all(
        entry.status is not JournalStatus.VERIFIED
        for entry in history
    )

    assert tuple(
        journal.list_locked_operations()
    ) == predecessors + (latest,)

    assert tuple(
        data["evidence_repository"].load(
            entry.operation.operation_id
        )
        for entry in predecessors
    ) == predecessor_evidence

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (request.operation_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()[0] == "HOLD"

    assert repository.load(
        request=request,
    ) == expected_receipt

    assert connection.execute(
        """
        SELECT *
        FROM main.recovery_execution_locks
        """
    ).fetchall() == lock_before

    assert data["calls"].count("readback") == 0

    data["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert_duplicate_blocked(data)
