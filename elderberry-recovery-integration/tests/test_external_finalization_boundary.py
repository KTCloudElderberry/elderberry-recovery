import pytest

from app.db.external_service_probe_journal_repository import (
    ExternalServiceProbeJournalRepository,
    ProbeJournalRepositoryError,
)

from app.models.recovery import RecoveryStatus

from test_multistage_atomic_advancement import (
    context,
    scenario,
    dns_updated,
    multistage,
    advance,
    dump,
    assert_rollback,
    assert_integrity,
)


@pytest.fixture
def finalization_context(multistage, monkeypatch):
    data = multistage

    monkeypatch.setattr(
        data["worker"],
        "_assert_external_service_live_interlock",
        lambda *args, **kwargs: None,
    )

    result = advance(data)

    assert result["state"].status is RecoveryStatus.VERIFYING

    connection = data["context"]["connection"]
    lock = data["context"]["lock"]
    operation = data["history"][-1].operation

    repository = ExternalServiceProbeJournalRepository(
        connection=connection,
        process_lock=lock,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
        expected_provider="synthetic:external-provider",
    )

    return data, repository


def test_finalization_requires_transaction(
    finalization_context,
):
    data, repository = finalization_context

    connection = data["context"]["connection"]
    before = dump(connection)

    with pytest.raises(
        ProbeJournalRepositoryError,
        match="Finalization transaction required",
    ):
        repository._assert_finalization_evidence_in_transaction(
            candidate=None,
        )

    assert_rollback(data, before)


@pytest.mark.parametrize(
    "candidate_kind",
    ["none", "object", "dns", "intent"],
)
def test_finalization_rejects_invalid_candidate(
    finalization_context,
    candidate_kind,
):
    data, repository = finalization_context

    connection = data["context"]["connection"]
    before = dump(connection)

    candidates = {
        "none": None,
        "object": object(),
        "dns": data["history"][-1],
        "intent": data["service"]._repository.get_latest(
            data["successor"].operation_id
        ),
    }

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            ProbeJournalRepositoryError,
            match="Verified external service journal required",
        ):
            repository._assert_finalization_evidence_in_transaction(
                candidate=candidates[candidate_kind],
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert_rollback(data, before)


def test_finalization_rejects_temporary_schema(
    finalization_context,
):
    data, repository = finalization_context

    connection = data["context"]["connection"]
    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute(
            "CREATE TEMP TABLE synthetic_shadow(id INTEGER)"
        )

        with pytest.raises(
            ProbeJournalRepositoryError,
            match="Temporary schema objects forbidden",
        ):
            repository._assert_finalization_evidence_in_transaction(
                candidate=None,
            )

    finally:
        connection.rollback()

    assert connection.execute("""
        SELECT COUNT(*)
        FROM temp.sqlite_master
        WHERE name = 'synthetic_shadow'
    """).fetchone()[0] == 0

    assert_rollback(data, before)


def test_finalization_rejects_disabled_foreign_keys(
    finalization_context,
):
    data, repository = finalization_context

    connection = data["context"]["connection"]
    before = dump(connection)

    connection.execute("PRAGMA foreign_keys=OFF")
    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            ProbeJournalRepositoryError,
            match="Foreign keys required",
        ):
            repository._assert_finalization_evidence_in_transaction(
                candidate=None,
            )

    finally:
        connection.rollback()
        connection.execute("PRAGMA foreign_keys=ON")

    assert_rollback(data, before)


def test_finalization_rejects_lost_process_lock(
    finalization_context,
):
    data, repository = finalization_context

    connection = data["context"]["connection"]
    lock = data["context"]["lock"]
    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")
    lock.release()

    try:
        with pytest.raises(RuntimeError):
            repository._assert_finalization_evidence_in_transaction(
                candidate=None,
            )

    finally:
        connection.rollback()
        lock.acquire()

    assert_rollback(data, before)
    assert_integrity(connection)
