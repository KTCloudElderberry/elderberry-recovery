import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)


def dump(connection):
    return "\n".join(connection.iterdump())


def test_transaction_evidence_read(context):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    expected = repository.load(
        context["operation_id"]
    )

    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    try:
        assert repository._load_in_transaction(
            context["operation_id"]
        ) == expected

        assert repository._assert_durable_chain_in_transaction(
            predecessors=(entry,),
        ) == (expected,)

        assert connection.in_transaction

        with pytest.raises(
            RuntimeError,
            match="Active transaction",
        ):
            repository.load(
                context["operation_id"]
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert dump(connection) == before


def test_transaction_required(context):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    before = dump(connection)

    with pytest.raises(
        RuntimeError,
        match="Active evidence transaction required",
    ):
        repository._load_in_transaction(
            context["operation_id"]
        )

    with pytest.raises(
        RuntimeError,
        match="Active evidence transaction required",
    ):
        repository._assert_durable_chain_in_transaction(
            predecessors=(entry,),
        )

    assert dump(connection) == before


@pytest.mark.parametrize(
    "case,message",
    [
        ("missing", "Durable evidence missing"),
        ("checksum", "Evidence checksum mismatch"),
        ("revision", "Evidence revision mismatch"),
    ],
)
def test_transaction_evidence_corruption(
    context, case, message
):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    try:
        if case == "missing":
            connection.execute(
                "DELETE FROM recovery_stage_evidence"
            )

        elif case == "checksum":
            connection.execute(
                """
                UPDATE recovery_stage_evidence
                SET payload_sha256 = ?
                """,
                ("0" * 64,),
            )

        else:
            connection.execute(
                """
                UPDATE recovery_stage_evidence
                SET journal_revision = 2
                """
            )

        with pytest.raises(
            RuntimeError,
            match=message,
        ):
            repository._assert_durable_chain_in_transaction(
                predecessors=(entry,),
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert dump(connection) == before


def test_transaction_duplicate_predecessor(context):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Duplicate durable predecessor",
        ):
            repository._assert_durable_chain_in_transaction(
                predecessors=(entry, entry),
            )

        assert connection.in_transaction

    finally:
        connection.rollback()


def test_transaction_lock_loss(context):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]
    lock = context["lock"]

    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    lock.release()

    try:
        with pytest.raises(
            RuntimeError,
            match="Current process does not own the lock",
        ):
            repository._assert_durable_chain_in_transaction(
                predecessors=(entry,),
            )

        assert connection.in_transaction

    finally:
        connection.rollback()
        lock.acquire()

    assert dump(connection) == before


def test_transaction_foreign_keys_required(context):

    entry = context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")
    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            repository._assert_durable_chain_in_transaction(
                predecessors=(entry,),
            )

        assert connection.in_transaction

    finally:
        connection.rollback()
        connection.execute("PRAGMA foreign_keys=ON")


@pytest.mark.parametrize(
    "predecessors",
    [(), [], None],
)
def test_invalid_transaction_chain(
    context, predecessors
):

    context["verify"]()

    repository = context["repository"]
    connection = context["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            RuntimeError,
            match="Invalid durable predecessor chain",
        ):
            repository._assert_durable_chain_in_transaction(
                predecessors=predecessors,
            )

        assert connection.in_transaction

    finally:
        connection.rollback()
