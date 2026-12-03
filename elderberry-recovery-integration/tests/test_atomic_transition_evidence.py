from unittest.mock import patch

import pytest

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

from app.models.recovery import RecoveryStatus

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)


def test_evidence_checked_inside_transition(multistage):

    data = multistage
    context = data["context"]
    connection = context["connection"]

    original = (
        RecoveryStageEvidenceRepository
        ._assert_durable_chain_in_transaction
    )

    checked = []

    def observe(repository, *, predecessors):

        assert connection.in_transaction

        assert predecessors == data["history"]

        result = original(
            repository,
            predecessors=predecessors,
        )

        assert len(result) == 4

        checked.append(predecessors)

        return result

    with (
        patch.object(
            data["worker"],
            "_assert_external_service_live_interlock",
            return_value=None,
        ),
        patch.object(
            RecoveryStageEvidenceRepository,
            "_assert_durable_chain_in_transaction",
            new=observe,
        ),
    ):
        result = advance(data)

    assert checked == [data["history"]]

    assert result["state"].status is (
        RecoveryStatus.VERIFYING
    )

    assert_integrity(connection)


@pytest.mark.parametrize("index", range(4))
@pytest.mark.parametrize(
    "corruption",
    ["missing", "checksum", "revision"],
)
def test_atomic_transition_evidence_corruption(
    multistage, index, corruption
):

    data = multistage
    context = data["context"]
    connection = context["connection"]

    before = dump(connection)

    operation_id = (
        data["history"][index]
        .operation.operation_id
    )

    original = (
        RecoveryStageEvidenceRepository
        ._assert_durable_chain_in_transaction
    )

    reached = []

    def corrupt(repository, *, predecessors):

        assert connection.in_transaction

        reached.append(corruption)

        if corruption == "missing":

            cursor = connection.execute(
                """
                DELETE FROM recovery_stage_evidence
                WHERE operation_id = ?
                """,
                (operation_id,),
            )

        elif corruption == "checksum":

            cursor = connection.execute(
                """
                UPDATE recovery_stage_evidence
                SET payload_sha256 = ?
                WHERE operation_id = ?
                """,
                ("0" * 64, operation_id),
            )

        else:

            cursor = connection.execute(
                """
                UPDATE recovery_stage_evidence
                SET journal_revision = 2
                WHERE operation_id = ?
                """,
                (operation_id,),
            )

        assert cursor.rowcount == 1

        return original(
            repository,
            predecessors=predecessors,
        )

    with (
        patch.object(
            data["worker"],
            "_assert_external_service_live_interlock",
            return_value=None,
        ),
        patch.object(
            RecoveryStageEvidenceRepository,
            "_assert_durable_chain_in_transaction",
            new=corrupt,
        ),
    ):
        with pytest.raises(
            (RuntimeError, ValueError),
        ):
            advance(data)

    assert reached == [corruption]

    assert_rollback(data, before)
