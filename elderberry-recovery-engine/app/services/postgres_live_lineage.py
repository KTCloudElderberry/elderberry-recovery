"""Collect fresh PostgreSQL lineage without mutation authority."""

from app.services.postgres_verifier import (
    observe_live_replication,
)
from app.services.postgres_lineage_validation import (
    validate_lineage_pair,
)
from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)


def collect_live_lineage():
    aws = observe_live_replication("aws")
    onprem = observe_live_replication("onprem")

    validate_lineage_pair(
        aws=aws,
        onprem=onprem,
    )

    return aws, onprem


def record_live_lineage(
    *,
    connection,
    process_lock,
    fencing_target_id,
    cluster_uid,
    database_target_id,
):
    process_lock.assert_owned()

    repository = PostgresLineageRepository(
        connection=connection,
        process_lock=process_lock,
    )

    repository._guard()

    aws, onprem = collect_live_lineage()

    process_lock.assert_owned()

    return repository.record_pair(
        aws=aws,
        onprem=onprem,
        fencing_target_id=fencing_target_id,
        cluster_uid=cluster_uid,
        database_target_id=database_target_id,
    )
