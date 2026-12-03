"""Fail-closed manual recovery entry assessment."""

from dataclasses import dataclass


@dataclass(frozen=True)
class ManualRecoveryEntryDecision:
    ready: bool
    reason: str


def assess_manual_recovery_entry(
    *,
    administrator_confirmed,
    historical_wal_satisfied,
    recovery_site_ready,
    replication_ready,
    standby_ready,
    persistent_fencing_verified,
    automatic_recovery_enabled,
    automatic_execution_enabled,
):
    conditions = (
        (
            automatic_recovery_enabled,
            "AUTOMATIC_RECOVERY_DISABLED",
        ),
        (
            automatic_execution_enabled,
            "AUTOMATIC_EXECUTION_DISABLED",
        ),
        (
            administrator_confirmed,
            "ADMINISTRATOR_FENCING_UNCONFIRMED",
        ),
        (
            historical_wal_satisfied,
            "MANUAL_FENCING_WAL_UNCONFIRMED",
        ),
        (
            recovery_site_ready,
            "RECOVERY_SITE_UNREADY",
        ),
        (
            replication_ready,
            "REPLICATION_UNREADY",
        ),
        (
            standby_ready,
            "STANDBY_UNREADY",
        ),
        (
            persistent_fencing_verified,
            "PERSISTENT_FENCING_UNVERIFIED",
        ),
    )

    for value, reason in conditions:
        if value is not True:
            return ManualRecoveryEntryDecision(
                False, reason
            )

    return ManualRecoveryEntryDecision(
        True,
        "MANUAL_RECOVERY_ENTRY_CONDITIONS_SATISFIED",
    )
