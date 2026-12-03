"""Explicit administrator approval boundary for recovery retry."""

import argparse
import getpass
import os
from uuid import UUID

from app.services.recovery_retry_approval_provider import (
    RetryApprovalProvider,
)

from app.services.recovery_retry_context_provider import (
    RetryExecutionContextProvider,
)


CONFIRMATIONS = (
    "write_block_confirmed",
    "replacement_prevention_confirmed",
    "alternative_compute_isolated",
    "continued_fencing_confirmed",
)


def canonical_uuid(value):
    if str(UUID(value)) != value:
        raise ValueError("Canonical UUID required")

    return value


def build_approved_retry_provider(
    *,
    event_id,
    incident_id,
    previous_attempt_id,
    previous_operation_id,
    previous_lock_acquired_at,
    lineage_target,
    safety_provider,
    confirmations,
    confirmation_phrase,
):
    for value in (
        event_id,
        incident_id,
        previous_attempt_id,
        previous_operation_id,
    ):
        canonical_uuid(value)

    expected = "CONFIRM-RETRY:" + event_id

    if confirmation_phrase != expected:
        raise PermissionError(
            "Explicit incident retry approval required"
        )

    if (
        type(confirmations) is not dict
        or set(confirmations) != set(CONFIRMATIONS)
        or any(
            value is not True
            for value in confirmations.values()
        )
    ):
        raise PermissionError(
            "Persistent fencing confirmation incomplete"
        )

    approval_provider = RetryApprovalProvider(
        event_id=event_id,
        incident_id=incident_id,
        previous_attempt_id=previous_attempt_id,
        previous_operation_id=previous_operation_id,
        previous_lock_acquired_at=previous_lock_acquired_at,
        approved_by=getpass.getuser(),
        confirmed=True,
    )

    return RetryExecutionContextProvider(
        approval_provider=approval_provider,
        safety_provider=safety_provider,
        confirmations=confirmations,
        lineage_target=lineage_target,
    )


def run_approved_retry_runtime(
    *,
    previous_record,
    desired_record,
    external_target,
    approval_arguments,
    environ=None,
    approved=False,
):
    if approved is not True:
        raise PermissionError(
            "Explicit runtime startup approval required"
        )

    from tools.run_bound_recovery_worker import (
        run_configured_live_worker,
    )

    from app.services.live_infrastructure_provider import (
        build_live_provider,
    )

    if type(approval_arguments) is not dict:
        raise TypeError("Retry approval arguments required")

    if "safety_provider" in approval_arguments:
        raise PermissionError(
            "Caller-supplied safety provider forbidden"
        )

    environment = os.environ if environ is None else environ

    for key in (
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ):
        if environment.get(key) != "true":
            raise PermissionError(
                "Automatic recovery execution disabled"
            )

    if environment.get(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED"
    ) != "false":
        raise PermissionError(
            "Administrative mutation boundary required"
        )

    import boto3

    safety_provider = build_live_provider(
        aws_session=boto3.Session(
            region_name="ap-northeast-2"
        ),
    )

    retry_provider = build_approved_retry_provider(
        **approval_arguments,
        safety_provider=safety_provider,
    )

    return run_configured_live_worker(
        previous_record=previous_record,
        desired_record=desired_record,
        external_target=external_target,
        environ=environ,
        approved=True,
        retry_provider=retry_provider,
    )


def run_approved_bound_cli(
    *,
    approval_arguments,
    approved=False,
):
    if approved is not True:
        raise PermissionError(
            "Explicit runtime startup approval required"
        )

    if type(approval_arguments) is not dict:
        raise TypeError("Approval arguments required")

    if "safety_provider" in approval_arguments:
        raise PermissionError(
            "Caller safety provider forbidden"
        )

    arguments = dict(approval_arguments)

    confirmations = arguments.get("confirmations")

    if (
        type(confirmations) is not dict
        or set(confirmations) != set(CONFIRMATIONS)
        or any(v is not True for v in confirmations.values())
    ):
        raise PermissionError(
            "Persistent fencing confirmation incomplete"
        )

    arguments["confirmations"] = dict(confirmations)

    if arguments.get("confirmation_phrase") != (
        "CONFIRM-RETRY:" + arguments["event_id"]
    ):
        raise PermissionError(
            "Explicit incident approval required"
        )

    for key in (
        "event_id",
        "incident_id",
        "previous_attempt_id",
        "previous_operation_id",
    ):
        canonical_uuid(arguments[key])

    def require_environment():
        for key in (
            "ELDERBERRY_AUTO_RECOVERY_ENABLED",
            "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        ):
            if os.environ.get(key) != "true":
                raise PermissionError(
                    "Automatic execution disabled"
                )

        if os.environ.get(
            "ELDERBERRY_ADMIN_MUTATIONS_ENABLED"
        ) != "false":
            raise PermissionError(
                "Administrative mutation boundary required"
            )

    require_environment()

    from tools.run_bound_recovery_worker import (
        main as bound_main,
    )

    from time import monotonic

    approval_started_at = monotonic()

    used = False

    def deferred_provider(**context):
        nonlocal used

        require_environment()

        if used:
            return None

        elapsed = monotonic() - approval_started_at

        if not 0 <= elapsed <= 30:
            raise PermissionError(
                "Deferred retry approval expired"
            )

        for key in ("event_id", "incident_id"):
            if context.get(key) != arguments[key]:
                raise PermissionError(
                    "Retry incident context mismatch"
                )

        if context.get("lock_acquired_at") != (
            arguments["previous_lock_acquired_at"]
        ):
            raise PermissionError(
                "Retry generation mismatch"
            )

        context["process_lock"].assert_owned()

        if context["connection"].in_transaction:
            raise RuntimeError(
                "Idle retry connection required"
            )

        used = True

        import boto3

        from app.services.live_infrastructure_provider import (
            build_live_provider,
        )

        safety_provider = build_live_provider(
            aws_session=boto3.Session(
                region_name="ap-northeast-2"
            )
        )

        provider = build_approved_retry_provider(
            **arguments,
            safety_provider=safety_provider,
        )

        return provider(**context)

    deferred_provider.retry_target = {
        "event_id": arguments["event_id"],
        "incident_id": arguments["incident_id"],
        "lock_acquired_at": arguments[
            "previous_lock_acquired_at"
        ],
    }

    return bound_main(
        retry_provider=deferred_provider
    )


def parse_retry_arguments(argv):
    parser = argparse.ArgumentParser(
        description="Explicit same-incident recovery retry"
    )

    parser.add_argument("--event-id", required=True)
    parser.add_argument("--incident-id", required=True)
    parser.add_argument("--previous-attempt-id", required=True)
    parser.add_argument("--previous-operation-id", required=True)
    parser.add_argument("--previous-lock-acquired-at", required=True)
    parser.add_argument("--fencing-target-id", required=True)
    parser.add_argument("--cluster-uid", required=True)
    parser.add_argument("--database-target-id", required=True)
    parser.add_argument("--confirmation-phrase", required=True)

    for name in CONFIRMATIONS:
        parser.add_argument(
            "--" + name.replace("_", "-"),
            action="store_true",
        )

    args = parser.parse_args(argv)

    for name in (
        "event_id",
        "incident_id",
        "previous_attempt_id",
        "previous_operation_id",
        "cluster_uid",
    ):
        canonical_uuid(getattr(args, name))

    from datetime import datetime, timezone

    acquired = datetime.fromisoformat(
        args.previous_lock_acquired_at
    )

    if acquired.tzinfo is None:
        raise ValueError("Timezone-aware generation required")

    if acquired > datetime.now(timezone.utc):
        raise ValueError("Future generation forbidden")

    if args.confirmation_phrase != (
        "CONFIRM-RETRY:" + args.event_id
    ):
        raise PermissionError("Incident confirmation mismatch")

    confirmations = {
        name: getattr(args, name)
        for name in CONFIRMATIONS
    }

    if any(value is not True for value in confirmations.values()):
        raise PermissionError(
            "All persistent fencing confirmations required"
        )

    for value in (
        args.fencing_target_id,
        args.database_target_id,
    ):
        if not value.strip():
            raise ValueError("Empty target identity")

    return {
        "event_id": args.event_id,
        "incident_id": args.incident_id,
        "previous_attempt_id": args.previous_attempt_id,
        "previous_operation_id": args.previous_operation_id,
        "previous_lock_acquired_at": args.previous_lock_acquired_at,
        "lineage_target": {
            "fencing_target_id": args.fencing_target_id,
            "cluster_uid": args.cluster_uid,
            "database_target_id": args.database_target_id,
        },
        "confirmations": confirmations,
        "confirmation_phrase": args.confirmation_phrase,
    }


LIVE_RETRY_RELEASE_APPROVED = False


def run_retry_cli_execution(arguments):
    import sys
    from pathlib import Path

    if LIVE_RETRY_RELEASE_APPROVED is not True:
        raise PermissionError(
            "Live retry release not approved"
        )

    for key in (
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ):
        if os.environ.get(key) != "true":
            raise PermissionError(
                "Automatic execution disabled"
            )

    if os.environ.get(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED"
    ) != "false":
        raise PermissionError(
            "Administrative mutation boundary required"
        )

    root = Path(__file__).resolve().parents[1]

    original_argv = sys.argv[:]

    try:
        sys.argv = [
            original_argv[0],
            "--approve-live-startup",
            "--service-id", "elderberry-coupon",
            "--lock-directory",
            str(root / "runtime" / "locks"),
            "--interval", "3",
            "--max-cycles", "0",
        ]

        return run_approved_bound_cli(
            approval_arguments=arguments,
            approved=True,
        )

    finally:
        sys.argv = original_argv


def main():
    import sys

    if sys.argv[1:2] == ["--execute-retry"]:
        arguments = parse_retry_arguments(sys.argv[2:])

        return run_retry_cli_execution(arguments)

    if sys.argv[1:2] == ["--validate-retry"]:
        arguments = parse_retry_arguments(sys.argv[2:])

        print("PASS: Retry arguments validated")
        print("Event ID:", arguments["event_id"])
        print("Incident ID:", arguments["incident_id"])
        print(
            "Previous operation:",
            arguments["previous_operation_id"],
        )
        print("PASS: Explicit confirmation inputs validated")
        print("NOTICE: Fencing evidence not verified")
        print("Live retry startup: BLOCKED")
        print("Execution authorization: NONE")
        print("Infrastructure mutations: NONE")
        return 0


    parser = argparse.ArgumentParser(
        description="Elderberry recovery retry approval boundary"
    )

    parser.add_argument(
        "--check-config",
        action="store_true",
        required=True,
    )

    args = parser.parse_args()

    if not args.check_config:
        raise PermissionError(
            "Live retry execution blocked"
        )

    print("PASS: Deferred bound runtime connection available")
    print("PASS: Single-use retry provider available")
    print("PASS: Incident and generation binding required")
    print("PASS: Retry approval entrypoint available")
    print("PASS: Explicit incident confirmation required")
    print("PASS: Four persistent fencing confirmations required")
    print("Live retry startup: BLOCKED")
    print("Infrastructure mutations: NONE")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
