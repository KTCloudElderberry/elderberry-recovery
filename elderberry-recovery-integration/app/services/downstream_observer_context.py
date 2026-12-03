"""Worker-owned downstream observation context."""


def observe_with_context(
    *,
    observer,
    request,
    connection,
    process_lock,
    postgres_evidence,
):
    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Idle connection required")

    foreign_keys = connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()

    if foreign_keys is None or foreign_keys[0] != 1:
        raise PermissionError("Foreign keys required")

    contextual = getattr(
        type(observer),
        "observe_with_context",
        None,
    )

    if contextual is None:
        result = observer(request=request)
    else:
        if not callable(contextual):
            raise TypeError("Invalid contextual observer")

        result = observer.observe_with_context(
            request=request,
            connection=connection,
            process_lock=process_lock,
            postgres_evidence=postgres_evidence,
        )

    process_lock.assert_owned()

    if connection.in_transaction:
        raise PermissionError("Unexpected transaction")

    if type(result) is not dict:
        raise PermissionError("Invalid observer result")

    for field in (
        "event_id",
        "incident_id",
        "operation_id",
    ):
        if result.get(field) != getattr(request, field):
            raise PermissionError("Observer identity mismatch")

    if result.get("execution_authorized") is not False:
        raise PermissionError("Unexpected authorization")

    return result
