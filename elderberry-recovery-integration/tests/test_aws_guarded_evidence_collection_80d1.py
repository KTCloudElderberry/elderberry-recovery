from unittest.mock import Mock

import pytest

import app.services.aws_guarded_evidence_collection as module

from app.services.aws_guarded_evidence_collection import (
    GuardedEvidenceCollection,
    EvidenceCollectionError,
)


def response(request_id="request-1", **values):
    return {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
            "RequestId": request_id,
        },
        **values,
    }


@pytest.fixture
def context():
    lock = Mock(spec=["assert_owned"])
    guard = Mock(return_value=True)

    collector = GuardedEvidenceCollection(
        process_lock=lock,
        context_guard=guard,
    )

    return collector, lock, guard


def collect(collector, method):
    return collector.collect(
        method=method,
        parameters={"Target": "synthetic"},
        item_key="Items",
        request_token="NextToken",
        response_token="NextToken",
    )


def assert_no_authority(result):
    for field in (
        "persistent_fencing_verified",
        "execution_authorized",
        "promotion_authorized",
        "mutation_authorized",
        "lock_release_authorized",
    ):
        assert getattr(result, field) is False


def test_complete_empty_inventory(context):
    collector, lock, guard = context

    method = Mock(
        return_value=response(Items=[])
    )

    result = collect(collector, method)

    assert result.pages[0]["Items"] == []
    assert result.pagination_complete is True
    assert result.request_ids == ("request-1",)

    method.assert_called_once_with(
        Target="synthetic"
    )

    assert lock.assert_owned.call_count >= 4
    assert guard.call_count >= 2

    assert_no_authority(result)


def test_complete_multiple_pages(context):
    collector, _, _ = context

    method = Mock(side_effect=[
        response(
            "request-1",
            Items=["first"],
            NextToken="page-2",
        ),
        response(
            "request-2",
            Items=["second"],
        ),
    ])

    result = collect(collector, method)

    assert len(result.pages) == 2

    assert result.request_ids == (
        "request-1", "request-2"
    )

    assert method.call_args_list[1].kwargs == {
        "Target": "synthetic",
        "NextToken": "page-2",
    }

    assert_no_authority(result)


@pytest.mark.parametrize(
    "status", [403, 429, 500, None, True, "200"]
)
def test_invalid_http_status(context, status):
    collector, _, _ = context

    data = response(Items=[])
    data["ResponseMetadata"]["HTTPStatusCode"] = status

    with pytest.raises(
        EvidenceCollectionError,
        match="AWS_HTTP_STATUS_INVALID",
    ):
        collect(collector, Mock(return_value=data))


@pytest.mark.parametrize(
    "request_id", [None, "", " ", 123, True]
)
def test_invalid_request_id(context, request_id):
    collector, _, _ = context

    with pytest.raises(
        EvidenceCollectionError,
        match="AWS_REQUEST_ID_INVALID",
    ):
        collect(
            collector,
            Mock(return_value=response(
                request_id,
                Items=[],
            )),
        )


@pytest.mark.parametrize(
    "items", [None, {}, "", False, 0]
)
def test_unknown_inventory(context, items):
    collector, _, _ = context

    with pytest.raises(
        EvidenceCollectionError,
        match="AWS_INVENTORY_INVALID",
    ):
        collect(
            collector,
            Mock(return_value=response(Items=items)),
        )


def test_missing_inventory(context):
    collector, _, _ = context

    with pytest.raises(
        EvidenceCollectionError,
        match="AWS_INVENTORY_INVALID",
    ):
        collect(
            collector,
            Mock(return_value=response()),
        )


def test_repeated_token(context):
    collector, _, _ = context

    method = Mock(side_effect=[
        response("first", Items=[], NextToken="same"),
        response("second", Items=[], NextToken="same"),
    ])

    with pytest.raises(
        EvidenceCollectionError,
        match="INVALID_PAGINATION_TOKEN",
    ):
        collect(collector, method)


def test_duplicate_request_id(context):
    collector, _, _ = context

    method = Mock(side_effect=[
        response("same", Items=[], NextToken="next"),
        response("same", Items=[]),
    ])

    with pytest.raises(
        EvidenceCollectionError,
        match="AWS_REQUEST_ID_INVALID",
    ):
        collect(collector, method)


def test_page_limit(context):
    _, lock, guard = context

    collector = GuardedEvidenceCollection(
        process_lock=lock,
        context_guard=guard,
        max_pages=1,
    )

    method = Mock(return_value=response(
        Items=[],
        NextToken="more",
    ))

    with pytest.raises(
        EvidenceCollectionError,
        match="PAGINATION_LIMIT_EXCEEDED",
    ):
        collect(collector, method)


def test_context_changed_before_read(context):
    collector, _, guard = context
    guard.return_value = False

    method = Mock()

    with pytest.raises(
        EvidenceCollectionError,
        match="RECOVERY_CONTEXT_CHANGED",
    ):
        collect(collector, method)

    method.assert_not_called()


def test_context_changed_during_read(context):
    collector, _, guard = context

    def method(**kwargs):
        guard.return_value = False
        return response(Items=[])

    with pytest.raises(
        EvidenceCollectionError,
        match="RECOVERY_CONTEXT_CHANGED",
    ):
        collect(collector, method)


def test_lock_lost(context):
    collector, lock, _ = context

    lock.assert_owned.side_effect = RuntimeError(
        "Synthetic lock loss"
    )

    method = Mock()

    with pytest.raises(
        RuntimeError,
        match="Synthetic lock loss",
    ):
        collect(collector, method)

    method.assert_not_called()


def test_read_failure_invalidates_collection(context):
    collector, _, _ = context

    method = Mock(side_effect=RuntimeError(
        "Synthetic transport failure"
    ))

    with pytest.raises(RuntimeError):
        collect(collector, method)

    second = Mock()

    with pytest.raises(
        EvidenceCollectionError,
        match="COLLECTION_ALREADY_FAILED",
    ):
        collect(collector, second)

    second.assert_not_called()


def test_shared_collection_timeout(context, monkeypatch):
    _, lock, guard = context

    clock = [100.0]

    monkeypatch.setattr(
        module,
        "monotonic",
        lambda: clock[0],
    )

    collector = GuardedEvidenceCollection(
        process_lock=lock,
        context_guard=guard,
    )

    collect(
        collector,
        Mock(return_value=response(Items=[])),
    )

    clock[0] = 131.0

    method = Mock()

    with pytest.raises(
        EvidenceCollectionError,
        match="COLLECTION_TIMEOUT",
    ):
        collect(collector, method)

    method.assert_not_called()


def test_timeout_during_read(context, monkeypatch):
    _, lock, guard = context

    clock = [100.0]

    monkeypatch.setattr(
        module,
        "monotonic",
        lambda: clock[0],
    )

    collector = GuardedEvidenceCollection(
        process_lock=lock,
        context_guard=guard,
    )

    def method(**kwargs):
        clock[0] = 131.0
        return response(Items=[])

    with pytest.raises(
        EvidenceCollectionError,
        match="COLLECTION_TIMEOUT",
    ):
        collect(collector, method)


def test_response_is_detached(context):
    collector, _, _ = context

    data = response(Items=["original"])

    result = collect(
        collector,
        Mock(return_value=data),
    )

    data["Items"].append("modified")

    assert result.pages[0]["Items"] == ["original"]


def test_nonpaginated_response(context):
    collector, _, _ = context

    result = collector.collect(
        method=Mock(return_value=response(
            update={"status": "Successful"},
        )),
        parameters={},
    )

    assert len(result.pages) == 1
    assert_no_authority(result)


def test_unexpected_pagination(context):
    collector, _, _ = context

    with pytest.raises(
        EvidenceCollectionError,
        match="UNEXPECTED_PAGINATION",
    ):
        collector.collect(
            method=Mock(return_value=response(
                NextToken="more",
            )),
            parameters={},
        )


@pytest.mark.parametrize(
    "timeout", [0, 31, True, None, "30"]
)
def test_invalid_timeout(timeout):
    with pytest.raises(
        EvidenceCollectionError,
        match="INVALID_COLLECTION_TIMEOUT",
    ):
        GuardedEvidenceCollection(
            process_lock=Mock(),
            context_guard=lambda: True,
            timeout_seconds=timeout,
        )


@pytest.mark.parametrize(
    "limit", [0, 101, True, None, "100"]
)
def test_invalid_page_limit(limit):
    with pytest.raises(
        EvidenceCollectionError,
        match="INVALID_PAGE_LIMIT",
    ):
        GuardedEvidenceCollection(
            process_lock=Mock(),
            context_guard=lambda: True,
            max_pages=limit,
        )
