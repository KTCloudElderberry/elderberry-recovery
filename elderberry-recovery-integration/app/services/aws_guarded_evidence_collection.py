"""Guarded AWS observation collection.

Observation only. No mutation, persistence or
recovery execution authority.
"""

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic


class EvidenceCollectionError(RuntimeError):
    pass


@dataclass(frozen=True)
class CollectedObservation:
    started_at: datetime
    finished_at: datetime
    pages: tuple
    request_ids: tuple

    @property
    def pagination_complete(self):
        return True

    @property
    def persistent_fencing_verified(self):
        return False

    @property
    def execution_authorized(self):
        return False

    @property
    def promotion_authorized(self):
        return False

    @property
    def mutation_authorized(self):
        return False

    @property
    def lock_release_authorized(self):
        return False


class GuardedEvidenceCollection:

    def __init__(
        self,
        *,
        process_lock,
        context_guard,
        timeout_seconds=30,
        max_pages=100,
    ):
        if not callable(context_guard):
            raise EvidenceCollectionError(
                "INVALID_CONTEXT_GUARD"
            )

        if (
            type(timeout_seconds) is not int
            or not 1 <= timeout_seconds <= 30
        ):
            raise EvidenceCollectionError(
                "INVALID_COLLECTION_TIMEOUT"
            )

        if (
            type(max_pages) is not int
            or not 1 <= max_pages <= 100
        ):
            raise EvidenceCollectionError(
                "INVALID_PAGE_LIMIT"
            )

        self._process_lock = process_lock
        self._context_guard = context_guard
        self._timeout = timeout_seconds
        self._max_pages = max_pages

        self._started = monotonic()
        self._failed = False

        self._guard()

    def _guard(self):
        if self._failed:
            raise EvidenceCollectionError(
                "COLLECTION_ALREADY_FAILED"
            )

        self._process_lock.assert_owned()

        if self._context_guard() is not True:
            raise EvidenceCollectionError(
                "RECOVERY_CONTEXT_CHANGED"
            )

        self._process_lock.assert_owned()

        elapsed = monotonic() - self._started

        if not 0 <= elapsed <= self._timeout:
            raise EvidenceCollectionError(
                "COLLECTION_TIMEOUT"
            )

    def assert_current(self):
        try:
            self._guard()
        except Exception:
            self._failed = True
            raise

    def collect(
        self,
        *,
        method,
        parameters,
        item_key=None,
        request_token=None,
        response_token=None,
    ):
        try:
            return self._collect(
                method=method,
                parameters=parameters,
                item_key=item_key,
                request_token=request_token,
                response_token=response_token,
            )
        except Exception:
            self._failed = True
            raise

    def _collect(
        self,
        *,
        method,
        parameters,
        item_key,
        request_token,
        response_token,
    ):
        self._guard()

        if not callable(method):
            raise EvidenceCollectionError(
                "INVALID_READ_METHOD"
            )

        if type(parameters) is not dict:
            raise EvidenceCollectionError(
                "INVALID_READ_PARAMETERS"
            )

        paginated = request_token is not None

        if paginated != (response_token is not None):
            raise EvidenceCollectionError(
                "INVALID_PAGINATION_CONFIGURATION"
            )

        if paginated and (
            type(request_token) is not str
            or not request_token
            or type(response_token) is not str
            or not response_token
            or type(item_key) is not str
            or not item_key
            or request_token in parameters
        ):
            raise EvidenceCollectionError(
                "INVALID_PAGINATION_CONFIGURATION"
            )

        if item_key is not None and (
            type(item_key) is not str
            or not item_key
        ):
            raise EvidenceCollectionError(
                "INVALID_ITEM_KEY"
            )

        started_at = datetime.now(timezone.utc)

        pages = []
        request_ids = []
        seen_tokens = set()

        token = None

        for _ in range(self._max_pages):
            self._guard()

            params = deepcopy(parameters)

            if token is not None:
                params[request_token] = token

            response = method(**params)

            self._guard()

            if type(response) is not dict:
                raise EvidenceCollectionError(
                    "INVALID_AWS_RESPONSE"
                )

            metadata = response.get("ResponseMetadata")

            if (
                type(metadata) is not dict
                or type(
                    metadata.get("HTTPStatusCode")
                ) is not int
                or metadata["HTTPStatusCode"] != 200
            ):
                raise EvidenceCollectionError(
                    "AWS_HTTP_STATUS_INVALID"
                )

            request_id = metadata.get("RequestId")

            if (
                type(request_id) is not str
                or not request_id.strip()
                or request_id in request_ids
            ):
                raise EvidenceCollectionError(
                    "AWS_REQUEST_ID_INVALID"
                )

            if item_key is not None and (
                type(response.get(item_key)) is not list
            ):
                raise EvidenceCollectionError(
                    "AWS_INVENTORY_INVALID"
                )

            pages.append(deepcopy(response))
            request_ids.append(request_id)

            if not paginated:
                if any(
                    response.get(key) not in (None, "")
                    for key in (
                        "NextToken",
                        "nextToken",
                        "NextMarker",
                    )
                ):
                    raise EvidenceCollectionError(
                        "UNEXPECTED_PAGINATION"
                    )

                break

            token = response.get(response_token)

            if token is None or token == "":
                break

            if (
                type(token) is not str
                or not token.strip()
                or token in seen_tokens
            ):
                raise EvidenceCollectionError(
                    "INVALID_PAGINATION_TOKEN"
                )

            seen_tokens.add(token)

        else:
            raise EvidenceCollectionError(
                "PAGINATION_LIMIT_EXCEEDED"
            )

        finished_at = datetime.now(timezone.utc)

        if not (
            0 <= (
                finished_at - started_at
            ).total_seconds() <= self._timeout
        ):
            raise EvidenceCollectionError(
                "INVALID_OBSERVATION_DURATION"
            )

        self._guard()

        return CollectedObservation(
            started_at=started_at,
            finished_at=finished_at,
            pages=tuple(pages),
            request_ids=tuple(request_ids),
        )
