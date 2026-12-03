"""Isolated CNPG SDK submission boundary.

The SDK HTTP transport is replaced by an in-memory responder.
This module cannot authorize live promotion or subsequent stages.
"""

from copy import deepcopy
from pathlib import Path
from uuid import UUID
import json
import sqlite3

from kubernetes import client

from app.models.cnpg_promotion import CNPGPromotionRequest
from app.services.cnpg_promotion_patch import (
    build_cnpg_promotion_patch,
)
from app.services.cnpg_promotion_transport import (
    build_transport_parameters,
    assess_transport_response,
)


class IsolatedCNPGSDK:
    def __init__(self, *, response=None, error=None):
        self._response = deepcopy(response)
        self._error = error
        self._calls = []

    @property
    def calls(self):
        return deepcopy(self._calls)

    def submit(self, parameters):
        config = client.Configuration()
        config.host = "https://cnpg.invalid"
        config.verify_ssl = True
        config.api_key = {}
        config.proxy = None
        config.retries = 0

        api_client = client.ApiClient(config)

        def isolated_request(method, url, **kwargs):
            self._calls.append({
                "method": method,
                "url": url,
                "headers": deepcopy(kwargs.get("headers")),
                "body": deepcopy(kwargs.get("body")),
                "timeout": kwargs.get("_request_timeout"),
            })

            if self._error is not None:
                raise self._error

            return deepcopy(self._response)

        api_client.request = isolated_request

        # The generated CustomObjectsApi may default to
        # merge-patch. Bind JSON Patch at call_api before
        # request serialization and transport invocation.
        original_call_api = api_client.call_api

        def json_patch_call_api(
            resource_path,
            method,
            *args,
            **kwargs,
        ):
            expected_path = (
                "/apis/{group}/{version}"
                "/namespaces/{namespace}"
                "/{plural}/{name}"
            )

            if method != "PATCH":
                raise ValueError("Unexpected HTTP method")

            if resource_path != expected_path:
                raise ValueError("Unexpected resource path")

            positional = list(args)

            if len(positional) >= 3:
                if "header_params" in kwargs:
                    raise ValueError("Ambiguous SDK headers")

                headers = dict(positional[2] or {})
            else:
                headers = dict(
                    kwargs.get("header_params") or {}
                )

            headers = {
                key: value
                for key, value in headers.items()
                if key.lower() != "content-type"
            }

            headers["Content-Type"] = (
                "application/json-patch+json"
            )

            if len(positional) >= 3:
                positional[2] = headers
            else:
                kwargs["header_params"] = headers

            return original_call_api(
                resource_path,
                method,
                *positional,
                **kwargs,
            )

        api_client.call_api = json_patch_call_api

        try:
            api = client.CustomObjectsApi(api_client)

            return api.patch_namespaced_custom_object(
                **parameters,
                _return_http_data_only=True,
                _preload_content=False,
            )
        finally:
            api_client.close()


def _check_database(connection):
    if type(connection) is not sqlite3.Connection:
        raise ValueError("Invalid database connection")

    if connection.in_transaction:
        raise RuntimeError("Existing transaction")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeError("Foreign keys disabled")

    filename = next(
        row[2]
        for row in connection.execute("PRAGMA database_list")
        if row[1] == "main"
    )

    path = Path(filename).resolve()

    if (
        not filename
        or not path.is_relative_to(Path("/tmp"))
        or not any(
            part.startswith("pytest-")
            for part in path.parts
        )
    ):
        raise RuntimeError("Isolated database required")


def install_schema(connection):
    _check_database(connection)

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS main.cnpg_sdk_submissions (
                operation_id TEXT PRIMARY KEY,
                request_json TEXT NOT NULL,
                patch_json TEXT NOT NULL,
                state TEXT NOT NULL CHECK (
                    state IN (
                        'SUBMISSION_STARTED',
                        'RECEIPT_RECORDED',
                        'RECONCILE_REQUIRED'
                    )
                ),
                receipt_json TEXT
            )
        """)

        connection.commit()

    except BaseException:
        connection.rollback()
        raise


def submit_isolated_promotion(
    *,
    connection,
    request,
    cluster,
    sdk,
):
    _check_database(connection)

    if type(sdk) is not IsolatedCNPGSDK:
        raise ValueError("Only isolated SDK supported")

    if type(request) is not CNPGPromotionRequest:
        raise ValueError("Invalid promotion request")

    request = CNPGPromotionRequest.model_validate(
        request.model_dump()
    )

    for operation_id in (
        request.operation_id,
        request.fencing_operation_id,
    ):
        if (
            type(operation_id) is not str
            or str(UUID(operation_id)) != operation_id
            or UUID(operation_id).int == 0
        ):
            raise ValueError("Invalid operation identity")

    patch = build_cnpg_promotion_patch(
        request=request,
        cluster=cluster,
    )

    parameters = build_transport_parameters(
        cluster=cluster,
        expected_uid=patch.cluster_uid,
        expected_resource_version=patch.resource_version,
    )

    expected_body = {
        "metadata": {
            "uid": patch.cluster_uid,
            "resourceVersion": patch.resource_version,
        },
        "spec": {
            "replica": {"enabled": False},
        },
    }

    if patch.body() != expected_body:
        raise ValueError("Unexpected patch body")

    request_json = request.model_dump_json()

    patch_json = json.dumps(
        parameters,
        sort_keys=True,
        allow_nan=False,
    )

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute("""
            INSERT INTO main.cnpg_sdk_submissions (
                operation_id,
                request_json,
                patch_json,
                state
            ) VALUES (?, ?, ?, 'SUBMISSION_STARTED')
        """, (
            request.operation_id,
            request_json,
            patch_json,
        ))

        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    try:
        response = sdk.submit(parameters)

        receipt = assess_transport_response(
            response=response,
            expected_uid=patch.cluster_uid,
            previous_resource_version=patch.resource_version,
        )

    except Exception:
        connection.execute("BEGIN IMMEDIATE")

        try:
            cursor = connection.execute("""
                UPDATE main.cnpg_sdk_submissions
                SET state = 'RECONCILE_REQUIRED'
                WHERE operation_id = ?
                  AND state = 'SUBMISSION_STARTED'
            """, (request.operation_id,))

            if cursor.rowcount != 1:
                raise RuntimeError("Submission state changed")

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        raise

    state = (
        "RECEIPT_RECORDED"
        if receipt.accepted
        else "RECONCILE_REQUIRED"
    )

    receipt_json = json.dumps({
        "reason": receipt.reason,
        "accepted": receipt.accepted,
        "reconcile_required": receipt.reconcile_required,
        "resource_version": receipt.resource_version,
    }, sort_keys=True)

    connection.execute("BEGIN IMMEDIATE")

    try:
        cursor = connection.execute("""
            UPDATE main.cnpg_sdk_submissions
            SET state = ?, receipt_json = ?
            WHERE operation_id = ?
              AND state = 'SUBMISSION_STARTED'
        """, (
            state,
            receipt_json,
            request.operation_id,
        ))

        if cursor.rowcount != 1:
            raise RuntimeError("Submission state changed")

        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    return receipt
