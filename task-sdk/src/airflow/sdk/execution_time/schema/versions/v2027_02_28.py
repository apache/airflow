# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Supervisor schema version 2027-02-28.

New bodies in this version:

- ``HITLDetailResponseResult``: the supervisor's reply when a running task reads its own
  Human-in-the-loop response.
- ``DagCallbacksStarted``: before running one callback request of its batch, a parse process asks
  the manager for permission and waits for the answer, so requests that never started can be retried safely.
- ``DagCallbacksNotFound``: a parse process reports that its import found nothing to run
  for one callback request of its batch.
- ``DagSkippedIntervalsCallbackRequest``: Dag-processor work item for ``on_skipped_intervals_callback``
  when ``catchup=False`` advances past missed scheduled runs.
"""

from __future__ import annotations

import logging

from cadwyn_core import (
    RequestInfo,
    ResponseInfo,
    VersionChange,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    enum,
    schema,
)

from airflow.dag_processing.processor import DagFileParseRequest  # noqa: SDK002
from airflow.sdk.api.datamodels._generated import TIRunContext, TISuccessStatePayload, VariableResponse
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import ErrorResponse, GetXCom, PutVariable

logger = logging.getLogger(__name__)

_SKIPPED_INTERVALS_CALLBACK_TYPE = "DagSkippedIntervalsCallbackRequest"


class AddCallbackContextToDagFileParseRequest(VersionChange):
    """Carry the manager's callback acknowledgment policy and bundle team to the parse child."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(DagFileParseRequest).field("callbacks_require_ack").didnt_exist,
        schema(DagFileParseRequest).field("team_name").didnt_exist,
    )


class AddExecutionTimeoutToSupervisorTIRunContext(VersionChange):
    """
    Add the ``execution_timeout`` field carrying the task's timeout, which the supervisor enforces.

    The supervisor-schema mirror of the execution API's ``AddExecutionTimeoutToTIRunContext``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("execution_timeout").didnt_exist,
    )


class AddExternalClearTargetToSucceedTask(VersionChange):
    """
    Add the ``external_clear_target`` a task reports with its success, for cross-Dag clears.

    The supervisor-schema mirror of the execution API's ``AddExternalClearTargetField``.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # SucceedTask inherits the field, and Cadwyn only removes a field from the class that declares it.
        schema(TISuccessStatePayload).field("external_clear_target").didnt_exist,
    )


class MakeSupervisorVariableValueNonNullable(VersionChange):
    """
    Make the Variable value non-nullable in ``VariableResult`` and ``PutVariable``.

    The supervisor-schema mirror of the execution API's ``MakeVariableValueNonNullable``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # VariableResult (and TIRunContext.variables) inherit the field from the generated
        # VariableResponse, and Cadwyn only changes a field on the class that declares it.
        schema(VariableResponse).field("value").had(type=str | None),
        schema(PutVariable).field("value").had(type=str | None),
    )

    @convert_request_to_next_version_for(PutVariable)  # type: ignore[arg-type]
    def store_null_value_as_none_string(request: RequestInfo) -> None:
        """Keep the old behavior of storing ``str(None)`` when an older runtime sets null."""
        if "value" in request.body and request.body["value"] is None:
            request.body["value"] = "None"


class AddXComBackendErrorType(VersionChange):
    """Report a failure of the configured XCom backend under its own error type."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (enum(ErrorType).didnt_have("XCOM_BACKEND_ERROR"),)

    @convert_response_to_previous_version_for(ErrorResponse)  # type: ignore[arg-type]
    def report_as_a_generic_error(response: ResponseInfo = None) -> None:  # type: ignore[assignment]
        """Report the failure as a generic one to a runtime whose version has no type for it."""
        if response.body.get("error") == ErrorType.XCOM_BACKEND_ERROR.value:
            response.body["error"] = ErrorType.GENERIC_ERROR.value


class AddRegionToGetXCom(VersionChange):
    """
    Add ``region_id`` and ``region_index`` to ``GetXCom``, naming the producer's region and pass.

    The supervisor-schema mirror of the execution API's ``AddRegionToXComFilterParams``: an iterated
    task's result reads its items from the pass that pushed them, whoever reads it.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(GetXCom).field("region_id").didnt_exist,
        schema(GetXCom).field("region_index").didnt_exist,
    )


class AddDagSkippedIntervalsCallbackRequest(VersionChange):
    """Introduce ``DagSkippedIntervalsCallbackRequest`` in the ``CallbackRequest`` union."""

    description = __doc__

    instructions_to_migrate_to_previous_version = ()

    @convert_response_to_previous_version_for(DagFileParseRequest)  # type: ignore[arg-type]
    def _drop_dag_skipped_intervals_callbacks(response: ResponseInfo) -> None:  # type: ignore[misc]
        callbacks = response.body.get("callback_requests")
        if not callbacks:
            return

        filtered: list[object] = []
        for callback in callbacks:
            if isinstance(callback, dict) and callback.get("type") == _SKIPPED_INTERVALS_CALLBACK_TYPE:
                logger.info(
                    "Dropping unsupported callback request for supervisor schema downgrade",
                    extra={
                        "callback_type": _SKIPPED_INTERVALS_CALLBACK_TYPE,
                        "dag_id": callback.get("dag_id"),
                    },
                )
                continue
            filtered.append(callback)
        response.body["callback_requests"] = filtered
