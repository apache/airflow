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
- ``GetBundleManifest`` and ``BundleManifestResult``: a task or callback asks its supervisor for the
  manifest of its pinned Dag bundle version.
- ``ResolveArgBindings``: a Dag definition's runtime sends its serialized Dag to have the arguments of
  a mapped task resolved.
- ``ArgBindingsResult``: the supervisor's reply to ``ResolveArgBindings``, with the resolved arguments.
- ``ArgBindingsFailed``: the supervisor's reply to ``ResolveArgBindings`` when they cannot be resolved,
  with how to end the task.
"""

from __future__ import annotations

from typing import Annotated, Any

from cadwyn_core import (
    RequestInfo,
    ResponseInfo,
    VersionChange,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    enum,
    schema,
)
from pydantic import Field, RootModel

from airflow.dag_processing.processor import DagFileParseRequest  # noqa: SDK002
from airflow.sdk.api.datamodels._generated import (
    AssetResponse,
    LiteralArgBinding,
    TIRunContext,
    TISuccessStatePayload,
    VariableResponse,
    XComArgBinding,
)
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import ErrorResponse, GetXCom, PutVariable


class AddCallbackContextToDagFileParseRequest(VersionChange):
    """Carry the manager's callback acknowledgment policy and bundle team to the parse child."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(DagFileParseRequest).field("callbacks_require_ack").didnt_exist,
        schema(DagFileParseRequest).field("team_name").didnt_exist,
    )


class AddDescriptionToAssetResult(VersionChange):
    """
    Add the ``description`` stored on an asset to ``AssetResult`` and to the asset of an asset event.

    The supervisor-schema mirror of the execution API's ``AddAssetDescriptionField``.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # AssetResult inherits the field, and Cadwyn only removes a field from the class that declares it.
        schema(AssetResponse).field("description").didnt_exist,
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


class AddParamsToSupervisorTIRunContext(VersionChange):
    """
    Add the ``params`` field carrying the params of a stub task, which the supervisor resolves.

    The supervisor-schema mirror of the execution API's ``AddParamsToTIRunContext``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (schema(TIRunContext).field("params").didnt_exist,)


class AddReturnsDagResultToSupervisorTIRunContext(VersionChange):
    """
    Add the ``returns_dag_result`` flag a runtime uses to mark the XComs of a Dag result task.

    The supervisor-schema mirror of the execution API's ``AddReturnsDagResultToTIRunContext``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("returns_dag_result").didnt_exist,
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


class AddBundleConfigToDagFileParseRequest(VersionChange):
    """Carry accepted importer settings and team ownership to the parsing process."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(DagFileParseRequest).field("bundle_config").didnt_exist,
    )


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


class AddBundleManifestErrorTypes(VersionChange):
    """Report a missing bundle manifest, or a bundle reference that was replaced, under their own error types."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        enum(ErrorType).didnt_have(
            "BUNDLE_MANIFEST_NOT_FOUND", "BUNDLE_REF_NOT_FOUND", "BUNDLE_REF_CONFLICT"
        ),
    )

    @convert_response_to_previous_version_for(ErrorResponse)  # type: ignore[arg-type]
    def report_as_a_generic_error(response: ResponseInfo = None) -> None:  # type: ignore[assignment]
        """Report the failure as a generic one to a runtime whose version has no type for it."""
        if response.body.get("error") in {
            ErrorType.BUNDLE_MANIFEST_NOT_FOUND.value,
            ErrorType.BUNDLE_REF_NOT_FOUND.value,
            ErrorType.BUNDLE_REF_CONFLICT.value,
        }:
            response.body["error"] = ErrorType.GENERIC_ERROR.value


class TaskArgBinding(RootModel[XComArgBinding | LiteralArgBinding]):
    """The ``TaskArgBinding`` union before this version, named alike so older schemas keep the definition name."""

    root: Annotated[XComArgBinding | LiteralArgBinding, Field(discriminator="kind", title="TaskArgBinding")]


class AddMappedStubArgBindingsToSupervisorTIRunContext(VersionChange):
    """
    Add the ``sequence``, ``param`` and ``kwargs`` binding kinds and ``needs_mapped_length``.

    The supervisor-schema mirror of the execution API's ``AddMappedStubArgBindings``, named apart so
    the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("arg_bindings").had(type=list[TaskArgBinding] | None),
        schema(TIRunContext).field("needs_mapped_length").didnt_exist,
    )


def is_mapped_arg_binding(binding: dict[str, Any]) -> bool:
    """Whether *binding* is of a kind this version added."""
    return binding["kind"] in ("sequence", "param", "kwargs")
