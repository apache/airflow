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

from __future__ import annotations

import functools
from typing import Annotated, Any

from cadwyn import (
    RequestInfo,
    ResponseInfo,
    VersionChange,
    VersionChangeWithSideEffects,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    endpoint,
    schema,
)
from pydantic import Field
from typing_extensions import TypeAliasType

from airflow.api_fastapi.execution_api.datamodels.asset import AssetResponse
from airflow.api_fastapi.execution_api.datamodels.task_arg_binding import (
    LiteralArgBinding,
    XComArgBinding,
)
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TIRunContext, TISuccessStatePayload
from airflow.api_fastapi.execution_api.datamodels.variable import VariablePostBody, VariableResponse
from airflow.api_fastapi.execution_api.datamodels.xcom import GetXcomFilterParams


class AddDagProcessorJobEndpoints(VersionChange):
    """
    Add Dag processor lifecycle, inventory, shared-source publication, and requested-work endpoints.

    A processor finishing a finite run can replay an unanswered claim without acquiring new work.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/jobs", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/heartbeat", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/complete", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/parse-token", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/parse-results", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles", ["GET"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles/{bundle_name:path}/inventory", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/requested-work/{kind}/claim", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/requested-work/{kind}/{work_id}/ack", ["POST"]).didnt_exist,
    )


class AddBundleManifestEndpoints(VersionChange):
    """Add the endpoints that serve and publish the manifests and release references of Dag bundles."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/bundles/{bundle_name:path}/manifests/{version}", ["GET"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles/{bundle_name:path}/manifests/{version}", ["GET", "PUT"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles/{bundle_name:path}/ref", ["GET", "PUT"]).didnt_exist,
    )


class AddExecutionTimeoutToTIRunContext(VersionChange):
    """Add ``execution_timeout`` so the supervisor can enforce it."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("execution_timeout").didnt_exist,
    )

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def remove_execution_timeout_field(response: ResponseInfo) -> None:  # type: ignore[misc]
        """Strip ``execution_timeout`` from the run context for older clients."""
        response.body.pop("execution_timeout", None)


class AddReturnsDagResultToTIRunContext(VersionChange):
    """Add ``returns_dag_result`` so a language SDK runtime flags the XComs of a Dag result task."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("returns_dag_result").didnt_exist,
    )

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def remove_returns_dag_result_field(response: ResponseInfo) -> None:  # type: ignore[misc]
        """Strip ``returns_dag_result`` from the run context for older clients."""
        response.body.pop("returns_dag_result", None)


class AddAssetDescriptionField(VersionChange):
    """Add ``description`` to the asset a task fetches or receives with an asset event."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (schema(AssetResponse).field("description").didnt_exist,)


class AddParamsToTIRunContext(VersionChangeWithSideEffects):
    """
    Add ``params`` so a language SDK task gets the params of its serialized Dag.

    The API server builds them only for a client on this version or later.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (schema(TIRunContext).field("params").didnt_exist,)

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def remove_params_field(response: ResponseInfo) -> None:  # type: ignore[misc]
        """Strip ``params`` from the run context for older clients."""
        response.body.pop("params", None)


class AddExternalClearTargetField(VersionChange):
    """Add the ``external_clear_target`` field a task reports with its success, for cross-Dag clears."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TISuccessStatePayload).field("external_clear_target").didnt_exist,
    )


class MakeVariableValueNonNullable(VersionChange):
    """
    Make the Variable value non-nullable in reads and writes.

    A Variable read never returned null; a missing Variable is a 404. Setting a Variable to null
    stored the string ``"None"``. Older clients may still send null, which keeps doing that.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(VariableResponse).field("val").had(type=str | None),
        schema(VariablePostBody).field("value").had(type=str | None),
    )

    @convert_request_to_next_version_for(VariablePostBody)  # type: ignore[arg-type]
    def store_null_value_as_none_string(request: RequestInfo) -> None:
        """Keep the old behavior of storing ``str(None)`` when an older client sets null."""
        if "val" in request.body and request.body["val"] is None:
            request.body["val"] = "None"


class AddCallbackStateEndpoint(VersionChange):
    """Add the callback terminal-state endpoint."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/callbacks/{callback_id}/state", ["PATCH"]).didnt_exist,
    )


class ResolveOmittedXComMapIndexByTaskDefinition(VersionChangeWithSideEffects):
    """
    Resolve an omitted XCom ``map_index`` by the producing task's definition.

    A mapped task is now redirected to the slice endpoint, which lists the values
    of all its instances, except with ``include_prior_dates``. An unmapped task
    still reads map index -1, as do older clients.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(GetXcomFilterParams).field("map_index").had(type=int, default=-1),
    )


class ResolveCallbackTokenTeam(VersionChangeWithSideEffects):
    """
    Authorize a callback token as the team of the callback's Dag bundle in multi-team mode.

    The callback was previously treated as teamless: it could not access its own team's
    resources, and could write and delete global XComs. This is an authorization fix, so it
    is deliberately not gated on the client's requested API version.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = ()


class EmitTaskLifecycleMetricsFromServer(VersionChangeWithSideEffects):
    """
    Emit the task lifecycle metrics from the API server.

    Older clients emit ``ti.start``, ``ti.finish``, ``ti_successes``, ``ti_failures``,
    ``operator_successes``, ``operator_failures`` and ``task.duration`` from the task runner,
    so the server does not emit them for those clients.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = ()


class AddRegionToXComFilterParams(VersionChange):
    """Add the `region_id` and `region_index` fields to GetXcomFilterParams, to name the producer's pass."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(GetXcomFilterParams).field("region_id").didnt_exist,
        schema(GetXcomFilterParams).field("region_index").didnt_exist,
    )


TaskArgBinding = TypeAliasType(
    "TaskArgBinding",
    Annotated[XComArgBinding | LiteralArgBinding, Field(discriminator="kind", title="TaskArgBinding")],
)
"""The ``TaskArgBinding`` union before this version, named alike so older schemas keep the definition name."""


class AddMappedStubArgBindings(VersionChangeWithSideEffects):
    """
    Add the ``sequence``, ``param`` and ``kwargs`` bindings and ``needs_mapped_length``, for mapped stub tasks.

    An older client gets no ``needs_mapped_length``, and a stub whose bindings need this version is failed at
    ``ti_run`` rather than sent to it.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("arg_bindings").had(type=list[TaskArgBinding] | None),
        schema(TIRunContext).field("needs_mapped_length").didnt_exist,
    )

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def remove_needs_mapped_length(response: ResponseInfo) -> None:  # type: ignore[misc]
        """Strip ``needs_mapped_length`` from the run context for older clients."""
        response.body.pop("needs_mapped_length", None)


def is_mapped_arg_binding(binding: dict[str, Any]) -> bool:
    """
    Whether a client older than this version cannot read *binding*.

    That is any kind besides ``xcom`` and ``literal``, so a kind a later version adds counts too.
    """
    return binding.get("kind") not in ("xcom", "literal")


@functools.cache
def get_mapped_task_need_newer_client_message() -> str:
    """Return why ``ti_run`` fails a task whose bindings need ``AddMappedStubArgBindings`` on the client."""
    # Imported here: the versions package imports this module.
    from airflow.api_fastapi.execution_api.versions import bundle

    version = next(v.value for v in bundle.versions if AddMappedStubArgBindings in v.changes)
    return f"The task's arguments need a client at Execution API version {version} or later"


class AddCallbackHeartbeat(VersionChange):
    """
    Let a worker keep a running callback's lease alive, and repeat its own token exchange.

    An attempt to run a callback can identify itself when it exchanges the callback's token, so it
    can repeat its own exchange after losing the response. Requests of earlier versions keep the
    single-use exchange.

    Workers request heartbeats with ``Prefer: callback-heartbeat`` on the exchange. If the server
    returns ``Airflow-Callback-Heartbeat-Timeout``, the worker renews its lease with
    ``PUT /callbacks/{callback_id}/heartbeat``. Without the response header it skips renewal.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/callbacks/{callback_id}/heartbeat", ["PUT"]).didnt_exist,
    )

    @convert_request_to_next_version_for("/callbacks/{callback_id}/run", ["PATCH"])  # type: ignore[arg-type]
    def drop_callback_run_payload(request: RequestInfo):  # type: ignore[misc]
        # Mypy treats Cadwyn's required request parameter as self inside this class.
        request_info: RequestInfo = request
        request_info.body = None


class AddCallbackContextEndpoints(VersionChange):
    """
    Add the endpoints a Dag-attribute callback reads its context from.

    A Dag success or failure callback, a task callback, or an email that runs on a worker reads the
    context its Dag processor request recorded, with the team name for worker-side Connection and
    Variable lookups, and its Dag's previous successful run for its template context.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/callbacks/{callback_id}/context", ["GET"]).didnt_exist,
        endpoint("/callbacks/{callback_id}/previous-successful-dagrun", ["GET"]).didnt_exist,
    )
