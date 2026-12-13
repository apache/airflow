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
"""Business logic backing the task-instance execution routes."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskParam, TaskParamSource
from airflow.serialization.definitions.mappedoperator import is_mapped
from airflow.serialization.definitions.notset import is_arg_set

if TYPE_CHECKING:
    from collections.abc import Callable
    from uuid import UUID

    from sqlalchemy.orm import Session

    from airflow.models.dagbag import DBDagBag
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.param import SerializedParam
    from airflow.serialization.serialized_objects import SerializedOperator


def client_supports_arg_bindings() -> bool:
    """
    Whether the request's negotiated API version can receive ``arg_bindings``.

    Clients on older versions never see the field (the version migration strips it from
    the response), so the derivation must not run for them.

    Rather than comparing the negotiated version by date, we check the
    ``VersionChangeWithSideEffects`` subclass's ``is_applied`` flag; see
    https://docs.cadwyn.dev/concepts/version_changes/#version-changes-with-side-effects
    """
    # Imported locally: the versions package transitively imports the routes, which import
    # this module, so a top-level import here would be circular.
    from airflow.api_fastapi.execution_api.versions.v2026_10_30 import AddArgBindingsToTIRunContext

    return AddArgBindingsToTIRunContext.is_applied


def client_supports_mapped_arg_bindings() -> bool:
    """Whether the request's negotiated API version can receive the bindings of a mapped stub task."""
    # Imported locally for the same circular import as in client_supports_arg_bindings.
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddMappedStubArgBindings

    return AddMappedStubArgBindings.is_applied


def get_task(
    dag_bag: DBDagBag,
    ti: Any,
    *,
    session: Session,
    load_dag: Callable[[UUID], SerializedDAG | None] | None = None,
) -> SerializedOperator | None:
    """Return the task of *ti* from its Dag version, or ``None`` if it cannot be found."""
    if ti.dag_version_id is None:
        return None
    dag = (
        load_dag(ti.dag_version_id)
        if load_dag is not None
        else dag_bag.get_dag(ti.dag_version_id, session=session)
    )
    return dag.task_dict.get(ti.task_id) if dag is not None else None


def get_arg_bindings(task: SerializedOperator) -> list | None:
    """
    Return the TaskFlow arg spec of *task* as its serialized Dag stores it, if it is a stub task.

    Nothing is resolved here: the supervisor and its sidecar read each binding for the map index at
    hand. A task whose spec the request's client cannot read gets ``None``, since ``ti_run`` fails it
    before it starts.
    """
    if not task.is_stub or bindings_need_newer_client(task):
        return None
    return task.arg_bindings


def bindings_need_newer_client(task: SerializedOperator) -> bool:
    """
    Whether *task* is a stub whose arg spec the request's client cannot read.

    That is every mapped stub with a spec, whose parameters are ``param`` or ``kwargs`` entries, and an
    unmapped stub holding any kind besides ``xcom`` and ``literal``, such as a reduce's ``sequence``.
    A mapped stub with no spec has nothing to send and runs as before.
    """
    if not task.is_stub or client_supports_mapped_arg_bindings() or not (bindings := task.arg_bindings):
        return False
    # Imported locally for the same circular import as in client_supports_arg_bindings.
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import is_mapped_arg_binding

    return is_mapped(task) or any(is_mapped_arg_binding(entry) for entry in bindings)


def get_needs_mapped_length(task: SerializedOperator) -> bool:
    """Whether a mapped task expands over the return value of *task*, which is not mapped itself."""
    return not is_mapped(task) and any(task.iter_mapped_dependants())  # type: ignore[union-attr]


def get_execution_timeout(task: SerializedOperator) -> float | None:
    """
    Return the ``execution_timeout`` of *task* in seconds, or ``None`` if it sets none.

    The value is sent as it is, so a runtime handles it the way the Python task runner does: zero
    means no timeout, and a negative one has already elapsed.
    """
    if task.execution_timeout is None:
        return None
    return task.execution_timeout.total_seconds()


def client_supports_params() -> bool:
    """Whether the request's negotiated API version can receive ``params``."""
    from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddParamsToTIRunContext

    return AddParamsToTIRunContext.is_applied


def get_params(task: SerializedOperator) -> dict[str, TaskParam]:
    """
    Return the Dag's params with the params of *task* on top, empty if there are none.

    This matches ``process_params``, so a stub attached to its Dag after it was created still gets
    the Dag's params. A required param, which has no default, is sent with ``required`` set and no
    value. Nothing is merged with the Dag run conf or validated here: the worker does that, since only
    it reads ``dag_run_conf_overrides_params``. A stub with no params still gets an empty map, so the
    worker still applies the Dag run conf.

    :raises TypeError: A stored default or schema is not JSON.
    :raises pydantic.ValidationError: A stored param is not valid.
    """
    dag_params = task.dag.params if task.dag else {}
    params = {name: _to_task_param(param, default_source="dag") for name, param in dag_params.items()}
    params.update((name, _to_task_param(param)) for name, param in (task.params or {}).items())
    return params


def _to_json(value: Any) -> Any:
    """Return *value* as plain JSON, since the serialized Dag keeps tuples, which ``JsonValue`` rejects."""
    return json.loads(json.dumps(value))


def _to_task_param(param: SerializedParam, default_source: str | None = None) -> TaskParam:
    required = not is_arg_set(param.value)
    source = param.source or default_source
    return TaskParam(
        **({} if required else {"value": _to_json(param.value)}),
        required=required,
        description=param.description,
        json_schema=_to_json(param.schema),
        source=TaskParamSource(source) if source else None,
    )
