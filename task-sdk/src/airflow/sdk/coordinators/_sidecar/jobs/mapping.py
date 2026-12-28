#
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
The mapped-argument job of the Python sidecar, for the stub tasks of a language SDK runtime.

The sidecar resolves a mapped stub task's arguments at one map index with the Task SDK's expand-input
resolution, the code a Python task resolves itself with, and tells the supervisor what each argument
resolved to. It renders no templates, so a ``partial()`` literal stays literal, as it does for an
unmapped stub.

A Python Dag's task comes from importing its Dag file. A Dag definition has no Python file, so its task
is rebuilt from the serialized Dag its runtime sends, and the runtime finishes any ``map()`` callables.
"""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

import structlog
from pydantic import (
    BaseModel,
    Field,
    JsonValue,
    SerializationInfo,
    field_serializer,
    field_validator,
    model_validator,
)

from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance, TaskInstanceState, TIRunContext
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallFailed
from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.exceptions import AirflowFailException, AirflowSensorTimeout, AirflowSkipException
from airflow.sdk.execution_time.comms import ArgBindingsFailed, ArgBindingsResult
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.serde import serialize

if TYPE_CHECKING:
    from typing import Self

    from airflow.sdk.api.datamodels._generated import TaskArgBinding
    from airflow.sdk.bases.decorator import DecoratedMappedOperator, DecoratedOperator
    from airflow.sdk.coordinators._sidecar.context import SidecarContext
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

log = structlog.get_logger(logger_name="coordinators.sidecar.mapping")

SPREAD_NAME = "**"
"""The name of a ``spread`` binding, whose dict fills several parameters."""

CALL_HEADROOM = 30.0
"""Seconds a ``ResolveTaskArgs`` call gets beyond the Dag file's import timeout, for the rest of its work."""


class ArgResolutionError(ValueError):
    """A stub task's argument has no value at this map index."""


class BindingsMismatchError(ArgResolutionError):
    """The worker's Dag disagrees with the bindings stored for the task, which a retry resolves the same way."""


class ResolveTaskArgs(SidecarCall[ArgBindingsResult | ArgBindingsFailed]):
    """
    Resolve the arguments of a mapped stub task at one map index.

    The task comes from one of two places. For a Python Dag with a stub TaskHandler, ``bundle_info`` and
    ``dag_rel_path`` name the Dag file, which the sidecar imports. For a Dag definition, ``dag`` is the
    serialized Dag its runtime sent, and the sidecar rebuilds the task from it. The sidecar resolves the
    bindings in ``ti_context`` from that task. It replies with ``ArgBindingsFailed`` to tell the
    supervisor how to end a task that cannot be resolved.
    """

    type: Literal["ResolveTaskArgs"] = "ResolveTaskArgs"
    ti: TaskInstance
    ti_context: TIRunContext = Field(repr=False)
    bundle_info: BundleInfo | None = None
    dag_rel_path: str | None = None
    dag: dict[str, JsonValue] | None = Field(default=None, repr=False)

    @field_serializer("ti_context")
    def _dump_only_the_stored_fields(
        self, ti_context: TIRunContext, info: SerializationInfo
    ) -> dict[str, Any]:
        # A stored binding's ``default`` means something by its presence alone, so the unset fields stay out.
        return ti_context.model_dump(mode=info.mode, exclude_unset=True)

    @field_validator("ti", "bundle_info", mode="before")
    @classmethod
    def _read_the_workloads_models(cls, value: Any) -> Any:
        """Take the worker's ``TaskInstanceDTO`` and ``BundleInfo``, which have these fields but are other classes."""
        if isinstance(value, BaseModel) and not isinstance(value, (TaskInstance, BundleInfo)):
            return value.model_dump()
        return value

    @model_validator(mode="after")
    def _check_where_the_task_comes_from(self) -> Self:
        in_file = (self.bundle_info is not None) + (self.dag_rel_path is not None)
        if in_file == 1:
            raise ValueError("bundle_info and dag_rel_path come together")
        if (in_file == 2) == (self.dag is not None):
            raise ValueError(
                "Give either the Dag file as bundle_info and dag_rel_path, or the serialized dag"
            )
        return self

    def get_timeout(self) -> float | None:
        """
        Allow the Dag file's import timeout plus ``CALL_HEADROOM``.

        The ``get_dagbag_import_timeout`` policy gets the bundle-relative path here, where the Dag processor
        passes a full path, so a policy that fails on it falls back to ``[core] dagbag_import_timeout``. A Dag
        definition has no Dag file, so building its task gets ``[core] dagbag_import_timeout``. The headroom
        covers the rest of the call: the bundle setup, the upstream XCom reads and the ``map()`` callables.
        An import timeout of 0 or less is no limit.
        """
        import_timeout = conf.getfloat("core", "dagbag_import_timeout", fallback=30.0)
        if self.dag_rel_path is not None:
            try:
                from airflow import settings  # noqa: SDK002

                import_timeout = settings.get_dagbag_import_timeout(self.dag_rel_path)
            except (ImportError, AttributeError):
                pass
            except Exception:
                log.warning(
                    "The get_dagbag_import_timeout policy failed; using [core] dagbag_import_timeout",
                    exc_info=True,
                )
        return import_timeout + CALL_HEADROOM if import_timeout > 0 else None

    def get_fallback(self, failure: SidecarCallFailed) -> ArgBindingsFailed:
        """Fail the task with its retries, since a lost sidecar or a timeout may not happen again."""
        return ArgBindingsFailed(outcome="fail", error=failure.error)


router = SidecarRouter()
"""Resolves the arguments of a mapped stub task."""


@router.handles(ResolveTaskArgs)
def resolve(call: ResolveTaskArgs, ctx: SidecarContext) -> ArgBindingsResult | ArgBindingsFailed:
    return resolve_task_args(call)


def should_resolve_mapped_bindings(ti: TaskInstance, arg_bindings: Iterable[TaskArgBinding] | None) -> bool:
    """Whether the sidecar resolves *arg_bindings*, which it does for every mapped instance that has any."""
    return ti.map_index is not None and ti.map_index >= 0 and bool(arg_bindings)


def resolve_task_args(request: ResolveTaskArgs) -> ArgBindingsResult | ArgBindingsFailed:
    """Resolve the arguments *request* asks for, or say how to end the task when they cannot be."""
    try:
        entries = _resolve_request(request)
        return ArgBindingsResult.model_validate({"bindings": entries})
    except AirflowSkipException as e:
        return ArgBindingsFailed(outcome="skip", error=str(e))
    except (BindingsMismatchError, AirflowFailException, AirflowSensorTimeout) as e:
        # These fail a Python task without retry when a map() callable raises them, so they do here too.
        if isinstance(e, BindingsMismatchError) and e.__cause__ is not None:
            log.warning("Failed to rebuild the task's arguments", task_id=request.ti.task_id, exc_info=e)
        return ArgBindingsFailed(outcome="fail_without_retry", error=str(e))
    except Exception as e:
        log.exception("Failed to resolve the task's arguments", task_id=request.ti.task_id)
        return ArgBindingsFailed(outcome="fail", error=f"{type(e).__name__}: {e}")


def _resolve_request(request: ResolveTaskArgs) -> list[dict[str, Any]]:
    if request.dag is not None:
        from airflow.sdk.coordinators._dag_definition_mapping import resolve_dag_definition_bindings

        return resolve_dag_definition_bindings(request.ti, request.ti_context, request.dag)
    from airflow.dag_processing.bundles.base import BundleVersionLock  # noqa: SDK002

    if (bundle := request.bundle_info) is None or request.dag_rel_path is None:
        raise ValueError("A Python Dag's task needs its bundle and Dag file to be resolved")
    # Stale bundle cleanup must keep the Dag's version while its file and map() callables run.
    with BundleVersionLock(bundle_name=bundle.name, bundle_version=bundle.version):
        task = load_stub_task(request)
        return resolve_python_dag_bindings(request.ti, request.ti_context, task)


def load_stub_task(request: ResolveTaskArgs) -> DecoratedOperator | DecoratedMappedOperator:
    """
    Import the Dag file of *request* as a Python task's ``startup()`` does, and return its stub task.

    :raises BindingsMismatchError: if the task is not a TaskFlow task.
    """
    from airflow.sdk.bases.decorator import DecoratedMappedOperator, DecoratedOperator
    from airflow.sdk.definitions._internal.dag_parsing_context import _airflow_parsing_context_manager
    from airflow.sdk.execution_time.context import set_current_team_name
    from airflow.sdk.execution_time.task_runner import load_dag_task

    if TYPE_CHECKING:
        assert request.bundle_info is not None
        assert request.dag_rel_path is not None
    set_current_team_name(request.ti_context.dag_run.team_name)
    with _airflow_parsing_context_manager(dag_id=request.ti.dag_id, task_id=request.ti.task_id):
        task = load_dag_task(request.bundle_info, request.dag_rel_path, request.ti.dag_id, request.ti.task_id)
    if not isinstance(task, (DecoratedOperator, DecoratedMappedOperator)):
        raise BindingsMismatchError(f"Task {request.ti.task_id!r} is not a TaskFlow task in its Dag")
    return task


def dump_entries(ti_context: TIRunContext) -> list[dict[str, Any]]:
    """Get the stored bindings of *ti_context* as plain dicts, with a key for each field that was stored."""
    return [binding.model_dump(mode="json", exclude_unset=True) for binding in ti_context.arg_bindings or ()]


def resolve_python_dag_bindings(
    ti: TaskInstance, ti_context: TIRunContext, task: DecoratedOperator | DecoratedMappedOperator
) -> list[dict[str, Any]]:
    """
    Resolve the bindings in *ti_context* at this map index, from *task*, the Python Dag's stub task.

    ``map()`` callables run here, as they do in a Python task.

    :raises AirflowSkipException: if a ``map()`` callable skips this instance.
    :raises BindingsMismatchError: if the stored bindings are not for the parameters of the stub.
    :raises ArgResolutionError: if an argument has no value at this map index.
    """
    entries = dump_entries(ti_context)
    check_bindings_match(
        [entry.get("name", SPREAD_NAME) for entry in entries],
        list(inspect.signature(task.python_callable).parameters),
    )
    from airflow.sdk.execution_time.context import set_current_context

    context = build_resolution_context(ti, ti_context, task)
    with set_current_context(context):
        return resolve_entries(task, entries, context)


def check_bindings_match(stored: Sequence[Any], declared: Sequence[Any]) -> None:
    """
    Check that what the Dag stored for a task is what the worker's Dag declares.

    :raises BindingsMismatchError: if they differ.
    """
    if list(stored) != list(declared):
        raise BindingsMismatchError(
            f"The task's stored arguments {list(stored)} do not match the {list(declared)} its Dag declares"
        )


def build_runtime_ti(ti: TaskInstance, ti_context: TIRunContext, task: Any) -> RuntimeTaskInstance:
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    return RuntimeTaskInstance.model_construct(
        **ti.model_dump(exclude_unset=True),
        state=TaskInstanceState.RUNNING,
        task=task,
        bundle_instance=None,
        _ti_context_from_server=ti_context,
        max_tries=ti_context.max_tries,
        start_date=ti_context.start_date or datetime.now(tz=UTC),
    )


def build_resolution_context(ti: TaskInstance, ti_context: TIRunContext, task: Any) -> Context:
    """Build the context that ``resolve`` and the ``map()`` callables read, as a running Python task's."""
    return build_runtime_ti(ti, ti_context, task).get_template_context()


def bind_call_arguments(
    task: Any, context: Context, *, aliases: Mapping[str, str] | None = None
) -> tuple[inspect.BoundArguments, set[str]]:
    """
    Resolve the arguments *task* is called with at this map index, and bind them to its signature.

    Returns the bound arguments with the signature's defaults filled in, and the names the call gave.
    A key that is no parameter fails the bind, and a mapped task's expand input fails with the
    errors Python raises, in the order Python raises them.

    The call is checked against *task*'s callable, so only a stub's own defaults count. A mapped task is
    unmapped first, as a Python task is, so its constructor fills parameters from ``default_args``.

    :param aliases: The name *task*'s signature uses for each stored parameter name, which an
        ``expand_kwargs()`` dict read from an upstream output still has.
    """
    if task.is_mapped:
        mapped, _ = task._expand_mapped_kwargs(context)
        if aliases:
            op_kwargs = mapped["op_kwargs"]
            mapped = {
                **mapped,
                "op_kwargs": {aliases.get(name, name): value for name, value in op_kwargs.items()},
            }
        try:
            task = task.unmap(mapped)
        except TypeError as e:
            raise TypeError(_restore_stored_names(str(e), aliases)) from e
    args = [resolve_value(value, context) for value in task.op_args]
    kwargs = {name: resolve_value(value, context) for name, value in task.op_kwargs.items()}
    bound = inspect.signature(task.python_callable).bind_partial(*args, **kwargs)
    given = set(bound.arguments)
    bound.apply_defaults()
    return bound, given


def _restore_stored_names(message: str, aliases: Mapping[str, str] | None) -> str:
    """Write each placeholder parameter name in *message* as the stored name it stands for."""
    if not aliases:
        return message
    names = {alias: name for name, alias in aliases.items()}
    pattern = "|".join(re.escape(alias) for alias in sorted(names, key=len, reverse=True))
    return re.sub(pattern, lambda match: names[match.group()], message)


def resolve_value(value: Any, context: Context) -> Any:
    return value.resolve(context) if isinstance(value, ResolveMixin) else value


def resolve_entries(
    task: Any,
    entries: Sequence[Mapping[str, Any]],
    context: Context,
    *,
    apply_map_names: Collection[str] = (),
    overrides: Mapping[int, dict[str, Any]] | None = None,
    aliases: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """
    Bind each stored entry to what *task* resolves it to at this map index.

    :param apply_map_names: The parameters whose value is the element under a ``map()`` that the runtime
        applies, which each get ``apply_map``.
    :param overrides: Bindings built elsewhere, by index of the entry they replace.
    :param aliases: The name *task*'s signature uses for each stored parameter name, if not the same.
    :raises ArgResolutionError: if an argument has no value at this map index.
    """
    bound, given = bind_call_arguments(task, context, aliases=aliases)
    bindings = []
    for index, entry in enumerate(entries):
        if overrides and index in overrides:
            bindings.append(overrides[index])
        elif entry["kind"] == "literal":
            bindings.append(dict(entry))
        else:
            binding = build_argument_binding(entry, bound, given, aliases=aliases)
            if entry["name"] in apply_map_names and binding["kind"] == "literal":
                binding["apply_map"] = True
            bindings.append(binding)
    return bindings


def build_argument_binding(
    entry: Mapping[str, Any],
    bound: inspect.BoundArguments,
    given: Collection[str],
    *,
    aliases: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Get the binding for *entry* from the argument it was bound to."""
    name = entry["name"]
    key = aliases.get(name, name) if aliases else name
    if key not in bound.arguments:
        raise ArgResolutionError(f"Argument {name!r} has no value at this map index")
    return build_value_binding(entry, bound.arguments[key], from_default=key not in given)


def build_value_binding(
    entry: Mapping[str, Any], value: Any, *, from_default: bool = False
) -> dict[str, Any]:
    """
    Get the ``sequence`` binding for a mapped producer's whole output, else the ``literal`` of *value*.

    The binding names only the producer, so a sequence of another key or of the previous loop iteration,
    such as one a ``map()`` callable returns, is sent as a list.
    """
    if isinstance(value, LazyXComSequence) and (
        value._previous_iteration or value._xcom_arg.key != BaseXCom.XCOM_RETURN_KEY
    ):
        value = value[:]
    if isinstance(value, LazyXComSequence):
        binding: dict[str, Any] = {
            "name": entry["name"],
            "kind": "sequence",
            "task_id": value._xcom_arg.operator.task_id,
        }
        if (value_schema := entry.get("value_schema")) is not None:
            binding["value_schema"] = value_schema
        return binding
    return build_literal(entry, value, from_default=from_default)


def build_literal(entry: Mapping[str, Any], value: Any, *, from_default: bool = False) -> dict[str, Any]:
    """
    Get the ``literal`` binding of *value* for *entry*.

    :raises ArgResolutionError: if *value* is not JSON-serializable.
    """
    binding: dict[str, Any] = {
        "name": entry["name"],
        "kind": "literal",
        "value": encode_json(entry["name"], value),
    }
    if (value_schema := entry.get("value_schema")) is not None:
        binding["value_schema"] = value_schema
    if from_default:
        binding["from_default"] = True
    return binding


def encode_json(name: str, value: Any) -> Any:
    """
    Get *value* of the argument *name* as the JSON the runtime receives.

    :raises ArgResolutionError: if *value* is not JSON-serializable.
    """
    try:
        json_value = to_json(value)
        json.dumps(json_value, allow_nan=False)
    except ArgResolutionError:
        raise
    except (TypeError, ValueError) as e:
        raise ArgResolutionError(f"Argument {name!r} is not JSON-serializable: {e}") from e
    return json_value


def to_json(value: Any) -> Any:
    """
    Turn what Python resolution gives into the JSON the runtime receives.

    A ``zip()`` tuple becomes a list. A value the XCom deserialized, such as a ``datetime``, gets back the serde
    encoding it was stored with, which an unmapped stub reads too.
    """
    if isinstance(value, Mapping):
        return {str(key): to_json(item) for key, item in value.items()}
    if value is None or isinstance(value, (str, bytes, bool, int, float)):
        return value
    if isinstance(value, Sequence):
        return [to_json(item) for item in value]
    return serialize(value)
