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
Resolve a Dag definition's mapped task arguments in the supervisor's Python sidecar.

The runtime sends its serialized Dag. The sidecar rebuilds the task from it as Task SDK objects, with a
placeholder operator for each upstream task, and resolves it with the same module a Python task does.
The ``map()`` callables are the runtime's, so the sidecar takes an outermost ``map()`` off, picks the
element, and leaves the callables to the runtime.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from airflow.sdk.api.datamodels._generated import TaskArgBinding
from airflow.sdk.bases.decorator import DecoratedOperator, task_decorator_factory
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.coordinators._sidecar.jobs.mapping import (
    SPREAD_NAME,
    ArgResolutionError,
    BindingsMismatchError,
    build_literal,
    build_runtime_ti,
    build_value_binding,
    dump_entries,
    encode_json,
    resolve_entries,
    resolve_value,
)
from airflow.sdk.definitions._internal.expandinput import (
    DictOfListsExpandInput,
    ListOfDictsExpandInput,
    MappedArgument,
)
from airflow.sdk.definitions._internal.loop import LoopTaskGroup
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.taskgroup import MappedTaskGroup, TaskGroup
from airflow.sdk.definitions.xcom_arg import (
    ConcatXComArg,
    MapXComArg,
    PlainXComArg,
    XComArg,
    ZipXComArg,
)

if TYPE_CHECKING:
    from airflow.sdk.api.datamodels._generated import TaskInstance, TIRunContext
    from airflow.sdk.definitions.context import Context

_ENCODED_TYPE = "__type"
_ENCODED_VAR = "__var"


class SerializedDagError(BindingsMismatchError):
    """The serialized Dag cannot be rebuilt into the task, which a retry does the same way."""


class _PlaceholderOperator(BaseOperator):
    """Stands in for an upstream task: only its id, its task group and whether it is mapped matter."""

    def __init__(self, *, placeholder: Any = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)


class _StubPlaceholderOperator(DecoratedOperator):
    custom_operator_name = "@task.stub"


def resolve_dag_definition_bindings(
    ti: TaskInstance, ti_context: TIRunContext, document: Mapping[str, Any]
) -> list[dict[str, Any]]:
    """
    Resolve the bindings in *ti_context* at this map index, from *document*, the runtime's serialized Dag.

    *document* is what the runtime writes for the Dag processor: ``{"__version": ..., "dag": {...}}``.

    :raises BindingsMismatchError: if the stored bindings are not the ones the serialized task declares, or
        the serialized Dag cannot be rebuilt.
    :raises ArgResolutionError: if an argument has no value at this map index.
    """
    if not isinstance(dag_data := document.get("dag"), Mapping):
        raise SerializedDagError(
            'The runtime sent no serialized Dag document; it must send {"__version": ..., "dag": {...}}'
        )
    entries = dump_entries(ti_context)
    try:
        rebuilder = _SerializedDagRebuilder(ti.dag_id, dag_data)
        declared = rebuilder.get_task_data(ti.task_id).get("_arg_bindings") or ()
        # Read the declared bindings as the stored ones are read, so a field this Task SDK does not know is
        # dropped from both before they are compared.
        _check_entries_match(
            entries,
            [TaskArgBinding.model_validate(b).model_dump(mode="json", exclude_unset=True) for b in declared],
        )
        task = rebuilder.build_stub(ti.task_id, entries)
    except ArgResolutionError:
        raise
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        raise SerializedDagError(
            f"The serialized Dag cannot be rebuilt into the task: {type(e).__name__}: {e}"
        ) from e
    # No Python callable runs for a Dag definition, so resolving skips the template context and its plugins.
    operator = task.operator
    runtime_ti = build_runtime_ti(ti, ti_context, operator)
    context = cast("Context", {"ti": runtime_ti, "task": operator, "dag": operator.dag})
    return task.resolve(context)


def _check_entries_match(stored: list[dict[str, Any]], declared: list[Any]) -> None:
    """
    Check that the stored bindings are the ones the runtime's Dag declares, every field exactly as JSON.

    :raises BindingsMismatchError: if they differ. A database can store a large float as an integer, so
        when a float meets an integer, the error asks for the value as a string.
    """
    if json.dumps(stored, sort_keys=True) == json.dumps(declared, sort_keys=True):
        return
    hint = ""
    if _has_float_stored_as_int(stored, declared):
        hint = ". The database may have stored a large float as an integer, so pass that value as a string"
    raise BindingsMismatchError(
        f"The task's stored arguments {stored} do not match the {declared} its Dag declares{hint}"
    )


def _has_float_stored_as_int(stored: Any, declared: Any) -> bool:
    if isinstance(stored, Mapping) and isinstance(declared, Mapping):
        return any(_has_float_stored_as_int(stored[k], declared[k]) for k in stored.keys() & declared.keys())
    if isinstance(stored, list) and isinstance(declared, list):
        return any(_has_float_stored_as_int(a, b) for a, b in zip(stored, declared))
    return type(stored) is int and type(declared) is float


# TODO(#71364): Decouple this rebuild from the core Dag serialization format. The runtime should send the
#  serialization version with the Dag, and a versioned migration should turn it into an input this module
#  owns, as the YAML Dag importer does with its documents, so a format this Task SDK cannot read fails with
#  a clear error. That input could then feed one Dag builder shared with the YAML Dag importer.
# TODO: Each mapped instance sends and rebuilds the whole Dag. Sending only the task and what its resolution
#  reads would cut that for a large Dag.
class _SerializedDagRebuilder:
    """The Task SDK ``DAG`` and objects one task's resolution reads, rebuilt from the serialized Dag."""

    def __init__(self, dag_id: str, dag_data: Mapping[str, Any]) -> None:
        self.tasks: dict[str, dict[str, Any]] = {
            encoded[_ENCODED_VAR]["task_id"]: encoded[_ENCODED_VAR] for encoded in dag_data["tasks"]
        }
        self.group_data: dict[str, tuple[str | None, dict[str, Any]]] = {}
        self.group_of_task: dict[str, str | None] = {}
        self._index_group(dag_data["task_group"], None, None)
        self.dag = DAG(dag_id, schedule=None)
        self.groups: dict[str | None, TaskGroup] = {None: self.dag.task_group}
        self.operators: dict[str, Any] = {}
        self.mapped_group_keys: dict[str, set[str]] = {}
        """For each mapped task group, the keys of its dict-of-lists expand input that had an outermost ``map()``."""

    def _index_group(self, data: dict[str, Any], group_id: str | None, parent_id: str | None) -> None:
        if group_id is not None:
            self.group_data[group_id] = (parent_id, data)
        for child_id, (kind, child) in data["children"].items():
            if kind == "taskgroup":
                self._index_group(child, child_id, group_id)
            else:
                self.group_of_task[child_id] = group_id

    def get_task_data(self, task_id: str) -> dict[str, Any]:
        if (data := self.tasks.get(task_id)) is None:
            raise SerializedDagError(f"Task {task_id!r} is not in the Dag")
        return data

    def get_group(self, group_id: str | None) -> TaskGroup:
        if (existing := self.groups.get(group_id)) is not None:
            return existing
        if group_id is None or group_id not in self.group_data:
            raise SerializedDagError(f"Task group {group_id!r} is not in the Dag")
        parent_id, data = self.group_data[group_id]
        common = {
            "group_id": data["_group_id"],
            "parent_group": self.get_group(parent_id),
            "dag": self.dag,
            "prefix_group_id": data.get("prefix_group_id", True),
        }
        if (loop := data.get("loop")) is not None:
            # A loop task read from outside the loop resolves to all its iterations, as in Python.
            group: TaskGroup = LoopTaskGroup(
                max_iterations=loop["max_iterations"], has_until=loop["has_until"], **common
            )
        elif data.get("is_mapped") and (expand_input := data.get("expand_input")) is not None:
            decoded, mapped_keys = self.decode_expand_input(expand_input)
            self.mapped_group_keys[group_id] = mapped_keys
            group = MappedTaskGroup(expand_input=decoded, **common)
        else:
            group = TaskGroup(**common)
        self.groups[group_id] = group
        return group

    def get_operator(self, task_id: str) -> Any:
        if (op := self.operators.get(task_id)) is not None:
            return op
        group_id = self.group_of_task.get(task_id)
        kwargs = {
            "task_id": self._get_local_id(task_id, group_id),
            "task_group": self.get_group(group_id),
            "dag": self.dag,
        }
        if self.get_task_data(task_id).get("_is_mapped"):
            op = _PlaceholderOperator.partial(**kwargs).expand(placeholder=[None])
        else:
            op = _PlaceholderOperator(**kwargs)
        self.operators[task_id] = op
        return op

    def _get_local_id(self, task_id: str, group_id: str | None) -> str:
        if group_id is not None and self.group_data[group_id][1].get("prefix_group_id", True):
            return task_id.removeprefix(f"{group_id}.")
        return task_id

    def build_stub(self, task_id: str, entries: list[dict[str, Any]]) -> _StubTask:
        """
        Rebuild the task as a TaskFlow task, whose parameters are placeholders for the stored names.

        A stored name need not be a Python identifier, and may be a context key that TaskFlow rejects.
        """
        data = self.get_task_data(task_id)
        group_id = self.group_of_task.get(task_id)
        params = [entry for entry in entries if entry["kind"] != "kwargs"]
        stub = _StubTask(self, entries)
        stub.aliases = {entry["name"]: f"_airflow_stub_arg_{index}" for index, entry in enumerate(params)}
        factory: Any = task_decorator_factory(
            _build_signature_function(task_id, params, stub.aliases),
            decorated_operator_class=_StubPlaceholderOperator,
        ).override(
            task_id=self._get_local_id(task_id, group_id), task_group=self.get_group(group_id), dag=self.dag
        )
        if not data.get("_is_mapped"):
            stub.operator = factory(
                **{stub.aliases[entry["name"]]: self._decode_entry(entry) for entry in params}
            ).operator
            return stub
        partial = self.decode((data.get("partial_kwargs") or {}).get("op_kwargs") or {})
        for name, value in partial.items():
            if isinstance(value, XComArg) and not isinstance(value, PlainXComArg):
                raise SerializedDagError(
                    f"Argument {name!r} receives a whole map(), zip() or concat() result in partial(); "
                    "only an expand argument can use one"
                )
        stub.partial = partial
        expand_input, stub.mapped_keys = self.decode_expand_input(
            data[data.get("_expand_input_attr", "expand_input")]
        )
        if partial:
            factory = factory.partial(**stub.alias(partial))
        if isinstance(expand_input, DictOfListsExpandInput):
            stub.operator = factory.expand(**stub.alias(expand_input.value)).operator
        else:
            stub.kwargs_source = expand_input
            stub.strict = bool(data.get("_disallow_kwargs_override", True))
            value = expand_input.value
            if not isinstance(value, XComArg):
                value = [item if isinstance(item, XComArg) else stub.alias(item) for item in value]
            stub.operator = factory.expand_kwargs(value, strict=stub.strict).operator
        return stub

    def _decode_entry(self, entry: dict[str, Any]) -> Any:
        if (group_arg := entry.get("group_arg")) is not None:
            group = self.get_group(group_arg["group_id"])
            if not isinstance(group, MappedTaskGroup):
                raise SerializedDagError(f"Task group {group_arg['group_id']!r} is not mapped")
            if isinstance(group._expand_input, _MapTakenOffInput):
                return None
            return MappedArgument(input=group._expand_input, key=group_arg["key"])
        match entry["kind"]:
            case "xcom" | "sequence":
                return PlainXComArg(self.get_operator(entry["task_id"]))
            case "literal":
                return entry.get("value")
            case kind:
                raise SerializedDagError(
                    f"Argument {entry['name']!r} has binding kind {kind!r} outside a mapping"
                )

    def decode_expand_input(
        self, data: Mapping[str, Any]
    ) -> tuple[DictOfListsExpandInput | ListOfDictsExpandInput, set[str]]:
        """Decode an expand input, taking off each outermost ``map()``; return the keys it was taken off."""
        value = self.decode(data["value"])
        if data["type"] != "dict-of-lists":
            if isinstance(value, MapXComArg):
                return _MapTakenOffInput(value.arg), {SPREAD_NAME}
            return ListOfDictsExpandInput(value), set()
        mapped = {key for key, item in value.items() if isinstance(item, MapXComArg)}
        return DictOfListsExpandInput(
            {key: item.arg if key in mapped else item for key, item in value.items()}
        ), mapped

    def decode(self, value: Any) -> Any:
        if isinstance(value, list):
            return [self.decode(item) for item in value]
        if not isinstance(value, dict):
            return value
        match value.get(_ENCODED_TYPE):
            case None:
                return {key: self.decode(item) for key, item in value.items()}
            case "dict":
                return {key: self.decode(item) for key, item in value[_ENCODED_VAR].items()}
            case "xcomref":
                return self._decode_xcom_arg(value[_ENCODED_VAR], outermost=True)
            case other:
                raise SerializedDagError(f"A serialized Dag value has the unsupported type {other!r}")

    def _decode_xcom_arg(self, data: Mapping[str, Any], *, outermost: bool = False) -> XComArg:
        match data.get("type"):
            case None:
                return PlainXComArg(self.get_operator(data["task_id"]), data.get("key", "return_value"))
            case "map" if outermost:
                return MapXComArg(
                    self._decode_xcom_arg(data["arg"]), [_reject_map_callable_call] * len(data["callables"])
                )
            case "zip":
                kwargs = {"fillvalue": data["fillvalue"]} if "fillvalue" in data else {}
                return ZipXComArg([self._decode_xcom_arg(arg) for arg in data["args"]], **kwargs)
            case "concat":
                return ConcatXComArg([self._decode_xcom_arg(arg) for arg in data["args"]])
            case other:
                raise SerializedDagError(f"A serialized Dag has a {other!r} that is not outermost")


def _reject_map_callable_call(value: Any) -> Any:
    """Stand in for a ``map()`` callable, which only the runtime has and so never runs here."""
    raise ArgResolutionError("A map() callable runs in the runtime, not the sidecar")


class _MapTakenOffInput(ListOfDictsExpandInput):
    """An ``expand_kwargs()`` input whose outermost ``map()`` was taken off, so its items are not dicts yet."""


class _StubTask:
    """A rebuilt task, and what its resolution needs beyond the operator."""

    def __init__(self, dag: _SerializedDagRebuilder, entries: list[dict[str, Any]]) -> None:
        self.dag = dag
        self.entries = entries
        self.has_spread = any(entry["kind"] == "kwargs" for entry in entries)
        self.operator: Any = None
        self.partial: dict[str, Any] = {}
        self.mapped_keys: set[str] = set()
        self.kwargs_source: ListOfDictsExpandInput | None = None
        self.strict = True
        self.aliases: dict[str, str] = {}
        """The placeholder parameter name of each stored name."""

    def alias(self, kwargs: Mapping[str, Any]) -> dict[str, Any]:
        """Rename the stored parameter names in *kwargs* to their placeholders; leave any other key."""
        return {self.aliases.get(name, name): value for name, value in kwargs.items()}

    def resolve(self, context: Context) -> list[dict[str, Any]]:
        if self.has_spread and self.kwargs_source is None:
            raise SerializedDagError("A kwargs binding needs an expand_kwargs() input")
        if self.kwargs_source is not None and (
            self.has_spread or isinstance(self.kwargs_source, _MapTakenOffInput)
        ):
            return self._resolve_kwargs(context)
        overrides = {}
        for index, entry in enumerate(self.entries):
            if (group_input := self._get_map_built_group_input(entry)) is not None:
                binding = build_literal(entry, _get_item(group_input, context, _get_map_index(context)))
                binding.update({"apply_map": True, "kwarg": entry["group_arg"]["key"]})
                overrides[index] = binding
        apply_map_names = {entry["name"] for entry in self.entries if self._is_mapped_argument(entry)}
        return resolve_entries(
            self.operator,
            self.entries,
            context,
            apply_map_names=apply_map_names,
            overrides=overrides,
            aliases=self.aliases,
        )

    def _get_map_built_group_input(self, entry: Mapping[str, Any]) -> _MapTakenOffInput | None:
        """Get the ``expand_kwargs()`` input of the mapped task group *entry* reads, if ``map()`` builds its dicts."""
        if (group_arg := entry.get("group_arg")) is None:
            return None
        group = self.dag.get_group(group_arg["group_id"])
        expand_input = group._expand_input if isinstance(group, MappedTaskGroup) else None
        return expand_input if isinstance(expand_input, _MapTakenOffInput) else None

    def _is_mapped_argument(self, entry: Mapping[str, Any]) -> bool:
        if (group_arg := entry.get("group_arg")) is not None:
            return group_arg["key"] in self.dag.mapped_group_keys.get(group_arg["group_id"], ())
        return entry["kind"] == "param" and entry["name"] in self.mapped_keys

    def _resolve_kwargs(self, context: Context) -> list[dict[str, Any]]:
        """
        Resolve an ``expand_kwargs()`` task whose dicts the runtime finishes: spread, or built by ``map()``.

        The sidecar never calls ``_get_unmap_kwargs`` here. It cannot see the keys a ``map()`` builds, and a
        ``spread`` dict fills the arguments of the handler, so the runtime checks the keys instead.
        """
        source = cast("ListOfDictsExpandInput", self.kwargs_source)
        apply_map = isinstance(source, _MapTakenOffInput)
        if apply_map:
            item = encode_json(SPREAD_NAME, _get_item(source, context, _get_map_index(context)))
        else:
            mapping, _ = source.resolve(context)
            item = encode_json(SPREAD_NAME, dict(mapping))
        bindings = []
        for entry in self.entries:
            if entry["kind"] == "kwargs":
                binding = {"name": SPREAD_NAME, "kind": "literal", "value": item, "spread": True}
                if apply_map:
                    binding["apply_map"] = True
            elif self._is_set_by_partial_only(entry):
                binding = self._build_partial_binding(entry, context)
            else:
                binding = build_literal(entry, item)
                binding.update({"apply_map": True, "kwarg": entry["name"]})
                if self._has_fallback(entry):
                    binding["fallback"] = self._get_fallback(entry, context)
            bindings.append(binding)
        return bindings

    def _is_set_by_partial_only(self, entry: Mapping[str, Any]) -> bool:
        """
        Whether the dict never sets *entry*'s parameter.

        That holds beside a ``spread`` dict, which fills the handler's own arguments, and for a parameter
        ``partial()`` sets under ``strict``, whose key in the dict fails the instance.
        """
        return self.has_spread or (self.strict and entry["name"] in self.partial)

    def _build_partial_binding(self, entry: Mapping[str, Any], context: Context) -> dict[str, Any]:
        """Get the binding of a parameter the dict never sets: its ``partial()`` value, else its default."""
        name = entry["name"]
        if name in self.partial:
            return build_value_binding(entry, resolve_value(self.partial[name], context))
        if "default" in entry:
            return build_literal(entry, entry["default"], from_default=True)
        raise ArgResolutionError(f"Argument {name!r} has no value at this map index")

    def _has_fallback(self, entry: Mapping[str, Any]) -> bool:
        """Whether the dict may leave *entry*'s parameter out: ``partial()`` sets it, or the signature defaults it."""
        return entry["name"] in self.partial or "default" in entry

    def _get_fallback(self, entry: Mapping[str, Any], context: Context) -> Any:
        if (name := entry["name"]) in self.partial:
            return encode_json(name, resolve_value(self.partial[name], context))
        return entry["default"]


def _get_item(source: ListOfDictsExpandInput, context: Context, index: int) -> Any:
    """Read item *index* of an ``expand_kwargs()`` input whose ``map()`` the runtime applies."""
    items = cast("XComArg", source.value).resolve(context)
    if isinstance(items, Mapping):
        items = list(items.items())
    if not 0 <= index < len(items):
        raise ArgResolutionError(f"expand_kwargs() has no item at map index {index}")
    return items[index]


def _get_map_index(context: Context) -> int:
    map_index = context["ti"].map_index
    return -1 if map_index is None else map_index


def _build_signature_function(
    task_id: str, entries: list[dict[str, Any]], aliases: Mapping[str, str]
) -> Callable[..., None]:
    def fn(**kwargs: Any) -> None: ...

    fn.__name__ = fn.__qualname__ = task_id.rsplit(".", 1)[-1]
    fn.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        [
            inspect.Parameter(
                aliases[entry["name"]],
                inspect.Parameter.KEYWORD_ONLY,
                **({"default": entry["default"]} if "default" in entry else {}),
            )
            for entry in entries
        ]
    )
    return fn
