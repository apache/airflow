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
from __future__ import annotations

import copy
import enum
import os
from collections.abc import Iterator, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, NamedTuple, NotRequired, TypedDict, cast

import attrs


class CallbackSource(enum.StrEnum):
    """Whether a callback was triggered at the Dag level, the task level, or by a missed deadline."""

    DAG = "dag"
    TASK = "task"
    DEADLINE = "deadline"


class CallbackMeta(NamedTuple):
    """
    Metadata about the callback that is being executed.

    Present in the callback context as ``context["callback"]``.

    ``source`` tells whether the callback was defined on the Dag, on a task, or on a deadline alert.
    More fields may be added in the future without breaking existing callbacks.
    """

    source: CallbackSource


@attrs.frozen
class DeadlineTaskInstance:
    """
    The task instance a task deadline belongs to, as it was when the deadline callback started.

    Present in the callback context as ``context["deadline"].task_instance``.
    More fields may be added in the future without breaking existing callbacks.
    """

    task_id: str
    map_index: int
    state: str | None
    try_number: int
    start_date: DateTime | None
    end_date: DateTime | None


@attrs.frozen(eq=False, repr=False)
class DeadlineContext(Mapping[str, Any]):
    """
    The missed deadline that a deadline callback runs for.

    Present in the callback context as ``context["deadline"]``. Its fields can be read as attributes,
    ``deadline.deadline_time``, or as keys, ``deadline["deadline_time"]``, as when it was a dict.
    ``task_id`` and ``map_index`` are set when the deadline is on a task; ``map_index`` is None when the
    deadline covers every mapped instance of the task. ``task_instance`` is set when a task deadline
    belongs to a single task instance.
    More fields may be added in the future without breaking existing callbacks.
    """

    id: str
    deadline_time: DateTime
    task_id: str | None = None
    map_index: int | None = None
    task_instance: DeadlineTaskInstance | None = None

    def _as_dict(self) -> dict[str, Any]:
        fields = attrs.asdict(self, recurse=False)
        if self.task_id is None:
            # A Dag deadline has the keys it had as a dict.
            del fields["task_id"], fields["map_index"], fields["task_instance"]
        return fields

    def __getitem__(self, key: str) -> Any:
        return self._as_dict()[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._as_dict())

    def __len__(self) -> int:
        return len(self._as_dict())

    def __repr__(self) -> str:
        # Printed like the dict it replaces, so ``{{ deadline }}`` renders the same.
        return repr(dict(self))


if TYPE_CHECKING:
    import jinja2
    from pendulum import DateTime

    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.execution_time.context import (
        AssetStateStoreAccessors,
        InletEventsAccessors,
        TaskStateStoreAccessor,
    )
    from airflow.sdk.execution_time.loop import LoopContextAccessor
    from airflow.sdk.types import (
        DagRunProtocol,
        Operator,
        OutletEventAccessorsProtocol,
        RuntimeTaskInstanceProtocol,
    )


class Context(TypedDict, total=False):
    """Jinja2 template context for task rendering."""

    callback: NotRequired[CallbackMeta]
    conn: Any
    dag: DAG
    dag_run: DagRunProtocol
    data_interval_end: NotRequired[DateTime | None]
    data_interval_start: NotRequired[DateTime | None]
    # Only in deadline callbacks.
    deadline: NotRequired[DeadlineContext]
    outlet_events: OutletEventAccessorsProtocol
    ds: str
    ds_nodash: str
    expanded_ti_count: NotRequired[int | None]
    exception: NotRequired[None | str | BaseException]
    inlets: list
    inlet_events: InletEventsAccessors
    logical_date: DateTime
    loop: LoopContextAccessor
    macros: Any
    map_index_template: NotRequired[str | None]
    outlets: list
    params: dict[str, Any]
    partition_key: NotRequired[str | None]
    partition_date: NotRequired[DateTime | None]
    prev_data_interval_start_success: NotRequired[DateTime | None]
    prev_data_interval_end_success: NotRequired[DateTime | None]
    prev_start_date_success: NotRequired[DateTime | None]
    prev_end_date_success: NotRequired[DateTime | None]
    reason: NotRequired[str | None]
    run_id: str
    # TODO: Remove Operator from below once we have MappedOperator to the Task SDK
    #   and once we can remove context related code from the Scheduler/models.TaskInstance
    task: BaseOperator | Operator
    task_reschedule_count: int
    task_instance: RuntimeTaskInstanceProtocol
    task_instance_key_str: str
    task_state_store: TaskStateStoreAccessor
    asset_state_store: AssetStateStoreAccessors
    # `templates_dict` is only set in PythonOperator
    templates_dict: NotRequired[dict[str, Any] | None]
    test_mode: bool
    ti: RuntimeTaskInstanceProtocol
    # triggering_asset_events: Mapping[str, Collection[AssetEvent | AssetEventPydantic]]
    triggering_asset_events: Any
    try_number: NotRequired[int | None]
    ts: str
    ts_nodash: str
    ts_nodash_with_tz: str
    var: Any


# ``callback`` and ``deadline`` are only in callback contexts, so a task may still take arguments with those names.
KNOWN_CONTEXT_KEYS: set[str] = set(Context.__annotations__.keys()) - {"loop", "deadline", "callback"}


def clone_context(context: Context) -> Context:
    """
    Create a safe, per-task copy of an execution ``Context`` for concurrent execution.

    The execution context is a mutable mapping that contains many nested
    structures (``params``, ``templates_dict``, ``outlet_events``, ``dag_run``,
    etc.). When running the same logical task concurrently (for example when
    the ``IterableOperator`` spawns multiple indexed task instances that run in
    parallel using threads, processes or asyncio tasks), those mutable objects
    could be mutated by one indexed runtime and unintentionally observed by
    another. That leads to subtle race conditions, corrupted state, and
    flakiness in task execution.

    ``clone_context`` returns a new :class:`Context` mapping where the top-level
    mapping is copied and specific mutable sub-objects that are commonly
    mutated during execution are deep-copied or shallow-copied as appropriate:

    - ``params`` and ``templates_dict`` are deep-copied because they are
      dictionaries that users and operators commonly mutate.
    - ``inlets`` and ``outlets`` are converted to new lists (shallow copy)
      because the sequence identity must be isolated but the elements are
      typically read-only accessor objects.
    - ``dag_run`` is intentionally **not** copied. It is treated as read-only
      runtime metadata (e.g. ``run_id``, ``logical_date``, ``conf``) that all
      concurrent indexed tasks legitimately share; copying it would only add
      overhead without providing meaningful isolation.
    - ``outlet_events`` is carried over by reference, not copied: where an indexed task's
      events go is not decided here. ``IndexedTaskRunner.indexed_context`` replaces it
      with an accessor of the indexed task's own, so that its events can be checkpointed
      apart from its siblings', and ``IterableOperator`` merges that accessor into the
      parent's once the indexed task has succeeded.

    Use cases
    - Multithreading: when using thread-based executors (``concurrent.futures``
      ThreadPoolExecutor) multiple threads share memory; cloning prevents
      concurrent mutation of shared structures.
    - Async concurrency: when running coroutine-based tasks concurrently in
      the same event loop, tasks may still mutate shared mappings; cloning
      avoids interference.
    - Multiprocessing: while processes do not share memory, cloning keeps the
      semantics consistent and avoids accidentally capturing references that
      would be pickled.

    Performance
    - The implementation intentionally copies only a small set of commonly
      mutated fields rather than performing a blanket deep copy of the entire
      context to keep the operation cheap. If future code stores additional
      mutable state in the context that needs isolation, this function should
      be extended appropriately.

    :param context: The original execution context to clone.
    :returns: A new :class:`Context` safe to hand to a concurrently running task.

    :meta private:
    """
    cloned_context = Context()
    cloned_context.update(context)
    cloned_context["params"] = copy.deepcopy(context.get("params", {}))
    cloned_context["inlets"] = list(context.get("inlets", []))
    cloned_context["outlets"] = list(context.get("outlets", []))
    templates_dict = cloned_context.get("templates_dict")
    if templates_dict is not None:
        cloned_context["templates_dict"] = copy.deepcopy(templates_dict)
    # Everything else, dag_run and the event accessors included, came over by reference from
    # update(); none of those keys has to be present.
    return cloned_context


def context_merge(context: Context, *args: Any, **kwargs: Any) -> None:
    """
    Merge parameters into an existing context.

    Like ``dict.update()`` , this take the same parameters, and updates
    ``context`` in-place.

    This is implemented as a free function because the ``Context`` type is
    "faked" as a ``TypedDict`` in ``context.pyi``, which cannot have custom
    functions.

    :meta private:
    """
    context.update(*args, **kwargs)


def get_current_context() -> Context:
    """
    Retrieve the execution context dictionary without altering user method's signature.

    This is the simplest method of retrieving the execution context dictionary.

    **Old style:**

    .. code:: python

        def my_task(**context):
            ti = context["ti"]

    **New style:**

    .. code:: python

        from airflow.sdk import get_current_context


        def my_task():
            context = get_current_context()
            ti = context["ti"]

    Current context will only have value if this method was called after an operator
    was starting to execute.
    """
    from airflow.sdk.definitions._internal.contextmanager import _get_current_context

    return _get_current_context()


class AirflowParsingContext(NamedTuple):
    """
    Context of parsing for the Dag.

    If these values are not None, they will contain the specific Dag and Task ID that Airflow is requesting to
    execute. You can use these for optimizing dynamically generated Dag files.

    You can obtain the current values via :py:func:`.get_parsing_context`.
    """

    dag_id: str | None
    task_id: str | None

    # A property rather than a field so existing positional unpacking of the tuple keeps working.
    @property
    def bundle_name(self) -> str | None:
        """Name of the Dag bundle the file is being parsed from, or ``None`` outside a bundle."""
        return os.environ.get(_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME)


_AIRFLOW_PARSING_CONTEXT_DAG_ID = "_AIRFLOW_PARSING_CONTEXT_DAG_ID"
_AIRFLOW_PARSING_CONTEXT_TASK_ID = "_AIRFLOW_PARSING_CONTEXT_TASK_ID"
_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME = "_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME"


def get_parsing_context() -> AirflowParsingContext:
    """Return the current (Dag) parsing context info."""
    return AirflowParsingContext(
        dag_id=os.environ.get(_AIRFLOW_PARSING_CONTEXT_DAG_ID),
        task_id=os.environ.get(_AIRFLOW_PARSING_CONTEXT_TASK_ID),
    )


# The 'template' argument is typed as Any because the jinja2.Template is too
# dynamic to be effectively type-checked.
def render_template(template: Any, context: MutableMapping[str, Any], *, native: bool) -> Any:
    """
    Render a Jinja2 template with given Airflow context.

    The default implementation of ``jinja2.Template.render()`` converts the
    input context into dict eagerly many times, which triggers deprecation
    messages in our custom context class. This takes the implementation apart
    and retain the context mapping without resolving instead.

    :param template: A Jinja2 template to render.
    :param context: The Airflow task context to render the template with.
    :param native: If set to *True*, render the template into a native type. A
        Dag can enable this with ``render_template_as_native_obj=True``.
    :returns: The render result.
    """
    context = copy.copy(context)
    env = template.environment
    if template.globals:
        context.update((k, v) for k, v in template.globals.items() if k not in context)
    try:
        nodes = template.root_render_func(env.context_class(env, context, template.name, template.blocks))
    except Exception:
        env.handle_exception()  # Rewrite traceback to point to the template.
    if native:
        import jinja2.nativetypes

        return jinja2.nativetypes.native_concat(nodes)
    return "".join(nodes)


def render_template_as_native(template: jinja2.Template, context: Context) -> Any:
    """Shorthand to ``render_template(native=True)`` with better typing support."""
    return render_template(template, cast("MutableMapping[str, Any]", context), native=True)


def render_template_to_string(template: jinja2.Template, context: Context) -> str:
    """Shorthand to ``render_template(native=False)`` with better typing support."""
    return render_template(template, cast("MutableMapping[str, Any]", context), native=False)
