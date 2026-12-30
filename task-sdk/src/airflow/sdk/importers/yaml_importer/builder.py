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
Build a validated :class:`~.models.DagDocument` into a :class:`~airflow.sdk.DAG`.

The parser produces a validated document; this turns it into real DAG + operator
objects. Ready-made operators are instantiated from their ``uses`` import path;
tasks with ``run`` are built into stub operators and handled by AIP-108 task
handlers at execution time.

Templating is explicit, realized importer-side (a la AIP-80). The format is
literal by default; only values the author marked render as templates. Value
grammar markers are only accepted on fields declared in ``template_fields``.

Tasks are built in topological order so a task referenced by an upstream's XCom
already exists when the downstream operator is constructed. Each group is
created just before its first task, so a mapped group's expand input can
reference the tasks it expands over, and each task is built straight into its
group. Edges named in ``needs:`` are added once every task exists, as a Python
Dag file does.
"""

from __future__ import annotations

import functools
import json
import keyword
import linecache
import operator
import types
from typing import TYPE_CHECKING, Any

import attrs
import structlog

from airflow.sdk import DAG, BaseOperator, TaskGroup, XComArg, literal, task as task_decos
from airflow.sdk._shared.module_loading import import_string
from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
from airflow.sdk.definitions._internal.expandinput import MappedArgument
from airflow.sdk.definitions._internal.templater import (
    HasTemplateFields,
    Templater,
    iter_template_leaves,
    map_template_leaves,
)
from airflow.sdk.definitions.context import KNOWN_CONTEXT_KEYS
from airflow.sdk.definitions.decorators.task_group import build_group_expand, build_group_expand_kwargs
from airflow.sdk.definitions.taskgroup import MappedTaskGroup
from airflow.sdk.definitions.xcom_arg import LiteralKeysXComArg
from airflow.sdk.importers.yaml_importer.coercion import FieldCoercer
from airflow.sdk.importers.yaml_importer.envsub import EnvsubConversionError, EnvsubValue
from airflow.sdk.importers.yaml_importer.models import (
    DAG_CALLBACK_KEYS,
    TASK_ASSET_IO_KEYS,
    TASK_CALLBACK_KEYS,
    ExpandPlaceholder,
    ExpandRef,
    FileRef,
    ImportRef,
    MappedArgRef,
    TemplateSource,
    TimetableSchedule,
    resolve_untyped_argument,
    resolve_untyped_markers,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
    from typing import Self, TypeVar

    from airflow.dag_processing.bundles.base import BaseDagBundle  # noqa: SDK002
    from airflow.sdk.definitions._internal.mixins import DependencyMixin
    from airflow.sdk.definitions._internal.templater import LiteralValue
    from airflow.sdk.importers.base import DagDefinition
    from airflow.sdk.importers.yaml_importer.models import (
        ArgRef,
        DagDocument,
        HandlerArgumentValue,
        KwargsSource,
        Task,
        Value,
        XComRef,
    )
    from airflow.sdk.importers.yaml_importer.models._document import DocMd
    from airflow.sdk.importers.yaml_importer.models._structure import DocumentStructure, Node
    from airflow.sdk.types import Operator

    _T = TypeVar("_T")


class YamlDagBuildError(ValueError):
    """A validated document could not be built into a DAG."""


_BASE_TASK_ARGS = frozenset(BaseOperator.__init__._BaseOperatorMeta__param_names)  # type: ignore[attr-defined]
_UNSUPPORTED_TASK_ARGS = frozenset({"task_id", "dag", "task_group", "default_args"})

log = structlog.get_logger(__name__)


def build_dag(doc: DagDocument, *, definition: DagDefinition, bundle: BaseDagBundle) -> DAG:
    """Build a validated document into a :class:`DAG`."""
    dag_args = _build_untyped_arguments(doc.model_extra or {}, DAG, where="Dag", reject_markers=True)
    builder = _Builder(definition=definition)
    with DAG(
        dag_id=doc.dag_id,
        schedule=_build_schedule(doc.schedule),
        **dag_args,
        **builder.build_callbacks(doc, DAG_CALLBACK_KEYS),
    ) as dag:
        _set_doc_md(dag, doc.doc_md, builder=builder)
        _TaskBuilder.derive(builder, dag=dag).populate(doc.structure)
    _validate_stub_handlers(doc, dag=dag, bundle=bundle)
    dag.bundle_name = bundle.name
    dag.fileloc = repr(definition)
    dag.relative_fileloc = definition.get_relative_loc(bundle.path)
    return dag


def _import_object(path: str) -> Any:
    """
    Import the object named by *path*.

    - ``x.y:``: ``import x.y``, giving the module ``x.y``.
    - ``x.y:a.b``: ``from x.y import a``, then ``a.b``.
    - ``module.name`` (no colon): left to Airflow's ``import_string``,
      which only looks up an attribute, for DagFactory compatibility.
    """
    module_path, colon, attr_path = path.partition(":")
    if not colon:
        return import_string(path)
    names = module_path.split(".") + (attr_path.split(".") if attr_path else [])
    if not all(name.isidentifier() for name in names):
        raise ValueError(f"{path!r} is not a valid 'module:attr' import path")
    module = __import__(module_path, fromlist=attr_path.split(".")[:1])
    return operator.attrgetter(attr_path)(module) if attr_path else module


def _build_schedule(schedule: Any) -> Any:
    """Build *schedule* into a schedule construct for :class:`DAG`."""
    if not isinstance(schedule, TimetableSchedule):
        return schedule
    timetable_args = _build_untyped_arguments(
        schedule.with_,
        timetable_cls := _import_object(schedule.uses),
        where=f"timetable {schedule.uses!r}",
        reject_markers=False,
    )
    return timetable_cls(**timetable_args)


def _set_doc_md(target: DAG | TaskGroup, doc_md: DocMd | None, *, builder: _Builder) -> None:
    """Set *target*'s ``doc_md``, reading a ``$f`` relative to the document."""
    if isinstance(doc_md, FileRef):
        doc_md = builder.read_file(doc_md.path)
    if doc_md is not None:
        # DAG's and TaskGroup's converters read a doc_md ending in .md from a file; only $f does in YAML.
        object.__setattr__(target, "doc_md", doc_md)


def _validate_stub_handlers(doc: DagDocument, *, dag: DAG, bundle: BaseDagBundle) -> None:
    """
    Check each ``run:`` task's arguments against its handler.

    This implements the interface defined in AIP-108 and Language SDK
    ADR-0011. The routed coordinator is queried to obtain the handler's
    signature and compared against the ``run:`` arguments. Mismatches are
    collected and raised together as a :class:`YamlDagBuildError`,
    eventually recorded as an import error.

    Validation is skipped when no declaration is available (no handler
    bundle or an unregistered handler), or resolving one fails (an
    uninitializable bundle, an ImportError in it, or a malformed handler).

    This never fails parsing, so building a Dag does not depend on handler
    availability. A real problem surfaces when the task runs.
    """
    tasks = (node.task for node in doc.structure.iter_tasks())
    if not (stub_tasks := [task for task in tasks if dag.get_task(task.task_id).is_stub]):
        return
    if problems := "; ".join(_iter_stub_handler_problems(doc, stub_tasks, dag=dag, bundle=bundle)):
        raise YamlDagBuildError(problems)


def _iter_stub_handler_problems(
    doc: DagDocument,
    stub_tasks: list[Task],
    *,
    dag: DAG,
    bundle: BaseDagBundle,
) -> Iterator[str]:
    from airflow.sdk.definitions.task_handlers import TaskHandlerSignatureError
    from airflow.sdk.execution_time.coordinator import get_coordinator_manager

    manager = get_coordinator_manager()
    for task in stub_tasks:
        coordinator = manager.for_queue(dag.get_task(task.task_id).queue)
        try:
            declaration = coordinator.parse_task_handler(
                dag_id=doc.dag_id, task_id=task.task_id, bundle=bundle
            )
        except TaskHandlerSignatureError as e:
            yield str(e)
            continue
        except Exception:
            log.warning(
                "Could not validate task handler; skipping parse-time validation",
                dag_id=doc.dag_id,
                task_id=task.task_id,
                exc_info=True,
            )
            continue
        if declaration is None:
            continue  # Best-effort: nothing to match against; defer to execution.
        run_names = set(task.run) if task.run else set()
        if missing := sorted({p.name for p in declaration.params if p.required} - run_names):
            yield f"task {task.task_id!r}: missing required handler argument(s) {missing}"
        if unknown := sorted(run_names - {p.name for p in declaration.params}):
            yield f"task {task.task_id!r}: run argument(s) {unknown} are not parameters of its task handler"
        # Only names and arity are checked here. Type validation will follow
        # once Language SDK ADR-0011 is settled.


class _StubCallables(dict[tuple[str, ...], types.FunctionType]):
    """
    The placeholder callables for ``@task.stub``.

    Each is compiled on first use, once per parameter list.

    Each declares exactly the run arguments as a fixed, ordered parameter list
    with an empty body; ``@task.stub`` reads the source to check the body is
    empty, so it is registered with :mod:`linecache` for
    :func:`inspect.getsource` to read back. The parameters are keyword-only, so
    one with a default may come before one without and the order stays the
    run arguments'.
    """

    def __missing__(self, param_names: tuple[str, ...]) -> types.FunctionType:
        params = f"*, {', '.join(param_names)}" if param_names else ""
        source = f"def _stub({params}):\n    ...\n"
        filename = f"<yaml-dag stub ({', '.join(param_names)})>"
        linecache.cache[filename] = (len(source), None, source.splitlines(keepends=True), filename)
        namespace: dict[str, Any] = {}
        exec(compile(source, filename, "exec"), namespace)
        self[param_names] = stub = namespace["_stub"]
        return stub


@attrs.define(kw_only=True)
class _Builder:
    """
    Build values at parse time: ``$f`` files, and ``$import``.

    This builds things that do not depend on a Dag, and may be used for
    arguments ``DAG`` takes.
    """

    _definition: DagDefinition
    # The strings the document passed to the $import calls under the outermost
    # one being built, by id. The outer call needs them to tell a nested call's
    # plain arguments apart from strings that code built. The strings are kept
    # so their ids are not reused by a string a later call builds. Cleared when
    # the outermost call returns, so a value one $import was given is not taken
    # for the document's in another.
    _literals: dict[int, str] = attrs.field(factory=dict, init=False)
    _import_depth: int = attrs.field(default=0, init=False)

    def build_xcom_arg(self, ref: XComRef) -> XComArg:
        # Validation rejects $x where there is no Dag (Dag-level values, and
        # the arguments of an $import).
        raise YamlDagBuildError(f"$x {ref.target!r} cannot be used here")

    def build_mapped_argument(self, ref: MappedArgRef) -> MappedArgument:
        # $arg is only valid in a task's or group's arguments.
        raise YamlDagBuildError(f"$arg {ref.name!r} cannot be used here")

    def read_file(self, path: str) -> str:
        """Read a ``$f`` at build time, relative to the document."""
        try:
            return self._definition.sibling(path).read_bytes().decode("utf-8")
        except (OSError, ValueError) as exc:
            raise YamlDagBuildError(f"cannot read $f {path!r}: {exc}") from exc

    def ensure_literal(self, value: _T, *, rendered: bool) -> _T | LiteralValue:
        """
        Wrap *value* in :class:`LiteralValue` if the enclosing field renders.

        A rendered field passes every value in it through Jinja, so a value
        that should stay literal (``$f``, ``$const``, ``$import``, a plain
        literal) must be protected; otherwise it is returned as-is.
        """
        return literal(value) if rendered else value

    def evaluate_import(self, ref: ImportRef) -> Any:
        """
        Import the object *ref* names, and call it if *ref* says to.

        An error raised while importing is left as-is, so a module's own
        failure (e.g. a missing dependency) is reported unchanged.
        """
        self._import_depth += 1
        try:
            return self._evaluate_import(ref)
        finally:
            self._import_depth -= 1
            if not self._import_depth:
                self._literals.clear()

    def _evaluate_import(self, ref: ImportRef) -> Any:
        if isinstance(ref.target, ImportRef):
            obj = self.evaluate_import(ref.target)
        else:
            obj = _import_object(ref.target)
        if not ref.called:
            return obj
        # Not coerced here: coerce_call() does it once it knows which parameter each argument fills.
        args = [v.as_field_argument(self, lambda x: x, rendered=False) for v in ref.args or ()]
        kwargs = {
            k: v.as_field_argument(self, lambda x: x, rendered=False) for k, v in (ref.kwargs or {}).items()
        }
        # Not cached: a nested $import's result need not be hashable.
        call_args, call_kwargs = FieldCoercer.build_for(obj).coerce_call(args, kwargs)
        registered = self._get_registered_node_ids()
        try:
            result = obj(*call_args, **call_kwargs)
        except Exception as exc:
            raise YamlDagBuildError(
                f"$import {ref.import_path!r}: the call raised {type(exc).__name__}: {exc}"
            ) from exc
        if isinstance(result, (AbstractOperator, TaskGroup)) or self._get_registered_node_ids() != registered:
            raise YamlDagBuildError(
                f"$import {ref.import_path!r}: the call created a task or task group; "
                f"add a task to the Dag in 'tasks:' instead"
            )
        self._mark_templated_object(
            ref, result, {**{f"args[{i}]": arg for i, arg in enumerate(args)}, **kwargs}
        )
        return result

    def _mark_templated_object(self, ref: ImportRef, result: Any, arguments: dict[str, Any]) -> None:
        """
        Mark literal the strings the document gave in *result*'s template fields.

        A string is one the document gave if it is the same object as one in
        *arguments*, which are keyed by the name that an error reports, or in
        the arguments of an earlier call. It renders if it is a
        :class:`TemplateSource`. A result that does not render itself has no
        template fields here.
        """
        # A whole-argument $envsub is still an EnvsubValue here; the callee gets its string.
        leaves = (
            leaf.value if isinstance(leaf, EnvsubValue) else leaf for leaf in iter_template_leaves(arguments)
        )
        self._literals.update(
            (id(leaf), leaf)
            for leaf in leaves
            if isinstance(leaf, str) and not isinstance(leaf, TemplateSource)
        )
        marker = _TemplateMarker(self._literals)
        marker.mark(result)
        for label, value in arguments.items():
            if any(
                isinstance(leaf, TemplateSource) and not marker.has_reached(leaf)
                for leaf in iter_template_leaves(value)
            ):
                raise YamlDagBuildError(
                    f"$import {ref.import_path!r}: the $t value of {label!r} does not reach a templated "
                    f"field of the result unchanged; remove $t, or if the callee builds a new string "
                    f"from it, that string renders without $t"
                )

    def _get_registered_node_ids(self) -> tuple[set[str], set[str]]:
        """
        Ids of the Dag's tasks, and of its top-level tasks and task groups.

        There are none before the Dag exists.
        """
        return set(), set()

    def build_python_objects(self, model: Task, keys: Iterable[str]) -> dict[str, Any]:
        """Build the Python objects *model* sets on the keys in *keys*."""
        return self._build_import_values(model, keys, lambda _, ref: self.evaluate_import(ref))

    def build_callbacks(self, model: Task | DagDocument, keys: Iterable[str]) -> dict[str, Any]:
        """Build the callbacks *model* sets on *keys*; each must be callable."""
        return self._build_import_values(model, keys, self._build_callback)

    @staticmethod
    def _build_import_values(
        model: Task | DagDocument,
        keys: Iterable[str],
        build_one: Callable[[str, ImportRef], Any],
    ) -> dict[str, Any]:
        """
        Build the ``$import`` values *model* sets on *keys* with *build_one*.

        Each is an object or a list of them, as a Python Dag takes it.
        """
        return {
            key: (
                [build_one(key, ref) for ref in value] if isinstance(value, list) else build_one(key, value)
            )
            for key in sorted(keys)
            if (value := getattr(model, key)) is not None
        }

    def _build_callback(self, key: str, ref: ImportRef) -> Any:
        callback = self.evaluate_import(ref)
        if ref.called and not callable(callback):
            raise YamlDagBuildError(
                f"{key}: calling $import {ref.import_path!r} returned a {type(callback).__name__}, "
                f"which is not callable; to use {ref.import_path!r} itself, drop 'args' and 'kwargs'"
            )
        return callback


@attrs.define(kw_only=True)
class _DagBoundBuilder(_Builder):
    """Build values in *dag*, which may reference its already-built tasks."""

    _dag: DAG

    def build_xcom_arg(self, ref: XComRef) -> XComArg:
        """Build an :class:`XComArg` to an already-built upstream task."""
        return XComArg(self._dag.get_task(ref.target), key=ref.key)

    def _get_registered_node_ids(self) -> tuple[set[str], set[str]]:
        return set(self._dag.task_dict), set(self._dag.task_group.children)


@attrs.define(kw_only=True)
class _TaskBuilder(_DagBoundBuilder):
    """
    Build a document's tasks into *dag*.

    One instance is used per Dag. It holds the state building its tasks
    shares, such as the stub callables.
    """

    _stub_callables: _StubCallables = attrs.field(factory=_StubCallables, init=False)
    _task_groups: dict[str, TaskGroup] = attrs.field(factory=dict, init=False)
    """Each group created so far, by its id in the Dag."""
    _mapped_arguments: dict[str, dict[str, MappedArgument]] = attrs.field(factory=dict, init=False)
    """The argument each mapped group passes its tasks, by group id and name."""

    @classmethod
    def derive(cls, builder: _Builder, *, dag: DAG) -> Self:
        """Create a task builder for *dag* from *builder*."""
        return cls(definition=builder._definition, dag=dag)

    def populate(self, structure: DocumentStructure) -> None:
        """Add the tasks and groups of *structure* to the Dag, with their dependencies."""
        for node in structure.build_order:
            self._build_task(node.task, task_group=self._get_task_group(node.parent))
        self._order_group_children(structure)
        self._set_dependencies(structure)

    def _order_group_children(self, structure: DocumentStructure) -> None:
        """
        Put each group's children in document order, as a ``with`` block would.

        Tasks are built in dependency order, and a task or group joins its
        parent group when it is created, so the children are added out of
        document order.
        """
        for node in (structure.root, *structure.iter_groups()):
            task_group = self._get_task_group(node)
            children = dict(task_group.children)
            task_group.children.clear()
            task_group.children.update(
                (str(child.dag_id), children[str(child.dag_id)]) for child in node.children.values()
            )

    def _set_dependencies(self, structure: DocumentStructure) -> None:
        """Set a dependency between the tasks or groups of each edge."""
        nodes: dict[str, DependencyMixin] = {**self._dag.task_dict, **self._task_groups}
        for upstream, downstream in structure.edges:
            nodes[upstream] >> nodes[downstream]

    def _get_task_group(self, node: Node | None) -> TaskGroup:
        """
        Return the group of *node*, creating it and its parents if needed.

        The root node, or None, gives the Dag's root group. A group is created
        just before its first task is built, which is after every task it
        expands over if it is mapped.
        """
        if node is None or node.item is None:
            return self._dag.task_group
        if (task_group := self._task_groups.get(group_id := str(node.dag_id))) is not None:
            return task_group
        parent = self._get_task_group(node.parent)
        group = node.group
        display = group.get_display_args()
        doc_md = display.pop("doc_md", None)
        if (expansion := self._build_group_expand_input(node)) is None:
            task_group = TaskGroup(group_id=group.group_id, parent_group=parent, dag=self._dag, **display)
        else:
            expand_input, self._mapped_arguments[group_id] = expansion
            task_group = MappedTaskGroup(
                group_id=group.group_id,
                parent_group=parent,
                dag=self._dag,
                expand_input=expand_input,
                **display,
            )
        _set_doc_md(task_group, doc_md, builder=self)
        self._task_groups[group_id] = task_group
        return task_group

    def _build_group_expand_input(self, node: Node) -> tuple[Any, dict[str, MappedArgument]] | None:
        """
        Build what group *node* expands over, or None if it is not mapped.

        This also returns the argument each mapped name is read as.
        """
        group = node.group
        try:
            if (source := group.expand_kwargs) is not None:
                names = [k for k, v in group.with_.items() if isinstance(v, ExpandPlaceholder)]
                kwargs = source.as_expand_kwargs_argument(
                    self, lambda _, value: value.as_operator_argument(self, rendered=False)
                )
                return build_group_expand_kwargs(kwargs, names)
            expanded = {
                name: value.as_expand_argument(self, _unwrap_envsub)
                for name, value in group.with_.items()
                if isinstance(value, ExpandRef)
            }
            return build_group_expand(expanded) if expanded else None
        except (TypeError, ValueError) as exc:
            raise YamlDagBuildError(f"{node.describe()}: {exc}") from exc

    def build_mapped_argument(self, ref: MappedArgRef) -> MappedArgument:
        return self._mapped_arguments[ref.group_id][ref.name]

    def _build_task(self, task: Task, *, task_group: TaskGroup) -> None:
        """Build *task* into the Dag and *task_group*; the operator registers itself with both."""
        _check_task_level_args(task)
        try:
            if (args := task.run) is not None:
                self._build_run_task(task, args, task_group=task_group)
            else:
                self._build_uses_task(task, task_group=task_group)
        except EnvsubConversionError as exc:
            raise YamlDagBuildError(f"task {task.task_id!r}: {exc}") from exc

    def _build_uses_task(self, task: Task, *, task_group: TaskGroup) -> None:
        """Build a ``uses:`` task (or a bodyless one) as the operator it names."""
        op_cls: Any
        if task.uses is None:  # uses: null (or omitted) becomes EmptyOperator.
            from airflow.providers.standard.operators.empty import EmptyOperator as op_cls  # noqa: SDK002
        else:
            op_cls = _import_object(task.uses)

        template_fields = set(getattr(op_cls, "template_fields", ()))
        coercer = FieldCoercer.for_class(op_cls)
        kwargs: dict[str, Any] = {}
        expanded: dict[str, Any] = {}
        render_fields: list[str] = []
        off_template: list[str] = []
        for name, value in task.with_.items():
            if isinstance(value, ExpandRef):
                expanded[name] = value.as_expand_argument(self, functools.partial(coercer.coerce, name))
                continue
            flags = value.build_marker_flags()
            kwargs[name] = self._build_field_value(name, value, coercer, renders=flags.needs_render)
            if flags.has_marker and name not in template_fields:
                off_template.append(name)
            if flags.needs_render:
                render_fields.append(name)
        if off_template:
            raise YamlDagBuildError(
                f"task {task.task_id!r}: markers are only allowed on templated fields, not {off_template}"
            )
        kwargs.update(_build_task_level_args(task, op_cls))  # Never templated.
        kwargs.update(self.build_callbacks(task, TASK_CALLBACK_KEYS))
        kwargs.update(self.build_python_objects(task, TASK_ASSET_IO_KEYS))

        operator: Operator
        if expanded:
            operator = op_cls.partial(task_id=task.id_, task_group=task_group, **kwargs).expand(**expanded)
        elif task.expand_kwargs is not None:
            source = self._build_expand_kwargs(task.task_id, task.expand_kwargs, coercer, template_fields)
            operator = op_cls.partial(task_id=task.id_, task_group=task_group, **kwargs).expand_kwargs(source)
        else:
            operator = op_cls(task_id=task.id_, task_group=task_group, **kwargs)

        # Keep fields marked as templates, and ones left unset for the operator's defaults.
        keep = {*render_fields, *(f for f in template_fields if f not in task.with_)}
        _restrict_template_fields(operator, keep=keep)

    def _build_run_task(
        self, task: Task, args: dict[str, HandlerArgumentValue], *, task_group: TaskGroup
    ) -> None:
        """
        Build a stub from a "run:" task.

        The stub is fed a callable whose parameters are the run argument names,
        so serialization can build and later validate (AIP-108) the handler's
        argument spec. A ``{$: expand}`` placeholder's ``default`` is that
        parameter's default, since a stub's call is checked against the stub
        (Language SDK ADR-0016).

        The "real" task body should be a registered SDK task handler resolved at
        run time; the run mapping binds as that handler's arguments. Only a
        top-level ``$x`` (an upstream return value) crosses the binding, which
        the document's validation has already checked; every other argument
        must be a JSON-serializable literal, which is checked here. For a mapped
        task, that holds for each element and each row value too.
        """
        task_id = task.task_id
        if task.with_:
            raise YamlDagBuildError(
                f"task {task_id!r}: a run: task takes its inputs under 'run:', not 'with:'"
            )
        partial_kwargs: dict[str, Any] = {}
        expanded: dict[str, Any] = {}
        defaults: dict[str, Any] = {}
        for name, value in args.items():
            if not name.isidentifier() or keyword.iskeyword(name):
                raise YamlDagBuildError(f"task {task_id!r}: run argument {name!r} is not a valid identifier")
            if name in KNOWN_CONTEXT_KEYS:
                raise YamlDagBuildError(f"task {task_id!r}: run argument cannot be named {name!r}")
            match value:
                case ExpandRef():
                    coerce = functools.partial(_coerce_run_item, task_id, name)
                    expanded[name] = value.as_expand_argument(self, coerce)
                case ExpandPlaceholder():
                    if value.has_default:
                        default = resolve_untyped_markers(value.default, reject_others=False)
                        defaults[name] = _check_run_literal(task_id, name, default)
                case _:
                    partial_kwargs[name] = self._build_run_argument(task_id, name, value)

        deco = task_decos.stub(
            task_id=task.id_,
            task_group=task_group,
            **_build_task_level_args(task, BaseOperator),
        )
        stub = deco(self._stub_callable(tuple(args), defaults))
        if expanded:
            stub.partial(**partial_kwargs).expand(**expanded)
        elif (kwargs_source := task.expand_kwargs) is not None:
            build_row_value = functools.partial(self._build_run_argument, task_id)
            source = kwargs_source.as_expand_kwargs_argument(self, build_row_value)
            stub.partial(**partial_kwargs).expand_kwargs(source)
        else:
            stub(**partial_kwargs)

    def _build_run_argument(self, task_id: str, name: str, value: Value | ArgRef) -> Any:
        """
        Build one value a ``run:`` handler binds.

        This is a top-level upstream return value, or a literal.
        """
        return _check_run_literal(task_id, name, value.as_operator_argument(self, rendered=False))

    def _build_expand_kwargs(
        self,
        task_id: str,
        kwargs_source: KwargsSource,
        coercer: FieldCoercer,
        template_fields: set[str],
    ) -> Any:
        """
        Build what ``expand_kwargs()`` takes, keeping each row's values literal.

        A row may set any field, including a templated one the operator renders
        by default when it is left unset. So the field stays rendered, and a
        value the row sets for it is kept literal instead: wrapped when the Dag
        is built for a literal row, and when the row is resolved for one from
        an upstream (each XCom reference in the source is built as a
        :class:`LiteralKeysXComArg`). A marker in a literal row works as it does
        in ``with:``, so its ``$x`` stays an ordinary reference.
        """

        def build_row_value(key: str, value: Value) -> Any:
            if value.build_marker_flags().has_marker and key not in template_fields:
                raise YamlDagBuildError(
                    f"task {task_id!r}: markers are only allowed on templated fields, "
                    f"not {[key]} in an $expand row"
                )
            return self._build_field_value(key, value, coercer, renders=key in template_fields)

        ctx = _LiteralRowBuilder.derive(self, litkeys=template_fields) if template_fields else self
        return kwargs_source.as_expand_kwargs_argument(ctx, build_row_value)

    def _build_field_value(
        self, name: str, value: Value | ArgRef, coercer: FieldCoercer, *, renders: bool
    ) -> Any:
        """Build *value* for operator field *name*, which *renders* or not."""
        return value.as_field_argument(self, functools.partial(coercer.coerce, name), rendered=renders)

    def _stub_callable(self, param_names: tuple[str, ...], defaults: dict[str, Any]) -> types.FunctionType:
        """
        Build a placeholder callable to feed to ``@task.stub``.

        The stub needs a real callable with a meaningful signature; core
        serialization reads it to build the TaskFlow arg-binding spec a lang-SDK
        handler is validated against (AIP-108). *defaults* is set on a copy, so
        the compiled function is shared by every stub with these names.
        """
        stub = self._stub_callables[param_names]
        if not defaults:
            return stub
        with_defaults = types.FunctionType(stub.__code__, stub.__globals__, stub.__name__)
        with_defaults.__kwdefaults__ = defaults
        return with_defaults


@attrs.define(kw_only=True)
class _LiteralRowBuilder(_DagBoundBuilder):
    """
    Build the XCom references of an ``expand_kwargs()`` source.

    Each reference keeps the values of its rows' *litkeys* literal. Only the
    source's own references, such as ``$x`` as the source or as a whole row,
    go through this builder. A value inside a literal row is built by the
    task builder, so an ``$x`` there stays a plain reference.
    """

    _litkeys: set[str]

    @classmethod
    def derive(cls, builder: _DagBoundBuilder, *, litkeys: set[str]) -> Self:
        """Create a builder from *builder* that keeps *litkeys* literal."""
        return cls(definition=builder._definition, dag=builder._dag, litkeys=litkeys)

    def build_xcom_arg(self, ref: XComRef) -> XComArg:
        task = self._dag.get_task(ref.target)
        return LiteralKeysXComArg(task, ref.key, litkeys=self._litkeys)


def _coerce_run_item(task_id: str, name: str, value: Any) -> Any:
    """
    Coerce one item a ``run:`` argument expands over.

    The handler must be able to bind it. A string from ``$envsub`` stays a
    string, as there is no Python type to convert it to.
    """
    return _check_run_literal(task_id, name, value.value if isinstance(value, EnvsubValue) else value)


def _unwrap_envsub(value: Any) -> Any:
    """Return the string of a ``$envsub`` element, which no field converts."""
    return value.value if isinstance(value, EnvsubValue) else value


@attrs.define
class _TemplateMarker:
    """
    Mark literal the strings in the template fields of an ``$import`` result.

    Fields are visited as :meth:`Templater.render_template` does, nested objects
    included. A string in *literal_ids* is wrapped, and a
    :class:`TemplateSource` is turned back into a plain string. Both are
    replaced on the object that holds them. Use a marker once: it remembers the
    objects and strings it has seen.
    """

    literal_ids: Collection[int]
    _reached: set[int] = attrs.field(factory=set, init=False)
    _rendered: set[str] = attrs.field(factory=set, init=False)
    _seen: set[int] = attrs.field(factory=set, init=False)

    def mark(self, obj: Any) -> None:
        """Mark the fields of *obj*."""
        # Only an object that renders itself is marked as a result. A plain
        # object is marked only when nested in one, which renders it.
        if isinstance(obj, Templater):
            self._mark_fields(obj)

    def has_reached(self, source: TemplateSource) -> bool:
        """
        Tell whether *source* ended up in a template field.

        The callee may have copied it, as ``copy.deepcopy`` and ``str.strip``
        do, so the same text in a field that is not literal counts as well.
        """
        return id(source) in self._reached or str(source) in self._rendered

    def _mark_leaf(self, leaf: Any) -> Any:
        match leaf:
            case TemplateSource():
                self._reached.add(id(leaf))
                self._rendered.add(str(leaf))
                return str(leaf)
            case str() if id(leaf) in self.literal_ids:
                return literal(leaf)
            case str():
                self._rendered.add(leaf)
                return leaf
        self._mark_fields(leaf)
        return leaf

    def _mark_fields(self, obj: Any) -> None:
        # Airflow renders any nested object that has template fields.
        if not isinstance(obj, HasTemplateFields) or isinstance(obj, type) or id(obj) in self._seen:
            return
        self._seen.add(id(obj))
        for name in obj.template_fields:
            if (value := getattr(obj, name, None)) is not None:
                setattr(obj, name, map_template_leaves(value, self._mark_leaf))


def _check_run_literal(task_id: str, name: str, value: _T) -> _T:
    """
    Return *value* if a ``run:`` handler can bind it.

    That is an XCom reference, an argument of a mapped group, or a
    JSON-serializable literal.
    """
    if isinstance(value, (XComArg, MappedArgument)):
        return value
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError):
        raise YamlDagBuildError(
            f"task {task_id!r}: run argument {name!r} must be JSON-serializable, not a {type(value).__name__}"
        ) from None
    return value


def _restrict_template_fields(op: Operator, *, keep: set[str]) -> None:
    """
    Make *op* render literal-by-default, per instance.

    Only the fields in *keep* stay in ``template_fields``. The caller keeps the
    fields the author marked as templates (e.g. uses ``$t``) and the ones the
    author did not set, so an operator's own defaults (e.g.
    ``ExternalTaskMarker.logical_date``) still render. A field set without a
    marker, including an expanded one, is dropped and never rendered. A field
    an ``expand_kwargs()`` row may set stays, with the row's values kept
    literal another way (see ``_TaskBuilder._build_expand_kwargs``).

    ``template_ext`` is emptied: a file is read only when asked for explicitly
    (``$f``), never by a rendered value's suffix.
    """
    op.template_fields = tuple(f for f in op.template_fields if f in keep)
    op.template_ext = ()


def _check_task_level_args(task: Task) -> None:
    """
    Check *task* puts each argument where it belongs.

    Task-level (``BaseOperator``) arguments go at task level, and the others
    under ``with:``.
    """
    given = {*task.with_, *(task.model_extra or {})}
    if "task_group" in given:
        raise YamlDagBuildError(
            f"task {task.task_id!r}: 'task_group' is set by the importer; "
            f"put the task in the 'tasks:' of a 'group:' item instead"
        )
    if reserved := sorted(_UNSUPPORTED_TASK_ARGS & given):
        raise YamlDagBuildError(
            f"task {task.task_id!r}: {reserved} are set by the importer; the task id comes from 'id'"
        )
    if misplaced := sorted(k for k in task.with_ if k in _BASE_TASK_ARGS):
        raise YamlDagBuildError(f"task {task.task_id!r}: {misplaced} go at task level, not under 'with'")
    if unknown := sorted(k for k in (task.model_extra or {}) if k not in _BASE_TASK_ARGS):
        raise YamlDagBuildError(f"task {task.task_id!r}: {unknown} are not task-level; put them under 'with'")


def _build_untyped_arguments(
    arguments: Mapping[str, Any],
    target: type,
    *,
    where: str,
    reject_markers: bool,
) -> dict[str, Any]:
    """
    Build arguments for *target* that are not in the value grammar.

    They pass straight to ``DAG``, the operator or the timetable. Only
    ``$envsub`` and ``$const`` are resolved in them. A marker such as ``$f`` in
    ``params: {p: {$f: x}}`` would be taken as a literal dict rather than
    flagged, so it is an error if *reject_markers* is set.
    """
    coercer = FieldCoercer.for_class(target)
    try:
        return {
            name: coercer.coerce(name, resolve_untyped_argument(value, reject_others=reject_markers))
            for name, value in arguments.items()
        }
    except ValueError as exc:
        raise YamlDagBuildError(f"{where}: {exc}") from exc


def _build_task_level_args(task: Task, target: Any) -> dict[str, Any]:
    """Build the task-level arguments of *task*, which *target* builds the operator of."""
    if not (isinstance(target, type) and issubclass(target, BaseOperator)):
        target = BaseOperator
    return _build_untyped_arguments(
        task.model_extra or {}, target, where=f"task {task.task_id!r}", reject_markers=True
    )
