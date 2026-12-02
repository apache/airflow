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
already exists when the downstream operator is constructed.
"""

from __future__ import annotations

import datetime
import functools
import graphlib
import inspect
import json
import keyword
import linecache
import re
import types
from typing import TYPE_CHECKING, Any

import attrs
import pendulum
import structlog
from dateutil.relativedelta import relativedelta

from airflow.sdk import DAG, BaseOperator, XComArg, literal, task as task_decos
from airflow.sdk._shared.module_loading import import_string
from airflow.sdk.definitions.context import KNOWN_CONTEXT_KEYS
from airflow.sdk.definitions.xcom_arg import LiteralKeysXComArg
from airflow.sdk.importers.yaml_importer.models import (
    CONST_KEY,
    FILE_KEYS,
    TEMPLATE_KEYS,
    XCOM_KEYS,
    ExpandPlaceholder,
    ExpandRef,
    TimetableSchedule,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from typing import TypeVar

    from airflow.dag_processing.bundles.base import BaseDagBundle  # noqa: SDK002
    from airflow.sdk.definitions._internal.templater import LiteralValue
    from airflow.sdk.importers.base import DagDefinition
    from airflow.sdk.importers.yaml_importer.models import (
        ArgumentValue,
        DagDocument,
        KwargsSource,
        Task,
        Value,
        XComRef,
    )
    from airflow.sdk.types import Operator

    _T = TypeVar("_T")


class YamlDagBuildError(ValueError):
    """A validated document could not be built into a DAG."""


_BASE_TASK_ARGS = frozenset(BaseOperator.__init__._BaseOperatorMeta__param_names)  # type: ignore[attr-defined]
_UNSUPPORTED_TASK_ARGS = frozenset({"task_id", "dag", "task_group", "default_args"})
_MARKER_KEYS = frozenset({*XCOM_KEYS, *TEMPLATE_KEYS, *FILE_KEYS, CONST_KEY})

log = structlog.get_logger(__name__)


def build_dag(doc: DagDocument, *, definition: DagDefinition, bundle: BaseDagBundle) -> DAG:
    """Build a validated document into a :class:`DAG`."""
    tasks = {t.id_: t for t in doc.tasks}
    _reject_reserved_extra_keys(doc.model_extra or {})
    extras = _coerce_temporal(doc.model_extra or {}, DAG)
    with DAG(dag_id=doc.dag_id, schedule=_build_schedule(doc.schedule), **extras) as dag:
        builder = _TaskBuilder(dag=dag, definition=definition)
        for task_id in _topological_order(doc.tasks):
            builder.build(tasks[task_id])

        for task in doc.tasks:
            for upstream in sorted(task.get_dependency_ids()):
                dag.get_task(upstream) >> dag.get_task(task.id_)
    _validate_stub_handlers(doc, dag=dag, bundle=bundle)
    dag.bundle_name = bundle.name
    dag.fileloc = repr(definition)
    dag.relative_fileloc = definition.get_relative_loc(bundle.path)
    return dag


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
    if not (stub_tasks := [task for task in doc.tasks if dag.get_task(task.id_).is_stub]):
        return
    if problems := "; ".join(_iter_stub_handler_collect_problems(doc, stub_tasks, dag=dag, bundle=bundle)):
        raise YamlDagBuildError(problems)


def _iter_stub_handler_collect_problems(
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
        coordinator = manager.for_queue(dag.get_task(task.id_).queue)
        try:
            declaration = coordinator.parse_task_handler(dag_id=doc.dag_id, task_id=task.id_, bundle=bundle)
        except TaskHandlerSignatureError as e:
            yield str(e)
            continue
        except Exception:
            log.warning(
                "Could not validate task handler; skipping parse-time validation",
                dag_id=doc.dag_id,
                task_id=task.id_,
                exc_info=True,
            )
            continue
        if declaration is None:
            continue  # Best-effort: nothing to match against; defer to execution.
        run_names = set(task.run) if task.run else set()
        if missing := sorted({p.name for p in declaration.params if p.required} - run_names):
            yield f"task {task.id_!r}: missing required handler argument(s) {missing}"
        if unknown := sorted(run_names - {p.name for p in declaration.params}):
            yield f"task {task.id_!r}: run argument(s) {unknown} are not parameters of its task handler"
        # Only names and arity are checked here. Type validation will follow
        # once Language SDK ADR-0011 is settled.


class _StubCallables(dict[tuple[str, ...], types.FunctionType]):
    """
    The placeholder callables for ``@task.stub``, compiled on first use per parameter list.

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
class _TaskBuilder:
    """
    Build a document's tasks into *dag*.

    One instance is used per Dag. It holds the state building its tasks shares,
    such as the stub callables, and is the context a value is built in.
    """

    _dag: DAG
    _definition: DagDefinition
    _stub_callables: _StubCallables = attrs.field(factory=_StubCallables, init=False)

    def build(self, task: Task) -> None:
        """Build *task* into the Dag; the operator registers itself with it."""
        if reserved := sorted(_UNSUPPORTED_TASK_ARGS & {*task.with_, *(task.model_extra or {})}):
            raise YamlDagBuildError(
                f"task {task.id_!r}: {reserved} are set by the importer; the task id comes from 'id'"
            )
        if misplaced := sorted(k for k in task.with_ if k in _BASE_TASK_ARGS):
            raise YamlDagBuildError(f"task {task.id_!r}: {misplaced} go at task level, not under 'with'")
        if unknown := sorted(k for k in (task.model_extra or {}) if k not in _BASE_TASK_ARGS):
            raise YamlDagBuildError(f"task {task.id_!r}: {unknown} are not task-level; put them under 'with'")
        _reject_reserved_extra_keys(task.model_extra or {})

        if (args := task.run) is not None:
            self._build_run_task(task, args)
        else:
            self._build_uses_task(task)

    def _build_uses_task(self, task: Task) -> None:
        """Build a ``uses:`` task (or a bodyless one) as the operator it names."""
        op_cls: Any
        if task.uses is None:  # uses: null (or omitted) becomes EmptyOperator.
            from airflow.providers.standard.operators.empty import EmptyOperator as op_cls  # noqa: SDK002
        else:
            op_cls = import_string(task.uses)

        template_fields = set(getattr(op_cls, "template_fields", ()))
        coercer = _FieldCoercer.for_target(op_cls)
        kwargs: dict[str, Any] = {}
        expanded: dict[str, Any] = {}
        render_fields: list[str] = []
        off_template: list[str] = []
        for name, value in task.with_.items():
            if isinstance(value, ExpandRef):
                expanded[name] = value.as_expand_argument(self, functools.partial(coercer.coerce, name))
                continue
            flags = value.build_marker_flags()
            op_arg = value.as_operator_argument(self, rendered=flags.needs_render)
            if not flags.has_marker:
                op_arg = coercer.coerce(name, op_arg)
            kwargs[name] = op_arg
            if flags.has_marker and name not in template_fields:
                off_template.append(name)
            if flags.needs_render:
                render_fields.append(name)
        if off_template:
            raise YamlDagBuildError(
                f"task {task.id_!r}: markers are only allowed on templated fields, not {off_template}"
            )
        if task.model_extra:  # Merge in task-level arguments (never templated).
            kwargs.update(_coerce_temporal(task.model_extra, BaseOperator))

        operator: Operator
        if expanded:
            operator = op_cls.partial(task_id=task.id_, **kwargs).expand(**expanded)
        elif task.expand_kwargs is not None:
            source = self._build_expand_kwargs(task.id_, task.expand_kwargs, coercer, template_fields)
            operator = op_cls.partial(task_id=task.id_, **kwargs).expand_kwargs(source)
        else:
            operator = op_cls(task_id=task.id_, **kwargs)

        # Keep fields marked as templates, and ones left unset for the operator's defaults.
        keep = {*render_fields, *(f for f in template_fields if f not in task.with_)}
        _restrict_template_fields(operator, keep=keep)

    def _build_run_task(self, task: Task, args: dict[str, ArgumentValue]) -> None:
        """
        Build a stub from a "run:" task.

        The stub is fed a callable whose parameters are the run argument names,
        so serialization can build and later validate (AIP-108) the handler's
        argument spec. A ``{$: expand}`` placeholder's ``default`` is that
        parameter's default, since a stub's call is checked against the stub
        (Language SDK ADR-0016).

        The "real" task body should be a registered SDK task handler resolved at
        run time; the run mapping binds as that handler's arguments. Only a
        top-level ``$x`` (an upstream return value) crosses the binding; every
        other argument must be a JSON-serializable literal. For a mapped task,
        that holds for each element and each row value too.
        """
        if task.with_:
            raise YamlDagBuildError(
                f"task {task.id_!r}: a run: task takes its inputs under 'run:', not 'with:'"
            )
        partial_kwargs: dict[str, Any] = {}
        expanded: dict[str, Any] = {}
        defaults: dict[str, Any] = {}
        for name, value in args.items():
            if not name.isidentifier() or keyword.iskeyword(name):
                raise YamlDagBuildError(f"task {task.id_!r}: run argument {name!r} is not a valid identifier")
            if name in KNOWN_CONTEXT_KEYS:
                raise YamlDagBuildError(f"task {task.id_!r}: run argument cannot be named {name!r}")
            match value:
                case ExpandRef():
                    check = functools.partial(_check_run_literal, task.id_, name)
                    expanded[name] = value.as_expand_argument(self, check)
                case ExpandPlaceholder():
                    if value.has_default:
                        defaults[name] = _check_run_literal(task.id_, name, value.default)
                case _:
                    partial_kwargs[name] = self._build_run_argument(task.id_, name, value)

        deco = task_decos.stub(task_id=task.id_, **_coerce_temporal(task.model_extra or {}, BaseOperator))
        stub = deco(self._stub_callable(tuple(args), defaults))
        if expanded:
            stub.partial(**partial_kwargs).expand(**expanded)
        elif (kwargs_source := task.expand_kwargs) is not None:
            build_row_value = functools.partial(self._build_run_argument, task.id_)
            source = kwargs_source.as_expand_kwargs_argument(self, build_row_value)
            stub.partial(**partial_kwargs).expand_kwargs(source)
        else:
            stub(**partial_kwargs)

    def _build_run_argument(self, task_id: str, name: str, value: Value) -> Any:
        """Build one value a ``run:`` handler binds: a top-level upstream return value, or a literal."""
        if error := value.get_run_binding_error():
            raise YamlDagBuildError(f"task {task_id!r}: {error}")
        return _check_run_literal(task_id, name, value.as_operator_argument(self, rendered=False))

    def _build_expand_kwargs(
        self,
        task_id: str,
        kwargs_source: KwargsSource,
        coercer: _FieldCoercer,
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
            if not value.build_marker_flags().has_marker:
                arg = coercer.coerce(key, value.as_operator_argument(self, rendered=False))
                return self.ensure_literal(arg, rendered=key in template_fields)
            if key not in template_fields:
                raise YamlDagBuildError(
                    f"task {task_id!r}: markers are only allowed on templated fields, "
                    f"not {[key]} in an $expand row"
                )
            return value.as_operator_argument(self, rendered=True)

        ctx = _LiteralRowContext(self, self._dag, template_fields) if template_fields else self
        return kwargs_source.as_expand_kwargs_argument(ctx, build_row_value)

    def build_xcom_arg(self, ref: XComRef) -> XComArg:
        """
        Build an :class:`XComArg` from an :class:`XComRef`.

        This looks up the upstream operator among the already-built ones.
        """
        return XComArg(self._dag.get_task(ref.target), key=ref.key)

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
        that should stay literal (``$f``, ``$const``, a plain literal) must be
        protected; otherwise it is returned as-is.
        """
        return literal(value) if rendered else value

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


@attrs.define
class _LiteralRowContext:
    """Build each XCom reference of an ``expand_kwargs()`` source to keep its rows' *litkeys* literal."""

    builder: _TaskBuilder
    dag: DAG
    litkeys: set[str]

    def build_xcom_arg(self, ref: XComRef) -> XComArg:
        return LiteralKeysXComArg(self.dag.get_task(ref.target), ref.key, litkeys=self.litkeys)

    def read_file(self, path: str) -> str:
        return self.builder.read_file(path)

    def ensure_literal(self, value: _T, *, rendered: bool) -> _T | LiteralValue:
        return self.builder.ensure_literal(value, rendered=rendered)


def _check_run_literal(task_id: str, name: str, value: _T) -> _T:
    """Return *value* if a ``run:`` handler can bind it: an XCom reference, or a JSON-serializable literal."""
    if isinstance(value, XComArg):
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


def _reject_reserved_extra_keys(extras: Any) -> None:
    """
    Reject a marker key ($x/$t/$f/$const) nested in Dag- or task-level arguments.

    These arguments pass straight to ``DAG`` or the operator, never through the
    value grammar, so a marker written there (e.g. ``params: {p: {$f: x}}``)
    would be taken as a literal dict rather than flagged. Only marker keys are
    rejected, so a genuine ``$`` key such as a JSON Schema ``$ref`` in a param
    default is kept.
    """
    if isinstance(extras, dict):
        for key, val in extras.items():
            if key in _MARKER_KEYS:
                raise YamlDagBuildError(f"marker key {key!r} may only be used in 'with:' or 'run:'")
            _reject_reserved_extra_keys(val)
    elif isinstance(extras, list):
        for item in extras:
            _reject_reserved_extra_keys(item)


def _coerce_temporal(mapping: dict[str, Any], target: type) -> dict[str, Any]:
    """
    Coerce scalars to datetime or time delta types expected by *target*.

    Coercion follows how each argument is typed in the argument list. A value
    bound to ``datetime`` is promoted to a datetime. A YAML date becomes
    midnight. An ISO string is parsed

    A value bound to ``date`` is parsed from an ISO string; a YAML date or
    datetime is passed through, so a datetime keeps its time rather than being
    narrowed.

    A value bound to ``timedelta``, ``relativedelta``, or ``pendulum.Duration``
    is parsed from a duration string.

    The concrete type follows the annotation. A ``pendulum`` annotation
    (``DateTime``, ``Date``, or ``Duration``) yields a Pendulum value, and a
    standard library or ``dateutil`` annotation yields a value of that type. A
    datetime passed to a ``date`` argument is the one exception, keeping its
    stdlib type.

    An argument of none of these types is left untouched.
    """
    coercer = _FieldCoercer.for_target(target)
    return {key: coercer.coerce(key, value) for key, value in mapping.items()}


class _FieldCoercer(dict):
    """
    Maps an argument name to the coercion for its declared type.

    This is built from a Dag or operator's constructor signature. An argument
    with no known coercion is simply absent, and ``__missing__`` supplies an
    identity no-op coercion.

    A coercion is chosen by an argument's type annotation (by text matching, not
    resolved, to reduce calculation cost). This is not theoratically perfect,
    but should be plenty good enough in practice.
    """

    _TYPE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")

    # Datetime arguments, stdlib or pendulum.
    _DATETIME_TYPE_NAMES = frozenset({"datetime", "DateTime"})
    # Date arguments, stdlib or pendulum.
    _DATE_TYPE_NAMES = frozenset({"date", "Date"})
    # Time-delta arguments, stdlib timedelta or dateutil relativedelta.
    _DELTA_TYPE_NAMES = frozenset({"timedelta", "relativedelta", "Duration"})

    # ISO 8601 duration format.
    _ISO_DURATION_RE = re.compile(
        r"^P(?=[\dYMWDT])(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?"
        r"(?:T(?=[\dHMS])(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$"
    )

    # Short-hand duration format (e.g. 5m, 1h).
    _SHORT_DURATION_RE = re.compile(r"^(?=\d)(?:(\d+)w)?(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$")

    @classmethod
    @functools.cache
    def for_target(cls, target: type) -> _FieldCoercer:
        """Build the coercer for *target*'s constructor arguments."""
        coercer = cls()
        try:
            params = inspect.signature(target).parameters
        except (TypeError, ValueError):
            return coercer
        for name, param in params.items():
            annotation = str(param.annotation)
            if allowed := cls._match_datetime_annotation(annotation):
                coercer[name] = functools.partial(cls._to_datetime, allowed=allowed)
            elif allowed := cls._match_date_annotation(annotation):
                coercer[name] = functools.partial(cls._to_date, allowed=allowed)
            elif allowed := cls._match_delta_annotation(annotation):
                coercer[name] = functools.partial(cls._to_delta, allowed=allowed)
        return coercer

    def __missing__(self, name: str) -> Callable[[Any], Any]:
        return lambda value: value

    def coerce(self, name: str, value: Any) -> Any:
        """Coerce *value* for argument *name*."""
        return self[name](value)

    @classmethod
    def _match_datetime_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the datetime type names *annotation* mentions, stdlib or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DATETIME_TYPE_NAMES)

    @classmethod
    def _to_datetime(cls, value: Any, allowed: frozenset[str]) -> Any:
        if isinstance(value, str):
            try:
                result = datetime.datetime.fromisoformat(value)
            except ValueError:
                return value
        elif isinstance(value, datetime.datetime):
            result = value
        elif isinstance(value, datetime.date):
            result = datetime.datetime.combine(value, datetime.time.min)
        else:
            return value
        if "DateTime" in allowed:
            return pendulum.instance(result)
        return result

    @classmethod
    def _match_date_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the date type names *annotation* mentions, stdlib or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DATE_TYPE_NAMES)

    @classmethod
    def _to_date(cls, value: Any, allowed: frozenset[str]) -> Any:
        if isinstance(value, str):
            try:
                result = datetime.date.fromisoformat(value)
            except ValueError:
                return value
        elif isinstance(value, datetime.date):
            result = value
        else:
            return value
        # A datetime is a date subtype, so it is left as-is; only a plain date is
        # wrapped for a ``pendulum.Date`` annotation.
        if "Date" in allowed and type(result) is datetime.date:
            return pendulum.instance(result)
        return result

    @classmethod
    def _match_delta_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the duration delta type names *annotation* mentions, stdlib, dateutil, or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DELTA_TYPE_NAMES)

    @classmethod
    def _to_delta(cls, value: Any, allowed: frozenset[str]) -> Any:
        """
        Parse a duration string into a Python type.

        This can produce a :class:`datetime.timedelta`,
        :class:`dateutil.relativedelta.relativedelta`, or ``pendulum.Duration``.

        An ISO-8601 format duration (e.g. ``P1DT6H``, ``P1Y2M``) and a short
        form (``5m``, ``1h30m``) are accepted. A value that cannot be parsed
        into the target duration type is returned unchanged.

        The short form does not support specifying years or months. Similarly,
        when ``timedelta`` is the only accepted duration type on an argument, an
        ISO duration string carrying year or month components would be left
        unparsed. A ``relativedelta`` or ``pendulum.Duration`` argument would
        accept those components, so the same ISO duration string would be parsed.

        The concrete type follows the annotation. When more than one annotated
        type can hold the value, a ``timedelta`` is preferred for a value without
        years or months, and a ``relativedelta`` over a ``pendulum.Duration`` for
        years and months (which ``pendulum.Duration`` only approximates).
        """
        if not isinstance(value, str):
            return value
        if (parts := cls._parse_iso_duration(value)) is not None:
            if parts["years"] or parts["months"]:
                if "relativedelta" in allowed:
                    return cls._as_relativedelta(parts)
                if "Duration" in allowed:
                    return cls._as_duration(parts)
                return value
            if "timedelta" in allowed:
                return cls._as_timedelta(parts)
            if "Duration" in allowed:
                return cls._as_duration(parts)
            if "relativedelta" in allowed:
                return cls._as_relativedelta(parts)
            return value
        if (parts := cls._parse_short_duration(value)) is not None:
            if "timedelta" in allowed:
                return datetime.timedelta(**parts)
            if "Duration" in allowed:
                return pendulum.Duration(**parts)
            return value
        return value

    @classmethod
    def _as_relativedelta(cls, parts: dict[str, int]) -> relativedelta:
        """Build a relativedelta from duration component ints."""
        return relativedelta(
            years=parts["years"],
            months=parts["months"],
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _as_timedelta(cls, parts: dict[str, int]) -> datetime.timedelta:
        """Build a timedelta from duration component ints (years/months ignored)."""
        return datetime.timedelta(
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _as_duration(cls, parts: dict[str, int]) -> pendulum.Duration:
        """Build a pendulum.Duration from duration component ints."""
        return pendulum.Duration(
            years=parts["years"],
            months=parts["months"],
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _parse_iso_duration(cls, value: str) -> dict[str, int] | None:
        """Parse an ISO-8601 duration into component ints."""
        match = cls._ISO_DURATION_RE.match(value)
        if match is None or not any(match.groups()):
            return None
        years, months, weeks, days, hours, minutes, seconds = match.groups()
        return {
            "years": int(years or 0),
            "months": int(months or 0),
            "weeks": int(weeks or 0),
            "days": int(days or 0),
            "hours": int(hours or 0),
            "minutes": int(minutes or 0),
            "seconds": int(seconds or 0),
        }

    @classmethod
    def _parse_short_duration(cls, value: str) -> dict[str, int] | None:
        """Parse a short duration (e.g. ``1h30m``) into timedelta kwargs."""
        match = cls._SHORT_DURATION_RE.match(value)
        if match is None or not any(match.groups()):
            return None
        weeks, days, hours, minutes, seconds = match.groups()
        return {
            "weeks": int(weeks or 0),
            "days": int(days or 0),
            "hours": int(hours or 0),
            "minutes": int(minutes or 0),
            "seconds": int(seconds or 0),
        }


def _build_schedule(schedule: Any) -> Any:
    """Build *schedule* into a schedule construct for :class:`DAG`."""
    if isinstance(schedule, TimetableSchedule):
        timetable_cls = import_string(schedule.uses)
        return timetable_cls(**_coerce_temporal(schedule.with_, timetable_cls))
    return schedule


def _topological_order(tasks: list[Task]) -> list[str]:
    """Return task ids ordered so every task follows the tasks it depends on."""
    graph = {task.id_: task.get_dependency_ids() for task in tasks}
    try:
        return list(graphlib.TopologicalSorter(graph).static_order())
    except graphlib.CycleError as exc:
        raise YamlDagBuildError(f"dependency cycle among tasks: {exc.args[1]}") from exc
