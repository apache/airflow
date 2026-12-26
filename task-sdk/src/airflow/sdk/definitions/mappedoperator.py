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

import contextlib
import copy
import warnings
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, TypeGuard, cast

import attrs
import methodtools
from lazy_object_proxy import Proxy

from airflow.sdk._shared.dagnode.mapping.nodes import (
    Concat,
    ExpandValue,
    Map,
    NestedRefs,
    Node,
    Ref,
    Value,
    XComRef,
    Zip,
)
from airflow.sdk._shared.dagnode.mapping.rules import check_return_value_keys, prevent_duplicates
from airflow.sdk.api.datamodels._generated import DagAttributeTypes
from airflow.sdk.definitions._internal.abstractoperator import (
    DEFAULT_EXECUTOR,
    DEFAULT_IGNORE_FIRST_DEPENDS_ON_PAST,
    DEFAULT_OWNER,
    DEFAULT_POOL_NAME,
    DEFAULT_POOL_SLOTS,
    DEFAULT_PRIORITY_WEIGHT,
    DEFAULT_QUEUE,
    DEFAULT_RETRIES,
    DEFAULT_RETRY_DELAY,
    DEFAULT_TRIGGER_RULE,
    DEFAULT_WAIT_FOR_PAST_DEPENDS_BEFORE_SKIPPING,
    DEFAULT_WEIGHT_RULE,
    AbstractOperator,
    TaskStateChangeCallbackAttrType,
)
from airflow.sdk.definitions._internal.expandinput import (
    DictOfListsExpandInput,
    ListOfDictsExpandInput,
    is_mappable,
)
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.external_clear import SupportsExternalClearTarget

if TYPE_CHECKING:
    import datetime

    import jinja2  # Slow import.
    import pendulum

    from airflow.sdk import DAG, BaseOperator, BaseOperatorLink, Context, TaskGroup, TriggerRule, XComArg
    from airflow.sdk.definitions._internal.expandinput import (
        ExpandInput,
        OperatorExpandArgument,
        OperatorExpandKwargsArgument,
    )
    from airflow.sdk.definitions.iterableoperator import IterableOperator
    from airflow.sdk.definitions.operator_resources import Resources
    from airflow.sdk.definitions.param import ParamsDict
    from airflow.sdk.definitions.retry_policy import RetryPolicy
    from airflow.sdk.types import WeightRuleParam
    from airflow.triggers.base import StartTriggerArgs

ValidationSource = Literal["expand"] | Literal["iterate"] | Literal["partial"]

# Raised wherever ``iteration_concurrency`` is given to something that is not iterated: a plain task,
# ``.expand()`` or ``.expand_kwargs()``. It only has a meaning for ``.iterate()`` and
# ``.iterate_kwargs()``, as the number of indexed tasks that run at once, and nothing else reads it,
# so it is refused rather than accepted as a dead value.
ITERATION_CONCURRENCY_REJECTED = (
    "iteration_concurrency is only accepted by .iterate() and .iterate_kwargs(), where it sets how many "
    "iterations run at once."
)


def validate_mapping_kwargs(op: type[BaseOperator], func: ValidationSource, value: dict[str, Any]) -> None:
    # use a dict so order of args is same as code order
    unknown_args = value.copy()
    if func == "partial":
        # Accepted by partial() for .iterate() to read, and rejected by .expand(), although it is not
        # a BaseOperator parameter: see BaseOperator.__init__ for why it must not be one.
        unknown_args.pop("iteration_concurrency", None)
    for klass in op.mro():
        init = klass.__init__  # type: ignore[misc]
        try:
            param_names = init._BaseOperatorMeta__param_names
        except AttributeError:
            continue
        for name in param_names:
            value = unknown_args.pop(name, NOTSET)
            if func not in ("expand", "iterate"):
                continue
            if value is NOTSET:
                continue
            if is_mappable(value):
                continue
            type_name = type(value).__name__
            error = f"{op.__name__}.{func}() got an unexpected type {type_name!r} for keyword argument {name}"
            raise ValueError(error)
        if not unknown_args:
            return  # If we have no args left to check: stop looking at the MRO chain.

    if len(unknown_args) == 1:
        error = f"an unexpected keyword argument {unknown_args.popitem()[0]!r}"
    else:
        names = ", ".join(repr(n) for n in unknown_args)
        error = f"unexpected keyword arguments {names}"
    raise TypeError(f"{op.__name__}.{func}() got {error}")


def _is_container(obj: Any) -> bool:
    """Test if an object is a container (iterable) but not a string."""
    if isinstance(obj, Proxy):
        # Proxy of any object is considered a container because it implements __iter__
        # to forward the call to the lazily initialized object
        # Unwrap Proxy before checking __iter__ to evaluate the proxied object
        obj = obj.__wrapped__
    return hasattr(obj, "__iter__") and not isinstance(obj, str)


def _build_mapping_node(value: Any) -> Node:
    """Describe *value*, an argument of a mapped task, for the shared mapped task rules."""
    from airflow.sdk.definitions.xcom_arg import ConcatXComArg, MapXComArg, PlainXComArg, XComArg

    def find_refs(value: Any) -> Node | None:
        if isinstance(value, XComArg):
            if isinstance(value, PlainXComArg):
                return XComRef(value.operator.task_id, value.key, producer=str(value.operator))
            if isinstance(value, MapXComArg):
                return Map(cast("Ref", find_refs(value.arg)))
            args = tuple(cast("Ref", find_refs(arg)) for arg in value.args)  # type: ignore[attr-defined]
            return Concat(args) if isinstance(value, ConcatXComArg) else Zip(args)
        if isinstance(value, Mapping):
            items: Iterable[Any] = value.values()
        # A class such as a Pydantic model defines __iter__ for its instances but is not iterable itself.
        elif _is_container(value) and isinstance(value, Iterable):
            items = value
        else:
            return None
        refs = []
        for item in items:
            if (ref := find_refs(item)) is not None:
                refs.append(ref)
        return NestedRefs(tuple(refs)) if refs else None

    return find_refs(value) or Value(value)


def build_expand_node(value: Any) -> ExpandValue:
    """Describe an ``expand()`` mapping or an ``expand_kwargs()`` input for the shared mapped task rules."""
    from airflow.sdk.definitions.xcom_arg import XComArg

    if isinstance(value, Mapping):
        return {name: _build_mapping_node(item) for name, item in value.items()}
    if isinstance(value, XComArg):
        return cast("Ref", _build_mapping_node(value))
    return [
        cast("Ref", _build_mapping_node(item))
        if isinstance(item, XComArg)
        else {name: _build_mapping_node(entry) for name, entry in item.items()}
        for item in value
    ]


def ensure_xcomarg_return_value(arg: Any) -> None:
    check_return_value_keys(_build_mapping_node(arg))


def is_mappable_value(value: Any) -> TypeGuard[Collection]:
    """
    Whether a value can be used for task mapping.

    We only allow collections with guaranteed ordering, but exclude character
    sequences since that's usually not what users would expect to be mappable.

    :meta private:
    """
    if not isinstance(value, (Sequence, dict)):
        return False
    if isinstance(value, (bytearray, bytes, str)):
        return False
    return True


@attrs.define(kw_only=True, repr=False)
class OperatorPartial:
    """
    An "intermediate state" returned by ``BaseOperator.partial()``.

    This only exists at Dag-parsing time; the only intended usage is for the
    user to call ``.expand()`` on it at some point (usually in a method chain) to
    create a ``MappedOperator`` to add into the Dag.
    """

    operator_class: type[BaseOperator]
    kwargs: dict[str, Any]
    params: ParamsDict | dict

    _expand_called: bool = False  # Set when expand() is called to ease user debugging.

    def __attrs_post_init__(self):
        validate_mapping_kwargs(self.operator_class, "partial", self.kwargs)

    def __repr__(self) -> str:
        args = ", ".join(f"{k}={v!r}" for k, v in self.kwargs.items())
        return f"{self.operator_class.__name__}.partial({args})"

    def __del__(self):
        if not self._expand_called:
            try:
                task_id = repr(self.kwargs["task_id"])
            except KeyError:
                task_id = f"at {hex(id(self))}"
            warnings.warn(f"Task {task_id} was never mapped!", category=UserWarning, stacklevel=1)

    def expand(self, **mapped_kwargs: OperatorExpandArgument) -> MappedOperator:
        # Set before validating: a call that raises reports its own error, not "never mapped".
        self._expand_called = True
        if self.kwargs.get("iteration_concurrency") is not None:
            raise TypeError(ITERATION_CONCURRENCY_REJECTED)
        self._validate_expand_arguments("expand", mapped_kwargs)
        # Since the input is already checked at parse time, we can set strict
        # to False to skip the checks on execution.
        return self._expand(DictOfListsExpandInput(mapped_kwargs), strict=False)

    def expand_kwargs(self, kwargs: OperatorExpandKwargsArgument, *, strict: bool = True) -> MappedOperator:
        self._expand_called = True
        if self.kwargs.get("iteration_concurrency") is not None:
            raise TypeError(ITERATION_CONCURRENCY_REJECTED)
        self._validate_expand_kwargs_argument(kwargs)
        return self._expand(ListOfDictsExpandInput(kwargs), strict=strict)

    def _validate_expand_arguments(
        self, name: Literal["expand", "iterate"], mapped_kwargs: dict[str, OperatorExpandArgument]
    ) -> None:
        """Check the keyword arguments of ``expand()`` or ``iterate()``, which take the same input."""
        if not mapped_kwargs:
            raise TypeError(f"no arguments to {name} against")
        validate_mapping_kwargs(self.operator_class, name, mapped_kwargs)
        prevent_duplicates(self.kwargs, mapped_kwargs, fail_reason="unmappable or already specified")

    @staticmethod
    def _validate_expand_kwargs_argument(kwargs: OperatorExpandKwargsArgument) -> None:
        """Check the argument of ``expand_kwargs()`` or ``iterate_kwargs()``: a list of dicts or an XComArg."""
        from airflow.sdk.definitions.xcom_arg import XComArg

        if isinstance(kwargs, Sequence):
            for item in kwargs:
                if not isinstance(item, (XComArg, Mapping)):
                    raise TypeError(f"expected XComArg or list[dict], not {type(kwargs).__name__}")
        elif not isinstance(kwargs, XComArg):
            raise TypeError(f"expected XComArg or list[dict], not {type(kwargs).__name__}")

    def _expand(
        self,
        expand_input: ExpandInput,
        *,
        strict: bool,
        register_with_dag: bool = True,
    ) -> MappedOperator:
        from airflow.sdk import BaseSensorOperator
        from airflow.sdk.bases.skipmixin import SkipMixin

        ensure_xcomarg_return_value(expand_input.value)

        partial_kwargs = self.kwargs.copy()
        task_id = partial_kwargs.pop("task_id")
        dag = partial_kwargs.pop("dag")
        task_group = partial_kwargs.pop("task_group")
        start_date = partial_kwargs.pop("start_date", None)
        end_date = partial_kwargs.pop("end_date", None)
        start_from_trigger = (
            partial_kwargs["start_from_trigger"]
            if "start_from_trigger" in partial_kwargs
            else getattr(self.operator_class, "start_from_trigger", False)
        )
        start_trigger_args = (
            partial_kwargs["start_trigger_args"]
            if "start_trigger_args" in partial_kwargs
            else getattr(self.operator_class, "start_trigger_args", None)
        )

        try:
            operator_name = self.operator_class.custom_operator_name  # type: ignore
        except AttributeError:
            operator_name = self.operator_class.__name__

        return MappedOperator(
            operator_class=self.operator_class,
            expand_input=expand_input,
            partial_kwargs=partial_kwargs,
            task_id=task_id,
            params=self.params,
            operator_extra_links=self.operator_class.operator_extra_links,
            template_ext=self.operator_class.template_ext,
            template_fields=tuple(
                dict.fromkeys(
                    (
                        *self.operator_class.template_fields,
                        *self.operator_class.template_fields_extra,
                    )
                )
            ),
            template_fields_extra=tuple(self.operator_class.template_fields_extra),
            template_fields_renderers=self.operator_class.template_fields_renderers,
            ui_color=self.operator_class.ui_color,
            ui_fgcolor=self.operator_class.ui_fgcolor,
            # Only a class attribute set to True counts; a property cannot be evaluated without an instance.
            # A mapped task's clear target is known only once it runs, so an operator that reports one runs.
            is_empty=(
                self.operator_class.inherits_from_empty_operator is True
                and not issubclass(self.operator_class, SupportsExternalClearTarget)
            ),
            is_sensor=issubclass(self.operator_class, BaseSensorOperator),
            can_skip_downstream=issubclass(self.operator_class, SkipMixin),
            is_stub=self.operator_class.is_stub,
            task_module=self.operator_class.__module__,
            task_type=self.operator_class.__name__,
            operator_name=operator_name,
            dag=dag,
            task_group=task_group,
            start_date=start_date,
            end_date=end_date,
            disallow_kwargs_override=strict,
            # For classic operators, this points to expand_input because kwargs
            # to BaseOperator.expand() contribute to operator arguments.
            expand_input_attr="expand_input",
            # TODO: Move these to task SDK's BaseOperator and remove getattr
            start_trigger_args=start_trigger_args,
            start_from_trigger=start_from_trigger,
            register_with_dag=register_with_dag,
        )

    def iterate(self, **mapped_kwargs: OperatorExpandArgument) -> IterableOperator:
        """
        Iterate the operator over ``mapped_kwargs`` inside a single task instance.

        The counterpart of :meth:`expand` for Iterable Tasks: the same inputs, but processed by one
        :class:`~airflow.sdk.definitions.iterableoperator.IterableOperator` instead of one task
        instance per item.
        """
        self._expand_called = True
        self._validate_expand_arguments("iterate", mapped_kwargs)
        # Since the input is already checked at parse time, we can set strict
        # to False to skip the checks on execution.
        return self._iterate(DictOfListsExpandInput(mapped_kwargs), strict=False)

    def iterate_kwargs(
        self, kwargs: OperatorExpandKwargsArgument, *, strict: bool = True
    ) -> IterableOperator:
        """Iterate the operator over a list of dicts or an XComArg; see :meth:`iterate`."""
        self._expand_called = True
        self._validate_expand_kwargs_argument(kwargs)
        return self._iterate(ListOfDictsExpandInput(kwargs), strict=strict)

    def _iterate(self, expand_input: ExpandInput, *, strict: bool) -> IterableOperator:
        # Imported here: iterableoperator imports this module.
        from airflow.sdk.definitions.iterableoperator import IterableOperator

        # The MappedOperator only drives the iteration in memory: it is never registered with the
        # DAG, the IterableOperator is the single real task.
        operator = self._expand(expand_input, strict=strict, register_with_dag=False)
        return IterableOperator(operator=operator, expand_input=expand_input)


@attrs.define(
    kw_only=True,
    # Disable custom __getstate__ and __setstate__ generation since it interacts
    # badly with Airflow's Dag serialization and pickling. When a mapped task is
    # deserialized, subclasses are coerced into MappedOperator, but when it goes
    # through Dag pickling, all attributes defined in the subclasses are dropped
    # by attrs's custom state management. Since attrs does not do anything too
    # special here (the logic is only important for slots=True), we use Python's
    # built-in implementation, which works (as proven by good old BaseOperator).
    getstate_setstate=False,
)
class MappedOperator(AbstractOperator):
    """Object representing a mapped operator in a Dag."""

    operator_class: type[BaseOperator]

    _is_mapped: bool = attrs.field(init=False, default=True)

    expand_input: ExpandInput
    partial_kwargs: dict[str, Any]

    # Needed for serialization.
    task_id: str
    params: ParamsDict | dict
    operator_extra_links: Collection[BaseOperatorLink]
    template_ext: Sequence[str]
    template_fields: Collection[str]
    template_fields_extra: Sequence[str]
    template_fields_renderers: dict[str, str]
    ui_color: str
    ui_fgcolor: str
    _is_empty: bool = attrs.field(alias="is_empty")
    _can_skip_downstream: bool = attrs.field(alias="can_skip_downstream")
    _is_sensor: bool = attrs.field(alias="is_sensor", default=False)
    is_stub: bool = False
    _task_module: str
    task_type: str
    _operator_name: str
    start_trigger_args: StartTriggerArgs | None
    start_from_trigger: bool
    _needs_expansion: bool = True
    returns_dag_result: bool = False

    dag: DAG | None
    task_group: TaskGroup | None
    start_date: pendulum.DateTime | None
    end_date: pendulum.DateTime | None
    upstream_task_ids: set[str] = attrs.field(factory=set, init=False)
    downstream_task_ids: set[str] = attrs.field(factory=set, init=False)
    _register_with_dag: bool = attrs.field(alias="register_with_dag", default=True)

    _disallow_kwargs_override: bool
    """Whether execution fails if ``expand_input`` has duplicates to ``partial_kwargs``.

    If *False*, values from ``expand_input`` under duplicate keys override those
    under corresponding keys in ``partial_kwargs``.
    """

    _expand_input_attr: str
    """Where to get kwargs to calculate expansion length against.

    This should be a name to call ``getattr()`` on.
    """

    def __hash__(self):
        return id(self)

    def __repr__(self):
        return f"<Mapped({self.task_type}): {self.task_id}>"

    def __attrs_post_init__(self):
        # When _register_with_dag is False (i.e. IterableOperator), we intentionally
        # skip the *entire* body — not just XComArg.apply_upstream_relationship.
        # IterableOperator creates in-memory MappedOperator instances solely to drive task
        # iteration; they must NOT be registered with the Dag or task group because Airflow
        # treats the IterableOperator itself as the single real task instance in the DB.
        # Calling dag.add_task() or task_group.add() here would raise duplicate-task errors.
        if self._register_with_dag:
            from airflow.sdk.definitions.xcom_arg import XComArg

            if self.get_closest_mapped_task_group() is not None:
                raise NotImplementedError("operator expansion in an expanded task group is not yet supported")

            if self.task_group:
                self.task_group.add(self)
            if self.dag:
                self.dag.add_task(self)
            XComArg.apply_upstream_relationship(self, self._get_specified_expand_input().value)
            for k, v in self.partial_kwargs.items():
                if k in self.template_fields:
                    XComArg.apply_upstream_relationship(self, v)

    @methodtools.lru_cache(maxsize=None)
    @classmethod
    def get_serialized_fields(cls):
        # Not using 'cls' here since we only want to serialize base fields.
        return frozenset(attrs.fields_dict(MappedOperator)) - {
            "_is_empty",
            "_can_skip_downstream",
            "_register_with_dag",
            "dag",
            "deps",
            "expand_input",  # This is needed to be able to accept XComArg.
            "task_group",
            "upstream_task_ids",
            "_is_setup",
            "_is_teardown",
            "_on_failure_fail_dagrun",
            "operator_class",
            "_needs_expansion",
            "partial_kwargs",
            "operator_extra_links",
            "is_stub",
        }

    @property
    def operator_name(self) -> str:
        return self._operator_name

    @property
    def roots(self) -> Sequence[AbstractOperator]:
        """Implementing DAGNode."""
        return [self]

    @property
    def leaves(self) -> Sequence[AbstractOperator]:
        """Implementing DAGNode."""
        return [self]

    @property
    def task_display_name(self) -> str:
        return self.partial_kwargs.get("task_display_name") or self.task_id

    @property
    def task_id_without_group_prefix(self) -> str:
        """
        The task id without its task group's prefix.

        ``partial()`` already gave this operator the prefixed id, and ``BaseOperator.__init__`` prefixes
        the id it gets once more, so an IterableOperator wrapping this operator is handed this one to
        keep the two equal. The same rule as ``label``, which returns the display name when there is one.
        """
        task_group = self.task_group
        if task_group and task_group.node_id and task_group.prefix_group_id:
            return self.task_id[len(task_group.node_id) + 1 :]
        return self.task_id

    @property
    def owner(self) -> str:
        return self.partial_kwargs.get("owner", DEFAULT_OWNER)

    @owner.setter
    def owner(self, value: str) -> None:
        self.partial_kwargs["owner"] = value

    @property
    def email(self) -> None | str | Iterable[str]:
        return self.partial_kwargs.get("email")

    @property
    def email_on_failure(self) -> bool:
        return self.partial_kwargs.get("email_on_failure", True)

    @property
    def email_on_retry(self) -> bool:
        return self.partial_kwargs.get("email_on_retry", True)

    @property
    def map_index_template(self) -> None | str:
        return self.partial_kwargs.get("map_index_template")

    @map_index_template.setter
    def map_index_template(self, value: str | None) -> None:
        self.partial_kwargs["map_index_template"] = value

    @property
    def trigger_rule(self) -> TriggerRule:
        return self.partial_kwargs.get("trigger_rule", DEFAULT_TRIGGER_RULE)

    @trigger_rule.setter
    def trigger_rule(self, value):
        self.partial_kwargs["trigger_rule"] = value

    @property
    def is_setup(self) -> bool:
        return bool(self.partial_kwargs.get("is_setup"))

    @is_setup.setter
    def is_setup(self, value: bool) -> None:
        self.partial_kwargs["is_setup"] = value

    @property
    def is_teardown(self) -> bool:
        return bool(self.partial_kwargs.get("is_teardown"))

    @is_teardown.setter
    def is_teardown(self, value: bool) -> None:
        self.partial_kwargs["is_teardown"] = value

    @property
    def depends_on_past(self) -> bool:
        return bool(self.partial_kwargs.get("depends_on_past"))

    @depends_on_past.setter
    def depends_on_past(self, value: bool) -> None:
        self.partial_kwargs["depends_on_past"] = value

    @property
    def ignore_first_depends_on_past(self) -> bool:
        value = self.partial_kwargs.get("ignore_first_depends_on_past", DEFAULT_IGNORE_FIRST_DEPENDS_ON_PAST)
        return bool(value)

    @ignore_first_depends_on_past.setter
    def ignore_first_depends_on_past(self, value: bool) -> None:
        self.partial_kwargs["ignore_first_depends_on_past"] = value

    @property
    def wait_for_past_depends_before_skipping(self) -> bool:
        value = self.partial_kwargs.get(
            "wait_for_past_depends_before_skipping", DEFAULT_WAIT_FOR_PAST_DEPENDS_BEFORE_SKIPPING
        )
        return bool(value)

    @wait_for_past_depends_before_skipping.setter
    def wait_for_past_depends_before_skipping(self, value: bool) -> None:
        self.partial_kwargs["wait_for_past_depends_before_skipping"] = value

    @property
    def wait_for_downstream(self) -> bool:
        return bool(self.partial_kwargs.get("wait_for_downstream"))

    @wait_for_downstream.setter
    def wait_for_downstream(self, value: bool) -> None:
        self.partial_kwargs["wait_for_downstream"] = value

    @property
    def retries(self) -> int:
        return self.partial_kwargs.get("retries", DEFAULT_RETRIES)

    @retries.setter
    def retries(self, value: int) -> None:
        self.partial_kwargs["retries"] = value

    @property
    def queue(self) -> str:
        return self.partial_kwargs.get("queue", DEFAULT_QUEUE)

    @queue.setter
    def queue(self, value: str) -> None:
        self.partial_kwargs["queue"] = value

    @property
    def pool(self) -> str:
        return self.partial_kwargs.get("pool", DEFAULT_POOL_NAME)

    @pool.setter
    def pool(self, value: str) -> None:
        self.partial_kwargs["pool"] = value

    @property
    def pool_slots(self) -> int:
        return self.partial_kwargs.get("pool_slots", DEFAULT_POOL_SLOTS)

    @pool_slots.setter
    def pool_slots(self, value: int) -> None:
        self.partial_kwargs["pool_slots"] = value

    @property
    def execution_timeout(self) -> datetime.timedelta | None:
        return self.partial_kwargs.get("execution_timeout")

    @execution_timeout.setter
    def execution_timeout(self, value: datetime.timedelta | None) -> None:
        self.partial_kwargs["execution_timeout"] = value

    @property
    def max_retry_delay(self) -> datetime.timedelta | None:
        return self.partial_kwargs.get("max_retry_delay")

    @max_retry_delay.setter
    def max_retry_delay(self, value: datetime.timedelta | None) -> None:
        self.partial_kwargs["max_retry_delay"] = value

    @property
    def retry_delay(self) -> datetime.timedelta:
        return self.partial_kwargs.get("retry_delay", DEFAULT_RETRY_DELAY)

    @retry_delay.setter
    def retry_delay(self, value: datetime.timedelta) -> None:
        self.partial_kwargs["retry_delay"] = value

    @property
    def retry_exponential_backoff(self) -> float:
        value = self.partial_kwargs.get("retry_exponential_backoff", 0)
        if value is True:
            return 2.0
        if value is False:
            return 0.0
        return float(value)

    @retry_exponential_backoff.setter
    def retry_exponential_backoff(self, value: float) -> None:
        self.partial_kwargs["retry_exponential_backoff"] = value

    @property
    def retry_policy(self) -> RetryPolicy | None:
        return self.partial_kwargs.get("retry_policy")

    @retry_policy.setter
    def retry_policy(self, value: RetryPolicy | None) -> None:
        self.partial_kwargs["retry_policy"] = value

    @property
    def priority_weight(self) -> int:
        return self.partial_kwargs.get("priority_weight", DEFAULT_PRIORITY_WEIGHT)

    @priority_weight.setter
    def priority_weight(self, value: int) -> None:
        self.partial_kwargs["priority_weight"] = value

    @property
    def weight_rule(self) -> WeightRuleParam:
        return self.partial_kwargs.get("weight_rule", DEFAULT_WEIGHT_RULE)

    @weight_rule.setter
    def weight_rule(self, value: WeightRuleParam) -> None:
        self.partial_kwargs["weight_rule"] = value

    @property
    def max_active_tis_per_dag(self) -> int | None:
        return self.partial_kwargs.get("max_active_tis_per_dag")

    @max_active_tis_per_dag.setter
    def max_active_tis_per_dag(self, value: int | None) -> None:
        self.partial_kwargs["max_active_tis_per_dag"] = value

    @property
    def max_active_tis_per_dagrun(self) -> int | None:
        return self.partial_kwargs.get("max_active_tis_per_dagrun")

    @max_active_tis_per_dagrun.setter
    def max_active_tis_per_dagrun(self, value: int | None) -> None:
        self.partial_kwargs["max_active_tis_per_dagrun"] = value

    @property
    def resources(self) -> Resources | None:
        return self.partial_kwargs.get("resources")

    @property
    def on_execute_callback(self) -> TaskStateChangeCallbackAttrType:
        return self.partial_kwargs.get("on_execute_callback") or []

    @on_execute_callback.setter
    def on_execute_callback(self, value: TaskStateChangeCallbackAttrType) -> None:
        self.partial_kwargs["on_execute_callback"] = value or []

    @property
    def on_failure_callback(self) -> TaskStateChangeCallbackAttrType:
        return self.partial_kwargs.get("on_failure_callback") or []

    @on_failure_callback.setter
    def on_failure_callback(self, value: TaskStateChangeCallbackAttrType) -> None:
        self.partial_kwargs["on_failure_callback"] = value or []

    @property
    def on_retry_callback(self) -> TaskStateChangeCallbackAttrType:
        return self.partial_kwargs.get("on_retry_callback") or []

    @on_retry_callback.setter
    def on_retry_callback(self, value: TaskStateChangeCallbackAttrType) -> None:
        self.partial_kwargs["on_retry_callback"] = value or []

    @property
    def on_success_callback(self) -> TaskStateChangeCallbackAttrType:
        return self.partial_kwargs.get("on_success_callback") or []

    @on_success_callback.setter
    def on_success_callback(self, value: TaskStateChangeCallbackAttrType) -> None:
        self.partial_kwargs["on_success_callback"] = value or []

    @property
    def on_skipped_callback(self) -> TaskStateChangeCallbackAttrType:
        return self.partial_kwargs.get("on_skipped_callback") or []

    @on_skipped_callback.setter
    def on_skipped_callback(self, value: TaskStateChangeCallbackAttrType) -> None:
        self.partial_kwargs["on_skipped_callback"] = value or []

    @property
    def has_on_execute_callback(self) -> bool:
        return bool(self.on_execute_callback)

    @property
    def has_on_failure_callback(self) -> bool:
        return bool(self.on_failure_callback)

    @property
    def has_on_retry_callback(self) -> bool:
        return bool(self.on_retry_callback)

    @property
    def has_on_success_callback(self) -> bool:
        return bool(self.on_success_callback)

    @property
    def has_on_skipped_callback(self) -> bool:
        return bool(self.on_skipped_callback)

    @property
    def has_retry_policy(self) -> bool:
        return bool(self.retry_policy)

    @property
    def run_as_user(self) -> str | None:
        return self.partial_kwargs.get("run_as_user")

    @property
    def executor(self) -> str | None:
        return self.partial_kwargs.get("executor", DEFAULT_EXECUTOR)

    @property
    def executor_config(self) -> dict:
        return self.partial_kwargs.get("executor_config", {})

    @property
    def inlets(self) -> list[Any]:
        return self.partial_kwargs.get("inlets", [])

    @inlets.setter
    def inlets(self, value: list[Any]) -> None:
        self.partial_kwargs["inlets"] = value

    @property
    def outlets(self) -> list[Any]:
        return self.partial_kwargs.get("outlets", [])

    @outlets.setter
    def outlets(self, value: list[Any]) -> None:
        self.partial_kwargs["outlets"] = value

    @property
    def doc(self) -> str | None:
        return self.partial_kwargs.get("doc")

    @property
    def doc_md(self) -> str | None:
        return self.partial_kwargs.get("doc_md")

    @property
    def doc_json(self) -> str | None:
        return self.partial_kwargs.get("doc_json")

    @property
    def doc_yaml(self) -> str | None:
        return self.partial_kwargs.get("doc_yaml")

    @property
    def doc_rst(self) -> str | None:
        return self.partial_kwargs.get("doc_rst")

    @property
    def allow_nested_operators(self) -> bool:
        return bool(self.partial_kwargs.get("allow_nested_operators"))

    @property
    def render_template_as_native_obj(self) -> bool | None:
        return self.partial_kwargs.get("render_template_as_native_obj")

    @render_template_as_native_obj.setter
    def render_template_as_native_obj(self, value: bool | None) -> None:
        self.partial_kwargs["render_template_as_native_obj"] = value

    def get_dag(self) -> DAG | None:
        """Implement Operator."""
        return self.dag

    @property
    def output(self) -> XComArg:
        """Return reference to XCom pushed by current operator."""
        from airflow.sdk.definitions.xcom_arg import XComArg

        return XComArg(operator=self)

    def serialize_for_task_group(self) -> tuple[DagAttributeTypes, Any]:
        """Implement DAGNode."""
        return DagAttributeTypes.OP, self.task_id

    def _expand_mapped_kwargs(self, context: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
        """
        Get the kwargs to create the unmapped operator.

        This exists because taskflow operators expand against op_kwargs, not the
        entire operator kwargs dict.

        :return: The mapped kwargs, and the items among them whose values are
            already resolved and must not render.
        """
        return self._get_specified_expand_input().resolve(context)

    def _get_unmap_kwargs(self, mapped_kwargs: Mapping[str, Any], *, strict: bool) -> dict[str, Any]:
        """
        Get init kwargs to unmap the underlying operator class.

        :param mapped_kwargs: The dict returned by ``_expand_mapped_kwargs``.
        """
        if strict:
            prevent_duplicates(
                self.partial_kwargs,
                mapped_kwargs,
                fail_reason="unmappable or already specified",
            )

        # If params appears in the mapped kwargs, we need to merge it into the
        # partial params, overriding existing keys.
        params = copy.copy(self.params)
        with contextlib.suppress(KeyError):
            params.update(mapped_kwargs["params"])

        # Ordering is significant; mapped kwargs should override partial ones,
        # and the specially handled params should be respected.
        return {
            "task_id": self.task_id,
            "dag": self.dag,
            "task_group": self.task_group,
            "start_date": self.start_date,
            "end_date": self.end_date,
            **self.partial_kwargs,
            **mapped_kwargs,
            "params": params,
        }

    def unmap(self, resolve: Mapping[str, Any]) -> BaseOperator:
        """
        Get the "normal" Operator after applying the current mapping.

        :meta private:
        """
        kwargs = self._get_unmap_kwargs(resolve, strict=self._disallow_kwargs_override)
        is_setup = kwargs.pop("is_setup", False)
        is_teardown = kwargs.pop("is_teardown", False)
        on_failure_fail_dagrun = kwargs.pop("on_failure_fail_dagrun", False)
        # iteration_concurrency is iterable-task metadata (the indexed task worker count), not an operator
        # init argument.
        kwargs.pop("iteration_concurrency", None)
        kwargs["task_id"] = self.task_id
        op = self.operator_class(**kwargs, _airflow_from_mapped=True)
        op.is_setup = is_setup
        op.is_teardown = is_teardown
        op.on_failure_fail_dagrun = on_failure_fail_dagrun
        op.returns_dag_result = self.returns_dag_result
        # Only when changed on the mapped operator: __init__ may set its own.
        if self.template_ext != self.operator_class.template_ext:
            op.template_ext = self.template_ext
        if self.template_fields != self.operator_class.template_fields:
            op.template_fields = self.template_fields
        op.downstream_task_ids = self.downstream_task_ids
        op.upstream_task_ids = self.upstream_task_ids
        return op

    def _get_specified_expand_input(self) -> ExpandInput:
        """Input received from the expand call on the operator."""
        return getattr(self, self._expand_input_attr)

    def deserialization_allowed_values(self) -> list[Any]:
        """
        Return the values of the fields the operator class names in ``deserialization_allowed_class_fields``.

        Read from the partial kwargs: a mapped operator is not expanded yet, so the operator class's
        ``__init__`` that would set them has not run.
        """
        fields = getattr(self.operator_class, "deserialization_allowed_class_fields", ())
        return [self.partial_kwargs.get(field) for field in fields]

    def prepare_for_execution(self) -> MappedOperator:
        # Since a mapped operator cannot be used for execution, and an unmapped
        # BaseOperator needs to be created later (see render_template_fields),
        # we don't need to create a copy of the MappedOperator here.
        return self

    # TODO (GH-52141): Do we need this in the SDK?
    def iter_mapped_dependencies(self) -> Iterator[AbstractOperator]:
        """Upstream dependencies that provide XComs used by this task for task mapping."""
        from airflow.sdk.definitions.xcom_arg import XComArg

        for operator, _ in XComArg.iter_xcom_references(self._get_specified_expand_input()):
            yield operator

    def iter_expansion_sources(self) -> Iterator[AbstractOperator]:
        return self.iter_mapped_dependencies()

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """
        Template all attributes listed in *self.template_fields*.

        This updates *context* to reference the map-expanded task and relevant
        information, without modifying the mapped operator. The expanded task
        in *context* is then rendered in-place.

        :param context: Context dict with values to apply on content.
        :param jinja_env: Jinja environment to use for rendering.
        """
        from airflow.sdk.execution_time.context import context_update_for_unmapped

        if not jinja_env:
            jinja_env = self.get_template_env()

        mapped_kwargs, resolved_kwargs = self._expand_mapped_kwargs(context)
        unmapped_task = self.unmap(mapped_kwargs)
        context_update_for_unmapped(context, unmapped_task)

        self._render_unmapped_template_fields(
            unmapped_task,
            resolved_kwargs=resolved_kwargs,
            context=context,
            jinja_env=jinja_env,
        )

    def _render_unmapped_template_fields(
        self,
        unmapped_task: BaseOperator,
        *,
        resolved_kwargs: Mapping[str, Any],
        context: Context,
        jinja_env: jinja2.Environment,
    ) -> None:
        """
        Render the template fields of the task returned by ``unmap()``.

        :param resolved_kwargs: Items returned by ``_expand_mapped_kwargs``
            whose values must not render.
        """
        # A field still holding its resolved value is skipped, even if a partial
        # value holds the same object: equal constants in a Dag file are one object.
        resolved_fields = {f for f, v in resolved_kwargs.items() if getattr(unmapped_task, f, None) is v}
        # Others are skipped by identity, for an argument stored under another
        # name, unless a partial value holds the same object.
        partial_oids = {id(v) for v in self.partial_kwargs.values()}
        seen_oids = {id(v) for v in resolved_kwargs.values()} - partial_oids
        # Rendered through the unmapped task in one call for all fields, since
        # operators override _do_render_template_fields expecting that.
        unmapped_task._do_render_template_fields(
            parent=unmapped_task,
            template_fields=[f for f in self.template_fields if f not in resolved_fields],
            context=context,
            jinja_env=jinja_env,
            seen_oids=seen_oids,
        )

    def expand_start_trigger_args(self, *, context: Context) -> StartTriggerArgs | None:
        """
        Get the kwargs to create the unmapped start_trigger_args.

        This method is for allowing mapped operator to start execution from triggerer.
        """
        from airflow.triggers.base import StartTriggerArgs

        if not self.start_trigger_args:
            return None

        mapped_kwargs, _ = self._expand_mapped_kwargs(context)
        if self._disallow_kwargs_override:
            prevent_duplicates(
                self.partial_kwargs,
                mapped_kwargs,
                fail_reason="unmappable or already specified",
            )

        # Ordering is significant; mapped kwargs should override partial ones.
        trigger_kwargs = mapped_kwargs.get(
            "trigger_kwargs",
            self.partial_kwargs.get("trigger_kwargs", self.start_trigger_args.trigger_kwargs),
        )
        next_kwargs = mapped_kwargs.get(
            "next_kwargs",
            self.partial_kwargs.get("next_kwargs", self.start_trigger_args.next_kwargs),
        )
        timeout = mapped_kwargs.get(
            "trigger_timeout", self.partial_kwargs.get("trigger_timeout", self.start_trigger_args.timeout)
        )
        return StartTriggerArgs(
            trigger_cls=self.start_trigger_args.trigger_cls,
            trigger_kwargs=trigger_kwargs,
            next_method=self.start_trigger_args.next_method,
            next_kwargs=next_kwargs,
            timeout=timeout,
        )
