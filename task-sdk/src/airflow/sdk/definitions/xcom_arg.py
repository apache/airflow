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

import asyncio
import contextlib
import inspect
import itertools
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, overload

import attrs

from airflow.sdk import TriggerRule
from airflow.sdk.bases.xcom import FlattenedChunks
from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
from airflow.sdk.definitions._internal.expandinput import Source
from airflow.sdk.definitions._internal.loop import is_loop_task_read_from_outside
from airflow.sdk.definitions._internal.mixins import DependencyMixin, ResolveMixin
from airflow.sdk.definitions._internal.setup_teardown import SetupTeardownContext
from airflow.sdk.definitions._internal.templater import LiteralValue
from airflow.sdk.definitions._internal.types import NOTSET, is_arg_set
from airflow.sdk.exceptions import AirflowException, XComNotFound
from airflow.sdk.execution_time.executor import raise_stop_iteration_as_runtime_error
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.xcom import BaseXCom

if TYPE_CHECKING:
    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.definitions.edges import EdgeModifier
    from airflow.sdk.types import Operator

# Callable objects contained by MapXComArg. We only accept callables from
# the user, but deserialize them into strings in a serialized XComArg for
# safety (those callables are arbitrary user code).
MapCallables = Sequence[Callable[[Any], Any]]


class XComArg(ResolveMixin, DependencyMixin):
    """
    Reference to an XCom value pushed from another operator.

    The implementation supports::

        xcomarg >> op
        xcomarg << op
        op >> xcomarg  # By BaseOperator code
        op << xcomarg  # By BaseOperator code

    **Example**: The moment you get a result from any operator (decorated or regular) you can ::

        any_op = AnyOperator()
        xcomarg = XComArg(any_op)
        # or equivalently
        xcomarg = any_op.output
        my_op = MyOperator()
        my_op >> xcomarg

    This object can be used in legacy Operators via Jinja.

    **Example**: You can make this result to be part of any generated string::

        any_op = AnyOperator()
        xcomarg = any_op.output
        op1 = MyOperator(my_text_message=f"the value is {xcomarg}")
        op2 = MyOperator(my_text_message=f"the value is {xcomarg['topic']}")

    :param operator: Operator instance to which the XComArg references.
    :param key: Key used to pull the XCom value. Defaults to *XCOM_RETURN_KEY*,
        i.e. the referenced operator's return value.

    **Subclassing.** A subclass has to implement :meth:`iter_references` and :meth:`resolve`. The
    one other method an iterated task (``.iterate()``) uses, :meth:`aresolve`, has a working
    default built on those two: it runs ``resolve`` in a worker thread. Override it only to do
    better, as the built-in subclasses do by pulling through ``ti.axcom_pull`` directly.
    """

    @overload
    def __new__(cls: type[XComArg], operator: Operator, key: str = BaseXCom.XCOM_RETURN_KEY) -> XComArg:
        """Execute when the user writes ``XComArg(...)`` directly."""

    @overload
    def __new__(cls: type[XComArg]) -> XComArg:
        """Execute by Python internals from subclasses."""

    def __new__(cls, *args, **kwargs) -> XComArg:
        if cls is XComArg:
            return PlainXComArg(*args, **kwargs)
        return super().__new__(cls)

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        raise NotImplementedError()

    @staticmethod
    def iter_xcom_references(arg: Any) -> Iterator[tuple[Operator, str]]:
        """
        Return XCom references in an arbitrary value.

        Recursively traverse ``arg`` and look for XComArg instances in any
        collection objects, and instances with ``template_fields`` set.
        """
        if isinstance(arg, ResolveMixin):
            yield from arg.iter_references()
        elif isinstance(arg, (tuple, set, list)):
            for elem in arg:
                yield from XComArg.iter_xcom_references(elem)
        elif isinstance(arg, dict):
            for elem in arg.values():
                yield from XComArg.iter_xcom_references(elem)
        elif isinstance(arg, AbstractOperator):
            for attr in arg.template_fields:
                yield from XComArg.iter_xcom_references(getattr(arg, attr))

    @staticmethod
    def apply_upstream_relationship(op: DependencyMixin, arg: Any):
        """
        Set dependency for XComArgs.

        This looks for XComArg objects in ``arg`` "deeply" (looking inside
        collections objects and classes decorated with ``template_fields``), and
        sets the relationship to ``op`` on any found.
        """
        for operator, _ in XComArg.iter_xcom_references(arg):
            op.set_upstream(operator)

    @property
    def roots(self) -> list[Operator]:
        """Required by DependencyMixin."""
        return [op for op, _ in self.iter_references()]

    @property
    def leaves(self) -> list[Operator]:
        """Required by DependencyMixin."""
        return [op for op, _ in self.iter_references()]

    def set_upstream(
        self,
        task_or_task_list: DependencyMixin | Sequence[DependencyMixin],
        edge_modifier: EdgeModifier | None = None,
    ):
        """Proxy to underlying operator set_upstream method. Required by DependencyMixin."""
        for operator, _ in self.iter_references():
            operator.set_upstream(task_or_task_list, edge_modifier)

    def set_downstream(
        self,
        task_or_task_list: DependencyMixin | Sequence[DependencyMixin],
        edge_modifier: EdgeModifier | None = None,
    ):
        """Proxy to underlying operator set_downstream method. Required by DependencyMixin."""
        for operator, _ in self.iter_references():
            operator.set_downstream(task_or_task_list, edge_modifier)

    def _serialize(self) -> dict[str, Any]:
        """
        Serialize an XComArg.

        The implementation should be the inverse function to ``deserialize``,
        returning a data dict converted from this XComArg derivative. DAG
        serialization does not call this directly, but ``serialize_xcom_arg``
        instead, which adds additional information to dispatch deserialization
        to the correct class.
        """
        raise NotImplementedError()

    def map(self, f: Callable[[Any], Any]) -> MapXComArg:
        return MapXComArg(self, [f])

    def zip(self, *others: XComArg, fillvalue: Any = NOTSET) -> ZipXComArg:
        return ZipXComArg([self, *others], fillvalue=fillvalue)

    def concat(self, *others: XComArg) -> ConcatXComArg:
        return ConcatXComArg([self, *others])

    def flatten(self, depth: int = 1) -> FlattenXComArg:
        """
        Read the value as one sequence of its items, ``depth`` levels expanded, one by default.

        Calls chain, each expanding one level more: ``.flatten(depth=2)`` is
        ``.flatten().flatten()``, one :class:`FlattenXComArg` per level.
        """
        if depth < 1:
            raise ValueError(f"depth must be at least 1, got {depth}")
        flattened = FlattenXComArg(self)
        for _ in range(depth - 1):
            flattened = FlattenXComArg(flattened)
        return flattened

    def resolve(self, context: Mapping[str, Any]) -> Any:
        raise NotImplementedError()

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        """
        Async twin of :meth:`resolve`, for callers running on the task's event loop.

        The default runs :meth:`resolve` in a worker thread, so any subclass that implements
        ``resolve`` works on the iterated path unchanged: a blocking supervisor call made from that
        thread waits its turn while the loop keeps serving the other indexed tasks, where the same call
        on the loop thread would hold them all up for its round trip (see
        ``AsyncAwareExecutor.imap_unordered``). The built-in subclasses override this to pull
        through ``ti.axcom_pull`` directly and skip the thread hand-off.
        """
        return await asyncio.to_thread(self.resolve, context)

    def __enter__(self):
        if not self.operator.is_setup and not self.operator.is_teardown:
            raise AirflowException("Only setup/teardown tasks can be used as context managers.")
        SetupTeardownContext.push_setup_teardown_task(self.operator)
        return SetupTeardownContext

    def __exit__(self, exc_type, exc_val, exc_tb):
        SetupTeardownContext.set_work_task_roots_and_leaves()


@attrs.define
class PlainXComArg(XComArg):
    """
    Reference to one single XCom without any additional semantics.

    This class should not be accessed directly, but only through XComArg. The
    class inheritance chain and ``__new__`` is implemented in this slightly
    convoluted way because we want to

    a. Allow the user to continue using XComArg directly for the simple
       semantics (see documentation of the base class for details).
    b. Make ``isinstance(thing, XComArg)`` be able to detect all kinds of XCom
       references.
    c. Not allow many properties of PlainXComArg (including ``__getitem__`` and
       ``__str__``) to exist on other kinds of XComArg implementations since
       they don't make sense.

    :meta private:
    """

    operator: Operator
    key: str = BaseXCom.XCOM_RETURN_KEY

    def __getitem__(self, item: str) -> XComArg:
        """Implement xcomresult['some_result_key']."""
        if not isinstance(item, str):
            raise ValueError(f"XComArg only supports str lookup, received {type(item).__name__}")
        return PlainXComArg(operator=self.operator, key=item)

    def __iter__(self):
        """
        Override iterable protocol to raise error explicitly.

        The default ``__iter__`` implementation in Python calls ``__getitem__``
        with 0, 1, 2, etc. until it hits an ``IndexError``. This does not work
        well with our custom ``__getitem__`` implementation, and results in poor
        Dag-writing experience since a misplaced ``*`` expansion would create an
        infinite loop consuming the entire Dag parser.

        This override catches the error eagerly, so an incorrectly implemented
        Dag fails fast and avoids wasting resources on nonsensical iterating.
        """
        raise TypeError("'XComArg' object is not iterable")

    def __repr__(self) -> str:
        if self.key == BaseXCom.XCOM_RETURN_KEY:
            return f"XComArg({self.operator!r})"
        return f"XComArg({self.operator!r}, {self.key!r})"

    def __str__(self) -> str:
        """
        Backward compatibility for old-style jinja used in Airflow Operators.

        **Example**: to use XComArg at BashOperator::

            BashOperator(cmd=f"... {xcomarg} ...")

        :return:
        """
        xcom_pull_kwargs = [
            f"task_ids='{self.operator.task_id}'",
            f"dag_id='{self.operator.dag_id}'",
        ]
        if self.key is not None:
            xcom_pull_kwargs.append(f"key='{self.key}'")

        xcom_pull_str = ", ".join(xcom_pull_kwargs)
        # {{{{ are required for escape {{ in f-string
        xcom_pull = f"{{{{ task_instance.xcom_pull({xcom_pull_str}) }}}}"
        return xcom_pull

    def _serialize(self) -> dict[str, Any]:
        return {"task_id": self.operator.task_id, "key": self.key}

    @property
    def is_setup(self) -> bool:
        return self.operator.is_setup

    @is_setup.setter
    def is_setup(self, val: bool):
        self.operator.is_setup = val

    @property
    def is_teardown(self) -> bool:
        return self.operator.is_teardown

    @is_teardown.setter
    def is_teardown(self, val: bool):
        self.operator.is_teardown = val

    @property
    def on_failure_fail_dagrun(self) -> bool:
        return self.operator.on_failure_fail_dagrun

    @on_failure_fail_dagrun.setter
    def on_failure_fail_dagrun(self, val: bool):
        self.operator.on_failure_fail_dagrun = val

    def as_setup(self) -> DependencyMixin:
        for operator, _ in self.iter_references():
            operator.is_setup = True
        return self

    def as_teardown(
        self,
        *,
        setups: BaseOperator | Iterable[BaseOperator] | None = None,
        on_failure_fail_dagrun: bool | None = None,
    ):
        for operator, _ in self.iter_references():
            operator.is_teardown = True
            operator.trigger_rule = TriggerRule.ALL_DONE_SETUP_SUCCESS
            if on_failure_fail_dagrun is not None:
                operator.on_failure_fail_dagrun = on_failure_fail_dagrun
            if setups is not None:
                setups = [setups] if isinstance(setups, DependencyMixin) else setups
                for s in setups:
                    s.is_setup = True
                    s >> operator
        return self

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        yield self.operator, self.key

    def map(self, f: Callable[[Any], Any]) -> MapXComArg:
        if self.key != BaseXCom.XCOM_RETURN_KEY:
            raise ValueError("cannot map against non-return XCom")
        return super().map(f)

    def zip(self, *others: XComArg, fillvalue: Any = NOTSET) -> ZipXComArg:
        if self.key != BaseXCom.XCOM_RETURN_KEY:
            raise ValueError("cannot map against non-return XCom")
        return super().zip(*others, fillvalue=fillvalue)

    def concat(self, *others: XComArg) -> ConcatXComArg:
        if self.key != BaseXCom.XCOM_RETURN_KEY:
            raise ValueError("cannot concatenate non-return XCom")
        return super().concat(*others)

    def flatten(self, depth: int = 1) -> FlattenXComArg:
        if self.key != BaseXCom.XCOM_RETURN_KEY:
            raise ValueError("cannot flatten non-return XCom")
        return super().flatten(depth)

    def resolve(self, context: Mapping[str, Any]) -> Any:
        ti = context["ti"]
        map_indexes = self._resolve_map_indexes(ti)
        if isinstance(map_indexes, LazyXComSequence):
            return map_indexes
        result = ti.xcom_pull(
            task_ids=self.operator.task_id,
            key=self.key,
            default=NOTSET,
            map_indexes=map_indexes,
        )
        return self._check_pulled(ti, result)

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        ti = context["ti"]
        # Computing the map indexes may count upstream task instances through a synchronous
        # supervisor call, so keep it off the loop thread.
        map_indexes = await asyncio.to_thread(self._resolve_map_indexes, ti)
        if isinstance(map_indexes, LazyXComSequence):
            return map_indexes
        result = await ti.axcom_pull(
            task_ids=self.operator.task_id,
            key=self.key,
            default=NOTSET,
            map_indexes=map_indexes,
        )
        return self._check_pulled(ti, result)

    def _resolve_map_indexes(self, ti: Any) -> LazyXComSequence | int | range:
        """
        Return the upstream map indexes to pull, or a lazy sequence over the whole mapped upstream.

        A ``LazyXComSequence`` is returned when the upstream is mapped (or expands to a whole mapped
        task group), so nothing is pulled eagerly; otherwise ``-1`` pulls the unmapped instance and
        an int or range pulls the relevant expanded instances.
        """
        if self.operator.is_mapped or is_loop_task_read_from_outside(self.operator, ti.task):
            return LazyXComSequence(xcom_arg=self, ti=ti)
        tg = self.operator.get_closest_mapped_task_group()
        if tg is None:
            # No mapped task group; pull from the unmapped instance explicitly
            # to spare the server a definition lookup.
            map_indexes: int | range = -1
        else:
            # Compute lazily - ti_count will be queried if needed
            cached_context = getattr(ti, "_cached_template_context", None)
            ti_count = cached_context.get("expanded_ti_count") if cached_context else None
            computed = ti.get_relevant_upstream_map_indexes(
                upstream=self.operator,
                ti_count=ti_count,
                session=None,  # Not used in SDK implementation
            )
            if computed is None:
                # Resolve the mapped task group as a list, even for a single expansion (#69036)
                # or all-None values (#48005). Stay lazy: serde materialises the sequence only if
                # the value is actually returned and pushed to XCom (see airflow.sdk.serde.serialize).
                return LazyXComSequence(xcom_arg=self, ti=ti)
            map_indexes = computed
        return map_indexes

    def _check_pulled(self, ti: Any, result: Any) -> Any:
        """Turn a pulled XCom into the resolved value, or raise when the XCom must exist."""
        if is_arg_set(result):
            return result
        if self.key == BaseXCom.XCOM_RETURN_KEY:
            return None
        if getattr(self.operator, "multiple_outputs", False):
            # If the operator is set to have multiple outputs and it was not executed,
            # we should return "None" instead of showing an error. This is because when
            # multiple outputs XComs are created, the XCom keys associated with them will have
            # different names than the predefined "XCOM_RETURN_KEY" and won't be found.
            # Therefore, it's better to return "None" like we did above where self.key==XCOM_RETURN_KEY.
            return None
        raise XComNotFound(ti.dag_id, self.operator.task_id, self.key)


def _get_callable_name(f: Callable | str) -> str:
    """Try to "describe" a callable by getting its name."""
    if callable(f):
        return f.__name__
    # Parse the source to find whatever is behind "def". For safety, we don't
    # want to evaluate the code in any meaningful way!
    with contextlib.suppress(Exception):
        kw, name, _ = f.lstrip().split(None, 2)
        if kw == "def":
            return name
    return "<function>"


@attrs.define
class _MapResult(Sequence):
    """
    The items of ``value`` with the ``map()`` calls applied as each one is read.

    The indexed tasks of an iterated task read at the same time, so they go through ``aget()``, as
    for :class:`_ZipResult` and :class:`_ConcatResult`: a lazy value is then read through its own
    ``aget()``, which is safe to share. Its synchronous reads may not be: a flattened result keeps
    the page it is at between two of them.
    """

    value: Sequence | dict
    callables: MapCallables

    def __getitem__(self, index: Any) -> Any:
        if isinstance(self.value, dict):
            value = list(self.value.items())[index]
        else:
            value = self.value[index]
        return self._apply(value)

    def __len__(self) -> int:
        return len(self.value)

    async def aget(self, index: int) -> Any:
        """Async twin of ``self[index]``; the callables are the Dag author's, so they run in a worker thread."""
        value = await Source.from_value(self.value).aget(index)
        return await asyncio.to_thread(raise_stop_iteration_as_runtime_error, self._apply, value)

    async def alen(self) -> int:
        """Async twin of ``len(self)``."""
        return await Source(self.value).alen()

    def _apply(self, value: Any) -> Any:
        for f in self.callables:
            value = f(value)
        return value


@attrs.define
class MapXComArg(XComArg):
    """
    An XCom reference with ``map()`` call(s) applied.

    This is based on an XComArg, but also applies a series of "transforms" that
    convert the pulled XCom value.

    :meta private:
    """

    arg: XComArg
    callables: MapCallables

    def __attrs_post_init__(self) -> None:
        from airflow.sdk.bases.decorator import is_decorated_task

        for c in self.callables:
            if is_decorated_task(c):
                raise ValueError("map() argument must be a plain function, not a @task operator")

    def __repr__(self) -> str:
        map_calls = "".join(f".map({_get_callable_name(f)})" for f in self.callables)
        return f"{self.arg!r}{map_calls}"

    def _serialize(self) -> dict[str, Any]:
        return {
            "arg": serialize_xcom_arg(self.arg),
            "callables": [inspect.getsource(c) if callable(c) else c for c in self.callables],
        }

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        yield from self.arg.iter_references()

    def map(self, f: Callable[[Any], Any]) -> MapXComArg:
        # Flatten arg.map(f1).map(f2) into one MapXComArg.
        return MapXComArg(self.arg, [*self.callables, f])

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self._map(self.arg.resolve(context))

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        return self._map(await self.arg.aresolve(context))

    def _map(self, value: Any) -> _MapResult:
        if not isinstance(value, (Sequence, dict)):
            raise ValueError(f"XCom map expects sequence or dict, not {type(value).__name__}")
        return _MapResult(value, self.callables)


@attrs.define
class _ZipResult(Sequence):
    values: Sequence[Sequence | dict]
    fillvalue: Any = attrs.field(default=NOTSET, kw_only=True)

    @staticmethod
    def _get_or_fill(container: Sequence | dict, index: Any, fillvalue: Any) -> Any:
        try:
            return container[index]
        except (IndexError, KeyError):
            return fillvalue

    def __getitem__(self, index: Any) -> Any:
        if index >= len(self):
            raise IndexError(index)
        return tuple(self._get_or_fill(value, index, self.fillvalue) for value in self.values)

    def __len__(self) -> int:
        return self._choose_length([len(v) for v in self.values])

    async def aget(self, index: int) -> Any:
        """Async twin of ``self[index]``; the zipped values are read at the same time."""
        if index >= await self.alen():
            raise IndexError(index)
        return tuple(await asyncio.gather(*(self._aget_or_fill(value, index) for value in self.values)))

    async def alen(self) -> int:
        """Async twin of ``len(self)``."""
        return self._choose_length([await Source(value).alen() for value in self.values])

    async def _aget_or_fill(self, container: Sequence | dict, index: int) -> Any:
        try:
            return await Source(container).aget(index)
        except (IndexError, KeyError):
            return self.fillvalue

    def _choose_length(self, lengths: list[int]) -> int:
        return max(lengths) if is_arg_set(self.fillvalue) else min(lengths)


@attrs.define
class ZipXComArg(XComArg):
    """
    An XCom reference with ``zip()`` applied.

    This is constructed from multiple XComArg instances, and presents an
    iterable that "zips" them together like the built-in ``zip()`` (and
    ``itertools.zip_longest()`` if ``fillvalue`` is provided).
    """

    args: Sequence[XComArg] = attrs.field(validator=attrs.validators.min_len(1))
    fillvalue: Any = attrs.field(default=NOTSET, kw_only=True)

    def __repr__(self) -> str:
        args_iter = iter(self.args)
        first = repr(next(args_iter))
        rest = ", ".join(repr(arg) for arg in args_iter)
        if is_arg_set(self.fillvalue):
            return f"{first}.zip({rest}, fillvalue={self.fillvalue!r})"
        return f"{first}.zip({rest})"

    def _serialize(self) -> dict[str, Any]:
        args = [serialize_xcom_arg(arg) for arg in self.args]
        if is_arg_set(self.fillvalue):
            return {"args": args, "fillvalue": self.fillvalue}
        return {"args": args}

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        for arg in self.args:
            yield from arg.iter_references()

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self._zip([arg.resolve(context) for arg in self.args])

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        return self._zip([await arg.aresolve(context) for arg in self.args])

    def _zip(self, values: list[Any]) -> _ZipResult:
        for value in values:
            if not isinstance(value, (Sequence, dict)):
                raise ValueError(f"XCom zip expects sequence or dict, not {type(value).__name__}")
        return _ZipResult(values, fillvalue=self.fillvalue)


@attrs.define
class _ConcatResult(Sequence):
    values: Sequence[Sequence | dict]

    def __getitem__(self, index: Any) -> Any:
        if index >= 0:
            i = index
        else:
            i = len(self) + index
        for value in self.values:
            if i < 0:
                break
            if i >= (curlen := len(value)):
                i -= curlen
            elif isinstance(value, Sequence):
                return value[i]
            else:
                return next(itertools.islice(iter(value), i, None))
        raise IndexError("list index out of range")

    def __len__(self) -> int:
        return sum(len(v) for v in self.values)

    async def aget(self, index: int) -> Any:
        """Async twin of ``self[index]``."""
        if index < 0:
            index += await self.alen()
        if index >= 0:
            for value in self.values:
                # A dict gives its keys, as iterating over it does.
                source = Source(value if isinstance(value, Sequence) else list(value))
                if index < (length := await source.alen()):
                    return await source.aget(index)
                index -= length
        raise IndexError("list index out of range")

    async def alen(self) -> int:
        """Async twin of ``len(self)``."""
        lengths = [await Source(value).alen() for value in self.values]
        return sum(lengths)


@attrs.define
class ConcatXComArg(XComArg):
    """
    Concatenating multiple XCom references into one.

    This is done by calling ``concat()`` on an XComArg to combine it with
    others. The effect is similar to Python's :func:`itertools.chain`, but the
    return value also supports index access.
    """

    args: Sequence[XComArg] = attrs.field(validator=attrs.validators.min_len(1))

    def __repr__(self) -> str:
        args_iter = iter(self.args)
        first = repr(next(args_iter))
        rest = ", ".join(repr(arg) for arg in args_iter)
        return f"{first}.concat({rest})"

    def _serialize(self) -> dict[str, Any]:
        return {"args": [serialize_xcom_arg(arg) for arg in self.args]}

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        for arg in self.args:
            yield from arg.iter_references()

    def concat(self, *others: XComArg) -> ConcatXComArg:
        # Flatten foo.concat(x).concat(y) into one call.
        return ConcatXComArg([*self.args, *others])

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self._concat([arg.resolve(context) for arg in self.args])

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        return self._concat([await arg.aresolve(context) for arg in self.args])

    def _concat(self, values: list[Any]) -> _ConcatResult:
        for value in values:
            if not isinstance(value, (Sequence, dict)):
                raise ValueError(f"XCom concat expects sequence or dict, not {type(value).__name__}")
        return _ConcatResult(values)


def _wrap_mapping_literal_values(value: Any, litkeys: set[str]) -> Any:
    if not isinstance(value, Mapping):
        return value
    return {k: LiteralValue(v) if k in litkeys else v for k, v in value.items()}


@attrs.define
class _LiteralKeysResult(Sequence):
    _value: Sequence
    _litkeys: set[str]

    def __getitem__(self, index: Any) -> Any:
        return _wrap_mapping_literal_values(self._value[index], self._litkeys)

    def __iter__(self) -> Iterator:
        return (_wrap_mapping_literal_values(v, self._litkeys) for v in self._value)

    def __len__(self) -> int:
        return len(self._value)


@attrs.define
class LiteralKeysXComArg(PlainXComArg):
    """
    An XCom reference to mappings whose values for some keys are kept literal.

    The pulled value is one mapping, or a sequence of them. Each mapping's
    values for *litkeys* are wrapped in :func:`~airflow.sdk.literal`, so a
    templated field they are passed to keeps them as-is instead of rendering
    them. A sequence is wrapped lazily, one item at a time.

    The YAML Dag importer uses this to keep ``expand_kwargs()`` rows
    literal-by-default.

    It serializes as a plain reference. Only a worker resolves it, from the
    Dag it parses; the scheduler reads only references and map length, which
    are a plain reference's.

    :meta private:
    """

    _litkeys: set[str] = attrs.field(kw_only=True)

    def __repr__(self) -> str:
        s = super().__repr__()  # XComArg(...)
        return f"{s[:-1]}, litkeys={sorted(self._litkeys)!r})"

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self._wrap(super().resolve(context))

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        # .iterate() resolves on the event loop: the same wrapping as resolve(), so an iterated
        # task keeps the literal values too.
        return self._wrap(await super().aresolve(context))

    def _wrap(self, value: Any) -> Any:
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
            return _LiteralKeysResult(value, self._litkeys)
        return _wrap_mapping_literal_values(value, self._litkeys)


@attrs.define
class FlattenXComArg(XComArg):
    """
    An XCom reference with a ``flatten()`` call applied: its value read as one sequence of items.

    One level is expanded: the items of each result of an iterated task, and for a spread task,
    which pushes one chunk of results per task instance, the items of each result of each chunk
    (:class:`~airflow.sdk.bases.xcom.FlattenedChunks`). So the items are the same however the task
    was spread. A list inside a result, a mapping, a string and bytes are items.

    Calls chain, each one expanding one level more: ``.flatten().flatten()``, or
    ``.flatten(depth=2)``, over pages of rows gives the cells. The value the inner one resolved to
    is a flattened view, and every such view has a ``flatten()`` that reads it one level further.

    :meta private:
    """

    arg: XComArg

    def __repr__(self) -> str:
        return f"{self.arg!r}.flatten()"

    def _serialize(self) -> dict[str, Any]:
        return {"arg": serialize_xcom_arg(self.arg)}

    def iter_references(self) -> Iterator[tuple[Operator, str]]:
        yield from self.arg.iter_references()

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self._flattened(self.arg.resolve(context))

    async def aresolve(self, context: Mapping[str, Any]) -> Any:
        return self._flattened(await self.arg.aresolve(context))

    @staticmethod
    def _flattened(value: Any) -> Any:
        """Return ``value`` read as its items; a value that is no sequence of results is returned as it is."""
        if not isinstance(value, Iterable) or isinstance(value, (str, bytes, Mapping)):
            return value
        flatten = getattr(value, "flatten", None)
        if callable(flatten):
            return flatten()
        return FlattenedChunks(value)


_XCOM_ARG_TYPES: Mapping[str, type[XComArg]] = {
    "": PlainXComArg,
    "concat": ConcatXComArg,
    "flatten": FlattenXComArg,
    "map": MapXComArg,
    "zip": ZipXComArg,
}


def serialize_xcom_arg(value: XComArg) -> dict[str, Any]:
    """Dag serialization interface."""
    key = next(k for k, v in _XCOM_ARG_TYPES.items() if isinstance(value, v))
    if key:
        return {"type": key, **value._serialize()}
    return value._serialize()
