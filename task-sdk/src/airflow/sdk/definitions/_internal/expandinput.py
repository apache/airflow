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

import asyncio
import copy
import math
from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence, Sized
from functools import partial
from typing import TYPE_CHECKING, Any, ClassVar, Generic, NamedTuple, TypeVar, Union

import attrs

from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.definitions._internal.templater import LiteralValue
from airflow.sdk.exceptions import UnmappableXComTypePushed, XComForMappingNotPushed
from airflow.sdk.execution_time.executor import raise_stop_iteration_as_runtime_error

if TYPE_CHECKING:
    from typing import TypeGuard

    from airflow.sdk.definitions.xcom_arg import XComArg
    from airflow.sdk.types import Operator

# Each keyword argument to expand() can be an XComArg, sequence, or dict (not
# any mapping since we need the value to be ordered).
OperatorExpandArgument = Union["MappedArgument", "XComArg", Sequence, dict[str, Any]]

# The single argument of expand_kwargs() can be an XComArg, or a list with each
# element being either an XComArg or a dict.
OperatorExpandKwargsArgument = Union["XComArg", Sequence[Union["XComArg", Mapping[str, Any]]]]

# The containers an indexed task gets its own copy of when the others read the same element.
COPIED_TYPES = (list, dict, set)


def own_copy(value: Any) -> Any:
    """
    Return ``value`` as one indexed task gets it when the others of its run read the same element.

    Under ``.expand()`` every mapped task instance deserializes its own value in its own process, so
    a change it makes in place stays its own. A ``list``, ``dict`` or ``set`` is copied, one level:
    adding, removing or replacing its items stays with the indexed task that does it. The values it
    holds are shared, as a deep copy of every element for every indexed task would cost as much as
    the element is large: they must not be changed in place. Any other value is handed as it is.
    """
    return copy.copy(value) if isinstance(value, COPIED_TYPES) else value


class ResolvedItem(NamedTuple):
    """The kwargs of one index, and the keys among them whose values are already resolved."""

    kwargs: Mapping[str, Any]
    resolved_keys: Collection[str]


T = TypeVar("T")


class SharedReads(Generic[T]):
    """
    The recent reads of a lazy value, each started once for the readers that ask for it at the same time.

    The indexed tasks of an iterated task read their input at the same time and in position order,
    so several of them ask for the same read, one after the other or at once: the element of an
    outer source of a cross product, the chunk of values their positions are in.

    A read is started once and shared, with ``asyncio.shield`` so that a reader being cancelled
    does not cancel a read others wait for; a read that fails is forgotten, so the next reader
    starts it again. It runs in the context of the first reader that asks for it. The last
    ``max_reads`` reads are kept, in flight or done, and the oldest is let go when another starts:
    values can be arbitrarily large, so what is kept is what the readers running now already use.
    Every reader gets the same object: handing each its own copy is left to the caller.
    """

    def __init__(self, read: Callable[[int], Awaitable[T]], max_reads: int) -> None:
        self._read = read
        self._max_reads = max_reads
        self._reads: OrderedDict[int, asyncio.Future[T]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._reads)

    async def read(self, key: int) -> T:
        """Return what ``read(key)`` gives, starting it unless it is one of the reads kept."""
        read = self._reads.get(key)
        if read is None:
            read = self._reads[key] = asyncio.ensure_future(self._read(key))
            read.add_done_callback(partial(self._forget_failed_read, key))
            while len(self._reads) > self._max_reads:
                self._reads.popitem(last=False)
        else:
            self._reads.move_to_end(key)
        return await asyncio.shield(read)

    def _forget_failed_read(self, key: int, read: asyncio.Future[T]) -> None:
        if (read.cancelled() or read.exception() is not None) and self._reads.get(key) is read:
            del self._reads[key]


class Resolved(NamedTuple):
    """
    An expand input resolved for iteration: its item count and an async read by index.

    The ``.iterate()`` counterpart of ``ExpandInput.resolve``, which hands one mapped task
    instance the item at its ``map_index``: every source is pulled once, and ``aget(index)`` then
    picks the item an index maps to the way ``resolve`` does for ``.expand()`` (the cross product
    of ``iterate(**kwargs)``, the mapping at that position for ``iterate_kwargs``), with the keys
    ``resolve`` reports as resolved for it. Reads run on the task's event loop next to the indexed
    tasks' own SDK calls, so nothing here may block the loop thread on the supervisor channel (see
    ``AsyncAwareExecutor.imap_unordered``).
    """

    length: int
    aget: Callable[[int], Awaitable[ResolvedItem]]


class Source:
    """
    One resolved expand argument, read by index without a blocking supervisor call on the loop.

    A Mapping is read as its ``(key, value)`` pairs, matching
    ``DictOfListsExpandInput._expand_mapped_field``. A scalar is refused, as ``.expand()`` refuses
    it: a literal at parse time, a pushed value by :meth:`from_argument`. A value with async
    accessors (an ``XComIterable``, a mapped upstream's ``LazyXComSequence``) is read through them.
    Anything else may block in ``__getitem__`` (a ``.map()`` result over a lazy sequence, for
    instance), so it is read in a worker thread.
    """

    @classmethod
    async def from_argument(cls, argument: Any, context: Mapping[str, Any]) -> Source:
        """Build a source from an expand argument: pull it if it is an XComArg, then make it a sequence."""
        return cls.from_value(await cls.pull(argument, context))

    @staticmethod
    async def pull(argument: Any, context: Mapping[str, Any]) -> Any:
        """Return the value of an expand argument: an XComArg's pushed value, checked as ``.expand()`` checks it."""
        from airflow.sdk.definitions.xcom_arg import XComArg

        if isinstance(argument, XComArg):
            argument = await argument.aresolve(context)
            # What .expand() refuses when the upstream pushes (_push_xcom_if_needed raises for a
            # mapped dependant) is refused here: an IterableOperator is not a MappedOperator, so
            # iter_mapped_dependants never finds it and that check does not fire for it.
            # Imported here: mappedoperator imports this module.
            from airflow.sdk.definitions.mappedoperator import is_mappable_value

            if argument is None:
                raise XComForMappingNotPushed()
            if not is_mappable_value(argument):
                raise UnmappableXComTypePushed(argument)
        return argument

    @classmethod
    def from_value(cls, argument: Any) -> Source:
        """Build a source from a pulled value: a mapping as its ``(key, value)`` pairs, anything else as a sequence."""
        if isinstance(argument, Mapping):
            return cls(list(argument.items()))
        if isinstance(argument, (str, bytes)) or not isinstance(argument, Iterable):
            # A literal is refused at parse time (validate_mapping_kwargs, _validate_arg_names), as
            # .expand() refuses it, and an upstream value above; nothing else reaches this.
            raise TypeError(f"cannot iterate over a {type(argument).__name__!r} argument")
        if not isinstance(argument, Sequence):
            return cls(list(argument))
        return cls(argument)

    def __init__(self, value: Sequence[Any]) -> None:
        self.value = value

    async def alen(self) -> int:
        """Item count: the value's own async count when it has one, else ``len()`` in a worker thread."""
        if hasattr(self.value, "alen"):
            return await self.value.alen()
        return await asyncio.to_thread(len, self.value)

    async def aget(self, index: int) -> Any:
        """Item at ``index``; called once per item, so in-memory containers skip the thread hop."""
        value = self.value
        if isinstance(value, (list, tuple, range)):
            return value[index]
        if hasattr(value, "aget"):
            return await value.aget(index)
        return await asyncio.to_thread(raise_stop_iteration_as_runtime_error, value.__getitem__, index)

    def shared(self) -> Source:
        """
        Return the source to read when several indexed tasks ask for the same position.

        Each of them gets its own copy of a list, dict or set element (see :func:`own_copy`), so
        adding, removing or replacing its items is not seen by the others, as under ``.expand()``.
        An in-memory container is read in place at no cost, so a :class:`CopiedReadsSource` only
        copies; a lazy value, whose every read is a supervisor round trip or a ``.map()`` call,
        shares its recent reads through a :class:`SharedReadsSource`.
        """
        if isinstance(self.value, (list, tuple, range)):
            return CopiedReadsSource(self.value)
        return SharedReadsSource(self.value)

    def copied(self) -> Source:
        """
        Return the source to read when several indexed tasks ask for the same position, not in a row.

        The last source of a cross product varies fastest: each of its elements comes back once per
        element of the sources before it. An in-memory container hands the same object every time,
        so each indexed task gets its own copy (see :func:`own_copy`); a lazy value reads and
        deserializes the element again for each of them, which is already their own object.
        """
        if isinstance(self.value, (list, tuple, range)):
            return CopiedReadsSource(self.value)
        return self


class CopiedReadsSource(Source):
    """An in-memory source of a cross product, which hands each indexed task its own copy of an element."""

    async def aget(self, index: int) -> Any:
        # Read in place, as Source.aget reads a list, a tuple or a range.
        return own_copy(self.value[index])


class SharedReadsSource(Source):
    """
    A lazy source of a cross product, which shares the read of the element its indexed tasks use now.

    ``iterate()`` over several sources combines them as a cross product, the last one varying
    fastest, and indexed tasks are started in position order: every source but the last is asked
    for the same element over a run of consecutive positions, ``iterate(a=<1000 items>, b=<50
    items>)`` for each element of ``a`` 50 times in a row. Keeping the last read of each source
    reads such an element once for its whole run, so only the last source is read per position,
    as without sharing. A bigger cache would spare the last source's reads too, but values can be
    arbitrarily large: this one holds no more than one value per source, the one the indexed
    tasks running now already use, and lets it go when the source moves on.

    The read is shared as :class:`SharedReads` describes. A ``.map()`` callable then runs once per
    shared read, in the context of the first indexed task that asks for it. Each indexed task gets
    its own copy of a list, dict or set read (see :func:`own_copy`), and the read stays as it was,
    for the next one.
    """

    #: How many reads a source keeps: the element its indexed tasks use now.
    MAX_READS: ClassVar[int] = 1

    def __init__(self, value: Sequence[Any]) -> None:
        super().__init__(value)
        self._reads: SharedReads[Any] = SharedReads(super().aget, self.MAX_READS)

    async def aget(self, index: int) -> Any:
        return own_copy(await self._reads.read(index))


def compute_index_for_each_field(map_index: int, lengths: Mapping[str, int]) -> dict[str, int]:
    """
    Split a cross-product position into one index per expand argument.

    The arguments are combined as ``itertools.product`` combines them in the order they were
    given, so the last one varies fastest: position 3 of ``a=[1, 2], b=[10, 20]`` is ``a[1], b[1]``.
    Shared by ``.expand()`` (``_expand_mapped_field`` picks its task instance's ``map_index``) and
    ``.iterate()`` (``aresolve`` reads every position), so both hand an indexed task the same item.
    """
    indices: dict[str, int] = {}
    for key in reversed(list(lengths)):
        length = lengths[key]
        if length < 1:
            raise RuntimeError(f"cannot expand field mapped to length {length!r}")
        indices[key] = map_index % length
        map_index //= length
    return {key: indices[key] for key in lengths}


class _NotFullyPopulated(RuntimeError):
    """
    Raise when an expand input cannot be resolved due to incomplete metadata.

    This generally should not happen. The scheduler should have made sure that
    a not-yet-ready-to-expand task should not be executed. In the off chance
    this gets raised, it will fail the task instance.
    """

    def __init__(self, missing: set[str]) -> None:
        self.missing = missing

    def __str__(self) -> str:
        keys = ", ".join(repr(k) for k in sorted(self.missing))
        return f"Failed to populate all mapping metadata; missing: {keys}"


# To replace tedious isinstance() checks.
def is_mappable(v: Any) -> TypeGuard[OperatorExpandArgument]:
    from airflow.sdk.definitions.xcom_arg import XComArg

    return isinstance(v, (MappedArgument, XComArg, Mapping, Sequence)) and not isinstance(v, str)


# To replace tedious isinstance() checks.
def _is_parse_time_mappable(v: OperatorExpandArgument) -> TypeGuard[Mapping | Sequence]:
    from airflow.sdk.definitions.xcom_arg import XComArg

    return not isinstance(v, (MappedArgument, XComArg))


# To replace tedious isinstance() checks.
def _needs_run_time_resolution(v: OperatorExpandArgument) -> TypeGuard[MappedArgument | XComArg]:
    from airflow.sdk.definitions.xcom_arg import XComArg

    return isinstance(v, (MappedArgument, XComArg))


@attrs.define(slots=False)
class ExpandInput(ABC, ResolveMixin):
    EXPAND_INPUT_TYPE: ClassVar[str]

    @property
    @abstractmethod
    def value(self) -> Any:
        """The value of the expand input."""
        ...

    async def aresolve(self, context: Mapping[str, Any]) -> Resolved:
        """
        Resolve every index of the input for an iterated task; see :class:`Resolved`.

        Implementations must not make a blocking supervisor call on the loop thread: XComArg
        sources are pulled with ``XComArg.aresolve`` and read through :class:`Source`.
        """
        raise NotImplementedError()

    def resolve(self, context: Mapping[str, Any]) -> Any:
        raise NotImplementedError()

    def unwrap_item_kwargs(
        self, kwargs: Mapping[str, Any], resolved_keys: Collection[str]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """
        Unwrap ``literal()`` values in one item's ``kwargs``.

        Both ``.expand()`` and ``.iterate()`` build an operator from the unwrapped kwargs, and
        render it without the returned values, which are already resolved.

        :param resolved_keys: The keys whose values are already resolved, as ``resolve`` and
            ``aresolve`` find them.
        :return: The unwrapped kwargs, and the items among them whose values must not render.
        """
        return _unwrap_literal_values(kwargs, resolved_keys)


@attrs.define(slots=False)
class DecoratedExpandInput(ExpandInput):
    """The expand input of a decorated task, whose items arrive as ``op_kwargs``."""

    EXPAND_INPUT_TYPE: ClassVar[str] = "decorated"

    delegate: ExpandInput

    @property
    def value(self) -> Any:
        return self.delegate.value

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        return self.delegate.iter_references()

    async def aresolve(self, context: Mapping[str, Any]) -> Resolved:
        length, aget = await self.delegate.aresolve(context)

        async def aget_op_kwargs(index: int) -> ResolvedItem:
            item = await aget(index)
            return ResolvedItem({"op_kwargs": item.kwargs}, item.resolved_keys)

        return Resolved(length, aget_op_kwargs)

    def resolve(self, context: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
        return self.delegate.resolve(context)

    def unwrap_item_kwargs(
        self, kwargs: Mapping[str, Any], resolved_keys: Collection[str]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        op_kwargs, resolved_kwargs = self.delegate.unwrap_item_kwargs(kwargs["op_kwargs"], resolved_keys)
        return {"op_kwargs": op_kwargs}, resolved_kwargs


@attrs.define(kw_only=True)
class MappedArgument(ResolveMixin):
    """
    Stand-in stub for task-group-mapping arguments.

    This is very similar to an XComArg, but resolved differently. Declared here
    (instead of in the task group module) to avoid import cycles.
    """

    _input: ExpandInput = attrs.field()
    _key: str

    @_input.validator
    def _validate_input(self, _, input):
        if isinstance(input, DictOfListsExpandInput):
            for value in input.value.values():
                if isinstance(value, MappedArgument):
                    raise ValueError("Nested Mapped TaskGroups are not yet supported")

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        yield from self._input.iter_references()

    def resolve(self, context: Mapping[str, Any]) -> Any:
        data, _ = self._input.resolve(context)
        return data[self._key]


@attrs.define()
class DictOfListsExpandInput(ExpandInput):
    """
    Storage type of a mapped operator's mapped kwargs.

    This is created from ``expand(**kwargs)``.
    """

    value: dict[str, OperatorExpandArgument]

    EXPAND_INPUT_TYPE: ClassVar[str] = "dict-of-lists"

    def _iter_parse_time_resolved_kwargs(self) -> Iterable[tuple[str, Sized]]:
        """Generate kwargs with values available on parse-time."""
        return ((k, v) for k, v in self.value.items() if _is_parse_time_mappable(v))

    def _get_map_lengths(self, resolved_vals: dict[str, Sized]) -> dict[str, int]:
        """
        Return dict of argument name to map length.

        :raises _NotFullyPopulated: if any argument can not be resolved to a
            sized value.
        """
        map_lengths = {k: len(v) for k, v in resolved_vals.items()}
        if len(map_lengths) < len(self.value):
            raise _NotFullyPopulated(set(self.value).difference(map_lengths))
        return map_lengths

    def _expand_mapped_field(self, key: str, value: Any, map_index: int, all_lengths: dict[str, int]) -> Any:
        # Use the original user input to retain argument order.
        found_index = compute_index_for_each_field(map_index, {k: all_lengths[k] for k in self.value})[key]
        if isinstance(value, Sequence):
            return value[found_index]
        if not isinstance(value, dict):
            raise TypeError(f"can't map over value of type {type(value)}")
        for i, (k, v) in enumerate(value.items()):
            if i == found_index:
                return k, v
        raise IndexError(f"index {map_index} is over mapped length")

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        from airflow.sdk.definitions.xcom_arg import XComArg

        for x in self.value.values():
            if isinstance(x, XComArg):
                yield from x.iter_references()

    async def aresolve(self, context: Mapping[str, Any]) -> Resolved:
        sources = {key: await Source.from_argument(value, context) for key, value in self.value.items()}
        # A cross product hands every element of a source to several indexed tasks. An element of a
        # source before the last is asked for again over the positions in a row that use it, so its
        # read is shared; the last source, varying fastest, comes back to an element once per
        # element of the sources before it. A single source uses each element for one position
        # only, so it is read as it is.
        *outer, last = sources
        if outer:
            sources = {
                key: source.copied() if key == last else source.shared() for key, source in sources.items()
            }
        lengths = {key: await source.alen() for key, source in sources.items()}
        resolved_keys = self._get_run_time_resolved_keys()

        async def aget(index: int) -> ResolvedItem:
            positions = compute_index_for_each_field(index, lengths)
            kwargs = {key: await source.aget(positions[key]) for key, source in sources.items()}
            return ResolvedItem(kwargs, resolved_keys)

        return Resolved(math.prod(lengths.values()), aget)

    def resolve(self, context: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
        map_index: int | None = context["ti"].map_index
        if map_index is None or map_index < 0:
            raise RuntimeError("can't resolve task-mapping argument without expanding")

        # TODO: This initiates one API call for each XComArg. Would it be
        # more efficient to do one single call and unpack the value here?

        resolved = {
            k: v.resolve(context) if _needs_run_time_resolution(v) else v for k, v in self.value.items()
        }

        sized_resolved = {k: v for k, v in resolved.items() if isinstance(v, Sized)}

        all_lengths = self._get_map_lengths(sized_resolved)

        data = {k: self._expand_mapped_field(k, v, map_index, all_lengths) for k, v in resolved.items()}
        return self.unwrap_item_kwargs(data, self._get_run_time_resolved_keys())

    def _get_run_time_resolved_keys(self) -> frozenset[str]:
        return frozenset(self.value).difference(k for k, _ in self._iter_parse_time_resolved_kwargs())


def _unwrap_literal_values(
    data: Mapping[str, Any], resolved_keys: Iterable[str]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """
    Unwrap ``literal()`` values, and return them with the items of *resolved_keys*.

    A resolved value is used as it is, without rendering. This is the point
    of ``literal()``, so its value counts as resolved.
    """
    unwrapped = dict(data)
    resolved = set(resolved_keys)
    for k, v in data.items():
        if isinstance(v, LiteralValue):
            unwrapped[k] = v.value
            resolved.add(k)
    return unwrapped, {k: unwrapped[k] for k in resolved}


def _describe_type(value: Any) -> str:
    if value is None:
        return "None"
    return type(value).__name__


def _validate_kwargs_mapping(mapping: Any, call: str) -> Mapping[str, Any]:
    """Return ``mapping`` if it can be one item's kwargs of ``call``: a mapping whose keys are all ``str``."""
    if not isinstance(mapping, Mapping):
        raise ValueError(f"{call}() expects a list[dict], not list[{_describe_type(mapping)}]")
    for key in mapping:
        if not isinstance(key, str):
            raise ValueError(
                f"{call}() input dict keys must all be str, but {key!r} is of type {_describe_type(key)}"
            )
    return mapping


@attrs.define()
class ListOfDictsExpandInput(ExpandInput):
    """
    Storage type of a mapped operator's mapped kwargs.

    This is created from ``expand_kwargs(xcom_arg)``.
    """

    value: OperatorExpandKwargsArgument

    EXPAND_INPUT_TYPE: ClassVar[str] = "list-of-dicts"

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        from airflow.sdk.definitions.xcom_arg import XComArg

        if isinstance(self.value, XComArg):
            yield from self.value.iter_references()
        else:
            for x in self.value:
                if isinstance(x, XComArg):
                    yield from x.iter_references()

    async def aresolve(self, context: Mapping[str, Any]) -> Resolved:
        from airflow.sdk.definitions.xcom_arg import XComArg

        if isinstance(self.value, XComArg):
            mappings = await Source.pull(self.value, context)
            if isinstance(mappings, Mapping):
                # As resolve() refuses it, once: as a source it would be read as its (key, value) pairs.
                raise ValueError(f"iterate_kwargs() expects a list[dict], not {_describe_type(mappings)}")
            source = Source.from_value(mappings)
            dag_file_positions: frozenset[int] = frozenset()
        else:
            source = Source(
                [await item.aresolve(context) if isinstance(item, XComArg) else item for item in self.value]
            )
            dag_file_positions = frozenset(
                i for i, item in enumerate(self.value) if isinstance(item, Mapping)
            )

        async def aget(index: int) -> ResolvedItem:
            mapping = _validate_kwargs_mapping(await source.aget(index), "iterate_kwargs")
            return ResolvedItem(mapping, () if index in dag_file_positions else mapping.keys())

        return Resolved(await source.alen(), aget)

    def resolve(self, context: Mapping[str, Any]) -> tuple[Mapping[str, Any], dict[str, Any]]:
        map_index = context["ti"].map_index
        if map_index is None or map_index < 0:
            raise RuntimeError("can't resolve task-mapping argument without expanding")

        from_upstream = True
        if isinstance(self.value, Sized):
            mapping = self.value[map_index]
            if isinstance(mapping, Mapping):
                from_upstream = False
            else:
                mapping = mapping.resolve(context)
        else:
            mappings = self.value.resolve(context)
            if not isinstance(mappings, Sequence):
                raise ValueError(f"expand_kwargs() expects a list[dict], not {_describe_type(mappings)}")
            mapping = mappings[map_index]

        mapping = _validate_kwargs_mapping(mapping, "expand_kwargs")
        return self.unwrap_item_kwargs(mapping, mapping.keys() if from_upstream else ())


EXPAND_INPUT_EMPTY = DictOfListsExpandInput({})  # Sentinel value.
