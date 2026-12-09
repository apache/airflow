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
"""The fingerprint of an indexed task's input, which tells whether its checkpoint still applies."""

from __future__ import annotations

import functools
import hashlib
import json
import threading
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any

from airflow.sdk._shared.serialization import CLASSNAME, DATA
from airflow.sdk.bases.xcom import XComIterable
from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet
from airflow.sdk.definitions.xcom_arg import XComArg, _ConcatResult, _MapResult, _ZipResult
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.serde import serialize

if TYPE_CHECKING:
    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.types import Logger

# The sequences an XComArg in a partial kwarg renders to that hold their items. Any other sequence is
# lazy: an iterated upstream's XComIterable or a mapped upstream's LazyXComSequence, read one XCom per
# item, or the _MapResult, _ZipResult and _ConcatResult that .map(), .zip() and .concat() wrap around an
# upstream. serde keeps only a handle of some, fetches the whole of others and cannot serialize a .map()
# callable at all, so the fingerprint digests them its own way, once per run (see _LazyDigests).
EAGER_SEQUENCES = (str, bytes, list, tuple)

# How many items of a mapped upstream one request reads for the fingerprint (see _LazyDigests).
SLICE_SIZE = 1000

# What an item of a lazy upstream value that cannot be read or serialized is digested as, with the name of
# the exception's type, so that the other items still count (see _LazyDigests).
UNREADABLE_ITEM = "__unreadable_item__"

# What a lazy upstream value whose item count cannot be read is digested as, followed by a value of this
# run's own: nothing of it is known, so no checkpoint of another attempt may match it (see _LazyDigests).
UNREADABLE_COUNT = "__unreadable_count__"

# How serde names a set and a frozenset it writes: their members come out in iteration order, which
# for strings depends on the process's hash seed (see to_canonical_json).
SET_CLASSNAMES = frozenset({"builtins.set", "builtins.frozenset"})


def to_canonical_json(value: Any) -> str:
    """
    Serialize ``value`` to JSON that reads the same in every process, for a digest.

    ``sort_keys`` orders the keys of every mapping, but serde writes a set's members in iteration
    order, which for strings depends on the hash seed: a retry in another pod or on a restarted
    worker would digest the same input differently and run every index again. The members of every
    set are put in a fixed order as well, only when the JSON names one: a value without a set comes
    out as plain ``json.dumps(serialize(value), sort_keys=True)``, at the cost of one substring
    search, and the digests of earlier checkpoints still match. Raises what serde raises.
    """
    serialized = serialize(value)
    text = json.dumps(serialized, sort_keys=True)
    if not any(classname in text for classname in SET_CLASSNAMES):
        return text
    return json.dumps(_sort_set_members(serialized), sort_keys=True)


def _sort_set_members(serialized: Any) -> Any:
    """Return serde's output with the members of every set, at any depth, in a fixed order."""
    if isinstance(serialized, list):
        return [_sort_set_members(member) for member in serialized]
    if not isinstance(serialized, dict):
        return serialized
    result = {key: _sort_set_members(member) for key, member in serialized.items()}
    if result.get(CLASSNAME) in SET_CLASSNAMES:
        result[DATA] = sorted(result[DATA], key=partial(json.dumps, sort_keys=True))
    return result


class _LazyDigests:
    """
    The digests of the lazy upstream values of one run, each taken once.

    A lazy upstream value (an ``XComIterable``, a ``LazyXComSequence`` or a ``.map()`` over them) is
    read one XCom per item, so it is digested reading as few as tells it apart (see :meth:`_read`). It
    is the same for every index of a run, so the first indexed task to ask digests it and the others
    wait for its digest under the lock, as indexed tasks are created in worker threads.

    :param stop_requested: whether the run was asked to stop; a kill ends a read before its next request.
    :param log: the iterated task's logger, for an item that cannot be read.
    """

    __slots__ = ("_digests", "_lock", "_log", "_stop_requested")

    def __init__(self, *, stop_requested: Callable[[], bool], log: Logger) -> None:
        self._stop_requested = stop_requested
        self._log = log
        self._digests: dict[str, str | None] = {}
        self._lock = threading.Lock()

    def get_digest(self, path: str, items: Sequence[Any]) -> str | None:
        """Return the digest of the lazy upstream value at ``path``, read by the first task that asks."""
        with self._lock:
            if path not in self._digests:
                self._digests[path] = self._read(path, items)
            return self._digests[path]

    def _read(self, path: str, items: Sequence[Any]) -> str | None:
        """
        Digest the lazy upstream value at ``path``, reading as few of its items as tells it apart.

        - An ``XComIterable`` that records the attempt that pushed it is digested by its handle,
          without a read: a cleared upstream pushes other items under the same keys in another
          attempt, which the handle names (see ``XComIterable.try_number``).
        - ``.map()``, ``.zip()`` and ``.concat()`` are digested by the values they wrap, each in turn.
          Their callables are code, which the fingerprint leaves out as it leaves out the operator's
          own: they are not run.
        - Any other lazy sequence, a mapped upstream's ``LazyXComSequence`` first, is digested by its
          items: the worker cannot tell which attempts of the mapped task instances pushed them. A
          ``LazyXComSequence`` is read :data:`SLICE_SIZE` items per request.

        Each item is serialized on its own and fed to the hash followed by a newline, which JSON never
        leaves unescaped inside a value, so no item is held longer than it takes to digest it. A value
        wrapped by ``.map()``, ``.zip()`` or ``.concat()`` is preceded by a line naming the wrapper, which
        JSON never starts with, so the same items split in other ways give other digests.

        An item that cannot be read or serialized is digested as a fixed marker naming the exception
        type, and the others still count: a cleared upstream that produced other values changes the
        digest even when that item fails on both attempts. It must not fail every indexed task either,
        which may never read that item. A warning names the path, since the indexed tasks then run
        again, or not, for a reason found in the upstream.

        A value whose item count, or anything else beyond its items, cannot be read must not fail every
        indexed task either, but nothing of it is known: it is digested as :data:`UNREADABLE_COUNT`
        with a value of this run's own, so no checkpoint of another attempt matches and the indexed
        tasks run again rather than replay a result computed from another upstream value. The digest
        is kept like any other, so it is asked once per run, not once per indexed task, and a warning
        names the path.

        ``stop_requested`` is asked before every read, as the executor asks it before every pull: a
        kill that lands while a large upstream is read ends the read before its next request, and the
        value gets no digest. No indexed task runs after the kill to use it.
        """
        if self._stop_requested():
            return None
        digest = hashlib.sha256()
        failed: list[int] = []
        try:
            length = self._digest_value(items, digest, failed)
        except Exception as e:
            self._log.warning(
                "Could not read %s for the input fingerprint (%s); nothing of that upstream is known, "
                "so the indexed tasks run again instead of replaying their checkpoints",
                path,
                type(e).__qualname__,
            )
            return f"{UNREADABLE_COUNT}:{type(e).__qualname__}:{uuid.uuid4().hex}"
        if length is None:
            return None
        if failed:
            self._log.warning(
                "Could not read %d of the %d items of %s for the input fingerprint (first at position "
                "%d); they count as unreadable, so the indexed tasks may run again or replay their "
                "checkpoints for a reason found in that upstream",
                len(failed),
                length,
                path,
                failed[0],
            )
        return digest.hexdigest()

    @functools.singledispatchmethod
    def _digest_value(
        self, value: Any, digest: hashlib._Hash, failed: list[int], offset: int = 0
    ) -> int | None:
        """
        Feed ``value`` to ``digest``, returning how many items it holds, or None after a kill.

        The position of an item that could not be read is added to ``failed``, counted from ``offset``,
        where ``value`` starts in the upstream value a wrapper makes of several. Each kind of value is
        digested by the method registered for its type; this one takes a value read whole, which
        counts as one item.
        """
        return self._digest_whole(value, digest, held=1)

    @_digest_value.register(str)
    @_digest_value.register(bytes)
    def _(self, value: str | bytes, digest: hashlib._Hash, failed: list[int], offset: int = 0) -> int | None:
        return self._digest_whole(value, digest, held=1)

    @_digest_value.register(list)
    @_digest_value.register(tuple)
    @_digest_value.register(Mapping)
    def _(
        self, value: list | tuple | Mapping, digest: hashlib._Hash, failed: list[int], offset: int = 0
    ) -> int | None:
        return self._digest_whole(value, digest, held=len(value))

    @_digest_value.register(Sequence)
    def _(self, value: Sequence, digest: hashlib._Hash, failed: list[int], offset: int = 0) -> int | None:
        # Any other sequence is lazy: read one item at a time.
        return self._digest_items(value, digest, failed, offset, step=1)

    @_digest_value.register(LazyXComSequence)
    def _(
        self, value: LazyXComSequence, digest: hashlib._Hash, failed: list[int], offset: int = 0
    ) -> int | None:
        # The worker cannot tell which attempts of the mapped task instances pushed the items.
        return self._digest_items(value, digest, failed, offset, step=SLICE_SIZE)

    @_digest_value.register(XComIterable)
    def _(self, value: XComIterable, digest: hashlib._Hash, failed: list[int], offset: int = 0) -> int | None:
        if value.try_number is None:
            return self._digest_items(value, digest, failed, offset, step=1)
        # The handle names the attempt that pushed the items: no item needs reading.
        return self._digest_whole(value.serialize(), digest, held=len(value))

    @_digest_value.register(_MapResult)
    def _(self, value: _MapResult, digest: hashlib._Hash, failed: list[int], offset: int = 0) -> int | None:
        return self._digest_parts(value, [value.value], digest, failed, offset)

    @_digest_value.register(_ZipResult)
    @_digest_value.register(_ConcatResult)
    def _(
        self, value: _ZipResult | _ConcatResult, digest: hashlib._Hash, failed: list[int], offset: int = 0
    ) -> int | None:
        return self._digest_parts(value, value.values, digest, failed, offset)

    @staticmethod
    def _digest_whole(value: Any, digest: hashlib._Hash, *, held: int) -> int:
        """Feed ``value``, read whole, to ``digest`` as one line; return the ``held`` items it counts for."""
        digest.update(to_canonical_json(value).encode() + b"\n")
        return held

    def _digest_parts(
        self, wrapper: Any, parts: Sequence[Any], digest: hashlib._Hash, failed: list[int], offset: int
    ) -> int | None:
        """
        Feed each value ``wrapper`` (a ``.map()``, ``.zip()`` or ``.concat()``) wraps, in turn.

        Each part is preceded by a line naming the wrapper; its callables are code, left out as the
        operator's own code is.
        """
        held = 0
        for part in parts:
            digest.update(f"#{type(wrapper).__name__}\n".encode())
            if (part_held := self._digest_value(part, digest, failed, offset + held)) is None:
                return None
            held += part_held
        return held

    def _digest_items(
        self, items: Sequence[Any], digest: hashlib._Hash, failed: list[int], offset: int, *, step: int
    ) -> int | None:
        """
        Feed every item of the lazy sequence ``items`` to ``digest``, in order; None after a kill.

        ``step`` items are read in one request, where the sequence reads several at once.
        """
        length = len(items)
        for start in range(0, length, step):
            for position, read in enumerate(_item_texts(items, start, min(start + step, length)), start):
                if isinstance(read, Exception):
                    failed.append(offset + position)
                    text = json.dumps({UNREADABLE_ITEM: type(read).__qualname__})
                else:
                    text = read
                digest.update(text.encode())
                digest.update(b"\n")
            if self._stop_requested():
                return None
        return length


def _item_texts(items: Sequence[Any], start: int, stop: int) -> Iterator[str | Exception]:
    """
    Yield the canonical JSON of each item of ``items`` from ``start`` to ``stop``, or what reading it raised.

    More than one item is read in one slice; a slice that cannot be read is read again one item at a
    time, so that the items that can be read still count.
    """
    chunk = None
    if stop - start > 1:
        try:
            chunk = items[start:stop]
        except Exception:
            chunk = None
    if chunk is not None and len(chunk) == stop - start:
        for position in range(len(chunk)):
            yield _text_or_error(chunk, position)
        return
    for position in range(start, stop):
        yield _text_or_error(items, position)


def _text_or_error(items: Sequence[Any], position: int) -> str | Exception:
    """Return the canonical JSON of ``items[position]``, or what reading or serializing it raised."""
    try:
        return to_canonical_json(items[position])
    except Exception as e:
        return e


class _UpstreamInputs:
    """
    The ``.partial()`` kwargs an upstream task provides, as one run's indexed tasks render them.

    Clearing the upstream together with the task can change them while an index's iterated input
    stays the same, so they belong in the fingerprint. Only XComArg values count, read back from the
    rendered operator wherever they sit, at the top level or at any depth of the mappings, lists and
    tuples a partial kwarg holds, such as a ``@task``'s ``op_kwargs`` and ``op_args``. Other
    templated values are left out on purpose: one like ``{{ ti.try_number }}`` changes with every
    attempt and would make every checkpoint look stale.

    They are the same for every index, so the first indexed task to ask serializes and hashes them,
    under the lock, and every index starts from a copy of that digest: an upstream value of
    megabytes is hashed once per run, not once per index.

    :param partial_kwargs: the iterated operator's ``.partial()`` kwargs, as written in the DAG.
    :param lazy_digests: the run's digests of lazy upstream values, which stand for those values.
    """

    __slots__ = ("_declared", "_digest", "_lazy_digests", "_lock")

    def __init__(self, partial_kwargs: Mapping[str, Any], lazy_digests: _LazyDigests) -> None:
        self._declared = {
            key: value for key, value in partial_kwargs.items() if any(XComArg.iter_xcom_references(value))
        }
        self._lazy_digests = lazy_digests
        self._digest: hashlib._Hash | None | ArgNotSet = NOTSET
        self._lock = threading.Lock()

    def start_digest(self, unmapped_task: BaseOperator) -> hashlib._Hash | None:
        """
        Return a digest that has taken them in, for one index to go on with.

        None when serde cannot serialize one of them.

        Their canonical JSON is taken once per run from ``unmapped_task`` once rendered, and hashed
        once; each call gets a copy of that state, which is what ``hash.copy()`` is for. Without a
        partial kwarg from an upstream the digest is empty.
        """
        if not self._declared:
            return hashlib.sha256()
        with self._lock:
            if isinstance(self._digest, ArgNotSet):
                try:
                    text = to_canonical_json(self.collect(unmapped_task))
                    self._digest = hashlib.sha256(text.encode() + b"\n")
                except (TypeError, ValueError, AttributeError, RecursionError):
                    self._digest = None
            digest = self._digest
        return None if digest is None else digest.copy()

    def collect(self, unmapped_task: BaseOperator) -> dict[str, Any]:
        """Collect the rendered value of every XComArg in the partial kwargs, by its path."""
        inputs: dict[str, Any] = {}
        for key, value in self._declared.items():
            self._collect(key, value, getattr(unmapped_task, key, None), inputs)
        return inputs

    def _collect(self, path: str, declared: Any, rendered: Any, inputs: dict[str, Any]) -> None:
        """
        Record under its path the rendered value of every XComArg in ``declared``, at any depth.

        ``declared`` is a partial kwarg as written in the Dag and ``rendered`` the same value once
        rendered, walked side by side: a mapping by key (``op_kwargs.cfg.x``), a list or tuple by
        position (``op_args[0]``). A part rendered into another shape than it was declared in is
        recorded as None. A lazy sequence, any but :data:`EAGER_SEQUENCES`, is recorded as the digest
        of its items.
        """
        if isinstance(declared, XComArg):
            inputs[path] = (
                self._lazy_digests.get_digest(path, rendered)
                if isinstance(rendered, Sequence) and not isinstance(rendered, EAGER_SEQUENCES)
                else rendered
            )
        elif isinstance(declared, Mapping):
            for name, nested in declared.items():
                value = rendered.get(name) if isinstance(rendered, Mapping) else None
                self._collect(f"{path}.{name}", nested, value, inputs)
        elif isinstance(declared, (list, tuple)):
            for position, nested in enumerate(declared):
                value = (
                    rendered[position]
                    if isinstance(rendered, (list, tuple)) and position < len(rendered)
                    else None
                )
                self._collect(f"{path}[{position}]", nested, value, inputs)


class InputFingerprint:
    """
    Fingerprint the input of each indexed task of one run of an iterated task.

    A retry may run on another input than the attempt that wrote the checkpoints: the upstream was
    cleared together with the task and produced other values. An index then no longer means the same
    work, and replaying its result would hand downstream a value computed from the old value. The
    fingerprint stored on each checkpoint tells the two apart. The input is an index's own iterated
    kwargs plus the run's :class:`_UpstreamInputs`.

    :param partial_kwargs: the iterated operator's ``.partial()`` kwargs, as written in the DAG.
    :param stop_requested: whether the run was asked to stop; a kill ends the read of a large lazy
        upstream before its next request.
    :param log: the iterated task's logger, for a lazy upstream item that cannot be read.
    """

    __slots__ = ("upstream_inputs",)

    def __init__(
        self, partial_kwargs: Mapping[str, Any], *, stop_requested: Callable[[], bool], log: Logger
    ) -> None:
        self.upstream_inputs = _UpstreamInputs(
            partial_kwargs, _LazyDigests(stop_requested=stop_requested, log=log)
        )

    def compute(self, mapped_kwargs: Mapping[str, Any], unmapped_task: BaseOperator) -> str | None:
        """
        Return the fingerprint of one indexed task's input, or None when serde cannot serialize it.

        Taken once ``unmapped_task`` is rendered, so the partial kwargs an upstream provides are in it
        with their value. An index without partial kwargs from an upstream is digested by its iterated
        kwargs alone. An input without a digest has no checkpoint it can be matched to: it runs again.
        """
        digest = self.upstream_inputs.start_digest(unmapped_task)
        if digest is None:
            return None
        try:
            serialized = to_canonical_json(mapped_kwargs)
        except (TypeError, ValueError, AttributeError, RecursionError):
            return None
        digest.update(serialized.encode())
        return digest.hexdigest()
