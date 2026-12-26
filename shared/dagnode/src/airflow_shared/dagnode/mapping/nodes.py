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
The arguments of a mapped task, independent of where they come from.

A Python Dag builds these from its live ``XComArg`` objects, and the Dag processor builds them from a
language SDK's serialized Dag, so both are checked by the same rules in ``rules``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeAlias

RETURN_VALUE_KEY = "return_value"


@dataclass(frozen=True)
class Value:
    """A value written in the Dag file, with no upstream output inside it."""

    value: Any


@dataclass(frozen=True)
class NestedRefs:
    """A list or dict written in the Dag file that holds upstream outputs; *refs* are those outputs."""

    refs: tuple[Node, ...]


@dataclass(frozen=True)
class XComRef:
    """The output of an upstream task."""

    task_id: str
    key: str = RETURN_VALUE_KEY
    producer: str = ""
    """How errors name the upstream task; the task ID when empty."""
    needs_expansion: bool = False
    """Whether the upstream task has several map indexes, so its whole output is a list."""
    is_mapped: bool = False
    """Whether the upstream task itself is mapped, rather than only sitting in a mapped task group."""
    group_ids: tuple[str | None, ...] = ()
    """The mapped task groups of the upstream task, innermost first."""

    @property
    def name(self) -> str:
        return self.producer or repr(self.task_id)


@dataclass(frozen=True)
class Map:
    """``arg.map(f)``."""

    arg: Ref


@dataclass(frozen=True)
class Zip:
    """``a.zip(b, ...)``, with the ``fillvalue`` if one is set."""

    args: tuple[Ref, ...]
    fillvalue: Node | None = None


@dataclass(frozen=True)
class Concat:
    """``a.concat(b, ...)``."""

    args: tuple[Ref, ...]


Ref: TypeAlias = XComRef | Map | Zip | Concat
REF_TYPES = (XComRef, Map, Zip, Concat)
Node: TypeAlias = Value | NestedRefs | Ref

ExpandValue: TypeAlias = Mapping[str, Node] | Ref | Sequence[Ref | Mapping[str, Node]]
"""A mapping for ``expand()``, or an upstream output or a list for ``expand_kwargs()``."""


@dataclass(frozen=True)
class ForeignTask:
    """A task that runs in a language SDK runtime, with the arguments it binds."""

    label: str
    """How errors name the task, such as ``Task 'load'``."""
    args: Mapping[str, Node] = field(default_factory=dict)
    """Arguments bound whole: the call arguments, or the ``partial()`` arguments of a mapped task."""
    expand: ExpandValue | None = None
    strict: bool = True
    """``expand_kwargs(strict=...)``."""
    group_ids: tuple[str | None, ...] = ()
    """The mapped task groups of the task, innermost first."""
