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
The interfaces of the YAML Dag models, for type checking only.

A document is parsed into a tree of nodes, and each node fills one or more
roles: a value in ``with:`` or ``run:``, something to expand over, or a source
for ``$zip`` and ``$concat``. Each role is a protocol here. A union of nodes,
such as ``Value`` or ``ExpandSource`` in the models, holds only nodes that fill
its role, and ``_check_node_roles()`` lists each node by the roles it fills,
so mypy checks every node against them. A new node goes in that list too.

The builder implements ``ArgumentContext``, which a node calls back into to
turn itself into an operator argument.
"""

from __future__ import annotations

import datetime
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any, Protocol, TypeAlias, TypeVar

from airflow.sdk.importers.yaml_importer.models._mapping import (
    ConcatRef,
    ExpandPlaceholder,
    ExpandRef,
    KwargsListSource,
    LiteralListSource,
    ZipRef,
)
from airflow.sdk.importers.yaml_importer.models._values import (
    ArgRef,
    ConstRef,
    EnvsubRef,
    FileRef,
    ImportArgumentLiteral,
    ImportRef,
    ImportTemplateRef,
    Literal,
    MappedArgRef,
    TemplateRef,
    XComRef,
)

if TYPE_CHECKING:
    from airflow.sdk import XComArg
    from airflow.sdk.definitions._internal.expandinput import MappedArgument
    from airflow.sdk.definitions._internal.templater import LiteralValue
    from airflow.sdk.importers.yaml_importer.models._values import Value, _MarkerFlags

_T = TypeVar("_T")

ExpandArgument: TypeAlias = "list[Any] | XComArg"
"""What ``expand()`` or ``expand_kwargs()`` takes for one source."""

OperatorArgument: TypeAlias = (
    "str | int | float | bool | datetime.datetime | datetime.date | None | "  # Plain values.
    "XComArg | LiteralValue | "  # Airflow values.
    "list[OperatorArgument] | dict[str, OperatorArgument]"  # Nested (recursive types).
)
"""What a value becomes as an operator argument."""


class ArgumentContext(Protocol):
    """What a value model needs from the builder to turn itself into an operator argument."""

    def build_xcom_arg(self, ref: XComRef) -> XComArg: ...
    def build_mapped_argument(self, ref: MappedArgRef) -> MappedArgument: ...
    def read_file(self, path: str) -> str: ...
    def ensure_literal(self, value: _T, *, rendered: bool) -> _T | LiteralValue: ...
    def evaluate_import(self, ref: ImportRef) -> Any: ...


class ArgumentNode(Protocol):
    """An argument's whole value in ``with:`` or ``run:``."""

    def iter_dependency_task_ids(self) -> Iterator[str]:
        """Task ids this node references via XCom."""
        ...


class ValueNode(ArgumentNode, Protocol):
    """A value anywhere in ``with:`` or ``run:``, including nested in a literal."""

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        """Why a ``run:`` handler cannot bind this node, or None."""
        ...

    def build_marker_flags(self) -> _MarkerFlags:
        """Whether this node needs rendering and whether it carries a marker."""
        ...

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> OperatorArgument:
        """Turn this node into an operator argument."""
        ...

    def as_field_argument(
        self,
        ctx: ArgumentContext,
        coerce: Callable[[Any], Any],
        *,
        rendered: bool,
    ) -> OperatorArgument:
        """
        Turn this node into the whole value of an operator field.

        Plain YAML, in a literal or a ``$const``, is converted to the field's
        type with *coerce*, and kept literal if the field is *rendered*. So is
        the string from an ``$envsub``, given to *coerce* as an
        ``EnvsubValue``. Other markers (``$x``, ``$t``, ``$f``, ``$import``)
        build their own values and skip *coerce*.
        """
        ...


class SourceNode(Protocol):
    """Something to expand over, or to combine with ``$zip`` or ``$concat``."""

    def iter_dependency_task_ids(self) -> Iterator[str]:
        """Task ids this source references via XCom."""
        ...

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        """Yield the XCom references this source expands over."""
        ...


class ExpandSourceNode(SourceNode, Protocol):
    """What an argument-level ``$expand`` expands over."""

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> ExpandArgument:
        """Build what ``expand()`` takes; *coerce* converts one literal item."""
        ...


class KwargsSourceNode(SourceNode, Protocol):
    """What the ``$expand`` key expands over, as ``expand_kwargs()``."""

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> ExpandArgument:
        """Build what ``expand_kwargs()`` takes; *build_value* builds a literal row's value."""
        ...


class SourceItemNode(SourceNode, Protocol):
    """What ``$zip`` and ``$concat`` combine."""

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        """Build the XCom reference this source is."""
        ...


def _check_node_roles() -> None:
    """List each node by the roles it fills, so mypy checks it against them; never called."""
    _: tuple[type[ArgumentNode], ...] = (ExpandRef, ExpandPlaceholder)
    _values: tuple[type[ValueNode], ...] = (
        ArgRef,
        MappedArgRef,
        XComRef,
        TemplateRef,
        FileRef,
        ConstRef,
        EnvsubRef,
        ImportRef,
        ImportTemplateRef,
        Literal,
        ImportArgumentLiteral,
    )
    _expand: tuple[type[ExpandSourceNode], ...] = (LiteralListSource, XComRef, ZipRef, ConcatRef)
    _kwargs: tuple[type[KwargsSourceNode], ...] = (KwargsListSource, XComRef, ZipRef, ConcatRef)
    _items: tuple[type[SourceItemNode], ...] = (XComRef, ZipRef, ConcatRef)
