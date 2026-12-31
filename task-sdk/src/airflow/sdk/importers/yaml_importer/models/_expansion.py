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
The two ways ``$expand`` maps a task or group.

``$expand`` on arguments maps as ``expand()`` does, and the ``$expand`` key as
``expand_kwargs()`` does. A task or group uses one of them at most.
"""

from __future__ import annotations

import abc
import functools
from typing import TYPE_CHECKING, Any

import attrs

from airflow.sdk.definitions.decorators.task_group import build_group_expand, build_group_expand_kwargs
from airflow.sdk.importers.yaml_importer.models._mapping import ExpandPlaceholder, ExpandRef, KwargsListSource
from airflow.sdk.importers.yaml_importer.models._values import Literal

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterator, Mapping

    from airflow.sdk.definitions._internal.expandinput import (
        DictOfListsExpandInput,
        ListOfDictsExpandInput,
        MappedArgument,
    )
    from airflow.sdk.importers.yaml_importer.models._mapping import KwargsSource
    from airflow.sdk.importers.yaml_importer.models._protocols import ArgumentContext
    from airflow.sdk.importers.yaml_importer.models._values import Value, XComRef


@attrs.define(kw_only=True)
class ExpansionHooks:
    """How to build what a task or group expands over."""

    context: ArgumentContext
    """Builds the sources of ``$expand`` on arguments."""
    coerce: Callable[[str, Any], Any]
    """Converts a literal item an argument expands over, given its name."""
    kwargs_context: ArgumentContext
    """Builds the source of the ``$expand`` key."""
    build_row_value: Callable[[str, Value], Any]
    """Builds a value of a literal row of the ``$expand`` key, given its key."""


class Expansion(abc.ABC):
    """What maps a task or group."""

    @property
    @abc.abstractmethod
    def names(self) -> Collection[str]:
        """The names of the mapped arguments, in document order."""

    @abc.abstractmethod
    def iter_xcom_refs(self) -> Iterator[XComRef]:
        """Yield the XCom references expanded over."""

    @abc.abstractmethod
    def find_elements_missing(self, name: str) -> list[int]:
        """Return the indexes of literal ``$expand`` mappings without *name*."""

    @abc.abstractmethod
    def get_defaults(self) -> dict[str, Any]:
        """Return the defaults written on mapped arguments, by name."""

    @abc.abstractmethod
    def build_group(
        self, hooks: ExpansionHooks
    ) -> tuple[DictOfListsExpandInput | ListOfDictsExpandInput, dict[str, MappedArgument]]:
        """
        Build what a group expands over.

        This also returns the argument each mapped name is read as.
        """

    @abc.abstractmethod
    def expand(self, make_partial: Callable[[], Any], hooks: ExpansionHooks) -> Any:
        """
        Map the operator that *make_partial* starts.

        *make_partial* is called after what to expand over is built.
        """


@attrs.define
class ArgumentExpansion(Expansion):
    """``$expand`` on individual arguments."""

    arguments: dict[str, ExpandRef]

    @property
    def names(self) -> Collection[str]:
        return self.arguments.keys()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        for value in self.arguments.values():
            yield from value.iter_xcom_refs()

    def find_elements_missing(self, name: str) -> list[int]:
        return []

    def get_defaults(self) -> dict[str, Any]:
        return {}

    def build_group(self, hooks: ExpansionHooks) -> tuple[DictOfListsExpandInput, dict[str, MappedArgument]]:
        return build_group_expand(self._build_arguments(hooks))

    def expand(self, make_partial: Callable[[], Any], hooks: ExpansionHooks) -> Any:
        arguments = self._build_arguments(hooks)
        return make_partial().expand(**arguments)

    def _build_arguments(self, hooks: ExpansionHooks) -> dict[str, Any]:
        return {
            name: value.as_expand_argument(hooks.context, functools.partial(hooks.coerce, name))
            for name, value in self.arguments.items()
        }


@attrs.define
class KwargsExpansion(Expansion):
    """The ``$expand`` key, whose elements set the ``{$: expand}`` arguments."""

    source: KwargsSource
    placeholders: dict[str, ExpandPlaceholder]

    @property
    def names(self) -> Collection[str]:
        return self.placeholders.keys()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return self.source.iter_xcom_refs()

    def find_elements_missing(self, name: str) -> list[int]:
        rows = self.source.root if isinstance(self.source, KwargsListSource) else []
        return [
            i
            for i, row in enumerate(rows)
            if isinstance(row, Literal) and isinstance(row.root, dict) and name not in row.root
        ]

    def get_defaults(self) -> dict[str, Any]:
        return {name: value.default for name, value in self.placeholders.items() if value.has_default}

    def build_group(self, hooks: ExpansionHooks) -> tuple[ListOfDictsExpandInput, dict[str, MappedArgument]]:
        return build_group_expand_kwargs(self._build_source(hooks), self.names)

    def expand(self, make_partial: Callable[[], Any], hooks: ExpansionHooks) -> Any:
        source = self._build_source(hooks)
        return make_partial().expand_kwargs(source)

    def _build_source(self, hooks: ExpansionHooks) -> Any:
        return self.source.as_expand_kwargs_argument(hooks.kwargs_context, hooks.build_row_value)


def build_expansion(arguments: Mapping[str, Any], expand_kwargs: KwargsSource | None) -> Expansion | None:
    """
    Build the expansion of a task or group, or None if it is not mapped.

    :param arguments: The arguments of the task or group.
    :param expand_kwargs: What its ``$expand`` key expands over, if it has one.
    """
    if expand_kwargs is not None:
        placeholders = {k: v for k, v in arguments.items() if isinstance(v, ExpandPlaceholder)}
        return KwargsExpansion(expand_kwargs, placeholders)
    if mapped := {k: v for k, v in arguments.items() if isinstance(v, ExpandRef)}:
        return ArgumentExpansion(mapped)
    return None
