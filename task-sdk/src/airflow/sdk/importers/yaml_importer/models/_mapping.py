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
"""Task mapping in the YAML Dag format: ``$expand`` and the sources it expands over."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any

from pydantic import AliasChoices, Discriminator, Field, RootModel, Tag, field_validator, model_validator

from airflow.sdk.importers.yaml_importer.models._values import (
    _MISPLACED_TAG,
    ARG_KEY,
    CONCAT_KEY,
    EXPAND_KEY,
    EXPAND_KEYWORD,
    IMPORT_KEY,
    KEYWORD_KEY,
    MAP_KEY,
    ZIP_KEY,
    Literal,
    Value,
    XComRef,
    _contains_import,
    _get_marker_key,
    _get_marker_tag,
    _MarkerRef,
    _Misplaced,
    resolve_untyped_markers,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from airflow.sdk import XComArg
    from airflow.sdk.importers.yaml_importer.models._protocols import (
        ArgumentContext,
        ExpandArgument,
        SourceNode,
    )

_LIST_TAG = "list"


def _iter_source_dependency_task_ids(sources: Iterable[SourceNode]) -> Iterator[str]:
    for source in sources:
        yield from source.iter_dependency_task_ids()


def _iter_source_xcom_refs(sources: Iterable[SourceNode]) -> Iterator[XComRef]:
    for source in sources:
        yield from source.iter_xcom_refs()


def _source_discriminator(v: Any) -> str | None:
    """Route a raw mapping source by its marker key; a list is a literal source."""
    # The list sources are the only root models among the sources, and
    # RootModel itself is not copied by Cadwyn.
    if isinstance(v, (list, RootModel)):
        return _LIST_TAG
    if tag := _get_marker_tag(v, (XComRef, ZipRef, ConcatRef)):
        return tag
    if _get_marker_key(v) in (ARG_KEY, IMPORT_KEY, MAP_KEY):
        return _MISPLACED_TAG
    return None


class LiteralListSource(RootModel):
    """A literal list to expand over; its items are literal values."""

    root: list[Value]

    @model_validator(mode="after")
    def _reject_markers(self):
        if any(item.build_marker_flags().has_marker or _contains_import(item) for item in self.root):
            raise ValueError("a literal list to expand over cannot contain a marker; expand over $x instead")
        return self

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return iter(())

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> list[Any]:
        """Return each item, coerced as the argument it is expanded into."""
        return [item.as_field_argument(ctx, coerce, rendered=False) for item in self.root]


class KwargsListSource(RootModel):
    """A literal list for ``expand_kwargs()``; each item is a mapping, or ``$x`` for a whole row."""

    root: list[Value]

    @model_validator(mode="after")
    def _check_items(self):
        for item in self.root:
            match item:
                case XComRef() | Literal(root=dict()):
                    pass
                case _:
                    raise ValueError("each item of a literal $expand list must be a mapping or $x")
        return self

    def iter_dependency_task_ids(self) -> Iterator[str]:
        for item in self.root:
            yield from item.iter_dependency_task_ids()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        for item in self.root:
            if isinstance(item, XComRef):
                yield item

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> list[Any]:
        """Return each row; *build_value* builds each value of a mapping from its key and value."""
        rows: list[Any] = []
        for item in self.root:
            match item:
                case Literal(root=dict() as row):
                    rows.append({key: build_value(key, value) for key, value in row.items()})
                case _:
                    rows.append(item.as_operator_argument(ctx, rendered=False))
        return rows


_SOURCE_DISCRIMINATOR = Discriminator(
    _source_discriminator,
    custom_error_type="invalid_expand_source",
    custom_error_message="expected a list, $x, $zip or $concat",
)


class ZipRef(_MarkerRef):
    """Python's ``zip()`` over several sources; ``default`` fills the shorter ones."""

    _marker_keys = (ZIP_KEY,)
    _operand_field = "sources"
    _unset_options = ("default",)

    sources: list[_SourceItem] = Field(
        serialization_alias=ZIP_KEY,
        validation_alias=AliasChoices(ZIP_KEY),
        min_length=1,
        title="Sources to zip",
    )
    default: Any = Field(default=None, title="Value for a missing item")

    @property
    def has_default(self) -> bool:
        """Whether ``default`` is set; ``default: null`` is a default of None."""
        return "default" in self.model_fields_set

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return _iter_source_dependency_task_ids(self.sources)

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return _iter_source_xcom_refs(self.sources)

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        first, *rest = (source.as_xcom_arg(ctx) for source in self.sources)
        if self.has_default:
            default = resolve_untyped_markers(self.default, reject_others=False)
            return first.zip(*rest, fillvalue=default)
        return first.zip(*rest)

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> XComArg:
        return self.as_xcom_arg(ctx)

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> XComArg:
        return self.as_xcom_arg(ctx)


class ConcatRef(_MarkerRef):
    """Python's ``concat()`` of several sources."""

    _marker_keys = (CONCAT_KEY,)
    _operand_field = "sources"

    sources: list[_SourceItem] = Field(
        serialization_alias=CONCAT_KEY,
        validation_alias=AliasChoices(CONCAT_KEY),
        min_length=1,
        title="Sources to concatenate",
    )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return _iter_source_dependency_task_ids(self.sources)

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return _iter_source_xcom_refs(self.sources)

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        first, *rest = (source.as_xcom_arg(ctx) for source in self.sources)
        return first.concat(*rest)

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> XComArg:
        return self.as_xcom_arg(ctx)

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> XComArg:
        return self.as_xcom_arg(ctx)


_SourceItem = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(
        _source_discriminator,
        custom_error_type="invalid_combined_source",
        custom_error_message="expected $x, $zip or $concat",
    ),
]
"""What ``$zip`` and ``$concat`` combine: XCom references, as Python's ``zip()`` and ``concat()`` take."""


ExpandSource = Annotated[
    Annotated[LiteralListSource, Tag(_LIST_TAG)]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    _SOURCE_DISCRIMINATOR,
]
"""What an argument-level ``$expand`` expands over."""

KwargsSource = Annotated[
    Annotated[KwargsListSource, Tag(_LIST_TAG)]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    _SOURCE_DISCRIMINATOR,
]
"""What the ``$expand`` key of ``with:`` or ``run:`` expands over, as ``expand_kwargs()``."""


class ExpandRef(_MarkerRef):
    """An argument that takes one element of its source per instance, as Python's ``expand()``."""

    _marker_keys = (EXPAND_KEY,)
    _operand_field = "source"

    source: ExpandSource = Field(
        serialization_alias=EXPAND_KEY,
        validation_alias=AliasChoices(EXPAND_KEY),
        title="Source to expand over",
    )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return self.source.iter_dependency_task_ids()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return self.source.iter_xcom_refs()

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> ExpandArgument:
        """Build what ``expand()`` takes for this argument; *coerce* converts one literal item."""
        return self.source.as_expand_argument(ctx, coerce)


class ExpandPlaceholder(_MarkerRef):
    """A ``run:`` argument that each ``$expand`` element sets, as ``expand_kwargs()`` does."""

    _marker_keys = (KEYWORD_KEY,)
    _operand_field = "keyword"
    _unset_options = ("default",)

    keyword: str = Field(
        serialization_alias=KEYWORD_KEY,
        validation_alias=AliasChoices(KEYWORD_KEY),
        title="Keyword",
        json_schema_extra={"enum": [EXPAND_KEYWORD]},
    )
    default: Any = Field(default=None, title="Value when an element leaves the argument out")

    @field_validator("keyword")
    @classmethod
    def _check_keyword(cls, v: str) -> str:
        if v != EXPAND_KEYWORD:
            raise ValueError(f"unknown keyword {v!r}; only {{$: expand}} is valid")
        return v

    @property
    def has_default(self) -> bool:
        """Whether ``default`` is set; ``default: null`` is a default of None."""
        return "default" in self.model_fields_set

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())


LiteralListSource.model_rebuild()
KwargsListSource.model_rebuild()
ZipRef.model_rebuild()
ConcatRef.model_rebuild()
ExpandRef.model_rebuild()
