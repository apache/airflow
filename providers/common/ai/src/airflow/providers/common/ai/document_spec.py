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
The rules for one type of document, kept in a YAML or JSON spec file apart from the Dag code.

A spec says what a valid document of its type carries and contains: its fields and how many
values each takes, the fields that identify it, the sections it must contain and how to find
them, the documents it relates to, and the languages it may be written in. :meth:`DocumentSpec.check` checks loaded documents
against it, before they are embedded, and returns what it found in each one, so the task decides
what to log, report or fail on.

Experimental: the spec format and this API can change in a minor release of this provider.
"""

from __future__ import annotations

import datetime
import itertools
import json
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal

import yaml
from pydantic import AfterValidator, BaseModel, BeforeValidator, Field, WithJsonSchema, model_validator

if TYPE_CHECKING:
    import os

__all__ = [
    "DocumentField",
    "DocumentResult",
    "DocumentSpec",
    "Problem",
    "RelatedDocument",
    "Relation",
    "Section",
    "SpecCheck",
]


def _normalize_count(value: Any) -> Any:
    # YAML reads ``count: 1`` as a number.
    return str(value) if isinstance(value, int) and not isinstance(value, bool) else value


def _check_count(value: str) -> str:
    low, high = _bounds(value)
    if high is not None and low > high:
        raise ValueError(f"count {value!r} has a minimum above its maximum, so nothing can meet it")
    return value


_COUNT_PATTERN = r"^\d+(\+|-\d+)?$"
# How many values a field takes, or how many times a section appears: "1", "0-1", "1+", "0+", or
# in general "N", "N+" or "N-M". The JSON Schema says what the loader accepts, a whole number
# included, so a spec checked against it in CI loads the same way.
Count = Annotated[
    str,
    BeforeValidator(_normalize_count),
    Field(pattern=_COUNT_PATTERN),
    AfterValidator(_check_count),
    WithJsonSchema(
        {
            "anyOf": [{"type": "integer", "minimum": 0}, {"type": "string", "pattern": _COUNT_PATTERN}],
            "description": '"N", "N+" or "N-M", such as "1", "1+" or "0-1"',
        }
    ),
]
Datatype = Literal["String", "Integer", "Decimal", "Date", "Url"]
IfMissing = Literal["keep", "hold_back"]

_LANGUAGE_TAG = re.compile(r"^[A-Za-z]{2,3}(-[A-Za-z0-9]{1,8})*$")
# A BCP 47 language tag, such as "en" or "de-CH". The spec's own check gives the error message; the
# JSON Schema carries the same pattern.
LanguageTag = Annotated[str, WithJsonSchema({"type": "string", "pattern": _LANGUAGE_TAG.pattern})]
# Characters that make a heading's ``start`` a regular expression rather than plain text.
_REGEX_CHARACTERS = frozenset("\\()[]{}*+?|^$")
# Where a line may start before a heading: spaces, a Markdown heading's marks, or the start of a
# table row, as the loader's HTML parser writes a heading laid out as a table, with any empty cells
# before it ("|  | Item 1A. | Risk Factors |").
_LINE_START = r"^[ \t]*(?:#{1,6}[ \t]+|(?:\|[ \t]*)*)"
# What may follow a numbered item before its title: spaces, a period, a colon, a dash, or the cell
# break of a heading laid out as a table row.
_AFTER_ITEM = r"\b[\s.:|–—-]*"
# What must follow the next item's number for it to end the item before it, which tells a heading
# from a reference such as "Item 7 of this report" at the start of a line.
_AFTER_NEXT = r"[ \t]*[.:|–—-]"
# What may stand before a title on its heading line: at most three words, one of them numbering (a
# word with a digit, or one ending in a colon), such as "1. Kapitel:" or "Chapitre 6".
_NUMBERING = r"(?:(?=(?:\S+[ \t]+){0,2}(?:\S*\d\S*|\S+:)[ \t])(?:\S+[ \t]+){1,3}?)?"
_MARKDOWN_HEADING = re.compile(r"[ ]{0,3}(#{1,6})[ \t]+\S")
_MARKDOWN_FENCE = re.compile(r"[ ]{0,3}(`{3,}|~{3,})(.*)")
# How a citation may write a date, besides 2025-09-27.
_WRITTEN_DATES = ("%B %d, %Y", "%b %d, %Y", "%d %B %Y", "%d %b %Y")


def _bounds(count: str) -> tuple[int, int | None]:
    """Turn a count into its fewest and most values; ``None`` is no limit."""
    if count.endswith("+"):
        return int(count[:-1]), None
    low, _, high = count.partition("-")
    return int(low), int(high or low)


def _describe_count(count: str) -> str:
    low, high = _bounds(count)
    if high is None:
        return f"at least {low}"
    return f"{low}" if low == high else f"{low} to {high}"


def _holds_back(item: DocumentField | Section) -> bool:
    """Whether a document without the item is held back: a required one, unless the spec says ``keep``."""
    if item.if_missing is not None:
        return item.if_missing == "hold_back"
    return _bounds(item.count)[0] > 0


def _title_pattern(title: str) -> str:
    """Match a title in any case and spacing, with either kind of apostrophe."""
    return r"\s+".join(re.escape(word).replace("'", "['\u2019]") for word in title.split())


def _markdown_levels(text: str) -> dict[int, int]:
    """
    Return the level of each Markdown heading in a text, by where its line starts.

    A "#" line inside a fenced code block is a comment, not a heading.
    """
    levels: dict[int, int] = {}
    fence = ""
    position = 0
    for line in text.split("\n"):
        if marks := _MARKDOWN_FENCE.match(line):
            if not fence:
                fence = marks[1]
            elif marks[1].startswith(fence) and not marks[2].strip():
                fence = ""
        elif not fence and (heading := _MARKDOWN_HEADING.match(line)):
            levels[position] = len(heading[1])
        position += len(line) + 1
    return levels


def _applies(when: dict[str, list[Any]] | None, metadata: dict[str, Any]) -> bool:
    """Whether a ``when`` condition holds for a document: each field has one of the listed values."""
    if not when:
        return True
    return all(str(metadata.get(name)) in {str(value) for value in values} for name, values in when.items())


def _as_date(value: Any) -> datetime.date | None:
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str):
        try:
            return datetime.date.fromisoformat(value)
        except ValueError:
            return None
    return None


def _as_number(value: Any) -> Decimal | None:
    """Read a number. NaN and infinity aren't numbers here: compared with a range, NaN would raise."""
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal, str)):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _present(value: Any) -> bool:
    """Whether a metadata value is there: an empty string counts as missing, as EDGAR writes one."""
    return value is not None and not (isinstance(value, str) and not value.strip())


def _values(value: Any) -> list[Any]:
    """Return a field's values in a document's metadata: a list is several, and empty ones don't count."""
    return [item for item in (value if isinstance(value, list) else [value]) if _present(item)]


class _UniqueKeyLoader(yaml.SafeLoader):
    """A YAML loader that refuses a key repeated in a mapping, which YAML would otherwise let win."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen = set()
        for key_node, _ in node.value:
            # A merge key ("<<: *defaults") brings in another mapping's keys. PyYAML merges them
            # below, and a key written out here overrides a merged one, as YAML intends.
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node, deep=deep)
            if key in seen:
                raise yaml.constructor.ConstructorError(
                    "while reading a mapping",
                    node.start_mark,
                    f"found a repeated key {key!r}",
                    key_node.start_mark,
                )
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def _refuse_repeated_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        raise ValueError(f"Repeated keys in a JSON object: {repeated}")
    return dict(pairs)


class ValueRange(BaseModel, extra="forbid"):
    """The smallest and largest value a field may take: numbers, or dates such as 2001-01-01."""

    min: Any = None
    max: Any = None


class DocumentField(BaseModel, extra="forbid", populate_by_name=True):
    """One field a document carries in its metadata, such as a filing's CIK or an AIP's state."""

    datatype: Datatype
    count: Count = "1"
    description: str | None = None
    allowed: list[Any] | None = None
    # A regular expression the value must match, such as '^\d{10}$' for a CIK.
    pattern: str | None = None
    value_range: ValueRange | None = Field(default=None, alias="range")
    # The field's count applies only when these fields have one of these values, such as
    # ``{state: [Accepted, Completed]}``; otherwise the field doesn't apply to the document.
    when: dict[str, list[Any]] | None = None
    if_missing: IfMissing | None = None
    # The value a document without the field gets, as it is, or from another metadata key.
    default: Any = None
    default_from: str | None = None

    @model_validator(mode="after")
    def _check(self) -> DocumentField:
        if self.pattern is not None:
            re.compile(self.pattern)
        return self


class SectionHeadings(BaseModel, extra="forbid"):
    """
    How numbered sections' headings are written, such as a 10-K's "Item 1A".

    ``start`` is a regular expression for a section's heading before its title, with ``{item}``
    where its item goes. ``next`` matches the start of any numbered heading, which ends the
    section before it. A space matches any spacing, and case doesn't matter. ``label`` is how a
    numbered section's name starts in results and on its chunks, such as ``"Article {item}"``;
    when ``start`` is plain text, it is ``start`` itself.
    """

    start: str
    next: str
    label: str | None = None

    @model_validator(mode="after")
    def _check(self) -> SectionHeadings:
        if "{item}" not in self.start:
            raise ValueError("'start' must contain {item}")
        re.compile(self.start.replace("{item}", "1"))
        re.compile(self.next)
        if self.label is not None and "{item}" not in self.label:
            raise ValueError("'label' must contain {item}")
        if self.label is None and _REGEX_CHARACTERS.intersection(self.start.replace("{item}", "")):
            raise ValueError(
                f"'start' {self.start!r} is a regular expression, so give a 'label' to name its "
                "sections by, such as 'Item {item}'"
            )
        return self

    def name(self, item: str) -> str:
        """Return how a numbered section's name starts, such as "Item 1A"."""
        return (self.label or self.start).replace("{item}", item)

    def start_pattern(self, item: str) -> str:
        return self.start.replace(" ", r"\s+").replace("{item}", re.escape(item))

    def next_pattern(self) -> re.Pattern[str]:
        heading = self.next.replace(" ", r"\s+")
        return re.compile(rf"{_LINE_START}(?:{heading}){_AFTER_NEXT}", re.IGNORECASE | re.MULTILINE)


class Section(BaseModel, extra="forbid"):
    """
    A section a document contains, such as a 10-K's Item 1A, Risk Factors, or an AIP's Motivation.

    A section with an ``item`` is found by its number and title, as the spec's
    ``section_headings`` says headings start. One without is found by its title alone, on a
    heading line of its own: a Markdown heading, or else a line that holds only the title, after
    at most three words of numbering, such as ``1. Kapitel:`` or ``Chapitre 6``. A spec for
    documents in several languages lists each language's titles in ``other_titles``.
    """

    item: str | None = None
    title: str
    # Other titles writers give the section, such as "Consolidated Financial Statements and
    # Supplementary Data" for a 10-K's Item 8. Reasons and labels still use ``title``.
    other_titles: list[str] = []
    description: str | None = None
    count: Count = "1"
    # The fewest characters the section's text may have for it to count, for a section that is
    # short even when written out. Without it, the spec's ``min_section_chars`` applies.
    min_chars: int | None = None
    if_missing: IfMissing | None = None
    when: dict[str, list[Any]] | None = None

    def titles(self) -> list[str]:
        return [self.title, *self.other_titles]

    def heading(self, headings: SectionHeadings | None) -> str:
        """Return the section's name in results and on its chunks, such as "Item 1A. Risk Factors"."""
        if self.item is None or headings is None:
            return self.title
        return f"{headings.name(self.item)}. {self.title}"

    def heading_pattern(self, headings: SectionHeadings | None) -> re.Pattern[str]:
        titles = "|".join(_title_pattern(title) for title in self.titles())
        if self.item is None or headings is None:
            pattern = rf"^[ \t]*(?P<marks>#{{1,6}}[ \t]+)?{_NUMBERING}(?:{titles})[ \t]*:?[ \t#]*$"
        else:
            pattern = rf"{_LINE_START}{headings.start_pattern(self.item)}{_AFTER_ITEM}(?:{titles})"
        return re.compile(pattern, re.IGNORECASE | re.MULTILINE)


class Relation(BaseModel, extra="forbid"):
    r"""
    How a document names other documents, such as the AIPs an AIP cites or a 10-Q's 10-K.

    ``match`` maps this document's fields to the other document's. ``cited_as`` lists regular
    expressions for how the text cites it, whose named groups are the other document's fields,
    such as ``AIP-(?P<aip_number>\d+)``; a space matches any spacing. With both, a citation's
    fields and the matched ones together say which document it is.
    """

    document_type: str
    # How this document relates to the other. A label for now: nothing follows it yet.
    kind: Literal["cites", "part_of", "superseded_by"] | None = None
    description: str | None = None
    count: Count = "0+"
    match: dict[str, str] = {}
    cited_as: list[str] = []
    # Look for citations only in this section, by its item, or its title when it has none.
    in_section: str | None = None

    @model_validator(mode="after")
    def _check(self) -> Relation:
        if not self.match and not self.cited_as:
            raise ValueError("a relation needs 'match' or 'cited_as', to say which document it is")
        if self.in_section is not None and not self.cited_as:
            raise ValueError("'in_section' says where to look for citations, so it needs 'cited_as'")
        for pattern in self.cited_as:
            if not re.compile(pattern).groupindex:
                raise ValueError(
                    f"'cited_as' {pattern!r} has no named group, such as (?P<aip_number>\\d+), to say "
                    "which document is cited"
                )
        return self

    def citations(self, text: str) -> list[re.Match[str]]:
        """Return each citation in a text, in the order they appear."""
        patterns = [re.compile(pattern.replace(" ", r"\s+")) for pattern in self.cited_as]
        found = [match for pattern in patterns for match in pattern.finditer(text)]
        return sorted(found, key=lambda match: match.start())


class Problem(BaseModel, frozen=True):
    """
    One thing a document lacks or gets wrong, with its parts kept apart so a task can count them.

    ``kind`` is ``count`` (a field, section or related document missing or too many), ``value_datatype``,
    ``value_not_allowed``, ``value_pattern``, ``value_range``, ``short_section``, ``language``,
    ``document_id`` (no ID could be built from the primary key), or ``defaulted`` (a required field
    was missing and got its default, which never holds a document back).
    """

    kind: str
    # What the problem is about: a field, a section's heading, a relation, or "language".
    about: str
    message: str
    found: Any = None
    expected: Any = None
    holds_back: bool


class RelatedDocument(BaseModel, frozen=True):
    """
    Another document that a document names, whether or not it has been loaded.

    ``values`` are the other document's fields that pick it out, such as ``{"aip_number": 72}``: a
    metadata filter on them, with ``document_type`` as ``spec_document_type``, finds its chunks.
    """

    # The relation's name in the spec, such as "umbrella".
    relation: str
    kind: str | None = None
    document_type: str
    # The citation as the text writes it; None when the document was matched on fields alone.
    cited: str | None = None
    values: dict[str, Any]


class DocumentResult(BaseModel, frozen=True):
    """What the check found in one document. It holds no text, so results stay small."""

    # None for a spec without a primary key, or for a document held back because its ID can't be built.
    document_id: str | None
    # The file the document was loaded from, to tell held-back documents apart.
    file_name: str | None = None
    language: str | None = None
    passed: bool
    # Each section by its item, or its title: the length of each time it appears with at least its
    # minimum length, longest first; [] when it doesn't.
    sections: dict[str, list[int]]
    related: list[RelatedDocument] = []
    problems: list[Problem]


class SpecCheck(BaseModel, frozen=True):
    """What checking documents against a spec found, and the documents that passed, labeled to embed."""

    # The spec's domain, document type and version, such as ``US Financials 10-K 0.3``.
    spec: str
    # Documents checked, passed and held back, and problems by kind.
    summary: dict[str, int]
    results: list[DocumentResult]
    # The documents to embed, with the spec's metadata. They carry the text, so at scale embed them
    # in the same task, or write them to object storage, instead of returning them through XCom.
    passed: list[dict[str, Any]]

    @property
    def held_back(self) -> list[DocumentResult]:
        """The results of the documents held back."""
        return [result for result in self.results if not result.passed]


class DocumentSpec(BaseModel, extra="forbid", populate_by_name=True):
    """The rules for one type of document: what each document must carry, and what it must contain."""

    # The JSON Schema an editor checks a JSON spec against; a YAML spec names it in a comment.
    json_schema: str | None = Field(default=None, alias="$schema")
    # The family of document types, such as "US Financials" for the 10-K and 10-Q, or "Indian Law"
    # for court rulings. With the document type it starts every document's ID, so two specs give the
    # same ID only when they share both; renaming either means indexing the store again.
    domain: str
    document_type: str
    # The spec's own version; every passed document carries it as ``spec_version``.
    version: str
    description: str | None = None
    # The languages documents may be written in, as BCP 47 tags, such as "en" or "de-CH".
    languages: list[LanguageTag] = []
    fields: dict[str, DocumentField] = {}
    # The fields that identify a document. ``language`` may be one of them, so that each
    # translation is a document of its own. A document's ID is the spec's domain and document
    # type, then these fields' values, joined with "/", such as
    # "US Financials/10-K/0000320193/2025-09-27"; a "/" or "%" in a value is percent-encoded, so
    # two documents can't share an ID. Every chunk carries it, so loading a document again
    # replaces its chunks, and documents of other domains and types can share a store.
    primary_key: list[str] = []
    # Fields that identify the document's record in the system it came from, such as a filing's
    # SEC accession number, or the number a court gives a ruling when it publishes it. Several
    # documents may share one, such as the translations of a ruling or a filing's exhibits, so
    # it isn't a key of the document; the Dag matches data from the source on it.
    source_ids: list[str] = []
    sections: list[Section] = []
    section_headings: SectionHeadings | None = None
    # A section counts only where its text is at least this long, so a table of contents line
    # doesn't. A section's own ``min_chars`` takes its place. Required when the spec has sections.
    min_section_chars: int | None = None
    # The other documents each document names, by a name for the relation. They are listed in the
    # results; the check doesn't look for them in the store.
    related: dict[str, Relation] = {}

    @model_validator(mode="after")
    def _check(self) -> DocumentSpec:
        for name, part in (("domain", self.domain), ("document_type", self.document_type)):
            if not part.strip():
                raise ValueError(f"{name} is empty, and it is part of every document's ID")
            if "/" in part:
                raise ValueError(
                    f"{name} {part!r} can't hold a '/', which separates the parts of a document's ID"
                )
        if self.section_headings is None and any(section.item is not None for section in self.sections):
            raise ValueError(
                "a spec whose sections have items needs section_headings, which says how their headings start"
            )
        if self.sections and self.min_section_chars is None:
            raise ValueError(
                "a spec with sections needs min_section_chars, so a table of contents line or a bare "
                "heading doesn't count as a section"
            )
        keys = [self.section_key(section) for section in self.sections]
        if repeated := sorted({key for key in keys if keys.count(key) > 1}):
            raise ValueError(f"more than one section has the item or title {', '.join(repeated)}")
        for tag in self.languages:
            if not _LANGUAGE_TAG.match(tag):
                raise ValueError(f"{tag!r} is not a language tag, such as 'en' or 'de-CH'")
        known = {*self.fields, "language"} if self.languages else set(self.fields)
        for name in self.primary_key:
            if name not in known:
                raise ValueError(f"primary_key names {name!r}, which is not a field")
            field = self.fields.get(name)
            if field is None:
                continue
            # Every document needs one value of each key field, or it has no ID.
            if _bounds(field.count) != (1, 1) or field.when:
                raise ValueError(f'{name!r} is in the primary key, so its count is "1" and it has no "when"')
            if field.if_missing == "keep":
                raise ValueError(f"{name!r} is in the primary key, so a document without it can't be kept")
        for name in self.source_ids:
            if name not in self.fields:
                raise ValueError(f"source_ids names {name!r}, which is not a field")
        for name, field in self.fields.items():
            for other in field.when or {}:
                if other not in known:
                    raise ValueError(f"field {name!r} refers to {other!r}, which is not a field")
            # Asked to hold back a document without the field, a default would never be used.
            if (field.default is not None or field.default_from is not None) and (
                name in self.primary_key or field.if_missing == "hold_back"
            ):
                raise ValueError(f"{name!r} holds a document back when missing, so it can't have a default")
            # A default goes on every document without the field, so it must meet the field's rules.
            for value in _values(field.default):
                if (problem := _value_problem(name, field, value)) is not None:
                    raise ValueError(f"{name!r} has a default that breaks its own rules: {problem.message}")
        for section in self.sections:
            for other in section.when or {}:
                if other not in known:
                    raise ValueError(
                        f"section {self.section_key(section)} refers to {other!r}, which is not a field"
                    )
        for name, relation in self.related.items():
            for field_name in relation.match:
                if field_name not in known:
                    raise ValueError(f"related {name!r} matches {field_name!r}, which is not a field")
            if relation.in_section is not None and relation.in_section not in keys:
                raise ValueError(f"related {name!r} looks in {relation.in_section!r}, which is not a section")
            if relation.document_type == self.document_type:
                # Of this spec's own type, so its fields are known, and a misspelled one is caught.
                named = {*relation.match.values()}
                for pattern in relation.cited_as:
                    named |= re.compile(pattern).groupindex.keys()
                if unknown := sorted(named - known):
                    raise ValueError(
                        f"related {name!r} names {', '.join(unknown)}, which {self.document_type} doesn't have"
                    )
        return self

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> DocumentSpec:
        """Load a spec from a YAML or JSON file. A key repeated in a mapping is refused."""
        path = Path(path)
        text = path.read_text()
        if path.suffix == ".json":
            data = json.loads(text, object_pairs_hook=_refuse_repeated_keys)
        else:
            data = yaml.load(text, Loader=_UniqueKeyLoader)
        return cls.model_validate(data)

    @property
    def label(self) -> str:
        """The spec's domain, document type and version, such as ``US Financials 10-K 0.3``."""
        return " ".join(part for part in (self.domain, self.document_type, self.version) if part)

    def section_key(self, section: Section) -> str:
        """Return a section's key in the results: its item, such as "1A", or its title when it has none."""
        return section.item if section.item is not None else section.title

    def check(self, documents: list[dict[str, Any]], *, by_section: bool = False) -> SpecCheck:
        """
        Check loaded documents against the spec, and label the ones that pass for embedding.

        A document's pages are checked together and held back or passed whole: pages with the
        same primary-key values are one document, or, where those can't be read from a page yet,
        pages loaded from the same file. Each passed document carries ``spec_domain``,
        ``spec_document_type``, ``spec_version``, its ``document_id`` when the spec has a primary
        key, and its ``language`` when the spec lists languages, and gets any field the spec defaults. The ``spec_`` keys say which rules checked it,
        so leave them, and ``language``, out of the text an embedding step embeds. With
        ``by_section``, it becomes one document per section found, with the metadata its pages
        share and the section's heading as ``section``. The check logs nothing: the task reads
        the results.
        """
        groups: dict[str, list[dict[str, Any]]] = {}
        for document in documents:
            groups.setdefault(self._group_key(document["metadata"]), []).append(document)
        results, passed = [], []
        for docs in groups.values():
            result, labeled = self._check_document(docs, by_section=by_section)
            results.append(result)
            passed += labeled
        summary = {
            "documents": len(results),
            "passed": sum(result.passed for result in results),
            "held_back": sum(not result.passed for result in results),
        }
        for result in results:
            for problem in result.problems:
                summary[problem.kind] = summary.get(problem.kind, 0) + 1
        return SpecCheck(spec=self.label, summary=summary, results=results, passed=passed)

    def _group_key(self, metadata: dict[str, Any]) -> str:
        values = dict(metadata)
        if len(self.languages) == 1 and not _present(values.get("language")):
            values["language"] = self.languages[0]
        keys = [_values(values.get(name)) for name in self.primary_key]
        if self.primary_key and all(len(key) == 1 for key in keys):
            return "id:" + json.dumps([_as_text(key[0]) for key in keys])
        return "file:" + str(metadata.get("file_path") or metadata.get("file_name"))

    def _check_document(
        self, docs: list[dict[str, Any]], *, by_section: bool
    ) -> tuple[DocumentResult, list[dict[str, Any]]]:
        first = docs[0]["metadata"]
        shared = {
            key: value
            for key, value in first.items()
            if all(doc["metadata"].get(key) == value for doc in docs)
        }
        added: dict[str, Any] = {}
        values = dict(shared)
        problems: list[Problem] = []
        text = "\n".join(doc["text"] for doc in docs)

        language = self._language(values, problems)
        if language is not None:
            added["language"] = values["language"] = language

        for name, field in self.fields.items():
            default = self._check_field(name, field, values, problems)
            if default is not None:
                added[name] = values[name] = default

        document_id = self._document_id(values, language, problems)
        sections, bodies = self._check_sections(text, values, problems)
        related = self._related(text, bodies, values, problems)
        result = DocumentResult(
            document_id=document_id,
            file_name=first.get("file_name"),
            language=language,
            passed=not any(problem.holds_back for problem in problems),
            sections=sections,
            related=related,
            problems=problems,
        )
        if not result.passed:
            return result, []

        # The spec_ keys say which rules checked the document, apart from any key of its own.
        labels = {
            "spec_domain": self.domain,
            "spec_document_type": self.document_type,
            "spec_version": self.version,
            **added,
        }
        if document_id is not None:
            labels["document_id"] = document_id
        if by_section:
            labeled = [
                {"text": body, "metadata": {**shared, **labels, "section": heading}}
                for heading, body in bodies
            ]
        else:
            labeled = [{**doc, "metadata": {**doc["metadata"], **labels}} for doc in docs]
        return result, labeled

    def _document_id(
        self, values: dict[str, Any], language: str | None, problems: list[Problem]
    ) -> str | None:
        """
        Build the document's ID: the domain and document type, then the primary key's values.

        A document of a spec with a primary key that gets no ID is held back, since its chunks
        couldn't be replaced when it is loaded again.
        """
        if not self.primary_key:
            return None
        keys = {name: _values(values.get(name)) for name in self.primary_key}
        explained = any(p.holds_back and p.about in self.primary_key for p in problems)
        if all(len(key) == 1 for key in keys.values()) and not explained:
            return "/".join([self.domain, self.document_type, *(_id_part(key[0]) for key in keys.values())])
        if "language" in self.primary_key and language is None:
            problems.append(
                Problem(
                    kind="language",
                    about="language",
                    message="the document's language isn't known: the loader gave none, and the spec lists "
                    f"several ({', '.join(self.languages)})",
                    holds_back=True,
                )
            )
        elif not explained:
            missing = [name for name, key in keys.items() if len(key) != 1]
            problems.append(
                Problem(
                    kind="document_id",
                    about="document_id",
                    message=f"no document_id: no single value for {', '.join(missing)}",
                    found=missing,
                    expected=self.primary_key,
                    holds_back=True,
                )
            )
        return None

    def _language(self, values: dict[str, Any], problems: list[Problem]) -> str | None:
        """Tell the language: the loader's, else the spec's only one."""
        if not self.languages:
            return None
        language = values.get("language")
        if not _present(language):
            language = self.languages[0] if len(self.languages) == 1 else None
        if language is not None and language not in self.languages:
            problems.append(
                Problem(
                    kind="language",
                    about="language",
                    message=f"language {language!r} is not one of {self.languages}",
                    found=language,
                    expected=self.languages,
                    # A page in another language would go into an index its readers can't search.
                    holds_back=True,
                )
            )
        return language

    def _check_field(
        self, name: str, field: DocumentField, values: dict[str, Any], problems: list[Problem]
    ) -> Any:
        """
        Check one field's values; return the default a document without the field gets, if any.

        An empty string counts as missing. A field whose ``when`` doesn't hold doesn't apply to the
        document, so it is optional there and gets no default. A default is checked as the
        document's own value would be, since ``default_from`` can bring in any value.
        """
        applies = _applies(field.when, values)
        given = _values(values.get(name))
        default = None
        if not given and applies:
            default = field.default
            if field.default_from is not None and _present(values.get(field.default_from)):
                default = values[field.default_from]
            given = _values(default)
        bad = []
        for item in given:
            problem = _value_problem(name, field, item)
            if problem is not None:
                bad.append(problem)
        good = len(given) - len(bad)
        low, high = _bounds(field.count)
        if not applies:
            low = 0
        in_key = name in self.primary_key
        holds_back = _holds_back(field)
        if good < low:
            if bad:
                problems += [problem.model_copy(update={"holds_back": holds_back}) for problem in bad]
            else:
                message = f"missing {name}" if not given else f"{name} has {good} values, fewer than {low}"
                problems.append(
                    Problem(
                        kind="count",
                        about=name,
                        message=message,
                        found=good,
                        expected=field.count,
                        holds_back=holds_back,
                    )
                )
        else:
            problems += bad
            if high is not None and good > high:
                # Too many values is reported, except in the primary key, where it leaves no ID.
                problems.append(
                    Problem(
                        kind="count",
                        about=name,
                        message=f"{name} has {good} values, more than {high}",
                        found=good,
                        expected=field.count,
                        holds_back=in_key,
                    )
                )
            if low and default is not None:
                problems.append(
                    Problem(
                        kind="defaulted",
                        about=name,
                        message=f"{name} was missing and got its default, {default!r}",
                        found=default,
                        expected=field.count,
                        holds_back=False,
                    )
                )
        return default

    def find_sections(self, text: str) -> dict[str, list[str]]:
        """
        Find each section's text in a document: each time its heading appears, longest first.

        A numbered section runs from its heading to the next numbered heading. One without an item
        runs to the next heading the spec names, or, when its heading is a Markdown one, to the next
        Markdown heading of its level or a higher one, if that comes first. So it keeps its own
        subheadings, and no text is in two sections. Keyed by :meth:`section_key`.
        """
        headings = self.section_headings
        next_item = headings.next_pattern() if headings is not None else None
        levels = _markdown_levels(text) if any(section.item is None for section in self.sections) else {}
        matches = {}
        for section in self.sections:
            found = list(section.heading_pattern(headings).finditer(text))
            if section.item is None:
                # Where the text marks its headings, a line that only looks like one isn't one.
                marked = [match for match in found if match.start() in levels]
                found = marked or [match for match in found if not match["marks"]]
            matches[self.section_key(section)] = found
        starts = sorted(match.start() for found in matches.values() for match in found)
        sections = {}
        for section in self.sections:
            key = self.section_key(section)
            spans = []
            for match in matches[key]:
                start = match.start()
                if section.item is not None and next_item is not None:
                    end = next_item.search(text, match.end())
                    stop = end.start() if end else len(text)
                else:
                    stops = [other for other in starts if other > start]
                    if start in levels:
                        stops += [at for at, level in levels.items() if at > start and level <= levels[start]]
                    stop = min(stops, default=len(text))
                spans.append(text[start:stop].strip())
            sections[key] = sorted(spans, key=len, reverse=True)
        return sections

    def _related(
        self,
        text: str,
        bodies: list[tuple[str, str]],
        values: dict[str, Any],
        problems: list[Problem],
    ) -> list[RelatedDocument]:
        """
        List the other documents a document names, each once per relation, leaving out itself.

        One missing or too many is reported and never holds the document back: the other document
        is often not loaded yet, and this one can be searched without it.
        """
        names = {
            self.section_key(section): section.heading(self.section_headings) for section in self.sections
        }
        related: list[RelatedDocument] = []
        for name, relation in self.related.items():
            matched = [_values(values.get(field)) for field in relation.match]
            # A field with several values, such as a list of AIP numbers, names a document for each.
            bases = [
                dict(zip(relation.match.values(), combination)) for combination in itertools.product(*matched)
            ]
            candidates: list[tuple[str | None, dict[str, Any]]]
            if relation.cited_as:
                where = text
                if relation.in_section is not None:
                    heading = names[relation.in_section]
                    where = "\n".join(body for title, body in bodies if title == heading)
                candidates = [
                    (match[0], {**base, **self._cited_values(match)})
                    for match in relation.citations(where)
                    for base in bases
                ]
            else:
                candidates = [(None, base) for base in bases]
            found: dict[str, RelatedDocument] = {}
            for cited, picked in candidates:
                key = json.dumps({field: _as_text(value) for field, value in picked.items()}, sort_keys=True)
                if not picked or key in found or self._is_itself(relation, picked, values):
                    continue
                found[key] = RelatedDocument(
                    relation=name,
                    kind=relation.kind,
                    document_type=relation.document_type,
                    cited=" ".join(cited.split()) if cited is not None else None,
                    values=picked,
                )
            related += found.values()
            low, high = _bounds(relation.count)
            if len(found) < low or (high is not None and len(found) > high):
                problems.append(
                    Problem(
                        kind="count",
                        about=name,
                        message=f"names {len(found)} documents as {name}, expected "
                        f"{_describe_count(relation.count)}",
                        found=len(found),
                        expected=relation.count,
                        holds_back=False,
                    )
                )
        return related

    def _cited_values(self, citation: re.Match[str]) -> dict[str, Any]:
        """Read a citation's named groups as this spec's fields of the same name are written."""
        return {
            name: _read_as(self.fields[name].datatype, value) if name in self.fields else value
            for name, value in citation.groupdict().items()
            if value is not None
        }

    def _is_itself(self, relation: Relation, picked: dict[str, Any], values: dict[str, Any]) -> bool:
        return relation.document_type == self.document_type and all(
            _as_text(value) in [_as_text(own) for own in _values(values.get(field))]
            for field, value in picked.items()
        )

    def _check_sections(
        self, text: str, values: dict[str, Any], problems: list[Problem]
    ) -> tuple[dict[str, list[int]], list[tuple[str, str]]]:
        """Count each section's appearances; return their lengths, and the text of each one to embed."""
        lengths: dict[str, list[int]] = {}
        bodies: list[tuple[str, str]] = []
        if not self.sections:
            return lengths, bodies
        headings = self.section_headings
        all_spans = self.find_sections(text)
        for section in self.sections:
            spans = all_spans[self.section_key(section)]
            minimum = section.min_chars if section.min_chars is not None else self.min_section_chars or 0
            counted = [span for span in spans if len(span) >= minimum]
            heading = section.heading(headings)
            lengths[self.section_key(section)] = [len(span) for span in counted]
            low, high = _bounds(section.count)
            if not _applies(section.when, values):
                low = 0
            holds_back = _holds_back(section)
            if len(counted) < low:
                if spans:
                    problems.append(
                        Problem(
                            kind="short_section",
                            about=heading,
                            message=f"{heading} has {len(spans[0])} characters, fewer than {minimum}",
                            found=len(spans[0]),
                            expected=minimum,
                            holds_back=holds_back,
                        )
                    )
                else:
                    problems.append(
                        Problem(
                            kind="count",
                            about=heading,
                            message=f"missing {heading}",
                            found=0,
                            expected=section.count,
                            holds_back=holds_back,
                        )
                    )
            elif high is not None and len(counted) > high:
                problems.append(
                    Problem(
                        kind="count",
                        about=heading,
                        message=f"{heading} appears {len(counted)} times, expected "
                        f"{_describe_count(section.count)}",
                        found=len(counted),
                        expected=section.count,
                        holds_back=False,
                    )
                )
            # The longest is taken when the section appears at most once, since a table of contents
            # lists its heading too.
            bodies += [(heading, body) for body in (counted[:1] if high == 1 else counted)]
        # A document in which none of the spec's sections counts would pass with nothing to embed,
        # and its earlier chunks would stay without a word: it isn't the document the spec describes.
        if self.sections and not any(lengths.values()):
            problems.append(
                Problem(
                    kind="count",
                    about="sections",
                    message="none of the spec's sections was found",
                    found=0,
                    expected=[self.section_key(section) for section in self.sections],
                    holds_back=True,
                )
            )
        return lengths, bodies


def _as_text(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime.date) else str(value)


def _read_as(datatype: Datatype, value: str) -> Any:
    """Read a value a citation gives as metadata holds it: a whole number, or a date as 2025-09-27."""
    if datatype == "Integer" and re.fullmatch(r"\d+", value):
        return int(value)
    if datatype == "Date" and _as_date(value) is None:
        written = " ".join(value.split())
        for form in _WRITTEN_DATES:
            try:
                return datetime.datetime.strptime(written, form).date().isoformat()
            except ValueError:
                continue
    return value


def _id_part(value: Any) -> str:
    """Return a key value as part of a document ID, with "%" and "/" percent-encoded so no two IDs collide."""
    return _as_text(value).replace("%", "%25").replace("/", "%2F")


def _value_problem(name: str, field: DocumentField, value: Any) -> Problem | None:
    """Say what is wrong with one of a field's values, or return ``None`` when nothing is."""
    if field.datatype == "String":
        ok = isinstance(value, str)
    elif field.datatype == "Integer":
        ok = not isinstance(value, bool) and (
            isinstance(value, int) or (isinstance(value, str) and re.fullmatch(r"-?\d+", value) is not None)
        )
    elif field.datatype == "Decimal":
        ok = _as_number(value) is not None
    elif field.datatype == "Date":
        ok = _as_date(value) is not None
    else:
        ok = isinstance(value, str) and re.match(r"https?://\S+$", value) is not None
    if not ok:
        return Problem(
            kind="value_datatype",
            about=name,
            message=f"{name}={value!r} is not a {field.datatype}",
            found=value,
            expected=field.datatype,
            holds_back=False,
        )
    if field.allowed is not None and value not in field.allowed and str(value) not in map(str, field.allowed):
        return Problem(
            kind="value_not_allowed",
            about=name,
            message=f"{name}={value!r} is not one of {field.allowed}",
            found=value,
            expected=field.allowed,
            holds_back=False,
        )
    if field.pattern is not None and re.search(field.pattern, _as_text(value)) is None:
        return Problem(
            kind="value_pattern",
            about=name,
            message=f"{name}={value!r} does not match {field.pattern!r}",
            found=value,
            expected=field.pattern,
            holds_back=False,
        )
    if field.value_range is not None and _outside(field, value):
        return Problem(
            kind="value_range",
            about=name,
            message=f"{name}={value!r} is outside {field.value_range.min} to {field.value_range.max}",
            found=value,
            expected=[field.value_range.min, field.value_range.max],
            holds_back=False,
        )
    return None


def _outside(field: DocumentField, value: Any) -> bool:
    """Whether a value is outside the field's range: dates compared as dates, anything else as numbers."""
    if field.value_range is None:
        return False
    bounds = (field.value_range.min, field.value_range.max)
    if field.datatype == "Date":
        found_date, (low_date, high_date) = _as_date(value), map(_as_date, bounds)
        return found_date is not None and (
            (low_date is not None and found_date < low_date)
            or (high_date is not None and found_date > high_date)
        )
    found, (low, high) = _as_number(value), map(_as_number, bounds)
    return found is not None and ((low is not None and found < low) or (high is not None and found > high))
