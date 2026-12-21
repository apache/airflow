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
them, and the languages it may be written in. :meth:`DocumentSpec.check` checks loaded documents
against it, before they are embedded, and returns what it found in each one, so the task decides
what to log, report or fail on.

Experimental: the spec format and this API can change in a minor release of this provider.
"""

from __future__ import annotations

import datetime
import json
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal

import yaml
from pydantic import BaseModel, BeforeValidator, Field, model_validator

if TYPE_CHECKING:
    import os

    from airflow.sdk import Param

__all__ = ["DocumentField", "DocumentResult", "DocumentSpec", "Problem", "Section", "SpecCheck"]


def _normalize_count(value: Any) -> Any:
    # YAML reads ``count: 1`` as a number.
    return str(value) if isinstance(value, int) and not isinstance(value, bool) else value


# How many values a field takes, or how many times a section appears: "1", "0-1", "1+", "0+", or
# in general "N", "N+" or "N-M".
Count = Annotated[
    str,
    BeforeValidator(_normalize_count),
    Field(pattern=r"^\d+(\+|-\d+)?$", description='"N", "N+" or "N-M", such as "1", "1+" or "0-1"'),
]
Datatype = Literal["String", "Integer", "Decimal", "Date", "Url"]
IfMissing = Literal["keep", "hold_back"]

_LANGUAGE_TAG = re.compile(r"^[A-Za-z]{2,3}(-[A-Za-z0-9]{1,8})*$")
_PLACEHOLDER = re.compile(r"\{([^{}]*)\}")
# Where a line may start before a heading: spaces, or the start of a table row, as the loader's
# HTML parser writes a heading laid out as a table, with any empty cells before it
# ("|  | Item 1A. | Risk Factors |").
_LINE_START = r"^[ \t]*(?:\|[ \t]*)*"
# What may follow a numbered item before its title: spaces, a period, a colon, a dash, or the cell
# break of a heading laid out as a table row.
_AFTER_ITEM = r"\b[\s.:|–—-]*"
# What must follow the next item's number for it to end the item before it, which tells a heading
# from a reference such as "Item 7 of this report" at the start of a line.
_AFTER_NEXT = r"[ \t]*[.:|–—-]"
_PARAM_TYPES = {
    "String": "string",
    "Integer": "integer",
    "Decimal": "number",
    "Date": "string",
    "Url": "string",
}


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


def _title_pattern(title: str) -> str:
    """Match a title in any case and spacing, with either kind of apostrophe."""
    return r"\s+".join(re.escape(word).replace("'", "['\u2019]") for word in title.split())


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
    if isinstance(value, bool):
        return None
    try:
        return Decimal(str(value)) if isinstance(value, (int, float, Decimal, str)) else None
    except InvalidOperation:
        return None


def _fiscal_year(end: datetime.date, year_end: str) -> int:
    """
    Return the fiscal year a period ending on ``end`` belongs to, for a company whose year ends ``year_end``.

    ``year_end`` is the month and day the company's fiscal year ends, as SEC EDGAR writes it, such
    as "0927". The fiscal year is the year the period ends, plus one when it ends after the
    fiscal-year-end month. A 52/53-week year can end a few days into the next month, so an end in
    a month's first week counts as the month before: Broadcom's fiscal 2025 ended on November 2.
    """
    year, month = end.year, end.month
    if end.day <= 7:
        year, month = (year - 1, 12) if month == 1 else (year, month - 1)
    return year + 1 if month > int(year_end[:2]) else year


class _UniqueKeyLoader(yaml.SafeLoader):
    """A YAML loader that refuses a key repeated in a mapping, which YAML would otherwise let win."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen = set()
        for key_node, _ in node.value:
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

    datatype: Datatype = "String"
    count: Count = "1"
    description: str | None = None
    allowed: list[Any] | None = None
    # A regular expression the value must match, such as '^\d{10}$' for a CIK.
    pattern: str | None = None
    value_range: ValueRange | None = Field(default=None, alias="range")
    # Whether :meth:`DocumentSpec.params` makes a Dag param of this field.
    param: bool = False
    # The field's count applies only when these fields have one of these values, such as
    # ``{state: [Accepted, Completed]}``; otherwise the field is optional.
    when: dict[str, list[Any]] | None = None
    if_missing: IfMissing | None = None
    # The value a document without the field gets, as it is, or from another metadata key.
    default: Any = None
    default_from: str | None = None
    # A field worked out from another one when the document doesn't carry it: ``part`` of the
    # date in field ``from``, its ``year``, or its ``fiscal_year`` for the fiscal year end in
    # field ``year_end``.
    derived_from: str | None = Field(default=None, alias="from")
    part: Literal["year", "fiscal_year"] | None = None
    year_end: str | None = None

    @model_validator(mode="after")
    def _check(self) -> DocumentField:
        if self.pattern is not None:
            re.compile(self.pattern)
        if (self.derived_from is None) != (self.part is None):
            raise ValueError("'from' and 'part' go together")
        if (self.part == "fiscal_year") != (self.year_end is not None):
            raise ValueError("part 'fiscal_year' needs 'year_end', the field holding the fiscal year end")
        return self


class SectionHeadings(BaseModel, extra="forbid"):
    """
    How numbered sections' headings are written, such as a 10-K's "Item 1A".

    ``start`` is a regular expression for a section's heading before its title, with ``{item}``
    where its item goes. ``next`` matches the start of any numbered heading, which ends the
    section before it. A space matches any spacing, and case doesn't matter.
    """

    start: str
    next: str

    @model_validator(mode="after")
    def _check(self) -> SectionHeadings:
        if "{item}" not in self.start:
            raise ValueError("'start' must contain {item}")
        re.compile(self.start.replace("{item}", "1"))
        re.compile(self.next)
        return self

    def start_pattern(self, item: str) -> str:
        return self.start.replace(" ", r"\s+").replace("{item}", re.escape(item))

    def next_pattern(self) -> re.Pattern[str]:
        heading = self.next.replace(" ", r"\s+")
        return re.compile(rf"{_LINE_START}(?:{heading}){_AFTER_NEXT}", re.IGNORECASE | re.MULTILINE)


class Section(BaseModel, extra="forbid"):
    """
    A section a document contains, such as a 10-K's Item 1A, Risk Factors, or an act's final provisions.

    A section with an ``item`` is found by the spec's ``section_headings``. One without is found by
    its title, where the title ends a short heading line: after at most three words, one of them
    with a digit or ending in a colon, such as ``1. Kapitel:`` or ``Chapitre 6``. With languages,
    ``title`` and ``other_titles`` can map each language to its titles.
    """

    item: str | None = None
    title: str | dict[str, str]
    # Other titles writers give the section, such as "Consolidated Financial Statements and
    # Supplementary Data" for a 10-K's Item 8. Reasons and labels still use ``title``.
    other_titles: list[str] | dict[str, list[str]] = []
    description: str | None = None
    count: Count = "1"
    # The fewest characters the section's text may have for it to count, for a section that is
    # short even when written out. Without it, the spec's ``min_section_chars`` applies.
    min_chars: int | None = None
    if_missing: IfMissing | None = None
    when: dict[str, list[Any]] | None = None

    @model_validator(mode="after")
    def _check(self) -> Section:
        if isinstance(self.title, str) and isinstance(self.other_titles, dict):
            raise ValueError("other_titles can be given per language only when the title is")
        return self

    def titles(self, language: str | None = None) -> list[str]:
        """Return the section's titles in ``language``, or in every language when it isn't given or listed."""
        if isinstance(self.title, str):
            return [self.title, *self.other_titles]
        others = self.other_titles if isinstance(self.other_titles, dict) else {}
        if language in self.title:
            return [self.title[language], *others.get(language, [])]
        return [*self.title.values(), *(title for titles in others.values() for title in titles)]

    def main_title(self, language: str | None = None) -> str:
        if isinstance(self.title, str):
            return self.title
        return self.title.get(language or "", next(iter(self.title.values())))

    def heading(self, language: str | None = None) -> str:
        """Return the section's name in results and on its chunks, such as "Item 1A. Risk Factors"."""
        title = self.main_title(language)
        return f"Item {self.item}. {title}" if self.item else title

    def heading_pattern(
        self, headings: SectionHeadings | None, language: str | None = None
    ) -> re.Pattern[str]:
        titles = "|".join(_title_pattern(title) for title in self.titles(language))
        if self.item and headings:
            return re.compile(
                rf"{_LINE_START}{headings.start_pattern(self.item)}{_AFTER_ITEM}(?:{titles})",
                re.IGNORECASE | re.MULTILINE,
            )
        # The title ends a short heading line, after at most three words, one of them numbering: a
        # word with a digit, or one ending in a colon.
        return re.compile(
            r"^[ \t|]*(?:(?=(?:\S+[ \t]+){0,2}(?:\S*\d\S*|\S+:)[ \t])(?:\S+[ \t]+){1,3}?)?"
            rf"(?:{titles})[ \t]*$",
            re.IGNORECASE | re.MULTILINE,
        )


class Problem(BaseModel, frozen=True):
    """
    One thing a document lacks or gets wrong, with its parts kept apart so a task can count them.

    ``kind`` is ``count`` (a field, section or value missing or too many), ``value_datatype``,
    ``value_not_allowed``, ``value_pattern``, ``value_range``, ``short_section`` or ``language``.
    """

    kind: str
    # What the problem is about: a field, a section's heading, or "language".
    about: str
    message: str
    found: Any = None
    expected: Any = None
    holds_back: bool


class DocumentResult(BaseModel, frozen=True):
    """What the check found in one document. It holds no text, so results stay small."""

    # None when a primary-key field is missing, which also holds the document back.
    document_id: str | None
    # The file the document was loaded from, to tell held-back documents apart.
    file_name: str | None = None
    language: str | None = None
    passed: bool
    # Each section by its item, or its title: the length of each time it appears with at least its
    # minimum length, longest first; [] when it doesn't.
    sections: dict[str, list[int]]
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
    # A label that groups related types, such as "US Financials" for the 10-K and 10-Q.
    domain: str | None = None
    document_type: str
    # The spec's own version; every passed document carries it as ``spec_version``.
    version: str
    description: str | None = None
    # The languages documents may be written in, as BCP 47 tags, such as "en" or "de-CH".
    languages: list[str] = []
    fields: dict[str, DocumentField] = {}
    # The fields that identify a document. ``language`` may be one of them, so that each
    # translation is a document of its own.
    primary_key: list[str] = []
    unique_keys: list[list[str]] = []
    # The document's ID, built from the primary key's fields, such as "{cik}/{form_type}/{fiscal_period_end}".
    # Every chunk carries it, so loading a document again replaces its chunks.
    document_id: str | None = None
    sections: list[Section] = []
    section_headings: SectionHeadings | None = None
    # A section counts only where its text is at least this long, so a table of contents line
    # doesn't. A section's own ``min_chars`` takes its place.
    min_section_chars: int = 1

    @model_validator(mode="after")
    def _check(self) -> DocumentSpec:
        for tag in self.languages:
            if not _LANGUAGE_TAG.match(tag):
                raise ValueError(f"{tag!r} is not a language tag, such as 'en' or 'de-CH'")
        known = {*self.fields, "language"} if self.languages else set(self.fields)
        for name in self.primary_key:
            if name not in known:
                raise ValueError(f"primary_key names {name!r}, which is not a field")
            if name in self.fields and self.fields[name].if_missing == "keep":
                raise ValueError(f"{name!r} is in the primary key, so a document without it can't be kept")
        for key in self.unique_keys:
            for name in key:
                if name not in known:
                    raise ValueError(f"unique_keys names {name!r}, which is not a field")
        if self.document_id is not None:
            if not self.primary_key:
                raise ValueError("document_id needs a primary_key")
            for name in _PLACEHOLDER.findall(self.document_id):
                if name not in self.primary_key:
                    raise ValueError(f"document_id uses {{{name}}}, which is not in the primary key")
        for name, field in self.fields.items():
            for other in (field.derived_from, field.year_end, *(field.when or {})):
                if other is not None and other not in known:
                    raise ValueError(f"field {name!r} refers to {other!r}, which is not a field")
        for section in self.sections:
            for other in section.when or {}:
                if other not in known:
                    raise ValueError(
                        f"section {section.heading()!r} refers to {other!r}, which is not a field"
                    )
            for titles in (section.title, section.other_titles):
                if isinstance(titles, dict):
                    if not self.languages:
                        raise ValueError(
                            f"section {section.heading()!r} gives titles per language; list the languages"
                        )
                    unknown = sorted(set(titles) - set(self.languages))
                    if unknown:
                        raise ValueError(
                            f"section {section.heading()!r} has titles in {unknown}, not in languages"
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
        """Return a section's key in the results: its item, or else its title in the spec's first language."""
        return section.item or section.main_title(self.languages[0] if self.languages else None)

    def params(self, **defaults: Any) -> dict[str, Param]:
        """
        Return a Dag param for each field marked ``param``, with the default given for it here.

        The param takes the field's data type and description. A field's count is per document,
        so a param can still take a list, such as the tickers to fetch.
        """
        from airflow.providers.common.compat.sdk import Param

        unknown = sorted(set(defaults) - {name for name, field in self.fields.items() if field.param})
        if unknown:
            raise ValueError(f"No param field named {unknown}; mark a field 'param: true' in the spec")
        params = {}
        for name, field in self.fields.items():
            if not field.param:
                continue
            default = defaults.get(name)
            param_type: str | list[str] = _PARAM_TYPES[field.datatype]
            extra: dict[str, Any] = {"format": "date"} if field.datatype == "Date" else {}
            params[name] = Param(
                default,
                type=param_type if default is not None else [param_type, "null"],
                description=field.description,
                **extra,
            )
        return params

    def check(self, documents: list[dict[str, Any]], *, by_section: bool = False) -> SpecCheck:
        """
        Check loaded documents against the spec, and label the ones that pass for embedding.

        A document's pages are checked together and held back or passed whole: pages with the
        same primary-key values are one document, or, where those can't be read from a page yet,
        pages loaded from the same file. Each passed document carries ``document_type``,
        ``spec_version``, ``document_id``, and ``domain`` and ``language`` when the spec has them,
        and gets any field the spec works out or defaults. With ``by_section``, it becomes one
        document per section found, with the metadata its pages share and the section's heading
        as ``section``. The check logs nothing: the task reads the results.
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
        values = {**metadata, **self._derived(metadata)}
        if len(self.languages) == 1:
            values.setdefault("language", self.languages[0])
        if self.primary_key and all(values.get(name) not in (None, "") for name in self.primary_key):
            return "id:" + json.dumps([str(values[name]) for name in self.primary_key])
        return "file:" + str(metadata.get("file_path") or metadata.get("file_name"))

    def _derived(self, metadata: dict[str, Any]) -> dict[str, Any]:
        """Work out the fields derived from other fields, for a document that doesn't carry them."""
        values = {}
        for name, field in self.fields.items():
            if field.derived_from is None or metadata.get(name) is not None:
                continue
            end = _as_date(metadata.get(field.derived_from))
            if end is None:
                continue
            if field.part == "year":
                values[name] = end.year
            elif field.year_end is not None:
                year_end = metadata.get(field.year_end)
                if isinstance(year_end, str) and re.fullmatch(r"\d{4}", year_end):
                    values[name] = _fiscal_year(end, year_end)
        return values

    def _check_document(
        self, docs: list[dict[str, Any]], *, by_section: bool
    ) -> tuple[DocumentResult, list[dict[str, Any]]]:
        first = docs[0]["metadata"]
        shared = {
            key: value
            for key, value in first.items()
            if all(doc["metadata"].get(key) == value for doc in docs)
        }
        added: dict[str, Any] = self._derived(shared)
        values = {**shared, **added}
        problems: list[Problem] = []
        text = "\n".join(doc["text"] for doc in docs)

        language = self._language(values, text, problems)
        if language is not None:
            added["language"] = values["language"] = language

        for name, field in self.fields.items():
            default = self._check_field(name, field, values, problems)
            if default is not None:
                added[name] = values[name] = default

        document_id = None
        if self.primary_key and all(values.get(name) not in (None, "") for name in self.primary_key):
            if not any(p.holds_back and p.about in self.primary_key for p in problems):
                template = self.document_id or "/".join(f"{{{name}}}" for name in self.primary_key)
                document_id = template.format_map({name: _as_text(values[name]) for name in self.primary_key})
        elif self.primary_key and "language" in self.primary_key and language is None:
            problems.append(
                Problem(
                    kind="language",
                    about="language",
                    message="the language could not be told from the section titles",
                    holds_back=True,
                )
            )

        sections, bodies = self._check_sections(text, values, language, problems)
        result = DocumentResult(
            document_id=document_id,
            file_name=first.get("file_name"),
            language=language,
            passed=not any(problem.holds_back for problem in problems),
            sections=sections,
            problems=problems,
        )
        if not result.passed:
            return result, []

        labels = {"domain": self.domain} if self.domain else {}
        labels |= {"document_type": self.document_type, "spec_version": self.version, **added}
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

    def _language(self, values: dict[str, Any], text: str, problems: list[Problem]) -> str | None:
        """Tell the language: the loader's, else the spec's only one, else the one whose titles matched."""
        if not self.languages:
            return None
        language = values.get("language")
        if language is None and len(self.languages) == 1:
            language = self.languages[0]
        if language is None:
            matches = {
                tag: sum(
                    len(section.heading_pattern(self.section_headings, tag).findall(text))
                    for section in self.sections
                    if isinstance(section.title, dict) and tag in section.title
                )
                for tag in self.languages
            }
            best = max(matches.values(), default=0)
            winners = [tag for tag, found in matches.items() if found == best]
            language = winners[0] if best and len(winners) == 1 else None
        if language is not None and language not in self.languages:
            problems.append(
                Problem(
                    kind="language",
                    about="language",
                    message=f"language {language!r} is not one of {self.languages}",
                    found=language,
                    expected=self.languages,
                    holds_back=False,
                )
            )
        return language

    def _check_field(
        self, name: str, field: DocumentField, values: dict[str, Any], problems: list[Problem]
    ) -> Any:
        """Check one field's values; return the default a document without the field gets, if any."""
        value = values.get(name)
        given = [] if value is None else value if isinstance(value, list) else [value]
        bad = []
        for item in given:
            problem = _value_problem(name, field, item)
            if problem is not None:
                bad.append(problem)
        good = len(given) - len(bad)
        low, high = _bounds(field.count)
        if not _applies(field.when, values):
            low = 0
        holds_back = name in self.primary_key or field.if_missing == "hold_back"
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
            if not given:
                if field.default_from is not None and values.get(field.default_from) is not None:
                    return values[field.default_from]
                return field.default
            return None
        problems += bad
        if high is not None and good > high:
            problems.append(
                Problem(
                    kind="count",
                    about=name,
                    message=f"{name} has {good} values, more than {high}",
                    found=good,
                    expected=field.count,
                    holds_back=False,
                )
            )
        return None

    def find_sections(self, text: str, language: str | None = None) -> dict[str, list[str]]:
        """
        Find each section's text in a document: each time its heading appears, longest first.

        A numbered section runs from its heading to the next numbered heading; a section without
        an item runs to the next heading of any section the spec names. Keyed by
        :meth:`section_key`. With ``language``, only titles in that language are looked for.
        """
        patterns = [
            (section, section.heading_pattern(self.section_headings, language)) for section in self.sections
        ]
        starts = sorted(
            match.start()
            for section, pattern in patterns
            if not (section.item and self.section_headings)
            for match in pattern.finditer(text)
        )
        next_item = self.section_headings.next_pattern() if self.section_headings else None
        found = {}
        for section, pattern in patterns:
            spans = []
            for match in pattern.finditer(text):
                if section.item and next_item is not None:
                    end = next_item.search(text, match.end())
                    stop = end.start() if end else len(text)
                else:
                    stop = next((start for start in starts if start > match.start()), len(text))
                spans.append(text[match.start() : stop].strip())
            found[self.section_key(section)] = sorted(spans, key=len, reverse=True)
        return found

    def _check_sections(
        self, text: str, values: dict[str, Any], language: str | None, problems: list[Problem]
    ) -> tuple[dict[str, list[int]], list[tuple[str, str]]]:
        """Count each section's appearances; return their lengths, and the text of each one to embed."""
        all_spans = self.find_sections(text, language)
        lengths: dict[str, list[int]] = {}
        bodies: list[tuple[str, str]] = []
        for section in self.sections:
            spans = all_spans[self.section_key(section)]
            minimum = self.min_section_chars if section.min_chars is None else section.min_chars
            counted = [span for span in spans if len(span) >= minimum]
            heading = section.heading(language)
            lengths[self.section_key(section)] = [len(span) for span in counted]
            low, high = _bounds(section.count)
            if not _applies(section.when, values):
                low = 0
            holds_back = section.if_missing == "hold_back"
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
        return lengths, bodies


def _as_text(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime.date) else str(value)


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
