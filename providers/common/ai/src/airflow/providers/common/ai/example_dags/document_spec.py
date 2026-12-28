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
The rules for one document type, kept in a YAML or JSON spec file apart from the Dag code.

``DocumentSpec`` validates a spec file, such as ``filings_10k.spec.yaml``, and checks documents
against it: which metadata each must carry, which values are allowed, which items a filing must
contain, and how chunks are labeled for embedding. The 10-K examples check each filing against
it before embedding. ``DocumentSpec.model_json_schema()`` gives the schema for editors and for
checking specs in CI.

This module defines no Dag, so the examples can import it without loading another example's Dag.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

# Where a line may start before an item heading: spaces, or the start of a table row, as the
# loader's HTML parser writes a heading laid out as a table, with any empty cells before it
# ("|  | Item 1A. | Risk Factors |").
_LINE_START = r"^[ \t]*(?:\|[ \t]*)*"
# The start of any item's heading, such as "Item 1B." or "ITEM 7A -", which ends the item before
# it. A heading starts a line, which tells it from a reference inside a sentence, even one that
# ends the sentence ("...appearing under Item 9A. Our responsibility..."); the punctuation after
# the number, or the cell break of a heading laid out as a table row, tells it from a reference
# such as "Item 7 of this report" at the start of a line. It must be on the number's line: MSFT
# repeats "Item 8" alone at the top of every page of the item, and a page that opens with a table
# row would otherwise end the item there. A cross-reference row such as "| Item 7 | see page 40 |"
# also ends the item before it: cutting an item short there shows up as a short item or a
# held-back filing, where missing a heading would embed the next item's text under this one
# without a sign.
_NEXT_ITEM = re.compile(
    rf"{_LINE_START}item\s+\d{{1,2}}[a-c]?[ \t]*[.:|\u2013\u2014-]", re.IGNORECASE | re.MULTILINE
)


class Section(BaseModel, extra="forbid"):
    """An item a filing must contain, such as Item 1A, Risk Factors."""

    item: str
    title: str
    # Other titles filers give the item, such as "Consolidated Financial Statements and
    # Supplementary Data" for Item 8. Reasons and labels still name the item by ``title``.
    other_titles: list[str] = []
    # The fewest characters this item's text may have, for an item that is short even when written
    # out, such as Item 7A, on market risk. Without it, the spec's ``min_section_chars`` applies.
    min_chars: int | None = None

    @property
    def heading(self) -> str:
        return f"Item {self.item}. {self.title}"

    def extract(self, text: str) -> str:
        """
        Return this item's text, from its heading to the next item's heading, or "" without one.

        The heading starts a line, carries ``title`` or one of ``other_titles``, and matches in
        any case and spacing, with either kind of apostrophe, and across the cell break of a
        heading laid out as a table row, ``| Item 1A. | Risk Factors |``. A table of contents
        lists the heading too, with little text after it, so the longest span is taken.
        """
        titles = "|".join(
            r"\s+".join(re.escape(word).replace("'", "['\u2019]") for word in title.split())
            for title in (self.title, *self.other_titles)
        )
        heading = re.compile(
            rf"{_LINE_START}item\s+{re.escape(self.item)}\b[\s.:|\u2013\u2014-]*(?:{titles})",
            re.IGNORECASE | re.MULTILINE,
        )
        spans = []
        for match in heading.finditer(text):
            end = _NEXT_ITEM.search(text, match.end())
            spans.append(text[match.start() : end.start() if end else len(text)].strip())
        return max(spans, key=len, default="")


class EdgarSource(BaseModel, extra="forbid"):
    """Which SEC EDGAR filings to fetch for a document type, and how EDGAR's fields fill its metadata."""

    # Form types to fetch, such as "10-K"; a company's latest filing of any of them is taken.
    forms: list[str]
    # Metadata key in the spec: field in EDGAR's list of a company's filings, such as "reportDate".
    metadata: dict[str, str] = {}


class Source(BaseModel, extra="forbid"):
    """Where documents of this type come from. Only the examples read it; the checks don't."""

    sec_edgar: EdgarSource | None = None


class SpecCheck(BaseModel, frozen=True):
    """What checking documents against a spec found: the documents passed on, and the filings held back."""

    # The spec's document type and version, such as "form_10k 0.1".
    spec: str
    # The documents of the filings that passed, labeled for embedding.
    passed: list[dict[str, Any]]
    # Why each held-back filing was held back, by file name.
    held_back: dict[str, list[str]]


class DocumentSpec(BaseModel, extra="forbid"):
    """The rules for one document type: what each document must carry, and what it must contain."""

    # The JSON Schema an editor checks a JSON spec against; a YAML spec names it in a comment.
    json_schema: str | None = Field(default=None, alias="$schema")
    document_type: str
    version: str
    required_metadata: list[str] = []
    vocabularies: dict[str, list[str]] = {}
    required_sections: list[Section] = []
    # An item counts only when its text is at least this long, so a table of contents line does not.
    # An item's own ``min_chars`` takes its place.
    min_section_chars: int = 1
    chunk_label: str | None = None
    source: Source | None = None

    @classmethod
    def load(cls, path: Path) -> DocumentSpec:
        text = path.read_text()
        data = json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)
        return cls.model_validate(data)

    def find_problems(self, metadata: dict[str, Any]) -> list[str]:
        """Say what a document's metadata is missing or has outside the allowed values."""
        found = [f"missing {key}" for key in self.required_metadata if key not in metadata]
        for key, allowed in self.vocabularies.items():
            if key in metadata and metadata[key] not in allowed:
                found.append(f"{key}={metadata[key]!r} is not one of {allowed}")
        return found

    def build_label(self, metadata: dict[str, Any]) -> str:
        """Build the chunk label from the document's metadata."""
        return self.chunk_label.format_map(metadata) if self.chunk_label else ""

    def check(self, documents: list[dict[str, Any]], *, by_section: bool = False) -> SpecCheck:
        """
        Hold back filings that break the rules, with the reasons, and label the rest for embedding.

        The items are looked for across all of a filing's documents, since the loader gives one
        document per PDF page, and a filing is held back or passed whole. With ``by_section``, a
        filing that passes becomes one document per required item, with the metadata its
        documents share and the item's heading as ``section``, instead of its own documents.
        """
        filings: dict[str, list[dict[str, Any]]] = {}
        for doc in documents:
            filings.setdefault(str(doc["metadata"].get("file_name")), []).append(doc)
        problems, labeled = {}, []
        for file_name, docs in filings.items():
            found = list(
                dict.fromkeys(problem for doc in docs for problem in self.find_problems(doc["metadata"]))
            )
            text = "\n".join(doc["text"] for doc in docs)
            sections = [(section, section.extract(text)) for section in self.required_sections]
            for section, body in sections:
                minimum = self.min_section_chars if section.min_chars is None else section.min_chars
                if not body:
                    found.append(f"missing {section.heading}")
                elif len(body) < minimum:
                    found.append(f"{section.heading} has {len(body)} characters, fewer than {minimum}")
            if found:
                problems[file_name] = found
            elif by_section:
                shared = {
                    key: value
                    for key, value in docs[0]["metadata"].items()
                    if all(doc["metadata"].get(key) == value for doc in docs)
                }
                labeled += [
                    {
                        "text": f"{self.build_label(shared)}\n{body}",
                        "metadata": {**shared, "section": section.heading},
                    }
                    for section, body in sections
                ]
            else:
                labeled += [
                    {**doc, "text": f"{self.build_label(doc['metadata'])}\n{doc['text']}"} for doc in docs
                ]
        return SpecCheck(spec=f"{self.document_type} {self.version}", passed=labeled, held_back=problems)
