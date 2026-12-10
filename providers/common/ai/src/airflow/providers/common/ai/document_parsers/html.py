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
"""Read the text an HTML page shows, for :class:`~airflow.providers.common.ai.operators.document_loader.DocumentLoaderOperator`."""

from __future__ import annotations

import re
from html.parser import HTMLParser

# HTML elements whose content is never shown, so it is left out. ``ix:header`` holds the hidden
# facts of an inline XBRL filing, such as a 10-K on SEC EDGAR.
_HTML_HIDDEN_TAGS = frozenset({"head", "title", "script", "style", "template", "noscript", "ix:header"})
# HTML elements that start a new block of text. Other elements, such as ``span``, ``b`` or an
# inline XBRL tag around a number, leave their text in the block around them.
_HTML_BLOCK_TAGS = frozenset(
    "address article aside blockquote caption dd details div dl dt fieldset figcaption figure footer form "
    "h1 h2 h3 h4 h5 h6 header li main nav ol p pre section summary ul".split()
)
# HTML elements that have no end tag.
_HTML_VOID_TAGS = frozenset(
    {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}
)
_HTML_HIDDEN_STYLE = re.compile(r"display\s*:\s*none", re.IGNORECASE)
_WHITESPACE = re.compile(r"\s+")


class _HtmlTable:
    """The rows of one HTML table being read; each cell's text with its whitespace collapsed."""

    def __init__(self) -> None:
        self.rows: list[list[str]] = []
        # Text inside the table but outside its cells, such as a caption.
        self.other: list[str] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def add_text(self, text: str) -> None:
        (self._cell if self._cell is not None else self.other).append(text)

    def start_row(self) -> None:
        self.end_row()
        self._row = []

    def start_cell(self) -> None:
        self.end_cell()
        if self._row is None:
            self._row = []
        self._cell = []

    def end_cell(self) -> None:
        if self._cell is not None and self._row is not None:
            self._row.append(" ".join("".join(self._cell).split()))
        self._cell = None

    def end_row(self) -> None:
        self.end_cell()
        if self._row and any(self._row):
            self.rows.append(self._row)
        self._row = None


class _HtmlTextParser(HTMLParser):
    """
    Read the text an HTML page shows, in document order, as blocks separated by a blank line.

    Each table row becomes one ``| cell | cell |`` line, as in DOCX parsing, and a table inside a
    cell is flattened into that cell. Merged cells are not expanded, so the text never grows
    beyond the markup. Missing end tags are tolerated: an end tag closes every element opened
    inside the one it ends, and the elements still open at the end are closed then.
    """

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[str] = []
        self._open: list[str] = []
        # Position in ``_open`` of the element whose content is hidden, while inside one.
        self._hidden_at: int | None = None
        self._pre = 0
        self._parts: list[str] = []
        self._tables: list[_HtmlTable] = []

    def extract(self, markup: str) -> str:
        """Return the text of ``markup``; call once per parser."""
        self.feed(markup)
        self.close()
        while self._open:
            self.handle_endtag(self._open[-1])
        self._block_break()
        return "\n\n".join(self.blocks)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "body" and "head" in self._open:
            # A page that never closes its head still shows its body.
            self.handle_endtag("head")
        if tag in _HTML_VOID_TAGS:
            if self._hidden_at is None and tag == "br":
                self._line_break()
            elif self._hidden_at is None and tag == "hr":
                self._block_break()
            return
        self._open.append(tag)
        if self._hidden_at is not None:
            return
        attributes = dict(attrs)
        if (
            tag in _HTML_HIDDEN_TAGS
            or "hidden" in attributes
            or _HTML_HIDDEN_STYLE.search(attributes.get("style") or "")
        ):
            self._hidden_at = len(self._open) - 1
        elif tag == "table":
            self._block_break()
            self._tables.append(_HtmlTable())
        elif tag == "tr" and self._tables:
            self._tables[-1].start_row()
        elif tag in ("td", "th") and self._tables:
            self._tables[-1].start_cell()
        elif tag in _HTML_BLOCK_TAGS:
            self._block_break()
            if tag == "pre":
                self._pre += 1

    def handle_endtag(self, tag: str) -> None:
        # A stray end tag, or one of an element that has none, such as ``</br>``, is ignored.
        if tag not in self._open:
            return
        while True:
            position = len(self._open) - 1
            closed = self._open.pop()
            if self._hidden_at is not None and position >= self._hidden_at:
                if position == self._hidden_at:
                    self._hidden_at = None
            else:
                self._end(closed)
            if closed == tag:
                return

    def handle_data(self, data: str) -> None:
        if self._hidden_at is not None:
            return
        if self._tables:
            self._tables[-1].add_text(data)
        elif self._pre:
            self._parts.append(data)
        else:
            self._parts.append(_WHITESPACE.sub(" ", data))

    def _end(self, tag: str) -> None:
        if tag == "table" and self._tables:
            self._end_table()
        elif tag == "tr" and self._tables:
            self._tables[-1].end_row()
        elif tag in ("td", "th") and self._tables:
            self._tables[-1].end_cell()
        elif tag in _HTML_BLOCK_TAGS:
            self._block_break()
            if tag == "pre":
                self._pre -= 1

    def _end_table(self) -> None:
        table = self._tables.pop()
        table.end_row()
        other = " ".join("".join(table.other).split())
        if self._tables:
            nested = "; ".join(" / ".join(cells) for cells in table.rows)
            self._tables[-1].add_text(f" {other} {nested} ")
            return
        if other:
            self.blocks.append(other)
        if table.rows:
            self.blocks.append("\n".join(f"| {' | '.join(cells)} |" for cells in table.rows))

    def _line_break(self) -> None:
        if self._tables:
            self._tables[-1].add_text(" ")
        else:
            self._parts.append("\n")

    def _block_break(self) -> None:
        if self._tables:
            self._tables[-1].add_text(" ")
            return
        text = "".join(self._parts)
        self._parts = []
        if self._pre:
            text = text.strip("\n")
        else:
            text = "\n".join(line for line in (" ".join(part.split()) for part in text.split("\n")) if line)
        if text.strip():
            self.blocks.append(text)


def html_to_text(markup: str) -> str:
    """
    Return the text an HTML page shows, in document order, as blocks separated by a blank line.

    Paragraphs, headings, list items and other block elements each start a block, and ``<br>``
    starts a line. Each table row becomes one ``| cell | cell |`` line. Content a browser would
    not show is left out, including the hidden header of an inline XBRL filing.
    """
    return _HtmlTextParser().extract(markup)
