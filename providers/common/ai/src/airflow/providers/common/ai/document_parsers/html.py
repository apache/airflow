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
# Elements that belong in ``<head>``. Any other start tag means the page's body has begun, as it
# does in a browser, even without a ``<body>`` tag.
_HTML_HEAD_TAGS = frozenset(
    "base basefont bgsound head link meta noframes noscript script style template title".split()
)
# HTML lets a page leave out some end tags, and a browser closes those elements itself: a start
# tag closes the nearest open element it ends, unless an element nearer to it bounds that one.
# Each entry is (elements the start tag closes, elements that stop the search). The bounds keep
# a nested table's ``<tr>`` from closing a row of the outer table, and a nested list's ``<li>``
# from closing an item of the outer list.
_CLOSES_P = (frozenset({"p"}), frozenset({"button", "caption", "table", "td", "th", "template"}))
_LIST_ITEM_BOUNDS = frozenset({"dl", "menu", "ol", "table", "td", "th", "ul"})
_HTML_IMPLIED_END: dict[str, tuple[frozenset[str], frozenset[str]]] = {
    **dict.fromkeys(
        "address article aside blockquote center details dialog dir div dl fieldset figcaption figure "
        "footer form h1 h2 h3 h4 h5 h6 header hgroup hr listing main menu nav ol p pre search section "
        "summary table ul xmp".split(),
        _CLOSES_P,
    ),
    "li": (frozenset({"li"}), _LIST_ITEM_BOUNDS),
    "dt": (frozenset({"dd", "dt"}), _LIST_ITEM_BOUNDS),
    "dd": (frozenset({"dd", "dt"}), _LIST_ITEM_BOUNDS),
    "option": (frozenset({"option"}), frozenset({"select", "datalist", "optgroup"})),
    "tr": (frozenset({"tr"}), frozenset({"table"})),
    "td": (frozenset({"td", "th"}), frozenset({"table", "tr"})),
    "th": (frozenset({"td", "th"}), frozenset({"table", "tr"})),
    **dict.fromkeys(
        ("thead", "tbody", "tfoot"), (frozenset({"tbody", "tfoot", "thead"}), frozenset({"table"}))
    ),
}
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
    beyond the markup. Missing end tags are handled as a browser handles them: a start tag closes
    the elements HTML lets it close, such as an open ``<p>``, ``<li>``, ``<tr>`` or ``<td>``; an
    end tag closes every element opened inside the one it ends; and the elements still open at
    the end are closed then. A page without a ``<body>`` tag shows what follows its head.
    """

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[str] = []
        self._open: list[str] = []
        # Where each tag's open elements are in ``_open``, nearest last, so finding the element an
        # end tag or an implied end tag closes never searches the stack, which grows with every
        # element a page leaves unclosed.
        self._open_at: dict[str, list[int]] = {}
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
        if tag not in _HTML_HEAD_TAGS and self._open_at.get("head"):
            # The body has begun, whether or not the page has a <body> tag or closes its head.
            self.handle_endtag("head")
        if tag in _HTML_IMPLIED_END:
            self._close_implied(*_HTML_IMPLIED_END[tag])
        if tag in _HTML_VOID_TAGS:
            if self._hidden_at is None and tag == "br":
                self._line_break()
            elif self._hidden_at is None and tag == "hr":
                self._block_break()
            return
        self._open_at.setdefault(tag, []).append(len(self._open))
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
        if not self._open_at.get(tag):
            return
        while True:
            position = len(self._open) - 1
            closed = self._open.pop()
            self._open_at[closed].pop()
            if self._hidden_at is not None and position >= self._hidden_at:
                if position == self._hidden_at:
                    self._hidden_at = None
            else:
                self._end(closed)
            if closed == tag:
                return

    def handle_data(self, data: str) -> None:
        if self._open and self._open[-1] == "head" and data.strip():
            # Text directly in <head> starts the body, as in a browser.
            self.handle_endtag("head")
        if self._hidden_at is not None:
            return
        if self._tables:
            self._tables[-1].add_text(data)
        elif self._pre:
            self._parts.append(data)
        else:
            self._parts.append(_WHITESPACE.sub(" ", data))

    def _close_implied(self, closes: frozenset[str], bounds: frozenset[str]) -> None:
        """Close the nearest open element in ``closes``, unless an element in ``bounds`` is nearer."""
        nearest = self._nearest(closes)
        if nearest > self._nearest(bounds):
            self.handle_endtag(self._open[nearest])

    def _nearest(self, tags: frozenset[str]) -> int:
        """Return the position in ``_open`` of the nearest open element among ``tags``, or -1."""
        return max((self._open_at[tag][-1] for tag in tags if self._open_at.get(tag)), default=-1)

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
    starts a line. Each table row becomes one ``| cell | cell |`` line. Left out: ``<head>``,
    ``<script>``, ``<style>``, ``<template>`` and ``<noscript>``, elements with the ``hidden``
    attribute or ``display: none`` in their ``style`` attribute, and the hidden header of an
    inline XBRL filing (``ix:header``). Content hidden any other way, such as by a style sheet
    rule, ``visibility: hidden`` or a closed ``<details>``, comes through. A leading byte-order
    mark is dropped.
    """
    return _HtmlTextParser().extract(markup.removeprefix("\ufeff"))
