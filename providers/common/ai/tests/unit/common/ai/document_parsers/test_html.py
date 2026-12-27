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
from __future__ import annotations

import pytest

from airflow.providers.common.ai.document_parsers.html import html_to_text


class TestHtmlToText:
    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            pytest.param(
                "<p>First   paragraph\n  spans lines.</p><p>Line one<br>Line two</p>",
                "First paragraph spans lines.\n\nLine one\nLine two",
                id="blocks-and-line-breaks",
            ),
            pytest.param(
                "<div>Outer <span>inline</span><div>Inner</div>tail</div>",
                "Outer inline\n\nInner\n\ntail",
                id="nested-blocks",
            ),
            pytest.param(
                "<p>Item&#160;1A.&#160;Risk Factors &amp; the Company&#8217;s outlook</p>",
                "Item 1A. Risk Factors & the Company\u2019s outlook",
                id="entities",
            ),
            pytest.param(
                "<p>Before</p><pre>  line 1\n    line 2\n</pre><p>After</p>",
                "Before\n\n  line 1\n    line 2\n\nAfter",
                id="pre-keeps-whitespace",
            ),
            pytest.param(
                "<p>One<p>Two</div><p>Three", "One\n\nTwo\n\nThree", id="missing-and-stray-end-tags"
            ),
            pytest.param("<!DOCTYPE html><!-- note --><p>Text</p>", "Text", id="doctype-and-comment"),
            pytest.param("", "", id="empty"),
        ],
    )
    def test_text(self, markup, expected):
        assert html_to_text(markup) == expected

    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            pytest.param(
                "<html><head><title>Title</title><style>p {color: red}</style></head>"
                "<body><p>Shown</p><script>var s = '<p>code</p>';</script><noscript>No JS</noscript>"
                "<template><p>Template</p></template></body></html>",
                "Shown",
                id="head-script-style-noscript-template",
            ),
            pytest.param(
                '<div style="display:none">Hidden</div><p hidden>Hidden</p>'
                '<div style="color: red; DISPLAY : None !important">Hidden</div><p>Shown</p>',
                "Shown",
                id="hidden-attribute-and-display-none",
            ),
            pytest.param(
                '<div style="display:none"><p>Hidden <b>bold</b></p><table><tr><td>cell</td></tr></table></div>'
                "<p>Shown</p>",
                "Shown",
                id="everything-inside-hidden-element",
            ),
            pytest.param(
                "<html><head><title>Title</title><body><p>Shown</p></body></html>",
                "Shown",
                id="head-without-end-tag",
            ),
            pytest.param(
                "<head><title>Title</title><div>Shown</div>",
                "Shown",
                id="no-body-tag-body-starts-at-an-element",
            ),
            pytest.param("<head><title>Title</title>Shown", "Shown", id="no-body-tag-body-starts-at-text"),
        ],
    )
    def test_content_that_is_not_shown_is_left_out(self, markup, expected):
        assert html_to_text(markup) == expected

    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            pytest.param("<p hidden>a<p>b<p>c", "b\n\nc", id="paragraphs"),
            pytest.param('<ul><li style="display:none">a<li>b<li>c</ul>', "b\n\nc", id="list-items"),
            pytest.param("<dl><dt hidden>a<dd>b<dt>c</dl>", "b\n\nc", id="definition-terms"),
            pytest.param("<p hidden>a<div>b</div>", "b", id="paragraph-closed-by-a-block"),
            pytest.param("<table><tr><td hidden>a<td>b<td>c</tr></table>", "| b | c |", id="cell"),
            pytest.param("<table><tr hidden><td>a<tr><td>b</table>", "| b |", id="row"),
            pytest.param("<table><tbody hidden><tr><td>a<tbody><tr><td>b</table>", "| b |", id="table-body"),
            pytest.param(
                "<table><tr hidden><td>a<table><tr><td>inner</table><tr><td>b</table>",
                "| b |",
                id="nested-tables-row-closes-only-its-own-table",
            ),
            pytest.param(
                "<ul><li hidden>a<ul><li>inner<li>inner</ul></ul><p>b",
                "b",
                id="nested-lists-item-closes-only-its-own-list",
            ),
        ],
    )
    def test_a_hidden_element_without_its_end_tag_hides_only_itself(self, markup, expected):
        # A browser closes the element where HTML implies its end tag, so only its own content is hidden.
        assert html_to_text(markup) == expected

    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            pytest.param(
                "<table><tr><td>a<table><tr><td>x<tr><td>y</table><td>b</table>",
                "| a x; y | b |",
                id="nested-table",
            ),
            pytest.param(
                "<ul><li>a<ul><li>b<li>c</ul>d<li>e</ul>", "a\n\nb\n\nc\n\nd\n\ne", id="nested-list"
            ),
        ],
    )
    def test_implied_end_tags_stay_inside_nested_tables_and_lists(self, markup, expected):
        assert html_to_text(markup) == expected

    def test_a_leading_byte_order_mark_is_dropped(self):
        # A file saved with a BOM and read as utf-8 starts with U+FEFF, which a browser doesn't show.
        assert html_to_text("\ufeff<p>Shown</p>") == "Shown"

    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            pytest.param(
                "<p>Quarterly results</p><table><tr><th>Region</th><th>Revenue</th></tr>"
                "<tr><td>EMEA</td><td>1.2M</td></tr></table><p>After</p>",
                "Quarterly results\n\n| Region | Revenue |\n| EMEA | 1.2M |\n\nAfter",
                id="rows",
            ),
            pytest.param(
                "<table><tr><td>a</td><td></td><td>&#160;</td><td>b</td></tr><tr><td> </td><td>&#160;</td></tr></table>",
                "| a |  |  | b |",
                id="empty-cells-kept-empty-rows-skipped",
            ),
            pytest.param(
                "<table><tr><td><div><p>Net</p><p>sales</p></div></td><td>1<br>2</td></tr></table>",
                "| Net sales | 1 2 |",
                id="blocks-inside-a-cell",
            ),
            pytest.param(
                "<table><tr><td>a<td>b<tr><td>c<td>d</table>", "| a | b |\n| c | d |", id="missing-end-tags"
            ),
            pytest.param(
                '<table><caption>Revenue</caption><tr><td colspan="3">merged</td><td>x</td></tr></table>',
                "Revenue\n\n| merged | x |",
                id="caption-and-merged-cell-not-expanded",
            ),
            pytest.param(
                "<table><tr><td>Outer</td><td><table><tr><td>a</td><td>b</td></tr>"
                "<tr><td>c</td><td>d</td></tr></table></td></tr></table>",
                "| Outer | a / b; c / d |",
                id="nested-table-flattened-into-its-cell",
            ),
        ],
    )
    def test_tables(self, markup, expected):
        assert html_to_text(markup) == expected

    def test_a_heading_split_across_spans_mid_word_stays_whole_on_its_own_line(self):
        # As in MSFT's 10-K on EDGAR, which splits headings across inline spans mid-word. A
        # reference that ends a sentence stays inside its paragraph, so only the heading starts a line.
        markup = (
            '<div><span style="font-weight:700">ITEM&#160;1A.&#160;RIS</span>'
            '<span style="font-weight:700">K FACTORS</span></div>'
            "<div>We audited internal control, appearing under Item 9A. Our responsibility is an opinion.</div>"
        )

        assert html_to_text(markup) == (
            "ITEM 1A. RISK FACTORS\n\n"
            "We audited internal control, appearing under Item 9A. Our responsibility is an opinion."
        )

    def test_inline_xbrl_filing(self):
        # Shaped like a 10-K on SEC EDGAR: an XML declaration, the hidden inline XBRL header,
        # item headings in styled spans, numbers inside inline XBRL tags, and a page footer.
        markup = (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<html xmlns="http://www.w3.org/1999/xhtml" xmlns:ix="http://www.xbrl.org/2013/inlineXBRL">'
            "<head><title>aapl-20240928</title></head><body>"
            '<div style="display:none"><ix:header><ix:hidden>'
            '<ix:nonNumeric name="dei:AmendmentFlag">false</ix:nonNumeric>'
            "</ix:hidden></ix:header></div>"
            '<div><span style="font-weight:700">Item&#160;1A.&#160;&#160;&#160;&#160;Risk Factors</span></div>'
            "<div><span>The Company&#8217;s business can be affected by many factors.</span></div>"
            "<table><tr><td><span>Net sales</span></td><td><span>$</span></td>"
            '<td><span><ix:nonFraction name="us-gaap:Revenues">391,035</ix:nonFraction></span></td>'
            "<td>&#160;</td></tr></table>"
            '<hr style="page-break-after:always"/><div>Apple Inc. | 2024 Form 10-K | 17</div>'
            "</body></html>"
        )

        assert html_to_text(markup) == (
            "Item 1A. Risk Factors\n\n"
            "The Company\u2019s business can be affected by many factors.\n\n"
            "| Net sales | $ | 391,035 |  |\n\n"
            "Apple Inc. | 2024 Form 10-K | 17"
        )
