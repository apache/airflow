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
"""The 10-K examples check each filing against the 10-K spec before embedding it, in a module both share."""

from __future__ import annotations

import importlib
from unittest.mock import patch

import pytest

from airflow.providers.common.ai.example_dags import edgar_filings

# EDGAR's list of a company's recent filings, newest first: an 8-K came after the latest 10-K.
SUBMISSIONS = {
    "filings": {
        "recent": {
            "form": ["8-K", "10-K", "10-K"],
            "accessionNumber": ["0000320193-25-000090", "0000320193-25-000079", "0000320193-24-000123"],
            "primaryDocument": ["aapl-20251030.htm", "aapl-20250927.htm", "aapl-20240928.htm"],
            "filingDate": ["2025-10-30", "2025-10-31", "2024-11-01"],
            "reportDate": ["2025-10-30", "2025-09-27", "2024-09-28"],
        }
    }
}

# The required items as the filing's HTML has them, with EDGAR's entities for spaces and apostrophes.
ITEMS = {
    "1": ("Business", "The Company designs, manufactures and markets smartphones and computers. "),
    "1A": ("Risk Factors", "The Company&#8217;s results depend on global and regional economic conditions. "),
    "7": (
        "Management&#8217;s Discussion and Analysis of Financial Condition and Results of Operations",
        "Total net sales increased, driven by higher net sales of Services and iPhone. ",
    ),
    "8": (
        "Financial Statements and Supplementary Data",
        "The consolidated statements of operations follow. ",
    ),
}


def _filing_html(without: str | None = None) -> str:
    """A 10-K's HTML: a table of contents listing every item, then the items, then Item 9."""
    toc = "".join(
        f"<tr><td>Item&#160;{item}.</td><td>{title}</td><td>{page}</td></tr>"
        for page, (item, (title, _)) in enumerate(ITEMS.items(), start=3)
    )
    items = "".join(
        f"<p><b>Item&#160;{item}.&#160;&#160;{title}</b></p><p>{text * 4}</p>"
        for item, (title, text) in ITEMS.items()
        if item != without
    )
    return f"<html><body><table>{toc}</table>{items}<p><b>Item&#160;9.</b> Changes in Accountants</p></body></html>"


def _as_text(item: str) -> str:
    """The item as the example cuts it out: a line per block, entities decoded, up to the next item."""
    title, text = ITEMS[item]
    return f"Item {item}. {title}\n{(text * 4).strip()}".replace("&#8217;", "\u2019")


@pytest.fixture
def example():
    with (
        patch.object(edgar_filings, "_resolve_ticker", autospec=True, return_value=(320193, "Apple Inc.")),
        patch.object(edgar_filings, "_edgar_get_json", autospec=True, return_value=SUBMISSIONS),
    ):
        yield edgar_filings


@pytest.mark.parametrize("name", ["example_llamaindex_10k", "example_langchain_10k"])
def test_both_examples_fetch_filings_through_the_shared_module(name):
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}")

    assert module.fetch_filing is edgar_filings.fetch_filing


def test_a_filing_that_meets_the_spec_becomes_one_labeled_document_per_item(example):
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html()) as get_text:
        documents = example.fetch_filing("AAPL")

    get_text.assert_called_once_with(
        "https://www.sec.gov/Archives/edgar/data/320193/000032019325000079/aapl-20250927.htm"
    )
    metadata = {
        "cik": "0000320193",
        "ticker": "AAPL",
        "company": "Apple Inc.",
        "form_type": "10-K",
        "fiscal_period_end": "2025-09-27",
        "filing_date": "2025-10-31",
        "file_name": "aapl-20250927.htm",
    }
    assert documents == [
        {
            "text": f"AAPL | 10-K | fiscal year ended 2025-09-27\n{_as_text(item)}",
            "metadata": {**metadata, "section": section.heading},
        }
        for item, section in zip(ITEMS, example.SPEC.required_sections, strict=True)
    ]


def test_a_filing_with_an_item_only_in_its_table_of_contents_is_held_back(example, caplog):
    # Embedding it would index the filing's cover pages and boilerplate in place of its risk factors.
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html(without="1A")):
        documents = example.fetch_filing("AAPL")

    assert documents is None
    assert caplog.messages == [
        "Held back AAPL's 10-K (aapl-20250927.htm): Item 1A. Risk Factors has 23 characters, fewer than 200"
    ]


def test_a_heading_split_across_spans_mid_word_is_found(example):
    # As in MSFT's 10-K, which used to read "RIS K FACTORS" and was held back on every run.
    split = _filing_html().replace(
        "<p><b>Item&#160;1A.&#160;&#160;Risk Factors</b></p>",
        '<div><span style="font-weight:700">ITEM&#160;1A.&#160;&#160;RIS</span>'
        '<span style="font-weight:700">K FACTORS</span></div>',
    )
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=split):
        documents = example.fetch_filing("AAPL")

    assert documents is not None
    assert documents[1]["text"].split("\n")[1] == "ITEM 1A. RISK FACTORS"


def test_html_is_stripped_to_a_line_per_block():
    html_text = (
        "<div><span>ITEM&#160;1A. RIS</span><span>K FACTORS</span></div><p>Demand <b>can</b> fall.<br/>Again.</p>"
        "<table><tr><td>Net sales</td><td>391,035</td></tr></table>"
    )

    assert edgar_filings._strip_html_tags(html_text) == (
        "ITEM 1A. RISK FACTORS\nDemand can fall.\nAgain.\nNet sales\n391,035"
    )
