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
"""The 10-K examples fetch each filing from SEC EDGAR as their spec says, and check it against the spec."""

from __future__ import annotations

import copy
import importlib
import io
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from airflow.providers.common.ai.example_dags import sec_edgar
from airflow.providers.common.ai.example_dags.document_spec import DocumentSpec
from airflow.providers.common.compat.sdk import AirflowFailException

SPEC = DocumentSpec.load(Path(sec_edgar.__file__).parent / "filings_10k.spec.yaml")
USER_AGENT = "Jane Doe jane@example.com"
EXAMPLES = ["example_llamaindex_10k", "example_langchain_10k"]

# EDGAR's list of a company's recent filings, newest first: an 8-K and a 10-Q came after the
# latest 10-K.
SUBMISSIONS = {
    "filings": {
        "recent": {
            "form": ["8-K", "10-Q", "10-K", "10-K"],
            "accessionNumber": [
                "0000320193-26-000010",
                "0000320193-26-000006",
                "0000320193-25-000079",
                "0000320193-24-000123",
            ],
            "primaryDocument": [
                "aapl-20260129.htm",
                "aapl-20251227.htm",
                "aapl-20250927.htm",
                "aapl-20240928.htm",
            ],
            "filingDate": ["2026-01-30", "2026-01-29", "2025-10-31", "2024-11-01"],
            "reportDate": ["2026-01-29", "2025-12-27", "2025-09-27", "2024-09-28"],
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
        patch.object(sec_edgar, "_resolve_ticker", autospec=True, return_value=(320193, "Apple Inc.")),
        patch.object(sec_edgar, "_edgar_get_json", autospec=True, return_value=SUBMISSIONS),
    ):
        yield sec_edgar


@pytest.mark.parametrize("name", EXAMPLES)
def test_both_examples_fetch_10ks_through_the_sec_edgar_source(name):
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}")

    assert module.fetch_filing is sec_edgar.fetch_filing
    assert module.SPEC == SPEC


def test_a_filing_that_meets_the_spec_becomes_one_labeled_document_per_item(example):
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html()) as get_text:
        report = example.fetch_filing("AAPL", SPEC, USER_AGENT)

    get_text.assert_called_once_with(
        "https://www.sec.gov/Archives/edgar/data/320193/000032019325000079/aapl-20250927.htm", USER_AGENT
    )
    assert report.held_back == {}
    metadata = {
        "cik": "0000320193",
        "ticker": "AAPL",
        "company": "Apple Inc.",
        "form_type": "10-K",
        "fiscal_period_end": "2025-09-27",
        "filing_date": "2025-10-31",
        "file_name": "aapl-20250927.htm",
    }
    assert report.passed == [
        {
            "text": f"AAPL | 10-K | fiscal year ended 2025-09-27\n{_as_text(item)}",
            "metadata": {**metadata, "section": section.heading},
        }
        for item, section in zip(ITEMS, SPEC.required_sections, strict=True)
    ]


def test_a_filing_with_an_item_only_in_its_table_of_contents_is_held_back(example, caplog):
    # Embedding it would index the filing's cover pages and boilerplate in place of its risk factors.
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html(without="1A")):
        report = example.fetch_filing("AAPL", SPEC, USER_AGENT)

    assert report.passed == []
    assert report.held_back == {
        "aapl-20250927.htm": ["Item 1A. Risk Factors has 23 characters, fewer than 200"]
    }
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
        documents = example.fetch_filing("AAPL", SPEC, USER_AGENT).passed

    assert documents
    assert documents[1]["text"].split("\n")[1] == "ITEM 1A. RISK FACTORS"


def test_html_is_stripped_to_a_line_per_block():
    html_text = (
        "<div><span>ITEM&#160;1A. RIS</span><span>K FACTORS</span></div><p>Demand <b>can</b> fall.<br/>Again.</p>"
        "<table><tr><td>Net sales</td><td>391,035</td></tr></table>"
    )

    assert sec_edgar._strip_html_tags(html_text) == (
        "ITEM 1A. RISK FACTORS\nDemand can fall.\nAgain.\nNet sales\n391,035"
    )


def test_the_latest_10kt_is_fetched_too(example):
    # A 10-KT, for a changed fiscal year end, is one of the forms the spec's source names.
    submissions = copy.deepcopy(SUBMISSIONS)
    submissions["filings"]["recent"]["form"][2] = "10-KT"
    example._edgar_get_json.return_value = submissions
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html()):
        documents = example.fetch_filing("AAPL", SPEC, USER_AGENT).passed

    assert {doc["metadata"]["form_type"] for doc in documents} == {"10-KT"}


def test_another_spec_fetches_other_forms_through_the_same_source(example):
    # The 10-Q's Part II has an Item 1A, Risk Factors, too. Only the spec changes.
    quarterly = DocumentSpec.model_validate(
        {
            "document_type": "form_10q",
            "version": "0.1",
            "source": {
                "sec_edgar": {
                    "forms": ["10-Q"],
                    "metadata": {"form_type": "form", "period_end": "reportDate"},
                }
            },
            "required_metadata": ["cik", "form_type", "period_end"],
            "required_sections": [{"item": "1A", "title": "Risk Factors"}],
            "min_section_chars": 200,
            "chunk_label": "{ticker} | {form_type} | quarter ended {period_end}",
        }
    )
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html()) as get_text:
        documents = example.fetch_filing("AAPL", quarterly, USER_AGENT).passed

    get_text.assert_called_once_with(
        "https://www.sec.gov/Archives/edgar/data/320193/000032019326000006/aapl-20251227.htm", USER_AGENT
    )
    assert documents == [
        {
            "text": f"AAPL | 10-Q | quarter ended 2025-12-27\n{_as_text('1A')}",
            "metadata": {
                "cik": "0000320193",
                "ticker": "AAPL",
                "company": "Apple Inc.",
                "form_type": "10-Q",
                "period_end": "2025-12-27",
                "file_name": "aapl-20251227.htm",
                "section": "Item 1A. Risk Factors",
            },
        }
    ]


def test_a_spec_without_a_source_fails_without_retrying(example):
    no_source = SPEC.model_copy(update={"source": None})

    with pytest.raises(AirflowFailException, match="form_10k spec has no source.sec_edgar section"):
        example.fetch_filing("AAPL", no_source, USER_AGENT)


@pytest.mark.parametrize("get", ["_edgar_get_json", "_edgar_get_text"])
def test_every_request_to_sec_carries_the_user_agent(get):
    with patch.object(sec_edgar.urllib.request, "urlopen", autospec=True) as urlopen:
        urlopen.return_value.__enter__.return_value = io.BytesIO(b"{}")
        getattr(sec_edgar, get)("https://data.sec.gov/submissions/CIK0000320193.json", USER_AGENT)

    request = urlopen.call_args.args[0]
    assert request.get_header("User-agent") == USER_AGENT


@pytest.fixture
def reload_example():
    """Reload an example module, and reload it again afterwards so later tests see it unchanged."""
    modules = []

    def reload(name):
        modules.append(importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}"))
        return importlib.reload(modules[-1])

    yield reload
    for module in modules:
        importlib.reload(module)


@pytest.mark.parametrize("name", EXAMPLES)
def test_the_examples_read_the_user_agent_from_the_environment(name, monkeypatch, reload_example):
    # The examples import sec_edgar from the installed provider, so the user agent can't be set there.
    monkeypatch.setenv("EDGAR_USER_AGENT", USER_AGENT)

    assert reload_example(name).EDGAR_USER_AGENT == USER_AGENT


def _fetch_filings_task(name: str):
    """The index Dag's own fetch_filings function, as Airflow runs it."""
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}")
    dag = getattr(module, f"{name}_index")()
    return module, dag.get_task("fetch_filings").python_callable


@pytest.mark.parametrize("name", EXAMPLES)
def test_held_back_filings_go_to_xcom_and_the_rest_are_indexed(name, example):
    module, fetch_filings = _fetch_filings_task(name)
    ti = MagicMock(spec=["xcom_push"])
    with patch.object(
        example,
        "_edgar_get_text",
        autospec=True,
        side_effect=[_filing_html(), _filing_html(without="1A")],
    ) as get_text:
        result = fetch_filings(params={"tickers": "AAPL, MSFT"}, ti=ti)

    assert [call.args[1] for call in get_text.call_args_list] == [module.EDGAR_USER_AGENT] * 2
    assert len(result) == 1
    assert [doc["metadata"]["section"] for doc in result[0]["documents"]] == [
        section.heading for section in SPEC.required_sections
    ]
    ti.xcom_push.assert_called_once_with(
        key="held_back",
        value=[
            {
                "ticker": "MSFT",
                "file_name": "aapl-20250927.htm",
                "reasons": ["Item 1A. Risk Factors has 23 characters, fewer than 200"],
            }
        ],
    )


@pytest.mark.parametrize("name", EXAMPLES)
def test_held_back_is_pushed_empty_when_every_filing_passes(name, example):
    # So a reader of the XCom can tell "nothing held back" from "the task never got that far".
    _, fetch_filings = _fetch_filings_task(name)
    ti = MagicMock(spec=["xcom_push"])
    with patch.object(example, "_edgar_get_text", autospec=True, return_value=_filing_html()):
        fetch_filings(params={"tickers": "AAPL"}, ti=ti)

    ti.xcom_push.assert_called_once_with(key="held_back", value=[])
