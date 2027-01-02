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
The 10-K examples save each filing from SEC EDGAR as their spec says, load it, and check it against the spec.

The LlamaIndex example then adds each filing's chunks to one pgvector table, under an ID per filing,
and searches only a company's chunks.
"""

from __future__ import annotations

import copy
import csv
import importlib
import inspect
import io
import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core import MockEmbedding

from airflow.providers.common.ai.document_spec import DocumentSpec
from airflow.providers.common.ai.example_dags import filings_10k, sec_edgar
from airflow.providers.common.ai.example_dags.sec_edgar import FORM_10K, EdgarSource
from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator
from airflow.providers.common.ai.operators.llamaindex_embedding import (
    _DEFAULT_EXCLUDED_METADATA_KEYS,
    LlamaIndexEmbeddingOperator,
)
from airflow.providers.common.ai.operators.llamaindex_retrieval import LlamaIndexRetrievalOperator
from airflow.providers.common.compat.sdk import AirflowFailException, ObjectStoragePath

from unit.common.ai.utils.memory_vector_store import MemoryVectorStore

SPEC = DocumentSpec.load(Path(sec_edgar.__file__).parent / "filings_10k.spec.yaml")
USER_AGENT = "Jane Doe jane@example.com"
EXAMPLES = ["example_llamaindex_10k", "example_langchain_10k"]

# EDGAR's list of a company's recent filings, newest first: an 8-K and a 10-Q came after the
# latest 10-K.
SUBMISSIONS: dict[str, Any] = {
    "fiscalYearEnd": "0927",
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
    },
}

# What SEC's company facts list for Apple, in millions of dollars: each 10-K's numbers for its own
# fiscal year, the latest one's for the year before too, and a 10-Q's for its quarter.
_REPORTED = [
    (
        "0000320193-25-000079",
        "2024-09-29",
        "2025-09-27",
        {"revenue": 416_161, "operating": 133_050, "net": 112_010},
    ),
    (
        "0000320193-25-000079",
        "2023-10-01",
        "2024-09-28",
        {"revenue": 391_035, "operating": 123_216, "net": 93_736},
    ),
    (
        "0000320193-24-000123",
        "2023-10-01",
        "2024-09-28",
        {"revenue": 391_035, "operating": 123_216, "net": 93_736},
    ),
    (
        "0000320193-23-000106",
        "2022-09-25",
        "2023-09-30",
        {"revenue": 383_285, "operating": 114_301, "net": 96_995},
    ),
    (
        "0000320193-26-000006",
        "2025-09-28",
        "2025-12-27",
        {"revenue": 143_756, "operating": 50_852, "net": 42_097},
    ),
]
_CONCEPTS = {
    "revenue": "RevenueFromContractWithCustomerExcludingAssessedTax",
    "operating": "OperatingIncomeLoss",
    "net": "NetIncomeLoss",
}
COMPANY_FACTS: dict[str, Any] = {
    "facts": {
        "us-gaap": {
            concept: {
                "units": {
                    "USD": [
                        {"accn": accn, "start": start, "end": end, "val": values[key] * 1_000_000}
                        for accn, start, end, values in _REPORTED
                    ]
                }
            }
            for key, concept in _CONCEPTS.items()
        }
    }
}

# The required items as the filing's HTML has them, with EDGAR's entities for spaces and apostrophes.
# Each text is repeated past the 2,000 characters the spec asks of an item.
_REPEATS = 45
ITEMS = {
    "1": ("Business", "The Company designs, manufactures and markets smartphones and computers. "),
    "1A": ("Risk Factors", "The Company&#8217;s results depend on global and regional economic conditions. "),
    "7": (
        "Management&#8217;s Discussion and Analysis of Financial Condition and Results of Operations",
        "Total net sales were $416,161 million, $391,035 million and $383,285 million in the last three years. ",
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
        f"<p><b>Item&#160;{item}.&#160;&#160;{title}</b></p><p>{text * _REPEATS}</p>"
        for item, (title, text) in ITEMS.items()
        if item != without
    )
    return f"<html><body><table>{toc}</table>{items}<p><b>Item&#160;9.</b> Changes in Accountants</p></body></html>"


def _as_text(item: str) -> str:
    """The item as the example cuts it out: a block per paragraph, entities decoded, up to the next item."""
    title, text = ITEMS[item]
    return f"Item {item}. {title}\n\n{(text * _REPEATS).strip()}".replace("&#8217;", "\u2019")


@pytest.fixture
def example():
    """sec_edgar with EDGAR stood in for: Apple's recent filings, and its company facts."""
    with (
        patch.object(sec_edgar, "_resolve_ticker", autospec=True, return_value=(320193, "Apple Inc.")),
        patch.object(sec_edgar, "_edgar_get_json", autospec=True, return_value=SUBMISSIONS) as get_json,
    ):
        get_json.company_facts = COMPANY_FACTS
        get_json.side_effect = lambda url, user_agent: (
            get_json.company_facts if "/companyfacts/" in url else get_json.return_value
        )
        yield sec_edgar


def _index_dag(name: str):
    """The example's index Dag, as Airflow parses it."""
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}")
    return module, getattr(module, f"{name}_index")()


def _loader_settings(name: str) -> dict:
    """The settings the Dag's load_filings task gives DocumentLoaderOperator, beside each filing's own."""
    _, dag = _index_dag(name)
    accepted = inspect.signature(DocumentLoaderOperator.__init__).parameters
    partial = dag.get_task("load_filings").partial_kwargs
    return {key: value for key, value in partial.items() if key in accepted and key != "task_id"}


def _load(example, folder, html: str, source: EdgarSource = FORM_10K, name: str = EXAMPLES[0]) -> list[dict]:
    """Save the filing as the Dag's download_filings task does, then load it as its load_filings does."""
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=html.encode()):
        kwargs = example.download_filing("AAPL", str(folder), source, USER_AGENT)
    return DocumentLoaderOperator(task_id="load_filings", **_loader_settings(name), **kwargs).execute(
        context={}
    )


@pytest.mark.parametrize(
    ("name", "download"),
    [("example_llamaindex_10k", "download_recent_filings"), ("example_langchain_10k", "download_filing")],
)
def test_both_examples_use_the_sec_edgar_source_and_the_10k_spec(name, download):
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{name}")

    assert getattr(module, download) is getattr(sec_edgar, download)
    assert module.FORM_10K is sec_edgar.FORM_10K
    assert module.SPEC == SPEC


def test_a_filing_is_saved_once_under_its_cik_and_accession_number(example, tmp_path):
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>") as get_bytes:
        first = example.download_filing("AAPL", str(tmp_path), FORM_10K, USER_AGENT)
        second = example.download_filing("AAPL", str(tmp_path), FORM_10K, USER_AGENT)

    path = tmp_path / "320193" / "000032019325000079" / "aapl-20250927.htm"
    get_bytes.assert_called_once_with(
        "https://www.sec.gov/Archives/edgar/data/320193/000032019325000079/aapl-20250927.htm", USER_AGENT
    )
    assert path.read_bytes() == b"<p>10-K</p>"
    # Nothing is left beside it from writing it.
    assert [p.name for p in path.parent.iterdir()] == ["aapl-20250927.htm"]
    assert (
        first
        == second
        == {
            "source_path": str(path),
            "metadata_fields": {
                "cik": "0000320193",
                "ticker": "AAPL",
                "company": "Apple Inc.",
                "form_type": "10-K",
                "fiscal_period_end": "2025-09-27",
                "filing_date": "2025-10-31",
                "accession_number": "0000320193-25-000079",
                # From the filing's own fiscal period end.
                "fiscal_year": 2025,
                # From SEC's company facts, for the filing's own fiscal year.
                "revenue": 416_161_000_000,
                "operating_income": 133_050_000_000,
                "net_income": 112_010_000_000,
            },
        }
    )


# The items in the filing above: the spec's, without Item 7A, which is optional.
ITEM_SECTIONS = [section for section in SPEC.sections if section.item in ITEMS]


def _pushed(ti) -> dict:
    """The XComs a task pushed, by key."""
    return {call.kwargs["key"]: call.kwargs["value"] for call in ti.xcom_push.call_args_list}


def _check_filings(
    example, loaded: list[list[dict]], name: str = EXAMPLES[0]
) -> tuple[list[dict], list[dict]]:
    """Run the index Dag's check_filings task; return what it gives build_index, and its held_back XCom."""
    _, dag = _index_dag(name)
    ti = MagicMock(spec=["xcom_push"])
    result = dag.get_task("check_filings").python_callable(loaded=loaded, ti=ti)
    return result, _pushed(ti)["held_back"]


def test_a_filing_that_meets_the_spec_becomes_one_labeled_document_per_item(example, tmp_path):
    check = SPEC.check(_load(example, tmp_path, _filing_html()), by_section=True)

    assert check.held_back == []
    metadata = {
        "file_name": "aapl-20250927.htm",
        "file_path": str(tmp_path / "320193" / "000032019325000079" / "aapl-20250927.htm"),
        "cik": "0000320193",
        "ticker": "AAPL",
        "company": "Apple Inc.",
        "form_type": "10-K",
        "fiscal_period_end": "2025-09-27",
        "filing_date": "2025-10-31",
        "accession_number": "0000320193-25-000079",
        "fiscal_year": 2025,
        "revenue": 416_161_000_000,
        "operating_income": 133_050_000_000,
        "net_income": 112_010_000_000,
        # From the spec.
        "spec_domain": "US Financials",
        "spec_document_type": "10-K",
        "spec_version": "0.3",
        "language": "en",
        "document_id": "US Financials/10-K/0000320193/2025-09-27",
    }
    assert check.passed == [
        {"text": _as_text(item), "metadata": {**metadata, "section": section.heading(SPEC.section_headings)}}
        for item, section in zip(ITEMS, ITEM_SECTIONS, strict=True)
    ]


def test_a_filing_with_an_item_only_in_its_table_of_contents_is_held_back(example, tmp_path, caplog):
    # Embedding it would index the filing's cover pages and boilerplate in place of its risk factors.
    loaded = _load(example, tmp_path, _filing_html(without="1A"))
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        result, held_back = _check_filings(example, [loaded])

    assert result == []
    assert held_back == [
        {
            "ticker": "AAPL",
            "accession_number": "0000320193-25-000079",
            "file_name": "aapl-20250927.htm",
            "reasons": ["Item 1A. Risk Factors has 31 characters, fewer than 2000"],
        }
    ]
    assert [message for message in caplog.messages if message.startswith("Held back")] == [
        "Held back AAPL's 10-K (aapl-20250927.htm): Item 1A. Risk Factors has 31 characters, fewer than 2000"
    ]


def test_a_heading_split_across_spans_mid_word_is_found(example, tmp_path):
    # As in MSFT's 10-K, which used to read "RIS K FACTORS" and was held back on every run.
    split = _filing_html().replace(
        "<p><b>Item&#160;1A.&#160;&#160;Risk Factors</b></p>",
        '<div><span style="font-weight:700">ITEM&#160;1A.&#160;&#160;RIS</span>'
        '<span style="font-weight:700">K FACTORS</span></div>',
    )
    documents = SPEC.check(_load(example, tmp_path, split), by_section=True).passed

    assert documents
    assert documents[1]["text"].split("\n")[0] == "ITEM 1A. RISK FACTORS"


def test_a_heading_laid_out_as_a_table_row_is_found(example, tmp_path):
    # Some filers align an item's number and title in a table; the parser writes it as a row.
    as_row = _filing_html().replace(
        "<p><b>Item&#160;1A.&#160;&#160;Risk Factors</b></p>",
        "<table><tr><td>Item&#160;1A.</td><td>Risk Factors</td></tr></table>",
    )
    documents = SPEC.check(_load(example, tmp_path, as_row), by_section=True).passed

    assert documents
    assert documents[1]["text"].split("\n")[0] == "| Item 1A. | Risk Factors |"


def test_a_10kt_is_not_a_10k(example, tmp_path):
    # A 10-KT, the annual report for a changed fiscal year end, gets a spec of its own: the 10-K
    # source skips it for the latest 10-K, and the 10-K spec holds it back if it is fetched.
    submissions = copy.deepcopy(SUBMISSIONS)
    submissions["filings"]["recent"]["form"][2] = "10-KT"
    example._edgar_get_json.return_value = submissions
    annual_reports = FORM_10K.model_copy(update={"forms": ["10-KT"]})

    latest_10k = SPEC.check(_load(example, tmp_path / "10-K", _filing_html()))
    the_10kt = SPEC.check(_load(example, tmp_path / "10-KT", _filing_html(), annual_reports))

    assert [result.document_id for result in latest_10k.results] == [
        "US Financials/10-K/0000320193/2024-09-28"
    ]
    assert [problem.message for problem in the_10kt.held_back[0].problems] == [
        "form_type='10-KT' is not one of ['10-K']"
    ]


@pytest.mark.parametrize(
    ("period_end", "fiscal_year"),
    [
        pytest.param("2025-09-27", 2025, id="apple"),
        pytest.param("2025-11-02", 2025, id="broadcom-52-53-week-year-into-november"),
        pytest.param("2025-12-31", 2025, id="calendar-year"),
        pytest.param("2026-01-03", 2025, id="52-53-week-year-into-january"),
        pytest.param("2026-01-25", 2026, id="nvidia-year-ending-in-january"),
        pytest.param("2026-01-31", 2026, id="salesforce-year-ending-in-january"),
        pytest.param("", None, id="no-period-end"),
        pytest.param(None, None, id="missing"),
    ],
)
def test_a_10ks_fiscal_year_is_the_year_its_period_ends_in(period_end, fiscal_year):
    assert sec_edgar.fiscal_year(period_end) == fiscal_year


@pytest.mark.parametrize("year_end", ["0630", None], ids=["moved-to-june", "not-on-edgar"])
def test_the_fiscal_year_comes_from_each_filings_own_period_end(example, tmp_path, year_end):
    # EDGAR's fiscalYearEnd is the company's year end today, not when an older filing was made, and
    # some companies have none; the filing's own period end gives its year either way.
    submissions = copy.deepcopy(SUBMISSIONS)
    submissions["fiscalYearEnd"] = year_end
    example._edgar_get_json.return_value = submissions

    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"):
        filings = example.download_recent_filings("AAPL", str(tmp_path), FORM_10K, USER_AGENT, count=2)

    assert [filing["metadata_fields"]["fiscal_year"] for filing in filings] == [2025, 2024]


def test_another_source_and_spec_fetch_and_check_other_forms(example, tmp_path):
    # The 10-Q's Part II has an Item 1A, Risk Factors, too. Only the source and the spec change.
    quarterly_source = EdgarSource(forms=["10-Q"], metadata={"form_type": "form", "period_end": "reportDate"})
    quarterly = DocumentSpec.model_validate(
        {
            "domain": "US Financials",
            "document_type": "10-Q",
            "version": "0.1",
            "fields": {
                "cik": {"datatype": "String", "pattern": r"^\d{10}$"},
                "form_type": {"datatype": "String", "allowed": ["10-Q"]},
                "period_end": {"datatype": "Date"},
            },
            "sections": [{"item": "1A", "title": "Risk Factors"}],
            "section_headings": SPEC.section_headings.model_dump(),
            "min_section_chars": 200,
        }
    )

    loaded = _load(example, tmp_path, _filing_html(), quarterly_source)
    documents = quarterly.check(loaded, by_section=True).passed

    path = tmp_path / "320193" / "000032019326000006" / "aapl-20251227.htm"
    assert documents == [
        {
            "text": _as_text("1A"),
            "metadata": {
                "file_name": "aapl-20251227.htm",
                "file_path": str(path),
                "cik": "0000320193",
                "ticker": "AAPL",
                "company": "Apple Inc.",
                "form_type": "10-Q",
                "period_end": "2025-12-27",
                "spec_domain": "US Financials",
                "spec_document_type": "10-Q",
                "spec_version": "0.1",
                "section": "Item 1A. Risk Factors",
            },
        }
    ]


def test_a_filing_cut_off_while_it_is_written_is_downloaded_again(example, tmp_path):
    # If the task is killed or the disk fills while the file is written, no partial file is left
    # at its path for a later run to take as already saved.
    path = tmp_path / "320193" / "000032019325000079" / "aapl-20250927.htm"
    write_bytes = ObjectStoragePath.write_bytes

    def write_half_then_fail(self, data):
        write_bytes(self, data[: len(data) // 2])
        raise OSError(28, "No space left on device")

    with (
        patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"),
        patch.object(ObjectStoragePath, "write_bytes", autospec=True, side_effect=write_half_then_fail),
        pytest.raises(OSError, match="No space left"),
    ):
        example.download_filing("AAPL", str(tmp_path), FORM_10K, USER_AGENT)
    assert not path.exists()

    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>") as get_bytes:
        example.download_filing("AAPL", str(tmp_path), FORM_10K, USER_AGENT)

    get_bytes.assert_called_once()
    assert path.read_bytes() == b"<p>10-K</p>"


def test_a_filing_without_a_ticker_is_held_back_with_the_reason(example, tmp_path, caplog):
    # A replacement for download_filings may leave out metadata the spec requires; the check holds
    # that filing back instead of failing for every company.
    loaded = _load(example, tmp_path, _filing_html())
    for doc in loaded:
        del doc["metadata"]["ticker"]
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        result, held_back = _check_filings(example, [loaded])

    assert result == []
    assert held_back == [
        {
            "ticker": None,
            "accession_number": "0000320193-25-000079",
            "file_name": "aapl-20250927.htm",
            "reasons": ["missing ticker"],
        }
    ]
    assert [message for message in caplog.messages if message.startswith("Held back")] == [
        "Held back a 10-K (aapl-20250927.htm): missing ticker"
    ]


@pytest.mark.parametrize("get", ["_edgar_get_json", "_edgar_get_bytes"])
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


@pytest.mark.parametrize("name", EXAMPLES)
def test_download_filings_sends_the_dags_user_agent(name, example, tmp_path):
    module, dag = _index_dag(name)
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>") as get_bytes:
        dag.get_task("download_filings").python_callable(
            params={"tickers": "AAPL", "filings_path": str(tmp_path), "filings_per_company": 1}
        )

    assert get_bytes.call_args.args[1] == module.EDGAR_USER_AGENT


# Three 10-Ks among EDGAR's recent filings, newest first.
THREE_10KS = copy.deepcopy(SUBMISSIONS)
for _field, _value in {
    "form": "10-K",
    "accessionNumber": "0000320193-23-000106",
    "primaryDocument": "aapl-20230930.htm",
    "filingDate": "2023-11-03",
    "reportDate": "2023-09-30",
}.items():
    THREE_10KS["filings"]["recent"][_field].append(_value)


def test_the_latest_filings_are_each_saved_under_their_own_path(example, tmp_path):
    example._edgar_get_json.return_value = THREE_10KS
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>") as get_bytes:
        filings = example.download_recent_filings("AAPL", str(tmp_path), FORM_10K, USER_AGENT, count=3)

    assert [
        (
            Path(filing["source_path"]).relative_to(tmp_path).parts,
            filing["metadata_fields"]["fiscal_period_end"],
        )
        for filing in filings
    ] == [
        (("320193", "000032019325000079", "aapl-20250927.htm"), "2025-09-27"),
        (("320193", "000032019324000123", "aapl-20240928.htm"), "2024-09-28"),
        (("320193", "000032019323000106", "aapl-20230930.htm"), "2023-09-30"),
    ]
    assert get_bytes.call_count == 3
    assert all(Path(filing["source_path"]).exists() for filing in filings)


def test_a_company_with_fewer_filings_gets_the_ones_it_has(example, tmp_path, caplog):
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"):
        filings = example.download_recent_filings("AAPL", str(tmp_path), FORM_10K, USER_AGENT, count=3)

    assert [filing["metadata_fields"]["fiscal_period_end"] for filing in filings] == [
        "2025-09-27",
        "2024-09-28",
    ]
    assert "Found 2 10-K filings for CIK 0000320193 on EDGAR, fewer than the 3 asked for" in caplog.messages


def test_each_filing_gets_its_own_years_numbers_from_one_request(example, tmp_path):
    example._edgar_get_json.return_value = THREE_10KS
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"):
        filings = example.download_recent_filings("AAPL", str(tmp_path), FORM_10K, USER_AGENT, count=3)

    # The latest 10-K gives the year before's numbers too, and a 10-Q gives a quarter's.
    assert [
        [filing["metadata_fields"][name] / 1e6 for name in ("revenue", "operating_income", "net_income")]
        for filing in filings
    ] == [[416_161, 133_050, 112_010], [391_035, 123_216, 93_736], [383_285, 114_301, 96_995]]
    requested = [call.args for call in example._edgar_get_json.call_args_list if "facts" in call.args[0]]
    assert requested == [("https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json", USER_AGENT)]


def _row(value, start="2024-10-01", end="2025-09-30", accn="new", unit="USD"):
    return {unit: [{"accn": accn, "start": start, "end": end, "val": value}]}


def _annual_numbers(reported: dict[str, dict]) -> dict[str, float]:
    """The numbers the 10-K examples take from what a filing reported under each tag."""
    company_facts = {"facts": {"us-gaap": {tag: {"units": units} for tag, units in reported.items()}}}
    return sec_edgar.annual_numbers(company_facts, "new", "2025-09-30", FORM_10K)


CONTRACTS = "RevenueFromContractWithCustomerExcludingAssessedTax"
CONTRACTS_WITH_TAX = "RevenueFromContractWithCustomerIncludingAssessedTax"


@pytest.mark.parametrize(
    ("reported", "expected"),
    [
        # What each company's latest 10-K reported, in millions of dollars.
        pytest.param({CONTRACTS: 5895, "Revenues": 6316}, {"revenue": 6316}, id="lyft-total-and-part"),
        pytest.param(
            {CONTRACTS: 63887, "ProfitLoss": 23126}, {"revenue": 63887, "net_income": 23126}, id="broadcom"
        ),
        pytest.param({"NetIncomeLoss": 10053, "ProfitLoss": 10093}, {"net_income": 10053}, id="uber"),
        pytest.param({CONTRACTS_WITH_TAX: 60372}, {"revenue": 60372}, id="tjx"),
        # The first tag gives less than another, and which is the total can't be told.
        pytest.param({"Revenues": 0, CONTRACTS: 4729}, {}, id="flowserve"),
        pytest.param({"Revenues": 133, CONTRACTS: 979}, {}, id="verra-mobility"),
        pytest.param({"Revenues": 11950, CONTRACTS: 14899}, {}, id="williams"),
        pytest.param({"Revenues": 6316, CONTRACTS: 6316}, {"revenue": 6316}, id="tags-agree"),
    ],
)
def test_the_10k_source_picks_the_tag_that_holds_the_number(reported, expected):
    assert _annual_numbers({tag: _row(value) for tag, value in reported.items()}) == expected


@pytest.mark.parametrize(
    ("reported", "expected"),
    [
        pytest.param(
            {"Revenues": _row(1, end="2024-09-30", start="2023-10-01"), CONTRACTS: _row(5895)},
            {"revenue": 5895},
            id="first-tag-only-for-another-year",
        ),
        pytest.param({"NetIncomeLoss": _row(-3)}, {"net_income": -3}, id="negative"),
        pytest.param({"Revenues": _row(0)}, {"revenue": 0}, id="zero"),
        pytest.param({"Revenues": _row(6316, start="2025-07-01")}, {}, id="fourth-quarter"),
        pytest.param({"Revenues": _row(6316, start=None)}, {}, id="no-start"),
        pytest.param({"Revenues": _row(6316, accn="other")}, {}, id="another-filing"),
        pytest.param({"Revenues": _row(6316, unit="CAD")}, {}, id="another-currency"),
        pytest.param({}, {}, id="nothing-reported"),
    ],
)
def test_annual_numbers_takes_only_the_filings_own_year(reported, expected):
    assert _annual_numbers(reported) == expected


@pytest.mark.parametrize("name", EXAMPLES)
@pytest.mark.parametrize(
    ("tag", "problems"),
    [
        (CONTRACTS, ["missing revenue"]),
        ("NetIncomeLoss", ["missing net_income"]),
        # Not a line every income statement has.
        ("OperatingIncomeLoss", None),
    ],
)
def test_a_filing_without_its_revenue_or_net_income_is_kept_and_noted(tag, problems, name, example, tmp_path):
    reported = COMPANY_FACTS["facts"]["us-gaap"]
    example._edgar_get_json.company_facts = {
        "facts": {"us-gaap": {key: value for key, value in reported.items() if key != tag}}
    }
    _, dag = _index_dag(name)
    ti = MagicMock(spec=["xcom_push"])

    result = dag.get_task("check_filings").python_callable(
        loaded=[_load(example, tmp_path, _filing_html(), name=name)], ti=ti
    )

    assert len(result) == 1
    assert _pushed(ti)["held_back"] == []
    assert [filing["problems"] for filing in _pushed(ti)["noted"]] == ([problems] if problems else [])


def test_older_filings_are_read_from_edgars_further_lists_only_as_far_as_needed(example, tmp_path):
    # A bank files so much that EDGAR's recent list holds one 10-K; older ones are in further files.
    def listed(*rows):
        columns = ("form", "accessionNumber", "primaryDocument", "filingDate", "reportDate")
        return {column: [row[i] for row in rows] for i, column in enumerate(columns)}

    recent = listed(("10-K", "0000320193-25-000079", "k25.htm", "2025-10-31", "2025-09-27"))
    pages = {
        "page-001.json": listed(
            ("424B2", "0000320193-24-000200", "note.htm", "2024-12-01", ""),
            ("10-K", "0000320193-24-000123", "k24.htm", "2024-11-01", "2024-09-28"),
        ),
        "page-002.json": listed(("10-K", "0000320193-23-000106", "k23.htm", "2023-11-03", "2023-09-30")),
        "page-003.json": listed(("10-K", "0000320193-22-000108", "k22.htm", "2022-10-28", "2022-09-24")),
    }
    # Listed out of order, to show they are read newest first.
    files = [
        {"name": "page-003.json", "filingTo": "2022-12-31"},
        {"name": "page-001.json", "filingTo": "2024-12-31"},
        {"name": "page-002.json", "filingTo": "2023-12-31"},
    ]
    requested = []

    def get_json(url, user_agent):
        requested.append(url.rpartition("/")[2])
        return pages.get(requested[-1]) or {"filings": {"recent": recent, "files": files}}

    example._edgar_get_json.side_effect = get_json
    source = FORM_10K.model_copy(update={"numbers": {}})
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"):
        filings = example.download_recent_filings("AAPL", str(tmp_path), source, USER_AGENT, count=3)

    assert [filing["metadata_fields"]["fiscal_period_end"] for filing in filings] == [
        "2025-09-27",
        "2024-09-28",
        "2023-09-30",
    ]
    assert requested == ["CIK0000320193.json", "page-001.json", "page-002.json"]


@pytest.mark.parametrize("fetch", ["download_filing", "download_recent_filings"])
def test_a_company_without_such_a_filing_fails_without_retrying(fetch, example, tmp_path):
    submissions = copy.deepcopy(SUBMISSIONS)
    submissions["filings"]["recent"]["form"] = ["8-K"] * len(submissions["filings"]["recent"]["form"])
    example._edgar_get_json.return_value = submissions
    count = {"count": 3} if fetch == "download_recent_filings" else {}

    with pytest.raises(AirflowFailException, match="No 10-K filing found for CIK 0000320193"):
        getattr(example, fetch)("AAPL", str(tmp_path), FORM_10K, USER_AGENT, **count)


def test_a_count_below_one_fails_without_retrying(example, tmp_path):
    with pytest.raises(AirflowFailException, match="count must be at least 1, got 0"):
        example.download_recent_filings("AAPL", str(tmp_path), FORM_10K, USER_AGENT, count=0)


def test_the_index_dag_fetches_only_the_latest_filing_by_default(example, tmp_path):
    _, dag = _index_dag(EXAMPLES[0])
    # The Dag's own params, so the names the task reads are checked against them too.
    params = {**dag.params.dump(), "tickers": "AAPL", "filings_path": str(tmp_path)}
    assert params.keys() == dag.params.dump().keys()

    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=b"<p>10-K</p>"):
        filings = dag.get_task("download_filings").python_callable(params=params)

    assert [filing["metadata_fields"]["fiscal_period_end"] for filing in filings] == ["2025-09-27"]


def test_each_of_a_companys_filings_is_indexed_under_its_own_id_and_year(example, tmp_path):
    _, dag = _index_dag(EXAMPLES[0])
    example._edgar_get_json.return_value = THREE_10KS
    with patch.object(example, "_edgar_get_bytes", autospec=True, return_value=_filing_html().encode()):
        filings = dag.get_task("download_filings").python_callable(
            params={"tickers": "AAPL", "filings_path": str(tmp_path), "filings_per_company": 3}
        )
    loaded = [
        DocumentLoaderOperator(task_id="load_filings", **_loader_settings(EXAMPLES[0]), **kwargs).execute(
            context={}
        )
        for kwargs in filings
    ]

    result = dag.get_task("check_filings").python_callable(loaded=loaded, ti=MagicMock(spec=["xcom_push"]))

    assert [
        {(doc["metadata"]["document_id"], doc["metadata"]["fiscal_year"]) for doc in kwargs["documents"]}
        for kwargs in result
    ] == [
        {("US Financials/10-K/0000320193/2025-09-27", 2025)},
        {("US Financials/10-K/0000320193/2024-09-28", 2024)},
        {("US Financials/10-K/0000320193/2023-09-30", 2023)},
    ]


def _fake_download(ciks: dict[str, str]):
    def download(ticker, folder, spec, user_agent, count):
        return [
            {
                "source_path": f"{folder}/{ticker}.htm",
                "metadata_fields": {"cik": ciks[ticker], "ticker": ticker},
            }
        ]

    return download


def test_a_ticker_listed_twice_is_fetched_once():
    module, dag = _index_dag(EXAMPLES[0])
    fake = _fake_download({"AAPL": "0000320193", "MSFT": "0000789019"})

    with patch.object(module, "download_recent_filings", autospec=True, side_effect=fake) as download:
        filings = dag.get_task("download_filings").python_callable(
            params={"tickers": "AAPL, msft,aapl", "filings_path": "/filings", "filings_per_company": 1}
        )

    assert [call.args[0] for call in download.call_args_list] == ["AAPL", "MSFT"]
    assert [f["metadata_fields"]["ticker"] for f in filings] == ["AAPL", "MSFT"]


def test_two_tickers_of_one_company_fail_without_retrying():
    module, dag = _index_dag(EXAMPLES[0])
    fake = _fake_download({"GOOG": "0001652044", "GOOGL": "0001652044", "AAPL": "0000320193"})

    with (
        patch.object(module, "download_recent_filings", autospec=True, side_effect=fake),
        pytest.raises(AirflowFailException, match=r"GOOG and GOOGL are one company .*CIK 0001652044"),
    ):
        dag.get_task("download_filings").python_callable(
            params={"tickers": "GOOG,AAPL,GOOGL", "filings_path": "/filings", "filings_per_company": 1}
        )


@pytest.mark.parametrize("name", EXAMPLES)
def test_load_filings_skips_a_file_it_cannot_parse(name, tmp_path):
    # A file the loader can't parse leaves an empty list for check_filings, not a failed task.
    broken = tmp_path / "filing.docx"
    broken.write_bytes(b"not a docx file")

    loaded = DocumentLoaderOperator(
        task_id="load_filings", source_path=str(broken), **_loader_settings(name)
    ).execute(context={})

    assert loaded == []


@pytest.mark.parametrize("name", EXAMPLES)
def test_check_filings_leaves_out_skipped_and_held_back_filings(name, example, tmp_path):
    _, dag = _index_dag(name)
    passed = _load(example, tmp_path / "passed", _filing_html(), name=name)
    held_back = _load(example, tmp_path / "held_back", _filing_html(without="1A"), name=name)
    ti = MagicMock(spec=["xcom_push"])

    result = dag.get_task("check_filings").python_callable(loaded=[[], passed, held_back], ti=ti)

    assert len(result) == 1
    assert [doc["metadata"]["section"] for doc in result[0]["documents"]] == [
        section.heading(SPEC.section_headings) for section in ITEM_SECTIONS
    ]
    assert _pushed(ti) == {
        "held_back": [
            {
                "ticker": "AAPL",
                "accession_number": "0000320193-25-000079",
                "file_name": "aapl-20250927.htm",
                "reasons": ["Item 1A. Risk Factors has 31 characters, fewer than 2000"],
            }
        ],
        "noted": [],
    }


@pytest.mark.parametrize("name", EXAMPLES)
def test_held_back_and_noted_are_pushed_empty_when_every_filing_passes_cleanly(name, example, tmp_path):
    # So a reader of the XComs can tell "nothing held back" from "the task never got that far".
    _, dag = _index_dag(name)
    ti = MagicMock(spec=["xcom_push"])

    dag.get_task("check_filings").python_callable(loaded=[_load(example, tmp_path, _filing_html())], ti=ti)

    assert _pushed(ti) == {"held_back": [], "noted": []}


@pytest.mark.parametrize("name", EXAMPLES)
def test_a_problem_that_keeps_a_filing_is_logged_and_pushed(name, example, tmp_path, caplog):
    # Kept and recorded must not mean ignored: an item that appears twice keeps the filing, and
    # the task says so.
    _, dag = _index_dag(name)
    twice = _filing_html().replace(
        "</body>",
        "<p><b>Item&#160;1A.&#160;&#160;Risk Factors</b></p>" + "<p>More risks.</p>" * 200 + "</body>",
    )
    loaded = _load(example, tmp_path, twice, name=name)
    ti = MagicMock(spec=["xcom_push"])
    caplog.clear()

    with caplog.at_level(logging.INFO):
        result = dag.get_task("check_filings").python_callable(loaded=[loaded], ti=ti)

    assert len(result) == 1
    message = "Item 1A. Risk Factors appears 2 times, expected 1"
    assert _pushed(ti)["noted"] == [
        {"ticker": "AAPL", "file_name": "aapl-20250927.htm", "problems": [message]}
    ]
    assert f"Noted in AAPL's 10-K (aapl-20250927.htm): {message}" in caplog.messages
    assert any(
        m.startswith("Checked AAPL's 10-K against the US Financials 10-K 0.3 spec") for m in caplog.messages
    )


def _checked_filing(example, folder) -> dict:
    """The arguments the LlamaIndex index Dag's check_filings gives build_index for one filing."""
    _, dag = _index_dag(EXAMPLES[0])
    loaded = _load(example, folder, _filing_html())
    [kwargs] = dag.get_task("check_filings").python_callable(
        loaded=[loaded], ti=MagicMock(spec=["xcom_push"])
    )
    return kwargs


def test_each_item_of_a_filing_carries_the_filings_id_and_fiscal_year(example, tmp_path):
    kwargs = _checked_filing(example, tmp_path)

    assert list(kwargs) == ["documents"]
    assert [
        (doc["metadata"]["document_id"], doc["metadata"]["fiscal_year"]) for doc in kwargs["documents"]
    ] == [("US Financials/10-K/0000320193/2025-09-27", 2025)] * len(ITEM_SECTIONS)


def test_indexing_a_filing_again_replaces_its_chunks(example, tmp_path):
    kwargs = _checked_filing(example, tmp_path)
    store = MemoryVectorStore()

    def build_index():
        LlamaIndexEmbeddingOperator(
            task_id="build_index",
            embed_model=MockEmbedding(embed_dim=8),
            vector_store=lambda: store,
            **kwargs,
        ).execute(context={})
        return sorted(row["node_id"] for row in store.rows)

    first, second = build_index(), build_index()

    assert len(second) == len(first)
    assert set(second).isdisjoint(first)
    # Each chunk sits under the filing's ID, and keeps the item it came from.
    assert {row["metadata"]["ref_doc_id"] for row in store.rows} == {
        "US Financials/10-K/0000320193/2025-09-27"
    }
    assert {row["metadata"]["section"] for row in store.rows} == {
        section.heading(SPEC.section_headings) for section in ITEM_SECTIONS
    }


def test_the_specs_keys_stay_out_of_the_embedded_text():
    # They say which rules checked a filing; embedded, a new spec version would change every vector.
    _, dag = _index_dag(EXAMPLES[0])

    excluded = dag.get_task("build_index").partial_kwargs["excluded_metadata_keys"]

    assert set(_DEFAULT_EXCLUDED_METADATA_KEYS) <= set(excluded)
    assert {"spec_domain", "spec_document_type", "spec_version", "language"} <= set(excluded)


def test_both_dags_use_the_filings_store():
    module, index_dag = _index_dag(EXAMPLES[0])
    analysis_dag = module.example_llamaindex_10k_analysis()

    assert index_dag.get_task("build_index").partial_kwargs["vector_store"] is module.filings_store
    assert analysis_dag.get_task("retrieve").partial_kwargs["vector_store"] is module.filings_store


def _analysis_task(task_id: str):
    module = importlib.import_module(f"airflow.providers.common.ai.example_dags.{EXAMPLES[0]}")
    return module.example_llamaindex_10k_analysis().get_task(task_id)


@pytest.mark.parametrize(
    ("sub_question", "filters"),
    [
        pytest.param({"ticker": " aapl"}, {"ticker": "AAPL"}, id="no-year"),
        pytest.param({"ticker": "AAPL", "fiscal_year": None}, {"ticker": "AAPL"}, id="year-left-empty"),
        pytest.param(
            {"ticker": "AAPL", "fiscal_year": 2024}, {"ticker": "AAPL", "fiscal_year": 2024}, id="year"
        ),
    ],
)
def test_each_sub_question_searches_only_its_companys_chunks(sub_question, filters):
    kwargs = _analysis_task("build_retrieval_kwargs").python_callable(
        sub_questions=[{"sub_question": "How did revenue change?", **sub_question}]
    )

    assert kwargs == [{"query": "How did revenue change?", "filters": filters}]


def test_retrieval_merges_vector_and_keyword_search():
    partial_kwargs = _analysis_task("retrieve").partial_kwargs

    assert (partial_kwargs["hybrid_search"], partial_kwargs["top_k"], partial_kwargs["sparse_top_k"]) == (
        True,
        5,
        10,
    )


def test_a_sub_question_about_one_year_finds_only_that_years_filing(example, tmp_path, monkeypatch):
    # The in-memory store stands in for the example's PGVectorStore, which searches by keyword too.
    monkeypatch.setattr(
        "airflow.providers.common.ai.operators.llamaindex_retrieval._check_keyword_search", lambda store: None
    )
    fiscal_2025 = _checked_filing(example, tmp_path)
    fiscal_2024 = copy.deepcopy(fiscal_2025)
    for document in fiscal_2024["documents"]:
        document["metadata"].update(fiscal_period_end="2024-09-28", fiscal_year=2024)
        document["metadata"]["document_id"] = "US Financials/10-K/0000320193/2024-09-28"
    store = MemoryVectorStore()
    for kwargs in (fiscal_2024, fiscal_2025):
        LlamaIndexEmbeddingOperator(
            task_id="build_index",
            embed_model=MockEmbedding(embed_dim=8),
            vector_store=lambda: store,
            **kwargs,
        ).execute(context={})
    [retrieval_kwargs] = _analysis_task("build_retrieval_kwargs").python_callable(
        sub_questions=[{"sub_question": "What are the risk factors?", "ticker": "AAPL", "fiscal_year": 2024}]
    )

    result = LlamaIndexRetrievalOperator(
        task_id="retrieve",
        embed_model=MockEmbedding(embed_dim=8),
        vector_store=lambda: store,
        top_k=50,
        hybrid_search=True,
        **retrieval_kwargs,
    ).execute(context={})

    assert result["chunks"]
    assert {chunk["metadata"]["document_id"] for chunk in result["chunks"]} == {
        "US Financials/10-K/0000320193/2024-09-28"
    }


def _chunk(text: str, ticker: str, section: str) -> dict:
    return {
        "text": text,
        "score": 0.03,
        "metadata": {
            "ticker": ticker,
            "fiscal_year": 2025,
            "form_type": "10-K",
            "section": section,
            "document_id": f"{ticker}/10-K/2025",
            "cik": "0000000001",
        },
        "node_id": text,
    }


_SUB_QUESTIONS = [
    {"sub_question": "How did Apple's revenue change?", "ticker": "AAPL"},
    {"sub_question": "How did Microsoft's revenue change?", "ticker": "MSFT"},
]
_RESULTS = [
    {
        "query": "How did Apple's revenue change?",
        "chunks": [
            _chunk(
                "iPhone net sales fell 2% to $201 billion. Demand was weaker in Greater China.",
                "AAPL",
                "Item 7. MD&A",
            ),
            _chunk("Services net sales rose 14% to $96 billion.", "AAPL", "Item 8. Financial Statements"),
        ],
    },
    {
        "query": "How did Microsoft's revenue change?",
        "chunks": [_chunk("Cloud revenue rose 23%. Azure grew fastest.", "MSFT", "Item 7. MD&A")],
    },
]


def _collected():
    return _analysis_task("collect_results").python_callable(sub_questions=_SUB_QUESTIONS, results=_RESULTS)


def _format_report(findings=(), risks=()):
    """Run format_report on a report with these findings and key risks; return its text and rows."""
    report = {
        "executive_summary": "Microsoft grew faster.",
        "company_findings": list(findings),
        "key_risks": list(risks),
        "recommendations": ["Watch cloud capacity."],
    }
    ti = MagicMock(spec=["xcom_push"])
    text = _analysis_task("format_report").python_callable(report=report, collected=_collected(), ti=ti)
    ti.xcom_push.assert_called_once()
    assert ti.xcom_push.call_args.kwargs["key"] == "checked_findings"
    return text, ti.xcom_push.call_args.kwargs["value"]


def test_each_retrieved_passage_is_labeled_as_a_source():
    collected = _collected()

    assert (
        "## AAPL -- How did Apple's revenue change?\n"
        "  [S1] (AAPL fiscal 2025 10-K, Item 7. MD&A) iPhone net sales fell 2% to $201 billion."
        in collected["context"]
    )
    assert (
        "\n  [S2] (AAPL fiscal 2025 10-K, Item 8. Financial Statements) Services net sales rose 14%"
        in collected["context"]
    )
    assert (
        "## MSFT -- How did Microsoft's revenue change?\n"
        "  [S3] (MSFT fiscal 2025 10-K, Item 7. MD&A) Cloud revenue rose 23%." in collected["context"]
    )
    assert collected["sources"]["S3"] == {
        "text": "Cloud revenue rose 23%. Azure grew fastest.",
        "ticker": "MSFT",
        "fiscal_year": 2025,
        "form_type": "10-K",
        "section": "Item 7. MD&A",
        "document_id": "MSFT/10-K/2025",
    }


def _statement(ticker, finding, sources, quote=""):
    return {"ticker": ticker, "finding": finding, "sources": sources, "quote": quote}


def test_the_report_publishes_only_what_the_passages_it_cites_support():
    text, rows = _format_report(
        findings=[
            _statement(
                "AAPL",
                "Services grew while iPhone shrank.",
                ["S1", "S2"],
                "iPhone net sales fell 2% to $201 billion.",
            ),
            _statement("aapl ", "Apple will grow 30% next year.", []),
            _statement("MSFT", "Cloud rose 23%.", ["S3"], "Cloud revenue rose 23%."),
            _statement("MSFT", "Margins doubled.", ["S9"], "Margins doubled."),
            _statement("MSFT", "iPhone sales fell.", ["S1"], "iPhone net sales fell 2% to $201 billion."),
            _statement("AAPL", "Services revenue tripled.", ["S2"], "Services net sales tripled."),
            _statement("AAPL", "Services did well.", ["S2"], ""),
        ],
        risks=[
            _statement("AAPL", "Demand in China is weaker.", ["S1"], "Demand was weaker in Greater China."),
            _statement(
                "MSFT", "Datacenter capacity is short.", ["S3"], "Datacenter capacity is constrained."
            ),
        ],
    )

    findings, _, rest = text.partition("# Key Risks")
    risks, _, rest = rest.partition("# Recommendations")
    assert (
        "## AAPL\n- Services grew while iPhone shrank. [S1, S2]\n"
        '  > "iPhone net sales fell 2% to $201 billion."'
    ) in findings
    assert '## MSFT\n- Cloud rose 23%. [S3]\n  > "Cloud revenue rose 23%."' in findings
    assert '## AAPL\n- Demand in China is weaker. [S1]\n  > "Demand was weaker in Greater China."' in risks
    for held_back in (
        "30% next year",
        "Margins doubled",
        "iPhone sales fell",
        "tripled",
        "did well",
        "capacity",
    ):
        assert held_back not in findings + risks
    assert (
        "# Sources\n\n"
        "- S1: AAPL fiscal 2025 10-K, Item 7. MD&A\n"
        "- S2: AAPL fiscal 2025 10-K, Item 8. Financial Statements\n"
        "- S3: MSFT fiscal 2025 10-K, Item 7. MD&A\n"
    ) in rest
    assert rest.endswith(
        "# Held Back\n\n"
        "These findings and risks are not supported by the passages they cite:\n\n"
        "- Finding, AAPL: Apple will grow 30% next year. (cites no passage)\n"
        "- Finding, MSFT: Margins doubled. (cites passages that were not retrieved: S9)\n"
        "- Finding, MSFT: iPhone sales fell. (cites passages from another company's filing: S1)\n"
        "- Finding, AAPL: Services revenue tripled. (its quote is not in the passages it cites)\n"
        "- Finding, AAPL: Services did well. (gives no quote from the passages it cites)\n"
        "- Risk, MSFT: Datacenter capacity is short. (its quote is not in the passages it cites)"
    )
    assert [(row["kind"], row["status"]) for row in rows] == [
        ("finding", "published"),
        ("finding", "held_back"),
        ("finding", "published"),
        *[("finding", "held_back")] * 4,
        ("risk", "published"),
        ("risk", "held_back"),
    ]
    assert rows[0] == {
        "kind": "finding",
        "ticker": "AAPL",
        "finding": "Services grew while iPhone shrank.",
        "quote": "iPhone net sales fell 2% to $201 billion.",
        "sources": [
            {"label": "S1", "source": "AAPL fiscal 2025 10-K, Item 7. MD&A"},
            {"label": "S2", "source": "AAPL fiscal 2025 10-K, Item 8. Financial Statements"},
        ],
        "status": "published",
        "reason": None,
    }
    assert rows[3]["sources"] == [{"label": "S9", "source": None}]
    assert rows[3]["reason"] == "cites passages that were not retrieved: S9"


def test_labels_and_quotes_are_compared_the_way_the_model_may_write_them():
    text, rows = _format_report(
        findings=[
            _statement(
                "AAPL",
                "Services grew.",
                ["[S1]", " s2 "],
                "\u201cservices net sales  rose 14%\nto $96 billion.\u201d",
            )
        ]
    )

    assert [row["status"] for row in rows] == ["published"]
    # The quote stays on one line, inside its blockquote.
    assert (
        '- Services grew. [S1, S2]\n  > "\u201cservices net sales rose 14% to $96 billion.\u201d"\n'
    ) in text


def test_a_statement_with_a_figure_its_passages_do_not_hold_is_held_back():
    _, rows = _format_report(
        findings=[
            _statement(
                "AAPL",
                "Services net sales rose 18% to $96 billion.",
                ["S2"],
                "Services net sales rose 14% to $96 billion.",
            ),
            _statement(
                "AAPL",
                "In fiscal 2025, its 10-K says Services net sales rose 14% to $96 billion and iPhone fell 2%.",
                ["S1", "S2"],
                "Services net sales rose 14% to $96 billion.",
            ),
        ]
    )

    assert [(row["status"], row["reason"]) for row in rows] == [
        ("held_back", "states figures that are not in the passages it cites: 18%"),
        ("published", None),
    ]


def test_figures_match_however_they_are_written():
    sources = {"S1": {"ticker": "AAPL", "text": "Total net sales were $1,234.0 million. Margin was 46.2%."}}
    statement = _statement(
        "AAPL", "Net sales were $1234 million and margin 46.2% in 2024.", ["S1"], "Margin was 46.2%."
    )

    assert filings_10k.get_unsupported_reason(statement, sources) is None


@pytest.mark.parametrize(
    ("finding", "passage", "missing"),
    [
        pytest.param("Sales were $96 billion.", "Sales were $96 million.", "$96 billion", id="other-scale"),
        pytest.param("Sales rose 18%.", "We sell in 18 countries.", "18%", id="percent-against-a-count"),
        pytest.param("Sales rose 18 percent.", "Sales rose 18%.", None, id="percent-spelled-out"),
        pytest.param("Sales fell 2%.", "| Sales | (2 | )% |", None, id="percent-in-table-cells"),
        pytest.param("Sales were $96,169 million.", "| $ | 96,169 |", None, id="table-without-its-unit"),
        pytest.param("Sales were $1.2bn.", "Sales were $1.2 billion.", None, id="suffix"),
        pytest.param("Sales were $1.2bn.", "Sales were $1 billion.", "$1.2bn", id="suffix-keeps-decimals"),
        pytest.param("As Item 7 says, sales rose 5%.", "Sales rose 5%.", None, id="item-number"),
        pytest.param(
            "COVID-19 cut 401(k), Rule 12b-2 and 10-K costs 5%.", "Costs fell 5%.", None, id="names"
        ),
        pytest.param("Item 7 shows 14 stores.", "Item 14 lists 7 stores.", "14", id="item-is-no-figure"),
        pytest.param("It closed 7 stores.", "ITEM 7. MD&A", "7", id="item-in-capitals"),
        pytest.param("As ITEM 7 says, sales rose 5%.", "Sales rose 5%.", None, id="states-item-in-capitals"),
        pytest.param(
            "Net sales were $391,035 million.",
            "| Net sales | $ | 391,035 |\n| % of total | 100 |",
            None,
            id="percent-sign-in-the-next-row",
        ),
        pytest.param("An 18-percent increase.", "Sales rose 14%.", "18-percent", id="hyphen-percent"),
        pytest.param("A 14-percent increase.", "Sales rose 14%.", None, id="hyphen-percent-matches"),
        pytest.param(
            "A 2-percentage-point rise.", "A rise of 2 percentage points.", None, id="hyphen-percentage-point"
        ),
        pytest.param("A $110-billion buyback.", "Sales of $96 billion.", "$110-billion", id="hyphen-word"),
        pytest.param("Sales were $1.2 bn.", "Sales were $1.2 million.", "$1.2 bn", id="space-before-suffix"),
        pytest.param("Sales were $1.2 B.", "Sales were $1.2 million.", "$1.2 B", id="space-before-letter"),
        pytest.param("Sales were $1.2 bn.", "Sales were $1.2 billion.", None, id="spaced-suffix-matches"),
        pytest.param("It did 14 M&A deals.", "It closed 14 deals.", None, id="letter-that-is-no-unit"),
        pytest.param("It opened 14 stores.", "Sales rose 14%.", "14", id="count-against-a-percent"),
        pytest.param("Sales rose 74%.", "| Growth, % | 74 |", "74%", id="percent-sign-only-in-a-heading"),
    ],
)
def test_a_figure_matches_by_its_number_and_unit(finding, passage, missing):
    quote = "Our results for the year."
    sources = {"S1": {"ticker": "AAPL", "text": f"{quote} {passage}"}}

    reason = filings_10k.get_unsupported_reason(_statement("AAPL", finding, ["S1"], quote), sources)

    assert reason == (missing and f"states figures that are not in the passages it cites: {missing}")


@pytest.mark.parametrize(
    ("finding", "quote", "reason"),
    [
        pytest.param(
            "Services grew.",
            "Services net sales rose 14% to $96 billion.",
            "its quote is not in the passages it cites",
            id="quotes-an-uncited-passage",
        ),
        pytest.param(
            "Services grew 14%.",
            "Demand was weaker in Greater China.",
            "states figures that are not in the passages it cites: 14%",
            id="figure-from-an-uncited-passage",
        ),
        pytest.param("iPhone sales fell.", "iPhone", "its quote is shorter than 4 words", id="one-word"),
        pytest.param("iPhone sales fell.", ".", "its quote is shorter than 4 words", id="no-word"),
    ],
)
def test_only_the_cited_passages_and_a_whole_quote_support_a_statement(finding, quote, reason):
    # S2, retrieved for the same company, holds the services quote and the 14%; the finding cites S1.
    _, [row] = _format_report(findings=[_statement("AAPL", finding, ["S1"], quote)])

    assert (row["status"], row["reason"]) == ("held_back", reason)


def test_the_summary_and_recommendations_are_marked_as_not_checked():
    text, _ = _format_report()

    assert text.startswith(
        "# Executive Summary\n\n"
        "_Written by the model from the retrieved passages; not checked against the filings._\n\n"
        "Microsoft grew faster."
    )
    assert "# Recommendations\n\n_Not checked against the filings._\n\n- Watch cloud capacity." in text


def test_the_number_of_sources_a_finding_needs_can_be_raised(monkeypatch):
    sources = {
        "S1": _chunk("Revenue rose in every segment.", "AAPL", "Item 7. MD&A"),
        "S2": _chunk("Margins fell.", "AAPL", "Item 7. MD&A"),
    }
    sources = {label: {"text": chunk["text"], **chunk["metadata"]} for label, chunk in sources.items()}
    monkeypatch.setattr(filings_10k, "MIN_SOURCES_PER_FINDING", 2)

    assert (
        filings_10k.get_unsupported_reason(
            _statement("AAPL", "f", ["S1", "S2"], "Revenue rose in every segment."), sources
        )
        is None
    )
    # One passage cited twice is one passage.
    for labels in (["S1"], ["S1", "[s1]"]):
        statement = _statement("AAPL", "f", labels, "Revenue rose in every segment.")
        assert filings_10k.get_unsupported_reason(statement, sources) == (
            "cites only 1 of the 2 passages it needs"
        )
        [row] = filings_10k.check_report({"company_findings": [statement]}, sources)
        assert [source["label"] for source in row["sources"]] == ["S1"]


def test_each_passage_says_which_fiscal_year_its_filing_covers():
    earlier = _chunk("Revenue fell.", "AAPL", "Item 7. MD&A")
    earlier["metadata"]["fiscal_year"] = 2024

    collected = _analysis_task("collect_results").python_callable(
        sub_questions=_SUB_QUESTIONS[:1],
        results=[{"chunks": [_chunk("Revenue grew.", "AAPL", "Item 7. MD&A"), earlier]}],
    )

    assert collected["context"].splitlines()[1:] == [
        "  [S1] (AAPL fiscal 2025 10-K, Item 7. MD&A) Revenue grew.",
        "  [S2] (AAPL fiscal 2024 10-K, Item 7. MD&A) Revenue fell.",
    ]


def test_the_filings_store_is_a_pgvector_table_with_full_text_search(monkeypatch):
    pg_vector_store = MagicMock(spec=["from_params"])
    # The store's package is installed by whoever runs the example, so it is stood in for here.
    monkeypatch.setitem(
        sys.modules, "llama_index.vector_stores.postgres", SimpleNamespace(PGVectorStore=pg_vector_store)
    )
    conn = SimpleNamespace(
        host="db.example", port=5433, schema="research", login="airflow", password="secret"
    )

    with patch.object(
        filings_10k.BaseHook, "get_connection", autospec=True, return_value=conn
    ) as get_connection:
        store = filings_10k.filings_store()

    get_connection.assert_called_once_with("pgvector_default")
    pg_vector_store.from_params.assert_called_once_with(
        host="db.example",
        port="5433",
        database="research",
        user="airflow",
        password="",
        create_engine_kwargs={"connect_args": {"password": "secret"}},
        table_name="filings_10k",
        embed_dim=1536,
        hybrid_search=True,
        text_search_config="english",
    )
    assert store is pg_vector_store.from_params.return_value


def test_a_filing_whose_item_7_does_not_hold_its_revenue_is_held_back(example, tmp_path):
    # The text and the number could be about different years, or Item 7 cut in the wrong place.
    html = _filing_html().replace("416,161", "411,661")

    result, held_back = _check_filings(example, [_load(example, tmp_path, html)])

    assert result == []
    assert [(filing["accession_number"], filing["reasons"]) for filing in held_back] == [
        (
            "0000320193-25-000079",
            ["its revenue in SEC's company facts, $416,161,000,000, is not in Item 7"],
        )
    ]


@pytest.mark.parametrize(
    ("section", "text", "matches"),
    [
        pytest.param("Item 7. MD&A", "Revenue | $ | 6,316 |", True, id="millions"),
        pytest.param("Item 7. MD&A", "Revenue was $6,316.3 million.", True, id="millions-one-decimal"),
        pytest.param("Item 7. MD&A", "Revenue | $ | 6,316,261 |", True, id="thousands"),
        pytest.param("Item 7. MD&A", "Revenue was $6,316,261,000.", True, id="in-full"),
        pytest.param("Item 7. MD&A", "Revenue was $16,316 million.", False, id="end-of-another-number"),
        pytest.param("Item 7. MD&A", "Revenue | $ | 6,316,999 |", False, id="start-of-another-number"),
        pytest.param("Item 7. MD&A", "Revenue was $6,316.9 million.", False, id="another-decimal"),
        pytest.param("Item 7A. Market Risk", "Revenue | $ | 6,316 |", False, id="another-item"),
    ],
)
def test_revenue_is_matched_as_a_whole_number_in_item_7(section, text, matches):
    documents = [{"text": text, "metadata": {"section": section, "revenue": 6_316_261_000}}]

    assert (filings_10k.get_revenue_mismatch(documents) is None) == matches


def test_a_filing_without_a_revenue_has_nothing_to_compare_with_its_text():
    documents = [{"text": "Revenue rose.", "metadata": {"section": "Item 7. MD&A"}}]

    assert filings_10k.get_revenue_mismatch(documents) is None


@pytest.mark.parametrize(
    ("period_end", "year_end_month", "expected"),
    [
        pytest.param("2025-12-27", 9, (2026, 1), id="apple-first-quarter"),
        pytest.param("2025-09-27", 9, (2025, 4), id="apple-fourth-quarter"),
        pytest.param("2025-11-02", 10, (2025, 4), id="broadcom-ends-in-the-next-month"),
        pytest.param("2026-01-03", 12, (2025, 4), id="ends-in-the-next-year"),
        pytest.param("2026-01-25", 1, (2026, 4), id="nvidia-fourth-quarter"),
        pytest.param("2025-04-27", 1, (2026, 1), id="nvidia-first-quarter"),
        pytest.param("2025-09-06", 12, (2025, 3), id="pepsico-third-quarter"),
    ],
)
def test_a_fiscal_quarter_comes_from_its_last_day(period_end, year_end_month, expected):
    assert sec_edgar.fiscal_quarter(period_end, year_end_month) == expected
    if expected[1] == 4:
        assert sec_edgar.fiscal_year(period_end) == expected[0]


def _fact(value, start, end, filed, form="10-Q", accn=None):
    return {"val": value, "start": start, "end": end, "filed": filed, "form": form, "accn": accn or filed}


# A calendar-year company's 2024, and the first quarter of 2025.
_YEAR = [
    _fact(10, "2024-01-01", "2024-03-31", "2024-05-01"),
    _fact(20, "2024-04-01", "2024-06-30", "2024-08-01"),
    _fact(30, "2024-07-01", "2024-09-30", "2024-11-01"),
    _fact(100, "2024-01-01", "2024-12-31", "2025-02-01", form="10-K"),
    _fact(15, "2025-01-01", "2025-03-31", "2025-05-01"),
]


def _quarterly(facts: dict[str, list[dict]], count: int = 12) -> dict:
    """The quarters worked out for a revenue reported under A, its total, or B."""
    company_facts = {"facts": {"us-gaap": {tag: {"units": {"USD": rows}} for tag, rows in facts.items()}}}
    numbers = sec_edgar.quarterly_numbers(
        company_facts, EdgarSource(forms=["10-K"], numbers={"revenue": ["A", "B"]}, totals=["revenue"]), count
    )
    return {(row["fiscal_year"], row["fiscal_quarter"]): row for row in numbers}


def test_the_fourth_quarter_is_the_year_minus_the_first_three():
    quarters = _quarterly({"A": _YEAR})

    assert {quarter: (row["value"], row["derived"]) for quarter, row in quarters.items()} == {
        (2024, 1): (10, False),
        (2024, 2): (20, False),
        (2024, 3): (30, False),
        (2024, 4): (40, True),
        (2025, 1): (15, False),
    }
    assert quarters[2024, 4] == {
        "fiscal_year": 2024,
        "fiscal_quarter": 4,
        "period_start": "2024-10-01",
        "period_end": "2024-12-31",
        "metric": "revenue",
        "value": 40,
        "derived": True,
        "xbrl_tag": "A",
        "form_type": "10-K",
        "accession_number": "2025-02-01",
        "filing_date": "2025-02-01",
    }
    assert list(_quarterly({"A": _YEAR}, count=2)) == [(2024, 4), (2025, 1)]


@pytest.mark.parametrize(
    "extra",
    [
        # Restated a year later, with its start a day off.
        pytest.param(_fact(11, "2023-12-31", "2024-03-31", "2025-05-01"), id="restated-quarter"),
        pytest.param(_fact(101, "2024-01-01", "2024-12-31", "2026-02-01", form="10-K"), id="restated-year"),
        # Amazon's 10-Qs give the twelve months to the end of the quarter.
        pytest.param(_fact(90, "2024-04-01", "2025-03-31", "2025-05-01"), id="trailing-twelve-months"),
        pytest.param(_fact(30, "2024-01-01", "2024-06-30", "2024-08-01"), id="year-to-date"),
        pytest.param(_fact(9, "2024-01-01", "2024-03-31", "2024-04-01", form="S-1"), id="prospectus"),
        pytest.param({"val": 5, "end": "2024-03-31", "filed": "2024-05-01", "form": "10-Q"}, id="one-date"),
    ],
)
def test_quarters_are_as_first_reported_in_a_10q_or_a_10k(extra):
    assert _quarterly({"A": [*_YEAR, extra]}) == _quarterly({"A": _YEAR})


def test_a_second_tag_fills_quarters_and_is_never_mixed_into_a_fourth():
    third = _YEAR[2]
    without_third = [row for row in _YEAR if row is not third]

    # B is another total: its third quarter fills the gap, but A's year minus it would mean nothing.
    quarters = _quarterly({"A": without_third, "B": [{**third, "val": 31}]})

    assert {quarter: (row["value"], row["xbrl_tag"]) for quarter, row in quarters.items()} == {
        (2024, 1): (10, "A"),
        (2024, 2): (20, "A"),
        (2024, 3): (31, "B"),
        (2025, 1): (15, "A"),
    }
    assert sec_edgar.fiscal_calendar(list(quarters.values()), ["revenue"]) == {
        "q1_months": "Jan-Mar",
        "q2_months": "Apr-Jun",
        "q3_months": "Jul-Sep",
        "first_quarter": "FY2024 Q1",
        "latest_quarter": "FY2025 Q1",
        "missing": "FY2024 Q4 revenue",
    }


def test_a_quarter_repeated_under_another_tag_keeps_its_first_report():
    # The company moved from B to A, and its report a year later gives the first quarter again under A.
    repeated = _fact(10, "2024-01-01", "2024-03-31", "2025-05-01")

    quarters = _quarterly({"A": [repeated, *_YEAR[1:]], "B": [_YEAR[0]]})

    first = quarters[2024, 1]
    assert (first["accession_number"], first["filing_date"], first["xbrl_tag"]) == (
        "2024-05-01",
        "2024-05-01",
        "B",
    )
    assert {quarter: row["value"] for quarter, row in quarters.items()} == {
        quarter: row["value"] for quarter, row in _quarterly({"A": _YEAR}).items()
    }


def test_a_quarter_whose_tags_disagree_on_the_total_is_left_out():
    # Only the first quarter of B is more than A's.
    part = [{**_YEAR[0], "val": 11}, {**_YEAR[1], "val": 19}]

    assert list(_quarterly({"A": _YEAR, "B": part})) == [(2024, 2), (2024, 3), (2024, 4), (2025, 1)]


def test_a_company_that_has_filed_no_10k_has_no_quarters():
    # Without a fiscal year there is nothing to number the quarters by.
    assert _quarterly({"A": _YEAR[:3]}) == {}


def _index_task(task_id: str):
    _, dag = _index_dag(EXAMPLES[0])
    return dag.get_task(task_id)


def test_every_filing_that_passes_is_asked_every_question(example, tmp_path):
    module, _ = _index_dag(EXAMPLES[0])

    asked = _index_task("build_questions").python_callable([_checked_filing(example, tmp_path)])

    assert [row["question"] for row in asked] == module.QUESTIONS
    assert {row["document_id"] for row in asked} == {"US Financials/10-K/0000320193/2025-09-27"}


def test_passages_are_retrieved_after_the_filings_are_indexed():
    task = _index_task("retrieve_passages")

    assert {"build_index", "build_questions"} <= task.upstream_task_ids
    assert task.partial_kwargs["hybrid_search"] is True
    assert task.partial_kwargs["vector_store"] is filings_10k.filings_store


_ASKED = {
    "ticker": "AAPL",
    "fiscal_year": 2025,
    "accession_number": "0000320193-25-000079",
    "document_id": "apple-2025",
    "question": "What drove revenue growth this fiscal year?",
}


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        pytest.param(
            {"answerable": True, "finding": "Services grew 14%.", "sources": ["S1"]},
            {"status": "published", "answer": "Services grew 14%.", "reason": None},
            id="supported",
        ),
        pytest.param(
            {"answerable": True, "finding": "Services grew 18%.", "sources": ["S1"]},
            {
                "status": "held_back",
                "answer": None,
                "reason": "states figures that are not in the passages it cites: 18%",
            },
            id="another-figure",
        ),
        pytest.param(
            {"answerable": False, "finding": "", "sources": [], "quote": ""},
            {"status": "held_back", "answer": None, "reason": "the passages don't answer the question"},
            id="not-answerable",
        ),
    ],
)
def test_an_answer_is_published_only_when_its_passages_support_it(answer, expected):
    text = "Services net sales rose 14% in 2025."
    [asked] = _index_task("label_sources").python_callable(
        [_ASKED], [{"chunks": [_chunk(text, "AAPL", "Item 7. MD&A")]}]
    )
    assert asked["passages"] == [f"[S1] (AAPL fiscal 2025 10-K, Item 7. MD&A) {text}"]

    [row] = _index_task("check_answers").python_callable([asked], [{"quote": text, **answer}])

    assert {key: row[key] for key in expected} == expected
    assert {key: row[key] for key in _ASKED} == _ASKED
    assert list(row) == filings_10k.TABLES["findings"]


def _read_tables(folder: Path) -> dict[str, list[dict[str, str]]]:
    return {path.stem: list(csv.DictReader(path.open())) for path in folder.iterdir()}


def test_the_tables_say_what_became_of_every_filing_and_replace_the_last_runs(example, tmp_path):
    filings = [
        {
            "source_path": f"/filings/{ticker}.htm",
            "metadata_fields": {"cik": "1", "ticker": ticker, "accession_number": ticker, "revenue": 1},
        }
        for ticker in ("AAPL", "INTC", "UBER")
    ]
    example._edgar_get_json.company_facts = {
        "facts": {
            "us-gaap": {
                tag: {"units": {"USD": _YEAR}} for tag in ("Revenues", "OperatingIncomeLoss", "NetIncomeLoss")
            }
        }
    }
    apple = {**filings[0]["metadata_fields"], "company": "Apple Inc."}
    financials = _index_task("collect_financials").python_callable([{"metadata_fields": apple}])
    write_tables = _index_task("write_tables").python_callable
    settings = {"filings": filings, "financials": financials, "params": {"tables_path": str(tmp_path)}}
    intel = {"accession_number": "INTC", "reasons": ["Item 1 is short", "Item 7 is short"]}

    write_tables(
        checked=[{"documents": [{"metadata": {"accession_number": "AAPL"}}]}],
        held_back=[intel],
        findings=[dict.fromkeys(filings_10k.TABLES["findings"], "x")],
        **settings,
    )
    first = _read_tables(tmp_path)

    assert [(row["ticker"], row["status"], row["reason"]) for row in first["filing_status"]] == [
        ("AAPL", "passed", ""),
        ("INTC", "held_back", "Item 1 is short; Item 7 is short"),
        ("UBER", "skipped", "could not be parsed; load_filings says why"),
    ]
    assert len(first["financials"]) == 15
    assert first["financials"][0]["company"] == "Apple Inc."
    assert first["fiscal_calendars"][0]["q1_months"] == "Jan-Mar"
    assert len(first["findings"]) == 1

    # Nothing passes: the findings table is written with its columns and no rows.
    write_tables(checked=[], held_back=[intel], findings=[], **settings)

    assert _read_tables(tmp_path)["findings"] == []
    assert (tmp_path / "findings.csv").read_text() == ",".join(filings_10k.TABLES["findings"]) + "\n"
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(
        f"{name}.csv" for name in filings_10k.TABLES
    )


def test_the_tables_are_written_even_when_every_filing_is_held_back():
    # The mapped tasks between them are then skipped, having nothing to map over.
    for task_id in ("label_sources", "check_answers", "write_tables"):
        assert _index_task(task_id).trigger_rule == "none_failed"
