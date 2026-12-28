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

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from airflow.providers.common.ai.example_dags import document_spec
from airflow.providers.common.ai.example_dags.document_spec import DocumentSpec, Section, SpecCheck
from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator

SPEC_FILE = Path(document_spec.__file__).parent / "filings_10k.spec.yaml"
SPEC = DocumentSpec.load(SPEC_FILE)
APPLE = {"cik": "0000320193", "ticker": "AAPL", "form_type": "10-K"}
MDA = "Item 7. Management's Discussion and Analysis of Financial Condition and Results of Operations"

# The four items the spec requires, each repeated past the 2,000 characters it asks for. The same
# text stands for every year, as boilerplate does.
_ITEMS = {
    "Item 1. Business": "The Company designs, manufactures and markets smartphones, personal "
    "computers, tablets, wearables and accessories, and sells a variety of related services. ",
    "Item 1A. Risk Factors": "The Company's operations and performance depend significantly on "
    "global and regional economic conditions, and adverse conditions can affect its business. ",
    MDA: "Total net sales increased during the year, driven by higher net sales of Services and "
    "iPhone, partially offset by lower net sales of Mac and Wearables, Home and Accessories. ",
    "Item 8. Financial Statements and Supplementary Data": "The consolidated statements of "
    "operations, comprehensive income, balance sheets, shareholders' equity and cash flows follow. ",
}
_REPEATS = 20
_FILING = "\n".join(f"{heading}\n{text * _REPEATS}" for heading, text in _ITEMS.items())


def test_the_10k_spec_checks_metadata_and_labels_documents():
    ok = {**APPLE, "fiscal_period_end": "2025-09-27"}

    assert SPEC.version == "0.2"
    assert SPEC.find_problems(ok) == []
    assert SPEC.find_problems({**ok, "form_type": "10-KT"}) == []
    assert SPEC.find_problems({"ticker": "AAPL", "form_type": "10-K/A"}) == [
        "missing cik",
        "missing fiscal_period_end",
        "form_type='10-K/A' is not one of ['10-K', '10-KT']",
    ]
    assert SPEC.build_label(ok) == "AAPL | 10-K | fiscal year ended 2025-09-27"


@pytest.mark.parametrize(
    ("section", "text"),
    [
        pytest.param(Section(item="1A", title="Risk Factors"), "Item 1A. Risk Factors", id="as-written"),
        pytest.param(
            Section(item="1A", title="Risk Factors"), "ITEM 1A \u2014 RISK FACTORS", id="capitals-and-dash"
        ),
        pytest.param(Section(item="1A", title="Risk Factors"), "Item 1A.Risk Factors", id="no-space"),
        pytest.param(
            Section(item="1A", title="Risk Factors"),
            "Item\xa01A.\xa0Risk\xa0Factors",
            id="non-breaking-spaces",
        ),
        pytest.param(Section(item="1A", title="Risk Factors"), "| Item 1A. | Risk Factors |", id="table-row"),
        pytest.param(
            Section(item="1A", title="Risk Factors"),
            "|  | Item 1A. | Risk Factors |",
            id="table-row-with-an-empty-first-cell",
        ),
        pytest.param(
            SPEC.required_sections[2],
            "Item 7. Management\u2019s Discussion and Analysis of Financial Condition and Results of Operations",
            id="curly-apostrophe",
        ),
        pytest.param(
            SPEC.required_sections[3],
            "Item 8. Consolidated Financial Statements and Supplementary Data",
            id="another-title-the-spec-lists",
        ),
    ],
)
def test_an_item_is_found_by_its_heading(section, text):
    assert section.extract(text) == text


def test_an_item_is_not_found_under_a_title_the_spec_does_not_list():
    statements = Section(item="8", title="Financial Statements and Supplementary Data")

    assert statements.extract("Item 8. Consolidated Financial Statements and Supplementary Data") == ""


def test_an_item_under_another_title_is_labeled_by_its_main_title():
    # ServiceNow titles Item 8 "Consolidated Financial Statements and Supplementary Data".
    filing = _FILING.replace("Item 8. Financial", "Item 8. Consolidated Financial")
    documents = [
        {"text": filing, "metadata": {**APPLE, "fiscal_period_end": "2025-09-27", "file_name": "a.htm"}}
    ]

    report = SPEC.check(documents, by_section=True)

    assert report.held_back == {}
    statements = report.passed[3]
    assert statements["metadata"]["section"] == "Item 8. Financial Statements and Supplementary Data"
    assert (
        statements["text"].split("\n")[1]
        == "Item 8. Consolidated Financial Statements and Supplementary Data"
    )


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("Item 1B. Unresolved Staff Comments", id="another-item"),
        pytest.param("Risk Factors", id="title-without-item"),
    ],
)
def test_an_item_is_not_found_without_its_heading(text):
    assert Section(item="1A", title="Risk Factors").extract(text) == ""


def test_item_1_is_not_found_in_item_1a():
    assert Section(item="1", title="Risk Factors").extract("Item 1A. Risk Factors") == ""


def test_an_item_runs_to_the_next_items_heading_not_to_a_reference():
    text = (
        "Item 1A. Risk Factors\nDemand can fall; see Item 7 of this report.\n"
        "Item 7 of this report covers sales.\nItem 1B. Unresolved Staff Comments\nNone."
    )

    assert Section(item="1A", title="Risk Factors").extract(text) == (
        "Item 1A. Risk Factors\nDemand can fall; see Item 7 of this report.\nItem 7 of this report covers sales."
    )


def test_a_heading_laid_out_as_a_table_row_ends_the_item_before_it():
    # The loader's HTML parser writes a heading laid out as a table as one row, with "|" after
    # the number in place of a full stop.
    text = "| Item 1A. | Risk Factors |\nDemand can fall.\n| Item 1B | Unresolved Staff Comments |\nNone."

    assert Section(item="1A", title="Risk Factors").extract(text) == (
        "| Item 1A. | Risk Factors |\nDemand can fall."
    )


def test_a_cross_reference_row_ends_an_item_but_never_replaces_it():
    # A cross-reference index lists items as table rows too. A row ends the item before it,
    # and the item's own text, the longest span, still wins over the row's.
    item = "Item 8. Financial Statements and Supplementary Data\n" + "The statements follow. " * 3
    index = "| Item 7 | see page 40 |\n| Item 8 | Financial Statements and Supplementary Data | 50 |"
    text = f"{item}\nItem 9. Changes in Accountants\nNone.\n{index}"

    statements = Section(item="8", title="Financial Statements and Supplementary Data")
    risk_factors = Section(item="1A", title="Risk Factors")
    with_row = "Item 1A. Risk Factors\nDemand can fall.\n| Item 7 | see page 40 |\nMore text."

    assert statements.extract(text) == item.strip()
    assert risk_factors.extract(with_row) == "Item 1A. Risk Factors\nDemand can fall."


def test_a_page_header_before_a_table_row_does_not_end_an_item():
    # As in MSFT's 10-K, which repeats "Item 8" alone at the top of every page of the item. A page
    # that opened with a table used to end Item 8 there, with most of its notes left out.
    item = (
        "Item 8. Financial Statements and Supplementary Data\nIncome statements.\n"
        "Item 8\n| (In millions) | 2026 |\nNotes to the statements."
    )
    text = f"{item}\nItem 9. Changes in Accountants\nNone."

    assert Section(item="8", title="Financial Statements and Supplementary Data").extract(text) == item


def test_a_reference_that_ends_a_sentence_does_not_end_an_item():
    # As in UBER's and LYFT's auditor's reports, where a reference used to end Item 8 early.
    text = (
        "Item 8. Financial Statements and Supplementary Data\n"
        "We also audited internal control, appearing under Item 9A. Our responsibility is an opinion.\n"
        "Item 9. Changes in and Disagreements with Accountants\nNone."
    )

    assert Section(item="8", title="Financial Statements and Supplementary Data").extract(text) == (
        "Item 8. Financial Statements and Supplementary Data\n"
        "We also audited internal control, appearing under Item 9A. Our responsibility is an opinion."
    )


def test_a_quoted_reference_is_not_a_heading():
    text = (
        'Demand can fall; see the "Item 1A. Risk Factors" section.\nItem 1B. Unresolved Staff Comments\nNone.'
    )

    assert Section(item="1A", title="Risk Factors").extract(text) == ""


def test_the_item_itself_wins_over_its_table_of_contents_entry():
    toc = "Item 1A. Risk Factors 5\nItem 1B. Unresolved Staff Comments 17"
    item = "Item 1A. Risk Factors\n" + "Demand for the Company's products can fall. " * 3
    text = f"{toc}\n{item}\nItem 1B. Unresolved Staff Comments\nNone."

    assert Section(item="1A", title="Risk Factors").extract(text) == item.strip()


def test_a_table_of_contents_entry_alone_does_not_count():
    toc_only = _FILING.replace(
        "Item 1A. Risk Factors\n", "Item 1A. Risk Factors 5\nItem 1B. Unresolved 17\n"
    ).replace(_ITEMS["Item 1A. Risk Factors"] * _REPEATS, "")
    documents = [
        {"text": toc_only, "metadata": {**APPLE, "fiscal_period_end": "2025-09-27", "file_name": "a.htm"}}
    ]

    assert SPEC.check(documents).held_back == {
        "a.htm": ["Item 1A. Risk Factors has 23 characters, fewer than 2000"]
    }


@pytest.mark.parametrize(
    ("item", "pointer"),
    [
        pytest.param(
            "Item 8. Financial Statements and Supplementary Data",
            # NVIDIA's Item 8; its statements are under Item 15.
            "Item 8. Financial Statements and Supplementary Data\nThe information required by this Item is "
            "set forth in our Consolidated Financial Statements and Notes thereto included in this Annual "
            "Report on Form 10-K.",
            id="a-sentence",
        ),
        pytest.param(
            MDA,
            # Intel's cross-reference index, which maps the item to sections of its annual report.
            f"| {MDA.replace('7. ', '7. | ')}: |  |\n"
            "|  | Liquidity and capital resources | Pages 29-32 |\n"
            "|  | Results of operations | Pages 18-29 |\n"
            "|  | Critical accounting estimates | Pages 34-36, 65-72 |",
            id="a-cross-reference-index",
        ),
    ],
)
def test_an_item_that_only_points_elsewhere_does_not_count(item, pointer):
    # Embedding it would index a pointer in place of the item.
    filing = _FILING.replace(f"{item}\n{_ITEMS[item] * _REPEATS}", pointer)
    documents = [
        {"text": filing, "metadata": {**APPLE, "fiscal_period_end": "2025-09-27", "file_name": "a.htm"}}
    ]

    assert SPEC.check(documents).held_back == {
        "a.htm": [f"{item} has {len(pointer)} characters, fewer than 2000"]
    }


MARKET_RISK = "Item 7A. Quantitative and Qualitative Disclosures About Market Risk"


@pytest.mark.parametrize(
    ("text", "held_back"),
    [
        pytest.param(
            # Written out in full and still under 2,000 characters, as Lyft's Item 7A is.
            "We are exposed to market risks in the ordinary course of our business, which primarily "
            "relate to fluctuations in interest rates and foreign currency exchange. " * 10,
            {},
            id="written-out",
        ),
        pytest.param(
            "See Market Risk in Item 7 of this report.",
            {"a.htm": [f"{MARKET_RISK} has 109 characters, fewer than 1000"]},
            id="a-pointer",
        ),
    ],
)
def test_an_item_may_set_its_own_minimum(text, held_back):
    market_risk = Section(
        item="7A", title="Quantitative and Qualitative Disclosures About Market Risk", min_chars=1000
    )
    spec = SPEC.model_copy(update={"required_sections": [*SPEC.required_sections, market_risk]})
    filing = _FILING.replace("Item 8. ", f"{MARKET_RISK}\n{text}\nItem 8. ")
    documents = [
        {"text": filing, "metadata": {**APPLE, "fiscal_period_end": "2025-09-27", "file_name": "a.htm"}}
    ]

    assert spec.check(documents).held_back == held_back


def test_items_are_found_across_a_filings_pages():
    # The loader gives one document per PDF page, and each item starts on a different page.
    pages = [
        {
            "text": f"{heading}\n{text * _REPEATS}",
            "metadata": {
                **APPLE,
                "fiscal_period_end": "2025-09-27",
                "file_name": "aapl-10k.pdf",
                "page_number": n,
            },
        }
        for n, (heading, text) in enumerate(_ITEMS.items(), start=1)
    ]

    report = SPEC.check(pages)

    assert report.held_back == {}
    assert [doc["metadata"]["page_number"] for doc in report.passed] == [1, 2, 3, 4]


def test_by_section_gives_one_labeled_document_per_required_item():
    # Two pages of one filing, two items on each: page_number differs between them, so it is
    # not carried over.
    items = [f"{heading}\n{text * _REPEATS}" for heading, text in _ITEMS.items()]
    metadata = {**APPLE, "fiscal_period_end": "2025-09-27", "file_name": "aapl-10k.pdf"}
    pages = [
        {"text": "\n".join(items[:2]), "metadata": {**metadata, "page_number": 1}},
        {"text": "\n".join(items[2:]), "metadata": {**metadata, "page_number": 2}},
    ]

    report = SPEC.check(pages, by_section=True)

    assert [(doc["metadata"], doc["text"].split("\n")[:2]) for doc in report.passed] == [
        ({**metadata, "section": heading}, ["AAPL | 10-K | fiscal year ended 2025-09-27", heading])
        for heading in _ITEMS
    ]


def test_an_amendment_spec_loads_from_json_and_unknown_keys_are_refused(tmp_path):
    # Amendments get a spec of their own: a 10-K/A often holds only Part III or exhibits.
    amendment = {
        "document_type": "form_10k_amendment",
        "version": "0.1",
        "required_metadata": ["cik", "form_type"],
        "vocabularies": {"form_type": ["10-K/A"]},
    }
    good = tmp_path / "filings_10k_amendment.spec.json"
    good.write_text(json.dumps(amendment))
    bad = tmp_path / "typo.spec.json"
    bad.write_text(json.dumps({**amendment, "required_metdata": amendment.pop("required_metadata")}))

    assert DocumentSpec.load(good).find_problems({"cik": "0000320193", "form_type": "10-K/A"}) == []
    with pytest.raises(ValidationError, match="required_metdata"):
        DocumentSpec.load(bad)


def _load(tmp_path, name, text=_FILING, **metadata):
    """Load one filing through the loader, with the loader adding the filing's metadata."""
    path = tmp_path / name
    path.write_text(text)
    return DocumentLoaderOperator(task_id="load", source_path=str(path), metadata_fields=metadata).execute({})


class TestAcceptance:
    """How DocumentSpec is used: the 10-K spec checks loaded filings before they are embedded."""

    def test_filings_that_meet_the_spec_are_labeled_for_embedding(self, tmp_path):
        """
        AT1: AAPL's 10-Ks for fiscal 2024 and 2025 pass, and each chunk names its filing.

        So the same boilerplate in two years becomes two different texts to embed.
        """
        periods = {"2024": "2024-09-28", "2025": "2025-09-27"}
        documents = [
            doc
            for year, end in periods.items()
            for doc in _load(tmp_path, f"aapl-10k-{year}.txt", **APPLE, fiscal_period_end=end)
        ]

        report = SPEC.check(documents)

        assert report == SpecCheck(
            spec="form_10k 0.2",
            passed=[
                {
                    "text": f"AAPL | 10-K | fiscal year ended {end}\n{_FILING}",
                    "metadata": {
                        **APPLE,
                        "fiscal_period_end": end,
                        "file_name": f"aapl-10k-{year}.txt",
                        "file_path": str(tmp_path / f"aapl-10k-{year}.txt"),
                    },
                }
                for year, end in periods.items()
            ],
            held_back={},
        )

    def test_a_filing_missing_required_metadata_is_held_back_with_the_reason(self, tmp_path):
        """AT2: a filing loaded without fiscal_period_end is not passed on to embedding, and the report says why."""
        documents = _load(tmp_path, "aapl-10k-2025.txt", **APPLE)

        assert SPEC.check(documents) == SpecCheck(
            spec="form_10k 0.2",
            passed=[],
            held_back={"aapl-10k-2025.txt": ["missing fiscal_period_end"]},
        )

    def test_a_filing_outside_the_vocabulary_is_held_back_with_the_reason(self, tmp_path):
        """AT3: an 8-K is not an annual report, so it is held back, and the report names the allowed form types."""
        documents = _load(
            tmp_path, "aapl-8k-2025.txt", **{**APPLE, "form_type": "8-K"}, fiscal_period_end="2025-09-27"
        )

        assert SPEC.check(documents) == SpecCheck(
            spec="form_10k 0.2",
            passed=[],
            held_back={"aapl-8k-2025.txt": ["form_type='8-K' is not one of ['10-K', '10-KT']"]},
        )

    def test_a_filing_missing_a_required_item_is_held_back_with_the_reason(self, tmp_path):
        """AT4: a 10-K without Item 1A, Risk Factors, is held back, and the report names the missing item."""
        without_risk_factors = "\n".join(
            f"{heading}\n{text * _REPEATS}"
            for heading, text in _ITEMS.items()
            if heading != "Item 1A. Risk Factors"
        )
        documents = _load(
            tmp_path, "aapl-10k-2025.txt", without_risk_factors, **APPLE, fiscal_period_end="2025-09-27"
        )

        assert SPEC.check(documents) == SpecCheck(
            spec="form_10k 0.2",
            passed=[],
            held_back={"aapl-10k-2025.txt": ["missing Item 1A. Risk Factors"]},
        )

    def test_a_misspelled_rule_cannot_silently_turn_off_a_check(self, tmp_path):
        """
        AT5: a spec with required_metdata instead of required_metadata fails to load, naming the key.

        Ignored, the typo would leave no required metadata, and every filing would pass. The 10-K
        examples load the spec when their Dag file is parsed, so they show as broken instead.
        """
        typo = tmp_path / "filings_10k.spec.yaml"
        typo.write_text(SPEC_FILE.read_text().replace("required_metadata:", "required_metdata:"))

        with pytest.raises(ValidationError, match="required_metdata"):
            DocumentSpec.load(typo)


def test_a_json_spec_may_name_its_json_schema(tmp_path):
    # Editors find a JSON file's schema through a top-level "$schema" key.
    path = tmp_path / "filings_10k.spec.json"
    path.write_text(
        json.dumps({"$schema": "./document_spec.schema.json", "document_type": "form_10k", "version": "1"})
    )

    assert DocumentSpec.load(path).json_schema == "./document_spec.schema.json"


def test_a_check_result_cannot_be_changed():
    report = SPEC.check([])

    with pytest.raises(ValidationError, match="frozen"):
        report.held_back = {"a.htm": ["changed"]}
