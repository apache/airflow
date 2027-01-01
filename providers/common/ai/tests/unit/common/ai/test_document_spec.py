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

import datetime
import json
import re
from pathlib import Path

import jsonschema
import pytest
import yaml
from pydantic import ValidationError

import airflow.providers.common.ai as common_ai
from airflow.providers.common.ai.document_spec import DocumentSpec, Problem, Section, SpecCheck
from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator

SPEC_FILE = Path(common_ai.__file__).parent / "example_dags" / "filings_10k.spec.yaml"
SPEC = DocumentSpec.load(SPEC_FILE)
AIP_SPEC_FILE = SPEC_FILE.with_name("aip.spec.yaml")
AIP_SPEC = DocumentSpec.load(AIP_SPEC_FILE)
APPLE = {
    "cik": "0000320193",
    "ticker": "AAPL",
    "form_type": "10-K",
    "accession_number": "0000320193-25-000079",
    "revenue": 416_161_000_000,
    "operating_income": 133_050_000_000,
    "net_income": 112_010_000_000,
}
APPLE_2025 = {**APPLE, "fiscal_period_end": "2025-09-27", "fiscal_year": 2025}
APPLE_2025_ID = "US Financials/10-K/0000320193/2025-09-27"
# What the check adds to each document of Apple's fiscal 2025 10-K that passes.
APPLE_2025_LABELS = {
    "spec_domain": "US Financials",
    "spec_document_type": "10-K",
    "spec_version": "0.3",
    "language": "en",
    "document_id": APPLE_2025_ID,
}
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


def _extract(section: Section, text: str, spec: DocumentSpec = SPEC) -> str:
    """Return the section's longest text, with the 10-K spec's headings, or "" without its heading."""
    one = spec.model_copy(update={"sections": [section]})
    spans = one.find_sections(text)[one.section_key(section)]
    return spans[0] if spans else ""


def _document(text: str = _FILING, file_name: str = "a.htm", **metadata) -> dict:
    return {"text": text, "metadata": {**APPLE_2025, "file_name": file_name, **metadata}}


def _spec(**spec) -> DocumentSpec:
    """Return a small spec, for testing one rule at a time. A field without a datatype is a String."""
    fields = {name: {"datatype": "String", **field} for name, field in spec.pop("fields", {}).items()}
    return DocumentSpec.model_validate(
        {"domain": "Notes", "document_type": "Note", "version": "1", "fields": fields, **spec}
    )


def test_the_10k_spec_loads():
    assert SPEC.label == "US Financials 10-K 0.3"
    assert SPEC.primary_key == ["cik", "fiscal_period_end"]
    assert SPEC.source_ids == ["accession_number"]
    assert [SPEC.section_key(section) for section in SPEC.sections] == ["1", "1A", "7", "7A", "8"]
    assert SPEC.fields["cik"].count == "1"


@pytest.mark.parametrize(
    ("section", "text"),
    [
        pytest.param(Section(item="1A", title="Risk Factors"), "Item 1A. Risk Factors", id="as-written"),
        pytest.param(
            Section(item="1A", title="Risk Factors"), "ITEM 1A — RISK FACTORS", id="capitals-and-dash"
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
            SPEC.sections[2],
            "Item 7. Management\u2019s Discussion and Analysis of Financial Condition and Results of Operations",
            id="curly-apostrophe",
        ),
        pytest.param(
            SPEC.sections[4],
            "Item 8. Consolidated Financial Statements and Supplementary Data",
            id="another-title-the-spec-lists",
        ),
    ],
)
def test_an_item_is_found_by_its_heading(section, text):
    assert _extract(section, text) == text


def test_an_item_is_not_found_under_a_title_the_spec_does_not_list():
    statements = Section(item="8", title="Financial Statements and Supplementary Data")

    assert _extract(statements, "Item 8. Consolidated Financial Statements and Supplementary Data") == ""


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("Item 1B. Unresolved Staff Comments", id="another-item"),
        pytest.param("Risk Factors", id="title-without-item"),
    ],
)
def test_an_item_is_not_found_without_its_heading(text):
    assert _extract(Section(item="1A", title="Risk Factors"), text) == ""


def test_item_1_is_not_found_in_item_1a():
    assert _extract(Section(item="1", title="Risk Factors"), "Item 1A. Risk Factors") == ""


def test_an_item_runs_to_the_next_items_heading_not_to_a_reference():
    text = (
        "Item 1A. Risk Factors\nDemand can fall; see Item 7 of this report.\n"
        "Item 7 of this report covers sales.\nItem 1B. Unresolved Staff Comments\nNone."
    )

    assert _extract(Section(item="1A", title="Risk Factors"), text) == (
        "Item 1A. Risk Factors\nDemand can fall; see Item 7 of this report.\nItem 7 of this report covers sales."
    )


def test_a_heading_laid_out_as_a_table_row_ends_the_item_before_it():
    # The loader's HTML parser writes a heading laid out as a table as one row, with "|" after
    # the number in place of a full stop.
    text = "| Item 1A. | Risk Factors |\nDemand can fall.\n| Item 1B | Unresolved Staff Comments |\nNone."

    assert _extract(Section(item="1A", title="Risk Factors"), text) == (
        "| Item 1A. | Risk Factors |\nDemand can fall."
    )


def test_a_cross_reference_row_ends_an_item_but_never_replaces_it():
    # A cross-reference index lists items as table rows too. A row ends the item before it,
    # and the item's own text, the longest span, still wins over the row's.
    item = "Item 8. Financial Statements and Supplementary Data\n" + "The statements follow. " * 3
    index = "| Item 7 | see page 40 |\n| Item 8 | Financial Statements and Supplementary Data | 50 |"
    text = f"{item}\nItem 9. Changes in Accountants\nNone.\n{index}"
    with_row = "Item 1A. Risk Factors\nDemand can fall.\n| Item 7 | see page 40 |\nMore text."
    statements = Section(item="8", title="Financial Statements and Supplementary Data")

    assert _extract(statements, text) == item.strip()
    assert _extract(Section(item="1A", title="Risk Factors"), with_row) == (
        "Item 1A. Risk Factors\nDemand can fall."
    )


def test_a_page_header_before_a_table_row_does_not_end_an_item():
    # As in MSFT's 10-K, which repeats "Item 8" alone at the top of every page of the item.
    item = (
        "Item 8. Financial Statements and Supplementary Data\nIncome statements.\n"
        "Item 8\n| (In millions) | 2026 |\nNotes to the statements."
    )
    text = f"{item}\nItem 9. Changes in Accountants\nNone."

    assert _extract(Section(item="8", title="Financial Statements and Supplementary Data"), text) == item


def test_a_reference_that_ends_a_sentence_does_not_end_an_item():
    # As in UBER's and LYFT's auditor's reports, where a reference used to end Item 8 early.
    text = (
        "Item 8. Financial Statements and Supplementary Data\n"
        "We also audited internal control, appearing under Item 9A. Our responsibility is an opinion.\n"
        "Item 9. Changes in and Disagreements with Accountants\nNone."
    )

    assert _extract(Section(item="8", title="Financial Statements and Supplementary Data"), text) == (
        "Item 8. Financial Statements and Supplementary Data\n"
        "We also audited internal control, appearing under Item 9A. Our responsibility is an opinion."
    )


def test_a_quoted_reference_is_not_a_heading():
    text = (
        'Demand can fall; see the "Item 1A. Risk Factors" section.\nItem 1B. Unresolved Staff Comments\nNone.'
    )

    assert _extract(Section(item="1A", title="Risk Factors"), text) == ""


def test_the_item_itself_wins_over_its_table_of_contents_entry():
    toc = "Item 1A. Risk Factors 5\nItem 1B. Unresolved Staff Comments 17"
    item = "Item 1A. Risk Factors\n" + "Demand for the Company's products can fall. " * 3
    text = f"{toc}\n{item}\nItem 1B. Unresolved Staff Comments\nNone."

    assert _extract(Section(item="1A", title="Risk Factors"), text) == item.strip()


def test_an_item_under_another_title_is_labeled_by_its_main_title():
    # ServiceNow titles Item 8 "Consolidated Financial Statements and Supplementary Data".
    filing = _FILING.replace("Item 8. Financial", "Item 8. Consolidated Financial")

    check = SPEC.check([_document(filing)], by_section=True)

    [statements] = [doc for doc in check.passed if doc["text"].startswith("Item 8.")]
    assert statements["metadata"]["section"] == "Item 8. Financial Statements and Supplementary Data"
    assert statements["text"].split("\n")[0] == (
        "Item 8. Consolidated Financial Statements and Supplementary Data"
    )


def test_a_table_of_contents_entry_alone_does_not_count():
    toc_only = _FILING.replace(
        "Item 1A. Risk Factors\n", "Item 1A. Risk Factors 5\nItem 1B. Unresolved 17\n"
    ).replace(_ITEMS["Item 1A. Risk Factors"] * _REPEATS, "")

    [result] = SPEC.check([_document(toc_only)]).results

    assert not result.passed
    assert result.problems == [
        Problem(
            kind="short_section",
            about="Item 1A. Risk Factors",
            message="Item 1A. Risk Factors has 23 characters, fewer than 2000",
            found=23,
            expected=2000,
            holds_back=True,
        )
    ]
    assert result.sections["1A"] == []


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

    [held_back] = SPEC.check([_document(filing)]).held_back

    assert [problem.message for problem in held_back.problems] == [
        f"{item} has {len(pointer)} characters, fewer than 2000"
    ]


MARKET_RISK = "Item 7A. Quantitative and Qualitative Disclosures About Market Risk"


@pytest.mark.parametrize(
    ("text", "sections"),
    [
        pytest.param(
            # Written out in full and still under 2,000 characters, as Lyft's Item 7A is.
            "We are exposed to market risks in the ordinary course of our business, which primarily "
            "relate to fluctuations in interest rates and foreign currency exchange. " * 10,
            ["1", "1A", "7", "7A", "8"],
            id="written-out",
        ),
        pytest.param("See Market Risk in Item 7 of this report.", ["1", "1A", "7", "8"], id="a-pointer"),
    ],
)
def test_an_optional_item_counts_from_its_own_minimum(text, sections):
    # Item 7A is "0-1" with a minimum of 1,000 characters: a pointer doesn't count, and doesn't
    # hold the filing back either.
    filing = _FILING.replace("Item 8. ", f"{MARKET_RISK}\n{text}\nItem 8. ")

    check = SPEC.check([_document(filing)], by_section=True)

    [result] = check.results
    assert result.passed
    assert result.problems == []
    assert [key for key, lengths in result.sections.items() if lengths] == sections
    assert len(check.passed) == len(sections)


def test_items_are_found_across_a_documents_pages():
    # The loader gives one document per PDF page, and each item starts on a different page.
    pages = [
        _document(f"{heading}\n{text * _REPEATS}", "aapl-10k.pdf", page_number=n)
        for n, (heading, text) in enumerate(_ITEMS.items(), start=1)
    ]

    check = SPEC.check(pages)

    assert check.summary == {"documents": 1, "passed": 1, "held_back": 0}
    assert [doc["metadata"]["page_number"] for doc in check.passed] == [1, 2, 3, 4]
    assert {doc["metadata"]["document_id"] for doc in check.passed} == {APPLE_2025_ID}


def test_by_section_gives_one_document_per_section_with_what_its_pages_share():
    # Two pages of one filing, two items on each: page_number differs between them, so it is
    # not carried over.
    items = [f"{heading}\n{text * _REPEATS}" for heading, text in _ITEMS.items()]
    pages = [
        _document("\n".join(items[:2]), "aapl-10k.pdf", page_number=1),
        _document("\n".join(items[2:]), "aapl-10k.pdf", page_number=2),
    ]

    check = SPEC.check(pages, by_section=True)

    metadata = {**APPLE_2025, "file_name": "aapl-10k.pdf", **APPLE_2025_LABELS}
    assert [(doc["metadata"], doc["text"].split("\n")[0]) for doc in check.passed] == [
        ({**metadata, "section": heading}, heading) for heading in _ITEMS
    ]


def test_pages_with_the_same_primary_key_are_one_document():
    # Two files of one filing saved under one name in different folders: the pages group by the
    # filing's ID, not by the file name.
    items = list(_ITEMS.items())
    first = "\n".join(f"{heading}\n{text * _REPEATS}" for heading, text in items[:2])
    second = "\n".join(f"{heading}\n{text * _REPEATS}" for heading, text in items[2:])
    pages = [_document(first, file_path="x/a.htm"), _document(second, file_path="y/a.htm")]

    [result] = SPEC.check(pages).results

    assert result.passed
    assert result.document_id == APPLE_2025_ID


def test_a_documents_own_keys_are_kept_beside_the_specs():
    # The spec's keys carry a spec_ prefix, so a document's own document_type isn't overwritten.
    check = SPEC.check([_document(document_type="annual report", domain="finance")])

    metadata = check.passed[0]["metadata"]
    assert (metadata["document_type"], metadata["domain"]) == ("annual report", "finance")
    assert (metadata["spec_document_type"], metadata["spec_domain"]) == ("10-K", "US Financials")


@pytest.mark.parametrize(
    ("metadata", "problem"),
    [
        pytest.param({"cik": ""}, ("count", "cik", "missing cik"), id="an-empty-key-value"),
        pytest.param(
            {"cik": ["0000320193", "0000789019"]},
            ("count", "cik", "cik has 2 values, more than 1"),
            id="two-key-values",
        ),
    ],
)
def test_a_filing_without_one_value_of_each_key_field_is_held_back(metadata, problem):
    # Without one value of each, there is no document_id, and indexing the filing again couldn't
    # replace its chunks.
    [result] = SPEC.check([_document(**metadata)]).results

    assert not result.passed
    assert result.document_id is None
    assert [(p.kind, p.about, p.message) for p in result.problems if p.holds_back] == [problem]


def test_an_empty_language_from_the_loader_is_no_language():
    # The 10-K spec lists only English, so a filing whose loader gave "" is English.
    [result] = SPEC.check([_document(language="")]).results

    assert (result.passed, result.language, result.document_id) == (True, "en", APPLE_2025_ID)


def test_a_document_left_without_an_id_is_held_back():
    # The spec's own rules hold back a document without one value of each key field first; this
    # is the last check, should one get through.
    spec = _spec(fields={"number": {"datatype": "Integer"}}, primary_key=["number"])
    problems: list[Problem] = []

    assert spec._document_id({"number": None}, None, problems) is None
    assert [(p.kind, p.holds_back) for p in problems] == [("document_id", True)]


def test_a_document_without_any_of_the_specs_sections_is_held_back():
    # Kept, it would pass with nothing to embed, and its company would keep last year's chunks
    # without a word. Each item is marked keep, so only this problem holds it back.
    spec = SPEC.model_copy(
        update={"sections": [section.model_copy(update={"if_missing": "keep"}) for section in SPEC.sections]}
    )

    [result] = spec.check([_document("A cover page and nothing else.")], by_section=True).results

    assert not result.passed
    assert [(p.about, p.message) for p in result.problems if p.holds_back] == [
        ("sections", "none of the spec's sections was found")
    ]


def test_a_slash_in_a_key_value_cannot_make_two_documents_share_an_id():
    # Indian case numbers are often written with a slash, such as "1234/2024".
    spec = _spec(
        domain="Indian Law",
        document_type="judgement",
        fields={"court": {}, "case_number": {}},
        primary_key=["court", "case_number"],
    )

    ids = [
        spec.check([{"text": "x", "metadata": metadata}]).results[0].document_id
        for metadata in (
            {"court": "Delhi High Court/Civil", "case_number": "1234"},
            {"court": "Delhi High Court", "case_number": "Civil/1234"},
            {"court": "Delhi High Court", "case_number": "50% share"},
        )
    ]

    assert ids == [
        "Indian Law/judgement/Delhi High Court%2FCivil/1234",
        "Indian Law/judgement/Delhi High Court/Civil%2F1234",
        "Indian Law/judgement/Delhi High Court/50%25 share",
    ]


def test_a_field_needs_a_datatype():
    # Without one, a field written for numbers would be checked as text and fail on every document.
    with pytest.raises(ValidationError, match="datatype"):
        DocumentSpec.model_validate(
            {"domain": "Notes", "document_type": "Note", "version": "1", "fields": {"year": {"count": "1"}}}
        )


def test_a_spec_needs_a_domain():
    # The domain starts every ID, so two specs without one, of the same type, would share IDs.
    with pytest.raises(ValidationError, match="domain"):
        DocumentSpec.model_validate({"document_type": "judgement", "version": "1"})


def _load(tmp_path, name, text=_FILING, **metadata):
    """Load one filing through the loader, with the loader adding the filing's metadata."""
    path = tmp_path / name
    path.write_text(text)
    return DocumentLoaderOperator(task_id="load", source_path=str(path), metadata_fields=metadata).execute({})


class TestAcceptance:
    """How DocumentSpec is used: the 10-K spec checks loaded filings before they are embedded."""

    def test_filings_that_meet_the_spec_pass_with_their_ids(self, tmp_path):
        """AT1: AAPL's 10-Ks for fiscal 2024 and 2025 pass, each with its own document_id and fiscal year."""
        periods = {2024: "2024-09-28", 2025: "2025-09-27"}
        documents = [
            doc
            for year, end in periods.items()
            for doc in _load(
                tmp_path, f"aapl-10k-{year}.txt", **APPLE, fiscal_period_end=end, fiscal_year=year
            )
        ]

        check = SPEC.check(documents)

        assert check.spec == "US Financials 10-K 0.3"
        assert check.summary == {"documents": 2, "passed": 2, "held_back": 0}
        assert [(r.document_id, r.language, r.passed, r.problems) for r in check.results] == [
            ("US Financials/10-K/0000320193/2024-09-28", "en", True, []),
            (APPLE_2025_ID, "en", True, []),
        ]
        assert [doc["text"] for doc in check.passed] == [_FILING, _FILING]
        assert [doc["metadata"]["fiscal_year"] for doc in check.passed] == [2024, 2025]

    def test_a_filing_missing_a_primary_key_field_is_held_back_with_the_reason(self, tmp_path):
        """AT2: without fiscal_period_end there is no document_id, so the filing is held back."""
        documents = _load(tmp_path, "aapl-10k-2025.txt", **APPLE)

        check = SPEC.check(documents)

        assert check.passed == []
        [result] = check.results
        assert result.document_id is None
        assert result.file_name == "aapl-10k-2025.txt"
        assert [(p.kind, p.message, p.holds_back) for p in result.problems] == [
            ("count", "missing fiscal_period_end", True),
            ("count", "missing fiscal_year", True),
        ]

    def test_a_filing_of_another_form_is_held_back_with_the_reason(self, tmp_path):
        """AT3: an 8-K is not an annual report, so it is held back, and the result names the allowed form."""
        documents = _load(tmp_path, "aapl-8k-2025.txt", **{**APPLE_2025, "form_type": "8-K"})

        [result] = SPEC.check(documents).results

        assert not result.passed
        assert result.problems == [
            Problem(
                kind="value_not_allowed",
                about="form_type",
                message="form_type='8-K' is not one of ['10-K']",
                found="8-K",
                expected=["10-K"],
                holds_back=True,
            )
        ]

    def test_a_filing_missing_a_required_item_is_held_back_with_the_reason(self, tmp_path):
        """AT4: a 10-K without Item 1A, Risk Factors, is held back, and the result names the missing item."""
        without_risk_factors = "\n".join(
            f"{heading}\n{text * _REPEATS}"
            for heading, text in _ITEMS.items()
            if heading != "Item 1A. Risk Factors"
        )
        documents = _load(tmp_path, "aapl-10k-2025.txt", without_risk_factors, **APPLE_2025)

        check = SPEC.check(documents)

        assert check.summary == {"documents": 1, "passed": 0, "held_back": 1, "count": 1}
        assert [p.message for p in check.results[0].problems] == ["missing Item 1A. Risk Factors"]

    def test_a_misspelled_rule_is_refused_not_ignored(self, tmp_path):
        """
        AT5: a spec with if_mising instead of if_missing fails to load, naming the key.

        Ignored, the typo would hold back filings the spec means to keep. The 10-K examples load the spec when
        their Dag file is parsed, so they show as broken instead.
        """
        typo = tmp_path / "filings_10k.spec.yaml"
        typo.write_text(
            SPEC_FILE.read_text().replace('Business, count: "1"}', 'Business, count: "1", if_mising: keep}')
        )

        with pytest.raises(ValidationError, match="if_mising"):
            DocumentSpec.load(typo)


@pytest.mark.parametrize(
    ("rules", "metadata", "problem", "passed"),
    [
        pytest.param({}, {}, ("count", "missing created"), False, id="required"),
        pytest.param({"if_missing": "keep"}, {}, ("count", "missing created"), True, id="required-but-kept"),
        pytest.param({"count": "0-1"}, {}, None, True, id="optional"),
        pytest.param(
            {},
            {"created": "May"},
            ("value_datatype", "created='May' is not a Date"),
            False,
            id="only-a-bad-value",
        ),
        pytest.param(
            {"count": "2+"},
            {"created": "2024-05-01"},
            ("count", "created has 1 values, fewer than 2"),
            False,
            id="too-few-values",
        ),
        # The value default_from brings in is checked as the document's own would be.
        pytest.param(
            {"default_from": "page_created"},
            {"page_created": "May"},
            ("value_datatype", "created='May' is not a Date"),
            False,
            id="bad-value-from-default_from",
        ),
        pytest.param(
            {"default_from": "page_created"}, {}, ("count", "missing created"), False, id="no-default-to-take"
        ),
    ],
)
def test_a_required_field_holds_a_document_back_unless_the_spec_keeps_it(rules, metadata, problem, passed):
    spec = _spec(fields={"created": {"datatype": "Date", **rules}})

    [result] = spec.check([{"text": "x", "metadata": {"file_name": "a", **metadata}}]).results

    assert [(p.kind, p.message) for p in result.problems] == ([problem] if problem else [])
    assert result.passed is passed


def test_a_missing_field_with_a_default_takes_it_and_says_so():
    spec = _spec(
        fields={
            "number": {"datatype": "Integer"},
            "state": {},
            "date_created": {"datatype": "Date", "default_from": "page_created"},
            "audience": {"count": "0-1", "default": "everyone"},
            "vote_date": {"datatype": "Date", "when": {"state": ["Accepted"]}, "default": "2024-01-01"},
        },
        primary_key=["number"],
    )
    metadata = {"number": 7, "state": "Draft", "page_created": "2024-05-01"}

    check = spec.check([{"text": "x", "metadata": metadata}])

    [result] = check.results
    assert result.passed
    assert result.document_id == "Notes/Note/7"
    # A required field that took its default is noted, so the task can report it, and isn't
    # missing. An optional field takes its default without a note, and a field whose "when"
    # doesn't hold doesn't apply, so it gets none.
    assert [(p.kind, p.message, p.holds_back) for p in result.problems] == [
        ("defaulted", "date_created was missing and got its default, '2024-05-01'", False)
    ]
    assert check.summary == {"documents": 1, "passed": 1, "held_back": 0, "defaulted": 1}
    passed = check.passed[0]["metadata"]
    assert (passed["date_created"], passed["audience"]) == ("2024-05-01", "everyone")
    assert "vote_date" not in passed


@pytest.mark.parametrize(
    ("field", "value", "kind", "message"),
    [
        pytest.param(
            {"pattern": r"^\d{10}$"}, "320193", "value_pattern", "code='320193' does not match", id="pattern"
        ),
        pytest.param(
            {"datatype": "Integer", "range": {"min": 1, "max": 999}},
            1000,
            "value_range",
            "code=1000 is outside 1 to 999",
            id="range",
        ),
        pytest.param(
            {"datatype": "Date", "range": {"min": datetime.date(2001, 1, 1)}},
            "1999-12-31",
            "value_range",
            "outside 2001-01-01",
            id="date-range",
        ),
        pytest.param(
            {"datatype": "Date"}, "Dec 31", "value_datatype", "code='Dec 31' is not a Date", id="date"
        ),
        pytest.param({"datatype": "Url"}, "the wiki", "value_datatype", "is not a Url", id="url"),
        # Compared with a range, NaN would raise and lose the whole batch's results.
        pytest.param(
            {"datatype": "Decimal", "range": {"min": 0}},
            "NaN",
            "value_datatype",
            "code='NaN' is not a Decimal",
            id="nan",
        ),
        pytest.param(
            {"datatype": "Decimal"},
            float("inf"),
            "value_datatype",
            "code=inf is not a Decimal",
            id="infinity",
        ),
        pytest.param(
            {"allowed": ["a", "b"]}, "c", "value_not_allowed", "not one of ['a', 'b']", id="allowed"
        ),
    ],
)
def test_a_value_that_breaks_a_rule_is_reported(field, value, kind, message):
    spec = _spec(fields={"code": field})

    [result] = spec.check([{"text": "x", "metadata": {"code": value, "file_name": "a"}}]).results

    [problem] = result.problems
    assert (problem.kind, problem.found) == (kind, value)
    assert message in problem.message
    # The field is required, and its only value doesn't count.
    assert not result.passed


def test_a_count_says_how_many_values_a_field_takes():
    spec = _spec(fields={"bench": {"count": "1+"}, "citation": {"count": "0-1"}})
    metadata = {
        "bench": ["A. Judge", "B. Judge"],
        "citation": ["2024 INSC 1", "2024 INSC 2"],
        "file_name": "a",
    }

    [result] = spec.check([{"text": "x", "metadata": metadata}]).results

    # Too many values is reported but doesn't hold the document back.
    assert [(p.about, p.message, p.holds_back) for p in result.problems] == [
        ("citation", "citation has 2 values, more than 1", False)
    ]


def test_count_1_in_yaml_reads_as_the_count_one(tmp_path):
    path = tmp_path / "note.spec.yaml"
    path.write_text(
        "domain: Notes\ndocument_type: Note\nversion: '1'\nfields:\n  title: {datatype: String, count: 1}\n"
    )

    assert DocumentSpec.load(path).fields["title"].count == "1"


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("document_type: Note\ndocument_type: Memo\nversion: '1'\n", id="top-level"),
        pytest.param(
            "document_type: Note\nversion: '1'\nfields:\n  a: {count: '1', count: '0+'}\n", id="nested"
        ),
    ],
)
def test_a_repeated_key_is_refused(tmp_path, text):
    path = tmp_path / "note.spec.yaml"
    path.write_text(text)

    with pytest.raises(yaml.constructor.ConstructorError, match="repeated key"):
        DocumentSpec.load(path)


def test_a_yaml_merge_key_works_and_a_key_beside_it_overrides(tmp_path):
    path = tmp_path / "note.spec.yaml"
    path.write_text(
        "domain: Notes\ndocument_type: Note\nversion: '1'\nfields:\n"
        "  created: &date {datatype: Date, count: '0-1'}\n"
        "  updated: {<<: *date, count: '1'}\n"
        "  reviewed: {<<: [*date], description: Last review}\n"
    )

    fields = DocumentSpec.load(path).fields

    assert [(f.datatype, f.count) for f in fields.values()] == [
        ("Date", "0-1"),
        ("Date", "1"),
        ("Date", "0-1"),
    ]
    assert fields["reviewed"].description == "Last review"


def test_a_key_repeated_beside_a_merge_key_is_still_refused(tmp_path):
    path = tmp_path / "note.spec.yaml"
    path.write_text(
        "domain: Notes\ndocument_type: Note\nversion: '1'\nfields:\n"
        "  created: &date {datatype: Date}\n"
        "  updated: {<<: *date, count: '1', count: '0+'}\n"
    )

    with pytest.raises(yaml.constructor.ConstructorError, match="repeated key 'count'"):
        DocumentSpec.load(path)


def test_a_repeated_key_in_a_json_spec_is_refused(tmp_path):
    path = tmp_path / "note.spec.json"
    path.write_text('{"document_type": "Note", "version": "1", "version": "2"}')

    with pytest.raises(ValueError, match="Repeated keys"):
        DocumentSpec.load(path)


def test_a_json_spec_may_name_its_json_schema(tmp_path):
    # Editors find a JSON file's schema through a top-level "$schema" key.
    path = tmp_path / "filings_10k.spec.json"
    path.write_text(
        json.dumps(
            {
                "$schema": "./document_spec.schema.json",
                "domain": "US Financials",
                "document_type": "10-K",
                "version": "1",
            }
        )
    )

    assert DocumentSpec.load(path).json_schema == "./document_spec.schema.json"


def test_the_schema_uses_the_spec_files_names():
    schema = json.dumps(DocumentSpec.model_json_schema(by_alias=True))

    for name in ('"range"', '"primary_key"', '"datatype"', '"$schema"'):
        assert name in schema


@pytest.mark.parametrize("path", [SPEC_FILE, AIP_SPEC_FILE], ids=["10-K", "AIP"])
def test_the_example_specs_meet_the_json_schema(path):
    schema = DocumentSpec.model_json_schema(by_alias=True)

    jsonschema.validate(yaml.safe_load(path.read_text()), schema)


@pytest.mark.parametrize(
    "spec",
    [
        pytest.param({"fields": {"a": {"datatype": "String", "count": 1}}}, id="count-as-a-number"),
        pytest.param({"fields": {"a": {"datatype": "String", "count": "0-1"}}}, id="count-as-a-range"),
        pytest.param({"fields": {"a": {"datatype": "String", "count": "one"}}}, id="count-in-words"),
        pytest.param({"fields": {"a": {"datatype": "String", "count": -1}}}, id="negative-count"),
        pytest.param({"fields": {"a": {"count": "1"}}}, id="no-datatype"),
        pytest.param({"languages": ["de-CH"]}, id="language-tag"),
        pytest.param({"languages": ["english"]}, id="language-name"),
    ],
)
def test_the_json_schema_and_the_loader_agree(spec):
    # The docs suggest checking specs against the JSON Schema in CI, so it must accept what the
    # loader accepts and refuse what it refuses.
    spec = {"domain": "Notes", "document_type": "Note", "version": "1", **spec}
    try:
        DocumentSpec.model_validate(spec)
        loads = True
    except ValidationError:
        loads = False

    try:
        jsonschema.validate(spec, DocumentSpec.model_json_schema(by_alias=True))
        valid = True
    except jsonschema.ValidationError:
        valid = False

    assert valid is loads


AIP = {
    "domain": "Apache Airflow",
    "document_type": "AIP",
    "fields": {
        "aip_number": {"datatype": "Integer"},
        "state": {"allowed": ["Under discussion", "Accepted", "Completed"]},
        "vote_thread": {"datatype": "Url", "when": {"state": ["Accepted", "Completed"]}},
    },
    "primary_key": ["aip_number"],
}


@pytest.mark.parametrize(
    ("state", "problems"),
    [
        pytest.param("Under discussion", [], id="not-needed-yet"),
        pytest.param("Accepted", [("count", "vote_thread")], id="needed-once-accepted"),
    ],
)
def test_when_applies_a_count_only_in_some_states(state, problems):
    spec = _spec(**AIP)

    [result] = spec.check([{"text": "x", "metadata": {"aip_number": 76, "state": state}}]).results

    assert [(p.kind, p.about) for p in result.problems] == problems
    assert result.passed is (not problems)
    assert result.document_id == "Apache Airflow/AIP/76"


@pytest.mark.parametrize(
    ("headings", "name"),
    [
        pytest.param(
            {"start": "Article {item}", "next": "Article \\d+"}, "Article 5. Final provisions", id="plain"
        ),
        pytest.param(
            {"start": "Art(?:icle|\\.) {item}", "next": "Art(?:icle|\\.) \\d+", "label": "Art. {item}"},
            "Art. 5. Final provisions",
            id="regular-expression-with-a-label",
        ),
    ],
)
def test_a_numbered_section_is_named_by_the_specs_headings(headings, name):
    spec = _spec(
        section_headings=headings, sections=[{"item": "5", "title": "Final provisions"}], min_section_chars=1
    )
    text = (
        "Article 5. Final provisions\nThis act comes into force.\nArticle 6. Repeal\nThe old act is repealed."
    )

    check = spec.check([{"text": text, "metadata": {"file_name": "a"}}], by_section=True)

    assert [doc["metadata"]["section"] for doc in check.passed] == [name]


SWISS_ACT = {
    "domain": "Swiss Federal Law",
    "document_type": "Federal act",
    "version": "0.1",
    "languages": ["de", "fr", "it"],
    "fields": {
        "sr_number": {"datatype": "String", "pattern": r"^\d{3}(\.\d+)*$"},
        "consolidation_date": {"datatype": "Date"},
    },
    "primary_key": ["sr_number", "consolidation_date", "language"],
    "sections": [{"item": "1", "title": "Purpose", "other_titles": ["Zweck", "But", "Scopo"]}],
    "section_headings": {"start": "Art. {item}", "next": "Art. \\d+[a-z]?"},
    "min_section_chars": 20,
}


def test_each_translation_is_a_document_of_its_own():
    # The loader records each file's language, and each language titles the article its own way.
    texts = {
        "de": "Art. 1 Zweck\nDieses Gesetz regelt den Schutz der Umwelt.",
        "fr": "Art. 1 But\nLa présente loi règle la protection de l'environnement.",
        "it": "Art. 1 Scopo\nLa presente legge disciplina la protezione dell'ambiente.",
    }
    metadata = {"sr_number": "700", "consolidation_date": "2026-07-01"}
    documents = [
        {"text": text, "metadata": {**metadata, "language": tag, "file_name": f"700_{tag}.html"}}
        for tag, text in texts.items()
    ]

    check = DocumentSpec.model_validate(SWISS_ACT).check(documents, by_section=True)

    assert [(r.document_id, r.language, r.passed) for r in check.results] == [
        ("Swiss Federal Law/Federal act/700/2026-07-01/de", "de", True),
        ("Swiss Federal Law/Federal act/700/2026-07-01/fr", "fr", True),
        ("Swiss Federal Law/Federal act/700/2026-07-01/it", "it", True),
    ]
    # Each translation's section has one name, so a search by section finds every language.
    assert [doc["metadata"]["section"] for doc in check.passed] == ["Art. 1. Purpose"] * 3
    assert [doc["text"].split("\n")[0] for doc in check.passed] == [
        "Art. 1 Zweck",
        "Art. 1 But",
        "Art. 1 Scopo",
    ]
    assert {doc["metadata"]["spec_domain"] for doc in check.passed} == {"Swiss Federal Law"}


def test_a_document_in_a_language_the_spec_does_not_list_is_held_back():
    # A German page would go into an English index its readers search in English.
    spec = _spec(languages=["en"])

    [result] = spec.check([{"text": "x", "metadata": {"language": "de", "file_name": "a"}}]).results

    assert not result.passed
    assert result.language == "de"
    assert [(p.kind, p.message, p.holds_back) for p in result.problems] == [
        ("language", "language 'de' is not one of ['en']", True)
    ]


@pytest.mark.parametrize("language", [None, ""], ids=["none", "empty"])
def test_a_translation_without_a_language_is_held_back(language):
    # The spec lists several languages and puts language in the key, so without one there is no ID.
    spec = DocumentSpec.model_validate(SWISS_ACT)
    metadata = {"sr_number": "700", "consolidation_date": "2026-07-01", "file_name": "700.html"}
    if language is not None:
        metadata["language"] = language

    [result] = spec.check([{"text": "No headings here.", "metadata": metadata}]).results

    assert result.document_id is None
    # No section was found either, so there would be nothing to embed.
    assert [(p.kind, p.about, p.holds_back) for p in result.problems] == [
        ("language", "language", True),
        ("count", "Art. 1. Purpose", True),
        ("count", "sections", True),
    ]
    assert not result.passed


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        pytest.param(
            {"primary_key": ["id"]}, "primary_key names 'id', which is not a field", id="unknown-key"
        ),
        pytest.param(
            {"fields": {"a": {"if_missing": "keep"}}, "primary_key": ["a"]},
            "'a' is in the primary key, so a document without it can't be kept",
            id="key-kept-when-missing",
        ),
        pytest.param(
            {"fields": {"a": {"count": "0-1"}}, "primary_key": ["a"]},
            "'a' is in the primary key, so its count is \"1\"",
            id="optional-key-field",
        ),
        pytest.param(
            {"fields": {"a": {}, "b": {"when": {"a": ["x"]}}}, "primary_key": ["b"]},
            '\'b\' is in the primary key, so its count is "1" and it has no "when"',
            id="key-field-with-when",
        ),
        pytest.param(
            {"fields": {"a": {"default": "x"}}, "primary_key": ["a"]},
            "'a' holds a document back when missing, so it can't have a default",
            id="key-field-with-a-default",
        ),
        pytest.param(
            {"fields": {"a": {"if_missing": "hold_back", "default_from": "b"}}},
            "'a' holds a document back when missing, so it can't have a default",
            id="held-back-field-with-a-default",
        ),
        pytest.param(
            {"sections": [{"item": "1", "title": "Business"}], "min_section_chars": 1},
            "a spec whose sections have items needs section_headings",
            id="sections-without-headings",
        ),
        pytest.param(
            {
                "sections": [{"item": "1", "title": "Business"}],
                "section_headings": {"start": "Item {item}", "next": "Item"},
            },
            "a spec with sections needs min_section_chars",
            id="sections-without-a-minimum",
        ),
        pytest.param(
            {
                "sections": [
                    {"item": "2", "title": "Properties"},
                    {"item": "2", "title": "Unregistered Sales"},
                ],
                "section_headings": {"start": "Item {item}", "next": "Item"},
                "min_section_chars": 1,
            },
            "more than one section has the item or title 2",
            id="repeated-item",
        ),
        pytest.param({"fields": {"a": {"count": "2-1"}}}, "has a minimum above its maximum", id="count-2-1"),
        pytest.param(
            {"fields": {"a": {"count": "0-1", "allowed": ["A", "B"], "default": "Zzz"}}},
            "'a' has a default that breaks its own rules: a='Zzz' is not one of ['A', 'B']",
            id="default-outside-allowed",
        ),
        pytest.param({"domain": ""}, "domain is empty", id="empty-domain"),
        pytest.param({"document_type": " "}, "document_type is empty", id="blank-type"),
        pytest.param(
            {"domain": "US/Financials"}, "domain 'US/Financials' can't hold a '/'", id="slash-in-domain"
        ),
        pytest.param(
            {"document_type": "10-K/A"}, "document_type '10-K/A' can't hold a '/'", id="slash-in-type"
        ),
        pytest.param(
            {"source_ids": ["accession"]},
            "source_ids names 'accession', which is not a field",
            id="source-id",
        ),
        pytest.param({"languages": ["english"]}, "'english' is not a language tag", id="language-tag"),
        pytest.param({"fields": {"a": {"count": "one"}}}, "String should match pattern", id="count"),
        pytest.param(
            {"section_headings": {"start": "Item", "next": "Item"}}, "must contain {item}", id="headings"
        ),
        pytest.param(
            {"section_headings": {"start": "(?:Item|ITEM) {item}", "next": "Item"}},
            "is a regular expression, so give a 'label'",
            id="regular-expression-without-a-label",
        ),
        pytest.param(
            {"section_headings": {"start": "Item {item}", "next": "Item", "label": "Item"}},
            "'label' must contain {item}",
            id="label-without-item",
        ),
        pytest.param(
            {"sections": [{"title": "Scope"}, {"title": "Scope"}], "min_section_chars": 1},
            "more than one section has the item or title Scope",
            id="repeated-title",
        ),
        pytest.param(
            {"related": {"parent": {"document_type": "Memo"}}},
            "a relation needs 'match' or 'cited_as'",
            id="relation-without-a-way-to-find-it",
        ),
        pytest.param(
            {"related": {"parent": {"document_type": "Memo", "match": {"memo": "number"}}}},
            "related 'parent' matches 'memo', which is not a field",
            id="relation-matching-an-unknown-field",
        ),
        pytest.param(
            {"related": {"parent": {"document_type": "Memo", "cited_as": ["Memo \\d+"]}}},
            "has no named group",
            id="citation-without-a-named-group",
        ),
        pytest.param(
            {"related": {"others": {"document_type": "Note", "cited_as": ["Note (?P<aip_no>\\d+)"]}}},
            "related 'others' names aip_no, which Note doesn't have",
            id="misspelled-field-of-its-own-type",
        ),
        pytest.param(
            {
                "related": {
                    "parent": {
                        "document_type": "Memo",
                        "cited_as": ["Memo (?P<number>\\d+)"],
                        "in_section": "References",
                    }
                }
            },
            "related 'parent' looks in 'References', which is not a section",
            id="relation-in-an-unknown-section",
        ),
    ],
)
def test_a_spec_that_contradicts_itself_does_not_load(spec, message):
    with pytest.raises(ValidationError, match=re.escape(message)):
        _spec(**spec)


def test_a_check_result_cannot_be_changed():
    check = SPEC.check([])

    assert check == SpecCheck(
        spec="US Financials 10-K 0.3",
        summary={"documents": 0, "passed": 0, "held_back": 0},
        results=[],
        passed=[],
    )
    with pytest.raises(ValidationError, match="frozen"):
        check.passed = []


AIP_PAGE = {
    "aip_number": 105,
    "title": "Pluggable Retry Policies",
    "state": "Completed",
    "authors": ["An author"],
    "date_created": "2026-04-16",
    "discussion_thread": "https://lists.apache.org/thread/a",
    "vote_thread": "https://lists.apache.org/thread/b",
    "vote_result_thread": "https://lists.apache.org/thread/c",
    "progress_tracking": ["https://github.com/apache/airflow/pull/65474"],
    "version_released": "3.3.0",
    "file_name": "aip-105.html",
}
_WORDS = "Why a retry decision belongs in a policy of its own. " * 3
AIP_TEXT = f"""\
## Status
{_WORDS}
# Motivation
{_WORDS}
## Current workarounds
{_WORDS}
# Relationship to Other AIPs
{_WORDS}It builds on AIP-72, and AIP-72 alone.
# Rationale
{_WORDS}See AIP-99, unlike AIP-105 itself.
# Considerations
{_WORDS}
# What defines this AIP as "done"?
{_WORDS}
"""


def test_the_aip_spec_finds_an_aips_sections_and_the_aips_it_names():
    check = AIP_SPEC.check(
        [{"text": AIP_TEXT, "metadata": {**AIP_PAGE, "umbrella_aip": 73}}], by_section=True
    )

    [result] = check.results
    assert result.passed
    assert result.problems == []
    assert result.document_id == "Apache Airflow/AIP/105"
    assert [(r.relation, r.kind, r.cited, r.values) for r in result.related] == [
        ("umbrella", "part_of", None, {"aip_number": 73}),
        ("related_aips", "cites", "AIP-72", {"aip_number": 72}),
        ("mentions", "cites", "AIP-72", {"aip_number": 72}),
        ("mentions", "cites", "AIP-99", {"aip_number": 99}),
    ]
    sections = {doc["metadata"]["section"]: doc["text"] for doc in check.passed}
    # A section keeps its subheadings, and ends at a heading of its own level the spec doesn't name.
    assert "## Current workarounds" in sections["Motivation"]
    assert "Rationale" not in sections["Relationship to Other AIPs"]


def test_the_aip_spec_keeps_an_aip_without_its_considerations():
    text = AIP_TEXT.replace("# Considerations", "# Costs")

    [result] = AIP_SPEC.check([{"text": text, "metadata": AIP_PAGE}]).results

    assert result.passed
    assert [(p.kind, p.about) for p in result.problems] == [("count", "Considerations")]


def test_a_citation_is_found_in_a_section_too_short_to_count():
    text = AIP_TEXT.replace(f"{_WORDS}It builds on AIP-72, and AIP-72 alone.", "Part of AIP-72.")

    [result] = AIP_SPEC.check([{"text": text, "metadata": AIP_PAGE}]).results

    assert result.sections["Relationship to Other AIPs"] == []
    assert [r.values for r in result.related if r.relation == "related_aips"] == [{"aip_number": 72}]


@pytest.mark.parametrize(
    ("line", "found"),
    [
        pytest.param("Considerations", True, id="the-title-alone"),
        pytest.param("Considerations:", True, id="with-a-colon"),
        pytest.param("3. Considerations", True, id="numbered"),
        pytest.param("Chapter 3: Considerations", True, id="chapter-and-colon"),
        pytest.param("### Considerations", True, id="markdown"),
        pytest.param("## 3. Considerations ##", True, id="markdown-numbered-and-closed"),
        pytest.param("Security Considerations", False, id="another-heading-that-ends-with-it"),
        pytest.param("## Security Considerations", False, id="another-markdown-heading"),
        pytest.param("We list the Considerations", False, id="a-sentence"),
        pytest.param("Considerations and costs", False, id="more-after-the-title"),
    ],
)
def test_a_section_without_an_item_is_found_by_its_title_on_a_heading_line(line, found):
    spec = _spec(sections=[{"title": "Considerations"}], min_section_chars=1)

    assert bool(spec.find_sections(f"Intro\n{line}\nText.")["Considerations"]) is found


@pytest.mark.parametrize(
    ("text", "scope"),
    [
        pytest.param(
            "Scope\nIn.\nDetails\nMore.\nCosts\nLow.", "Scope\nIn.\nDetails\nMore.", id="plain-text"
        ),
        pytest.param(
            "## Scope\nIn.\n### Details\nMore.\n## Plan\nNext.",
            "## Scope\nIn.\n### Details\nMore.",
            id="same",
        ),
        pytest.param("## Scope\nIn.\n# Plan\nNext.", "## Scope\nIn.", id="higher-level"),
        pytest.param("## Scope\nIn.\n### Costs\nLow.", "## Scope\nIn.", id="a-subheading-the-spec-names"),
        pytest.param(
            "## Scope\n```python\n# a comment\n```\nIn.\n## Plan",
            "## Scope\n```python\n# a comment\n```\nIn.",
            id="code",
        ),
        pytest.param("We set the\nScope\nearly.\n## Scope\nIn.", "## Scope\nIn.", id="marked-heading-wins"),
    ],
)
def test_where_a_section_without_an_item_ends(text, scope):
    spec = _spec(sections=[{"title": "Scope"}, {"title": "Costs", "count": "0-1"}], min_section_chars=1)

    assert spec.find_sections(text)["Scope"] == [scope]


def test_a_numbered_section_is_found_under_a_markdown_heading():
    text = "## Item 1A. Risk Factors\nDemand can fall.\n## Item 1B. Unresolved Staff Comments\nNone."

    assert _extract(SPEC.sections[1], text) == "## Item 1A. Risk Factors\nDemand can fall."


TEN_Q = {
    "document_type": "10-Q",
    "fields": {
        "cik": {},
        "fiscal_period_end": {"datatype": "Date"},
        "fiscal_year": {"datatype": "Integer"},
    },
    "related": {
        "annual_report": {
            "document_type": "10-K",
            "kind": "part_of",
            "match": {"cik": "cik", "fiscal_year": "fiscal_year"},
        },
        "last_annual_report": {
            "document_type": "10-K",
            "kind": "cites",
            "count": "1+",
            "match": {"cik": "cik"},
            "cited_as": [
                r"Form 10-K for the fiscal year ended (?P<fiscal_period_end>[A-Z][a-z]+ \d{1,2}, \d{4})",
                r"(?P<fiscal_year>\d{4}) Annual Report on Form 10-K",
            ],
        },
    },
}


@pytest.mark.parametrize(
    ("text", "cited", "values"),
    [
        pytest.param(
            "the Form 10-K for the fiscal\nyear ended September 27, 2025. The Form 10-K for the fiscal year "
            "ended September 27, 2025 lists more.",
            "Form 10-K for the fiscal year ended September 27, 2025",
            {"fiscal_period_end": "2025-09-27"},
            id="a-date-as-written-cited-twice",
        ),
        pytest.param(
            "our 2025 Annual Report on Form 10-K",
            "2025 Annual Report on Form 10-K",
            {"fiscal_year": 2025},
            id="a-year",
        ),
    ],
)
def test_a_citation_is_read_as_the_other_documents_metadata_holds_it(text, cited, values):
    # Apple's first quarter of fiscal 2026 ends in 2025; the risk factors it points to are in the
    # fiscal 2025 10-K.
    metadata = {"cik": "0000320193", "fiscal_period_end": "2025-12-27", "fiscal_year": 2026, "file_name": "q"}

    [result] = _spec(**TEN_Q).check([{"text": text, "metadata": metadata}]).results

    assert [(r.relation, r.document_type, r.cited, r.values) for r in result.related] == [
        ("annual_report", "10-K", None, {"cik": "0000320193", "fiscal_year": 2026}),
        ("last_annual_report", "10-K", cited, {"cik": "0000320193", **values}),
    ]
    assert result.problems == []


def test_a_missing_related_document_is_reported_and_never_holds_a_document_back():
    metadata = {"cik": "0000320193", "fiscal_period_end": "2025-12-27", "fiscal_year": 2026, "file_name": "q"}

    [result] = _spec(**TEN_Q).check([{"text": "No material changes.", "metadata": metadata}]).results

    assert result.passed
    assert [(p.kind, p.about, p.found, p.expected, p.holds_back) for p in result.problems] == [
        ("count", "last_annual_report", 0, "1+", False)
    ]


def test_a_field_with_several_values_names_a_document_for_each():
    spec = _spec(
        fields={"replaces": {"count": "0+"}},
        related={"replaced": {"document_type": "Memo", "match": {"replaces": "number"}}},
    )
    documents = [
        {"text": "x", "metadata": {"file_name": "a", "replaces": ["12", "15"]}},
        {"text": "y", "metadata": {"file_name": "b"}},
    ]

    results = spec.check(documents).results

    assert [[r.values for r in result.related] for result in results] == [
        [{"number": "12"}, {"number": "15"}],
        [],
    ]
