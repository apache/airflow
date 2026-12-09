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

from airflow.providers.common.ai.example_dags import example_document_spec
from airflow.providers.common.ai.example_dags.example_document_spec import SPEC, DocumentSpec, Section
from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator

APPLE = {"cik": "0000320193", "ticker": "AAPL", "form_type": "10-K"}


def test_the_10k_spec_checks_metadata_and_labels_documents():
    ok = {**APPLE, "fiscal_period_end": "2025-09-27"}

    assert SPEC.version == "0.1"
    assert SPEC.problems(ok) == []
    assert SPEC.problems({**ok, "form_type": "10-KT"}) == []
    assert SPEC.problems({"ticker": "AAPL", "form_type": "10-K/A"}) == [
        "missing cik",
        "missing fiscal_period_end",
        "form_type='10-K/A' is not one of ['10-K', '10-KT']",
    ]
    assert SPEC.label(ok) == "AAPL | 10-K | fiscal year ended 2025-09-27"


@pytest.mark.parametrize(
    ("text", "found"),
    [
        pytest.param("Item 1A. Risk Factors", True, id="as-written"),
        pytest.param("ITEM 1A \u2014 RISK FACTORS", True, id="capitals-and-dash"),
        pytest.param("Item 1A.Risk Factors", True, id="no-space"),
        pytest.param("Item\xa01A.\xa0Risk\xa0Factors", True, id="non-breaking-spaces"),
        pytest.param("Item 1B. Unresolved Staff Comments", False, id="another-item"),
        pytest.param("Risk Factors", False, id="title-without-item"),
    ],
)
def test_an_item_is_found_by_its_heading(text, found):
    assert Section(item="1A", title="Risk Factors").found_in(text) is found


def test_item_1_is_not_found_in_item_1a():
    assert not Section(item="1", title="Risk Factors").found_in("Item 1A. Risk Factors")


def test_items_are_found_across_a_filings_pages():
    # The loader gives one document per PDF page, and each item starts on a different page.
    pages = [
        {
            "text": text,
            "metadata": {
                **APPLE,
                "fiscal_period_end": "2025-09-27",
                "file_name": "aapl-10k.pdf",
                "page_number": n,
            },
        }
        for n, text in enumerate(
            [
                "Item 1. Business",
                "Item 1A. Risk Factors",
                "Item 8. Financial Statements and Supplementary Data",
            ],
            start=1,
        )
    ]

    report = SPEC.check(pages)

    assert report["problems"] == {}
    assert [doc["metadata"]["page_number"] for doc in report["ok"]] == [1, 2, 3]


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

    assert DocumentSpec.load(good).problems({"cik": "0000320193", "form_type": "10-K/A"}) == []
    with pytest.raises(ValidationError, match="required_metdata"):
        DocumentSpec.load(bad)


# A filing with the three items the spec requires. The same text stands for both years, as
# boilerplate does.
_FILING = (
    "Item 1. Business. The Company designs, manufactures and markets smartphones.\n"
    "Item 1A. Risk Factors. The Company's operations and performance depend significantly on "
    "global and regional economic conditions.\n"
    "Item 8. Financial Statements and Supplementary Data. Consolidated Statements of Operations.\n"
)


def _load(tmp_path, name, text=_FILING, **metadata):
    """Load one filing as the example Dag does, with the loader adding the filing's metadata."""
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

        assert report == {
            "spec": "form_10k 0.1",
            "problems": {},
            "ok": [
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
        }

    def test_a_filing_missing_required_metadata_is_held_back_with_the_reason(self, tmp_path):
        """AT2: a filing loaded without fiscal_period_end is not passed on to embedding, and the report says why."""
        documents = _load(tmp_path, "aapl-10k-2025.txt", **APPLE)

        assert SPEC.check(documents) == {
            "spec": "form_10k 0.1",
            "problems": {"aapl-10k-2025.txt": ["missing fiscal_period_end"]},
            "ok": [],
        }

    def test_a_filing_outside_the_vocabulary_is_held_back_with_the_reason(self, tmp_path):
        """AT3: an 8-K is not an annual report, so it is held back, and the report names the allowed form types."""
        documents = _load(
            tmp_path, "aapl-8k-2025.txt", **{**APPLE, "form_type": "8-K"}, fiscal_period_end="2025-09-27"
        )

        assert SPEC.check(documents) == {
            "spec": "form_10k 0.1",
            "problems": {"aapl-8k-2025.txt": ["form_type='8-K' is not one of ['10-K', '10-KT']"]},
            "ok": [],
        }

    def test_a_filing_missing_a_required_item_is_held_back_with_the_reason(self, tmp_path):
        """AT4: a 10-K without Item 1A, Risk Factors, is held back, and the report names the missing item."""
        without_risk_factors = "\n".join(line for line in _FILING.splitlines() if "Item 1A" not in line)
        documents = _load(
            tmp_path, "aapl-10k-2025.txt", without_risk_factors, **APPLE, fiscal_period_end="2025-09-27"
        )

        assert SPEC.check(documents) == {
            "spec": "form_10k 0.1",
            "problems": {"aapl-10k-2025.txt": ["missing Item 1A. Risk Factors"]},
            "ok": [],
        }

    def test_a_misspelled_rule_cannot_silently_turn_off_a_check(self, tmp_path):
        """
        AT5: a spec with required_metdata instead of required_metadata fails to load, naming the key.

        Ignored, the typo would leave no required metadata, and every filing would pass. The
        example Dag loads its spec when the Dag file is parsed, so the Dag shows as broken instead.
        """
        spec_file = Path(example_document_spec.__file__).parent / "filings_10k.spec.yaml"
        typo = tmp_path / "filings_10k.spec.yaml"
        typo.write_text(spec_file.read_text().replace("required_metadata:", "required_metdata:"))

        with pytest.raises(ValidationError, match="required_metdata"):
            DocumentSpec.load(typo)
