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
Example Dag: keep the rules for a document type in a spec file, apart from the Dag code.

``filings_10k.spec.yaml`` says which metadata a 10-K must carry, which values are allowed,
which items the filing must contain, and how chunks are labeled. ``DocumentSpec`` validates
that file, YAML or JSON, and the Dag checks loaded filings against it: a filing that breaks the
rules is held back with the reasons, and the rest are labeled for embedding. Swap the spec to
handle another filing type with the same metadata, such as a 10-Q with its own items, with the
same Dag. ``DocumentSpec.model_json_schema()`` gives the schema for editors and for checking
specs in CI.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator
from airflow.providers.common.compat.sdk import Param, dag, task


# [START howto_document_spec_model]
class Section(BaseModel, extra="forbid"):
    """An item a filing must contain, such as Item 1A, Risk Factors."""

    item: str
    title: str

    @property
    def heading(self) -> str:
        return f"Item {self.item}. {self.title}"

    def found_in(self, text: str) -> bool:
        """
        Say whether ``text`` has this item's heading, in any case and spacing.

        A table of contents lists every heading too, so this finds an item even when its text
        is missing. Splitting a filing into its sections, a later step, checks the text itself.
        """
        title = r"\s+".join(re.escape(word) for word in self.title.split())
        pattern = rf"\bitem\s+{re.escape(self.item)}\b[\s.:\-\u2013\u2014]*{title}"
        return re.search(pattern, text, re.IGNORECASE) is not None


class DocumentSpec(BaseModel, extra="forbid"):
    """The rules for one document type: what each document must carry, and what it must contain."""

    document_type: str
    version: str
    required_metadata: list[str] = []
    vocabularies: dict[str, list[str]] = {}
    required_sections: list[Section] = []
    chunk_label: str | None = None

    @classmethod
    def load(cls, path: Path) -> DocumentSpec:
        text = path.read_text()
        data = json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)
        return cls.model_validate(data)

    def problems(self, metadata: dict[str, Any]) -> list[str]:
        """Say what a document's metadata is missing or has outside the allowed values."""
        found = [f"missing {key}" for key in self.required_metadata if key not in metadata]
        for key, allowed in self.vocabularies.items():
            if key in metadata and metadata[key] not in allowed:
                found.append(f"{key}={metadata[key]!r} is not one of {allowed}")
        return found

    def label(self, metadata: dict[str, Any]) -> str:
        """Build the chunk label from the document's metadata."""
        return self.chunk_label.format_map(metadata) if self.chunk_label else ""

    def check(self, documents: list[dict[str, Any]]) -> dict[str, Any]:
        """
        Hold back filings that break the rules, with the reasons, and label the rest for embedding.

        The loader gives one document per PDF page, so the items are looked for across all of a
        filing's documents, and a filing is held back or passed whole.
        """
        filings: dict[str, list[dict[str, Any]]] = {}
        for doc in documents:
            filings.setdefault(str(doc["metadata"].get("file_name")), []).append(doc)
        problems, labeled = {}, []
        for file_name, docs in filings.items():
            found = list(dict.fromkeys(problem for doc in docs for problem in self.problems(doc["metadata"])))
            text = "\n".join(doc["text"] for doc in docs)
            found += [
                f"missing {section.heading}"
                for section in self.required_sections
                if not section.found_in(text)
            ]
            if found:
                problems[file_name] = found
            else:
                labeled += [{**doc, "text": f"{self.label(doc['metadata'])}\n{doc['text']}"} for doc in docs]
        return {"spec": f"{self.document_type} {self.version}", "problems": problems, "ok": labeled}


# [END howto_document_spec_model]

SPEC = DocumentSpec.load(Path(__file__).parent / "filings_10k.spec.yaml")


# [START howto_document_spec_dag]
@dag(
    schedule=None,
    params={
        "source_path": Param("/opt/airflow/data/filings/*.pdf", type="string"),
        # The SEC identifies a filer by its CIK; the ticker is for the chunk label.
        "cik": Param("0000320193", type="string"),
        "ticker": Param("AAPL", type="string"),
        "fiscal_period_end": Param("2025-09-27", type="string", format="date"),
        "form_type": Param("10-K", type="string"),
    },
    tags=["example", "document-spec"],
)
def example_document_spec():
    load = DocumentLoaderOperator(
        task_id="load",
        source_path="{{ params.source_path }}",
        metadata_fields={
            "cik": "{{ params.cik }}",
            "ticker": "{{ params.ticker }}",
            "fiscal_period_end": "{{ params.fiscal_period_end }}",
            "form_type": "{{ params.form_type }}",
        },
    )

    @task
    def check(documents: list[dict]) -> dict:
        """Hold back filings that break the spec and label the rest for embedding."""
        return SPEC.check(documents)

    check(load.output)


# [END howto_document_spec_dag]

example_document_spec()
