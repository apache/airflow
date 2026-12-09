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
and how chunks are labeled. ``DocumentSpec`` validates that file, YAML or JSON,
and the Dag checks loaded documents against it. Swap the spec to handle another document
type with the same Dag. ``DocumentSpec.model_json_schema()`` gives the schema for editors
and for checking specs in CI.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator
from airflow.providers.common.compat.sdk import Param, dag, task


# [START howto_document_spec_model]
class DocumentSpec(BaseModel, extra="forbid"):
    """The rules for one document type: what each document must carry and the allowed values."""

    document_type: str
    version: str
    required_metadata: list[str] = []
    vocabularies: dict[str, list[str]] = {}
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


# [END howto_document_spec_model]

SPEC = DocumentSpec.load(Path(__file__).parent / "filings_10k.spec.yaml")


# [START howto_document_spec_dag]
@dag(
    schedule=None,
    params={
        "source_path": Param("/opt/airflow/data/filings/*.pdf", type="string"),
        "ticker": Param("AAPL", type="string"),
        "fiscal_year": Param(2025, type="integer"),
        "form_type": Param("10-K", type="string"),
    },
    tags=["example", "document-spec"],
)
def example_document_spec():
    load = DocumentLoaderOperator(
        task_id="load",
        source_path="{{ params.source_path }}",
        metadata_fields={
            "ticker": "{{ params.ticker }}",
            "fiscal_year": "{{ params.fiscal_year }}",
            "form_type": "{{ params.form_type }}",
        },
    )

    @task
    def check(documents: list[dict]) -> dict:
        """Report documents that break the spec and label the rest for embedding."""
        problems, labeled = {}, []
        for doc in documents:
            if found := SPEC.problems(doc["metadata"]):
                problems[str(doc["metadata"].get("file_name"))] = found
            else:
                labeled.append({**doc, "text": f"{SPEC.label(doc['metadata'])}\n{doc['text']}"})
        return {"spec": f"{SPEC.document_type} {SPEC.version}", "problems": problems, "ok": labeled}

    check(load.output)


# [END howto_document_spec_dag]

example_document_spec()
