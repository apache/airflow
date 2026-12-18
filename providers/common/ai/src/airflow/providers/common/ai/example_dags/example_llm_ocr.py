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
"""Example DAGs demonstrating ``LLMOCROperator`` and ``@task.llm_ocr`` usage patterns.

Each DAG covers a single pattern. The operator docs reference these via
``.. exampleinclude::`` so the runnable snippets stay in sync.
"""

from __future__ import annotations

import base64
from collections import Counter
from pathlib import Path

from pydantic_ai import BinaryContent

from airflow.providers.common.ai.ocr.pdf import split_pdf
from airflow.providers.common.ai.operators.llm_ocr import LLMOCROperator
from airflow.providers.common.compat.sdk import dag, task

DOCUMENTS = ["/opt/airflow/data/contracts/2025.pdf", "/opt/airflow/data/contracts/2026.pdf"]


# [START howto_operator_llm_ocr_basic]
@dag(schedule=None, tags=["example"])
def example_llm_ocr_basic():
    """Read one PDF an upstream task produced as base64."""

    @task
    def load_document() -> str:
        return base64.b64encode(Path(DOCUMENTS[0]).read_bytes()).decode()

    ocr = LLMOCROperator(
        task_id="ocr",
        source_bytes=load_document(),
        llm_conn_id="mistral_default",
        model_id="mistral:mistral-ocr-latest",
        file_name="2025.pdf",
    )

    @task
    def count_pages(pages: list[dict]) -> int:
        return len(pages)

    count_pages(ocr.output)


# [END howto_operator_llm_ocr_basic]

example_llm_ocr_basic()


# [START howto_decorator_llm_ocr]
@dag(schedule=None, tags=["example"])
def example_llm_ocr_decorator():
    """One mapped task per document: each cuts its document and sends 4 parts at once."""

    @task.llm_ocr(
        llm_conn_id="mistral_default",
        model_id="mistral:mistral-ocr-latest",
        pages_per_request=16,
        max_concurrency=4,
    )
    def ocr_document(path: str) -> BinaryContent:
        # The identifier becomes the file_name of every page of this document.
        return BinaryContent(Path(path).read_bytes(), media_type="application/pdf", identifier=path)

    @task
    def count_pages(documents: list[list[dict]]) -> dict[str, int]:
        return dict(Counter(page["metadata"]["file_name"] for pages in documents for page in pages))

    count_pages(ocr_document.expand(path=DOCUMENTS))


# [END howto_decorator_llm_ocr]

example_llm_ocr_decorator()


# [START howto_decorator_llm_ocr_parts]
@dag(schedule=None, tags=["example"])
def example_llm_ocr_parts():
    """Cut the document in a task of its own: every part is a mapped task with its own retry."""

    @task
    def split_document(path: str) -> list[dict]:
        parts = split_pdf(Path(path).read_bytes(), pages_per_part=16)
        return [
            {"part": number, "content": base64.b64encode(part).decode()} for number, part in enumerate(parts)
        ]

    @task.llm_ocr(
        llm_conn_id="mistral_default",
        model_id="mistral:mistral-ocr-latest",
        max_active_tis_per_dag=8,
    )
    def ocr_part(part: dict) -> BinaryContent:
        # The part fits in one request: it is sent as it is. Its number comes back with its pages.
        return BinaryContent(
            base64.b64decode(part["content"]), media_type="application/pdf", identifier=str(part["part"])
        )

    @task
    def join_parts(parts: list[list[dict]]) -> list[dict]:
        def position(page: dict) -> tuple[int, int]:
            return int(page["metadata"]["file_name"]), page["metadata"]["page_number"]

        return sorted((page for pages in parts for page in pages), key=position)

    join_parts(ocr_part.expand(part=split_document(DOCUMENTS[0])))


# [END howto_decorator_llm_ocr_parts]

example_llm_ocr_parts()
