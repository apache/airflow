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
Example Dag that converts, extracts from and segments a document with Datalab, and runs a pipeline.

It needs a ``datalab_default`` connection with a Datalab API key. The pipeline task runs the
pipeline named by the ``SYSTEM_TESTS_DATALAB_PIPELINE_ID`` environment variable.
"""

from __future__ import annotations

import json
import os
from datetime import datetime

from airflow.providers.datalab.hooks.datalab import DatalabHook
from airflow.providers.datalab.operators.datalab import (
    DatalabConvertOperator,
    DatalabExtractOperator,
    DatalabRunPipelineOperator,
    DatalabSegmentOperator,
)
from airflow.sdk import DAG, task

from tests_common.test_utils.system_tests import get_test_env_id

ENV_ID = get_test_env_id()
DAG_ID = "example_datalab"
DOCUMENT_URL = "https://arxiv.org/pdf/1706.03762"
PIPELINE_ID = os.environ.get("SYSTEM_TESTS_DATALAB_PIPELINE_ID", "pl_example")
OUTPUT_DIR = os.environ.get("SYSTEM_TESTS_DATALAB_OUTPUT_DIR", f"file:///tmp/datalab/{ENV_ID}")

with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["example", "datalab"],
) as dag:
    # [START howto_operator_datalab_convert]
    convert = DatalabConvertOperator(
        task_id="convert",
        file_url=DOCUMENT_URL,
        options={"output_format": "markdown", "mode": "balanced", "save_checkpoint": True},
    )
    # [END howto_operator_datalab_convert]

    # [START howto_operator_datalab_convert_output_path]
    convert_to_storage = DatalabConvertOperator(
        task_id="convert_to_storage",
        file_url=DOCUMENT_URL,
        options={"output_format": "markdown,json"},
        output_path=OUTPUT_DIR + "/{{ run_id }}/attention.json",
    )
    # [END howto_operator_datalab_convert_output_path]

    # [START howto_operator_datalab_extract]
    extract = DatalabExtractOperator(
        task_id="extract",
        options={
            "page_schema": json.dumps(
                {
                    "type": "object",
                    "properties": {
                        "title": {"type": "string"},
                        "authors": {"type": "array", "items": {"type": "string"}},
                    },
                }
            ),
            # Reuses the parse of the convert task instead of parsing the document again.
            "checkpoint_id": "{{ ti.xcom_pull(task_ids='convert')['checkpoint_id'] }}",
        },
    )
    convert >> extract
    # [END howto_operator_datalab_extract]

    # [START howto_operator_datalab_segment]
    segment = DatalabSegmentOperator(
        task_id="segment",
        file_url=DOCUMENT_URL,
        options={
            "segmentation_schema": json.dumps(
                {
                    "segments": [
                        {"name": "Introduction", "description": "The introduction"},
                        {"name": "Results", "description": "Experiments and results"},
                    ]
                }
            )
        },
        deferrable=True,
    )
    # [END howto_operator_datalab_segment]

    # [START howto_operator_datalab_run_pipeline]
    run_pipeline = DatalabRunPipelineOperator(
        task_id="run_pipeline",
        pipeline_id=PIPELINE_ID,
        file_url=DOCUMENT_URL,
        deferrable=True,
    )
    # [END howto_operator_datalab_run_pipeline]

    # [START howto_operator_datalab_use_output]
    @task
    def print_title(extracted: dict) -> None:
        print(extracted["content"]["title"])

    print_title(extract.output)
    # [END howto_operator_datalab_use_output]

    # [START howto_hook_datalab]
    @task
    def count_form_fields() -> int:
        """Call an endpoint that has no operator, here fillable field detection, through the hook."""
        client = DatalabHook().get_conn()
        result = client.form_fields(file_url=DOCUMENT_URL)
        return sum(len(page["fields"]) for page in result.pages or [])

    count_form_fields()
    # [END howto_hook_datalab]

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example Dag with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
