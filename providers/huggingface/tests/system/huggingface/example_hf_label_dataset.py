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
"""Label a pinned Hub dataset with a batch LLM job, publish it, and react to the published asset."""

from __future__ import annotations

import json
import os
from operator import itemgetter
from typing import Literal

from pydantic import BaseModel, Field

from airflow.providers.common.ai.operators.llm_batch import LLMBatchOperator
from airflow.providers.common.compat.sdk import ObjectStoragePath, TriggerRule
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.operators.datasets import (
    LoadDatasetOperator,
    MapDatasetOperator,
    PushToHubOperator,
    load_artifact,
)
from airflow.sdk import DAG, Asset, task

HUB_ORG = os.environ.get("HF_TEST_HUB_ORG", "airflow-hf")
ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID")
# Must be the same on every parse: the asset, and so the second Dag's schedule, derives from it.
REPO_ID = os.environ.get(
    "HF_LABEL_REPO_ID", f"{HUB_ORG}/glue-mrpc-labeled" + (f"-{ENV_ID}" if ENV_ID else "")
)
HF_CONN_ID = os.environ.get("HF_TEST_HUB_CONN_ID", "huggingface_default")
LLM_CONN_ID = os.environ.get("COMMON_AI_LLM_CONN_ID", "pydanticai_default")
MODEL_ID = os.environ.get("COMMON_AI_BATCH_MODEL_ID", "openai:gpt-6-luna")
REVISION = "bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c"
# Point this at shared object storage when tasks run on more than one machine.
WORK_DIR = os.environ.get("HF_EXAMPLE_WORK_DIR", "file:///tmp/hf-common-ai") + "/labeling/{{ run_id }}"

LABELED_ASSET = Asset(uri=f"hf://datasets/{REPO_ID}")


class Topic(BaseModel):
    topic: Literal["business", "politics", "technology", "other"]
    confidence: float = Field(ge=0, le=1)


def add_topic(row, index, topics):
    return topics[index]


# One repository is shared by all runs.
with DAG(dag_id="example_hf_label_dataset", max_active_runs=1, tags=["huggingface", "common.ai"]) as dag:

    @task
    def create_repo():
        # Fail on an existing repository so that cleanup only deletes what this run created.
        HuggingFaceHook(HF_CONN_ID).get_conn().create_repo(
            REPO_ID, repo_type="dataset", private=True, exist_ok=False
        )
        return REPO_ID

    # [START howto_huggingface_common_ai_labeling]
    load = LoadDatasetOperator(
        task_id="load_dataset",
        path="nyu-mll/glue",
        name="mrpc",
        split="train[:20]",
        revision=REVISION,
        output_uri=f"{WORK_DIR}/source.json",
        huggingface_conn_id=None,
    )

    @task
    def build_requests(source):
        return [{"prompt": row["sentence1"]} for row in load_artifact(source)]

    classify = LLMBatchOperator(
        task_id="classify",
        requests=build_requests(load.output),
        result_path=f"{WORK_DIR}/batch",
        llm_conn_id=LLM_CONN_ID,
        model_id=MODEL_ID,
        system_prompt="Classify the topic of this news sentence.",
        output_type=Topic,
        # Every row must be labeled before the dataset can be published.
        fail_on_partial_error=True,
        deferrable=True,
    )

    @task
    def read_topics(manifest):
        lines = ObjectStoragePath(manifest["result_uri"]).read_text().splitlines()
        # The provider returns results in any order; "index" is the position of the request.
        results = sorted((json.loads(line) for line in lines), key=itemgetter("index"))
        return [result["output"] for result in results]

    label = MapDatasetOperator(
        task_id="add_topics",
        input_uri=load.output,
        output_uri=f"{WORK_DIR}/labeled.json",
        transform=add_topic,
        transform_kwargs={"topics": read_topics(classify.output)},
        map_kwargs={"with_indices": True},
    )
    publish = PushToHubOperator(
        task_id="publish",
        input_uri=label.output,
        repo_id=REPO_ID,
        private=True,
        huggingface_conn_id=HF_CONN_ID,
    )
    # [END howto_huggingface_common_ai_labeling]

    @task
    def verify_published(source, publication):
        published = HuggingFaceHook(HF_CONN_ID).load_dataset(
            REPO_ID, revision=publication["commit_sha"], split="train"
        )
        assert len(published) == len(load_artifact(source))
        assert {"topic", "confidence"} <= set(published.column_names)
        print(f"{REPO_ID}@{publication['commit_sha']}: {len(published)} rows, first: {published[0]}")

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def delete_repo(created_repo):
        if created_repo:
            HuggingFaceHook(HF_CONN_ID).get_conn().delete_repo(created_repo, repo_type="dataset")

    created = create_repo()
    verified = verify_published(load.output, publish.output)
    cleanup = delete_repo(created)
    created >> load
    publish >> verified
    [created, publish, verified] >> cleanup

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()


# [START howto_huggingface_common_ai_asset_consumer]
with DAG(dag_id="example_hf_labeled_dataset_consumer", schedule=[LABELED_ASSET]) as consumer_dag:

    @task
    def report_publication(triggering_asset_events):
        # Read the event, not the repository: the producer Dag may already have deleted it.
        for event in triggering_asset_events[LABELED_ASSET]:
            print(f"{REPO_ID}@{event.extra['commit_sha']}: {event.extra['row_count']} rows")

    report_publication()
# [END howto_huggingface_common_ai_asset_consumer]

# Needed to run the example DAG with pytest (see: tests/system/README.md)
from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)