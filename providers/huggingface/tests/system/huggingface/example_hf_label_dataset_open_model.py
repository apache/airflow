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
"""Label a pinned Hub dataset with an open model served by Hugging Face Inference Providers."""

from __future__ import annotations

import os
from typing import Literal

from pydantic import BaseModel, Field

from airflow.providers.common.compat.sdk import TriggerRule
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.operators.datasets import (
    LoadDatasetOperator,
    MapDatasetOperator,
    PushToHubOperator,
    load_artifact,
)
from airflow.sdk import DAG, task

HUB_ORG = os.environ.get("HF_TEST_HUB_ORG", "airflow-hf")
ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID")
REPO_ID = os.environ.get(
    "HF_OPEN_LABEL_REPO_ID", f"{HUB_ORG}/glue-mrpc-labeled-open" + (f"-{ENV_ID}" if ENV_ID else "")
)
HF_CONN_ID = os.environ.get("HF_TEST_HUB_CONN_ID", "huggingface_default")
# A pydanticai connection whose password is a Hugging Face token and whose Host is
# https://router.huggingface.co/v1: the provider needs the Host to find the router.
LLM_CONN_ID = os.environ.get("COMMON_AI_HF_CONN_ID", "pydanticai_hf")
MODEL_ID = os.environ.get("COMMON_AI_HF_MODEL_ID", "huggingface:meta-llama/Llama-3.1-8B-Instruct")
REVISION = "bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c"
WORK_DIR = os.environ.get("HF_EXAMPLE_WORK_DIR", "file:///tmp/hf-common-ai") + "/open-labeling/{{ run_id }}"


class Topic(BaseModel):
    topic: Literal["business", "politics", "technology", "other"]
    confidence: float = Field(ge=0, le=1)


def add_topic(row, index, topics):
    return topics[index]


with DAG(dag_id="example_hf_label_dataset_open_model", max_active_runs=1, tags=["huggingface", "common.ai"]) as dag:

    @task
    def create_repo():
        HuggingFaceHook(HF_CONN_ID).get_conn().create_repo(
            REPO_ID, repo_type="dataset", private=True, exist_ok=False
        )
        return REPO_ID

    # [START howto_huggingface_common_ai_open_model]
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
    def list_sentences(source):
        return [row["sentence1"] for row in load_artifact(source)]

    @task.llm(
        llm_conn_id=LLM_CONN_ID,
        model_id=MODEL_ID,
        system_prompt="Classify the topic of this news sentence.",
        output_type=Topic,
        serialize_output=True,
    )
    def classify(sentence: str):
        return "Sentence: {{ sentence }}"

    # The mapped results come back in row order.
    topics = classify.expand(sentence=list_sentences(load.output))

    label = MapDatasetOperator(
        task_id="add_topics",
        input_uri=load.output,
        output_uri=f"{WORK_DIR}/labeled.json",
        transform=add_topic,
        transform_kwargs={"topics": topics},
        map_kwargs={"with_indices": True},
    )
    publish = PushToHubOperator(
        task_id="publish",
        input_uri=label.output,
        repo_id=REPO_ID,
        private=True,
        huggingface_conn_id=HF_CONN_ID,
    )
    # [END howto_huggingface_common_ai_open_model]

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

# Needed to run the example DAG with pytest (see: tests/system/README.md)
from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)
