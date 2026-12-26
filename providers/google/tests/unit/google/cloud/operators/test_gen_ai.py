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

from unittest import mock

import pytest
from google.genai.errors import ClientError
from google.genai.types import (
    BatchJob,
    Content,
    CreateCachedContentConfig,
    GenerateContentConfig,
    GoogleSearch,
    Part,
    Tool,
    TuningDataset,
)

from airflow.exceptions import AirflowException
from airflow.providers.common.compat.sdk import TaskDeferred
from airflow.providers.google.cloud.operators.gen_ai import (
    GenAICountTokensOperator,
    GenAICreateCachedContentOperator,
    GenAIGeminiCancelBatchJobOperator,
    GenAIGeminiCreateBatchJobOperator,
    GenAIGeminiCreateEmbeddingsBatchJobOperator,
    GenAIGeminiDeleteBatchJobOperator,
    GenAIGeminiDeleteFileOperator,
    GenAIGeminiGetBatchJobOperator,
    GenAIGeminiGetFileOperator,
    GenAIGeminiListBatchJobsOperator,
    GenAIGeminiListFilesOperator,
    GenAIGeminiUploadFileOperator,
    GenAIGenerateContentOperator,
    GenAIGenerateEmbeddingsOperator,
    GenAISupervisedFineTuningTrainOperator,
)
from airflow.providers.google.cloud.triggers.gen_ai import (
    GenAIGeminiCreateBatchJobTrigger,
    GenAIGeminiCreateEmbeddingsBatchJobTrigger,
)

GEN_AI_PATH = "airflow.providers.google.cloud.operators.gen_ai.{}"

TASK_ID = "test_task_id"
GCP_PROJECT = "test-project"
GCP_LOCATION = "test-location"
GCP_CONN_ID = "test-conn"
IMPERSONATION_CHAIN = ["ACCOUNT_1", "ACCOUNT_2", "ACCOUNT_3"]
CACHED_SYSTEM_INSTRUCTION = """
You are an expert researcher. You always stick to the facts in the sources provided, and never make up new facts.
Now look at these research papers, and answer the following questions.
"""
_CACHED_CONTENT = Content(
    role="user",
    parts=[
        Part.from_uri(
            file_uri="gs://cloud-samples-data/generative-ai/pdf/2312.11805v3.pdf",
            mime_type="application/pdf",
        ),
        Part.from_uri(
            file_uri="gs://cloud-samples-data/generative-ai/pdf/2403.05530.pdf",
            mime_type="application/pdf",
        ),
    ],
)
CACHED_CONTENT_CONFIG = CreateCachedContentConfig(
    contents=_CACHED_CONTENT,
    system_instruction=CACHED_SYSTEM_INSTRUCTION,
    display_name="test-cache",
    ttl="3600s",
)
EMBEDDING_MODEL = "textembedding-gecko"
GEMINI_MODEL = "gemini-pro"
CONTENTS = ["In 10 words or less, what is Apache Airflow?"]
CONTENT_GENERATION_CONFIG = GenerateContentConfig(
    max_output_tokens=256,
    top_p=0.95,
    temperature=0.0,
    tools=[Tool(google_search=GoogleSearch())],
)
TUNING_JOB_CONFIG = TuningDataset(
    gcs_uri="gs://cloud-samples-data/ai-platform/generative_ai/gemini-1_5/text/sft_train_data.jsonl",
)
TUNING_TRAINING_DATASET = "gs://cloud-samples-data/ai-platform/generative_ai/sft_train_data.jsonl"
GENERATE_FROM_CACHED_MODEL_CONFIG = {
    "cached_content": "cached_name",
}

TEST_BATCH_JOB_INLINED_REQUESTS = [
    {"contents": [{"parts": [{"text": "Tell me a one-sentence joke."}], "role": "user"}]},
    {"contents": [{"parts": [{"text": "Why is the sky blue?"}], "role": "user"}]},
]

TEST_EMBEDDINGS_JOB_INLINED_REQUESTS = {
    "contents": [{"parts": [{"text": "Why is the sky blue?"}], "role": "user"}]
}
TEST_GEMINI_API_KEY = "test-key"
TEST_GEMINI_MODEL = "test-gemini-model"
TEST_BATCH_JOB_NAME = "test-name"
TEST_FILE_NAME = "test-file"
TEST_FILE_PATH = "test/path/to/file"
TEST_BATCH_JOB_RESPONSE = {
    "src": None,
    "dest": "test-batch-job-destination",
    "name": "test-name",
    "error": None,
    "model": "test-model",
    "state": "JOB_STATE_SUCCEEDED",
    "end_time": "test-end-datetime",
    "start_time": None,
    "create_time": "test-create-datetime",
    "update_time": "test-update-datetime",
    "display_name": "test-display-name",
    "completion_stats": None,
}


def assert_warning(msg: str, warnings):
    assert any(msg in str(w) for w in warnings)


class TestGenAIGenerateEmbeddingsOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(self, mock_hook):
        op = GenAIGenerateEmbeddingsOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            model=EMBEDDING_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.embed_content.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            model=EMBEDDING_MODEL,
            config=None,
        )


class TestGenAIGenerateContentOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(self, mock_hook):
        op = GenAIGenerateContentOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            generation_config=CONTENT_GENERATION_CONFIG,
            model=GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.generate_content.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            generation_config=CONTENT_GENERATION_CONFIG,
            model=GEMINI_MODEL,
        )


class TestGenAISupervisedFineTuningTrainOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(
        self,
        mock_hook,
    ):
        op = GenAISupervisedFineTuningTrainOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            source_model=GEMINI_MODEL,
            training_dataset=TUNING_TRAINING_DATASET,
            tuning_job_config=TUNING_JOB_CONFIG,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.supervised_fine_tuning_train.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            source_model=GEMINI_MODEL,
            training_dataset=TUNING_TRAINING_DATASET,
            tuning_job_config=TUNING_JOB_CONFIG,
        )


class TestGenAICountTokensOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(self, mock_hook):
        op = GenAICountTokensOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            model=GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.count_tokens.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            model=GEMINI_MODEL,
            config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute_propagates_client_error(self, mock_hook):
        """Test that GenAICountTokensOperator propagates ClientError from the hook."""
        # Bypass __init__ to avoid version-dependent constructor signature differences
        # between google-genai versions (e.g., 1.2.0 vs 1.63.0).
        mock_hook.return_value.count_tokens.side_effect = ClientError.__new__(ClientError)

        op = GenAICountTokensOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=CONTENTS,
            model=GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        with pytest.raises(ClientError):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )


class TestGenAICreateCachedContentOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(self, mock_hook):
        op = GenAICreateCachedContentOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=GEMINI_MODEL,
            cached_content_config=CACHED_CONTENT_CONFIG,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.create_cached_content.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=GEMINI_MODEL,
            cached_content_config=CACHED_CONTENT_CONFIG,
        )


class TestGenAIGenerateFromCachedContentOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGenerativeModelHook"))
    def test_execute(self, mock_hook):
        op = GenAIGenerateContentOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=GEMINI_MODEL,
            contents=CONTENTS,
            generation_config=GENERATE_FROM_CACHED_MODEL_CONFIG,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.generate_content.assert_called_once_with(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=GEMINI_MODEL,
            contents=CONTENTS,
            generation_config=GENERATE_FROM_CACHED_MODEL_CONFIG,
        )


class TestGenAIGeminiCreateBatchJobOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
            wait_until_complete=False,
            retrieve_result=False,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )
        mock_hook.return_value.create_batch_job.assert_called_once_with(
            source=TEST_BATCH_JOB_INLINED_REQUESTS,
            model=TEST_GEMINI_MODEL,
            create_batch_job_config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_with_vertexai(self, mock_hook):
        input_source = "gs://test-bucket/input.jsonl"
        create_config = {"dest": "gs://test-bucket/output/"}
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location="global",
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=input_source,
            create_batch_job_config=create_config,
            use_vertex_ai=True,
        )

        op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=None,
            use_vertex_ai=True,
            project_id=GCP_PROJECT,
            location="global",
        )
        mock_hook.return_value.create_batch_job.assert_called_once_with(
            source=input_source,
            model=TEST_GEMINI_MODEL,
            create_batch_job_config=create_config,
        )

    @pytest.mark.parametrize(
        ("op_kwargs", "error_match"),
        [
            pytest.param(
                {"input_source": TEST_BATCH_JOB_INLINED_REQUESTS},
                "gemini_api_key is required",
                id="developer-api-without-key",
            ),
            pytest.param(
                {"input_source": TEST_BATCH_JOB_INLINED_REQUESTS, "use_vertex_ai": True},
                "must be a Cloud Storage",
                id="use_vertex_ai-inline-requests",
            ),
            pytest.param(
                {"input_source": "/tmp/requests.jsonl", "use_vertex_ai": True},
                "must be a Cloud Storage",
                id="use_vertex_ai-local-file",
            ),
            pytest.param(
                {
                    "input_source": "gs://test-bucket/input.jsonl",
                    "use_vertex_ai": True,
                    "results_folder": "/tmp",
                },
                "results_folder is not supported",
                id="use_vertex_ai-results-folder",
            ),
        ],
    )
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_rejects_invalid_input(self, mock_hook, op_kwargs, error_match):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location="global",
            model=TEST_GEMINI_MODEL,
            **op_kwargs,
        )

        with pytest.raises(ValueError, match=error_match):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.return_value.create_batch_job.assert_not_called()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_return_value(self, mock_hook):
        expected_return = TEST_BATCH_JOB_RESPONSE

        mock_job = mock.MagicMock()
        mock_job.model_dump.return_value = expected_return
        mock_hook.return_value.create_batch_job.return_value = mock_job

        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
            deferrable=False,
            wait_until_complete=False,
        )

        result = op.execute(context={"ti": mock.MagicMock()})

        assert result == expected_return
        mock_job.model_dump.assert_called_once_with(mode="json")

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"), autospec=True)
    def test_execute_deferrable_creates_job_before_deferring(self, mock_hook):
        mock_hook.return_value.create_batch_job.return_value = BatchJob(name=TEST_BATCH_JOB_NAME)
        mock_ti = mock.MagicMock(spec=["xcom_push"])
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            create_batch_job_config={"display_name": "test-batch-job"},
            gemini_api_key=TEST_GEMINI_API_KEY,
            retrieve_result=True,
            polling_interval=10,
            deferrable=True,
        )

        with pytest.raises(TaskDeferred) as exc:
            op.execute(context={"ti": mock_ti})

        mock_hook.return_value.create_batch_job.assert_called_once_with(
            source=TEST_BATCH_JOB_INLINED_REQUESTS,
            model=TEST_GEMINI_MODEL,
            create_batch_job_config={"display_name": "test-batch-job"},
        )
        mock_ti.xcom_push.assert_called_once_with(key="job_name", value=TEST_BATCH_JOB_NAME)
        assert exc.value.method_name == "execute_complete"
        assert isinstance(exc.value.trigger, GenAIGeminiCreateBatchJobTrigger)
        assert exc.value.trigger.serialize()[1] == {
            "project_id": GCP_PROJECT,
            "location": GCP_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
            "impersonation_chain": IMPERSONATION_CHAIN,
            "model": TEST_GEMINI_MODEL,
            "input_source": None,
            "create_batch_job_config": None,
            "gemini_api_key": TEST_GEMINI_API_KEY,
            "retrieve_result": True,
            "polling_interval": 10,
            "results_folder": None,
            "use_vertex_ai": False,
            "job_name": TEST_BATCH_JOB_NAME,
        }

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_complete_return_value(self, mock_hook):
        expected_return = TEST_BATCH_JOB_RESPONSE

        event = {"status": "success", "job_name": "test-name"}

        mock_job = mock.MagicMock()
        mock_job.model_dump.return_value = expected_return
        mock_hook.return_value.get_batch_job.return_value = mock_job

        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        result = op.execute_complete(context={"ti": mock.MagicMock()}, event=event)

        assert result == expected_return
        mock_hook.return_value.get_batch_job.assert_called_once_with("test-name")
        mock_job.model_dump.assert_called_once_with(mode="json")

    def test_execute_retrieve_result_and_not_wait_until_complete_raises_airflow_exception(self):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
            wait_until_complete=False,
            retrieve_result=True,
        )

        with pytest.raises(
            AirflowException,
            match=(
                "Retrieving results is possible only if wait_until_complete set to True or in deferrable mode"
            ),
        ):
            op.execute(context={"ti": mock.MagicMock()})

    def test_execute_input_source_not_string_raises_airflow_exception(self):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
            wait_until_complete=False,
            results_folder=TEST_FILE_PATH,
        )

        with pytest.raises(
            AirflowException,
            match="results_folder works only when input_source is file name",
        ):
            op.execute(context={"ti": mock.MagicMock()})

    def test_execute_results_folder_not_exists_raises_airflow_exception(self):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            wait_until_complete=False,
            results_folder=TEST_FILE_PATH,
        )

        with pytest.raises(
            AirflowException,
            match="path to results_folder does not exist, please provide correct path",
        ):
            op.execute(context={"ti": mock.MagicMock()})

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_results_folder_not_exists_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            results_folder=TEST_FILE_PATH,
        )
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_responses = None
        mock_job.dest.file_name = "results-file"

        with pytest.raises(
            AirflowException,
            match="path to results_folder does not exist, please provide correct path",
        ):
            op._prepare_results_for_xcom(mock_job)

        mock_hook.return_value.download_file.assert_not_called()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_writes_inside_results_folder(self, mock_hook, tmp_path):
        results_folder = tmp_path / "results"
        results_folder.mkdir()
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            results_folder=str(results_folder),
        )
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "ok"

        results = op._prepare_results_for_xcom(mock_job)

        assert results == str(results_folder.resolve() / "ok.jsonl")
        assert (results_folder / "ok.jsonl").read_text() == "data"

    @pytest.mark.parametrize(
        ("destination_field", "destination_uri"),
        [
            ("gcs_uri", "gs://test-bucket/output/predictions.jsonl"),
            ("bigquery_uri", "bq://test-project.test_dataset.predictions"),
        ],
    )
    def test_prepare_results_for_xcom_returns_vertexai_destination(self, destination_field, destination_uri):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location="global",
            model=TEST_GEMINI_MODEL,
            input_source="gs://test-bucket/input.jsonl",
            use_vertex_ai=True,
        )
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_responses = None
        mock_job.dest.file_name = None
        mock_job.dest.gcs_uri = destination_uri if destination_field == "gcs_uri" else None
        mock_job.dest.bigquery_uri = destination_uri if destination_field == "bigquery_uri" else None

        assert op._prepare_results_for_xcom(mock_job) == destination_uri

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_rejects_display_name_path_traversal(self, mock_hook, tmp_path):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            results_folder=str(tmp_path / "results"),
        )
        (tmp_path / "results").mkdir()
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "../evil"

        with pytest.raises(ValueError, match="Refusing to write batch-job results outside"):
            op._prepare_results_for_xcom(mock_job)

        assert not (tmp_path / "evil.jsonl").exists()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_rejects_display_name_symlink_escape(self, mock_hook, tmp_path):
        results_folder = tmp_path / "results"
        results_folder.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        (results_folder / "link").symlink_to(outside, target_is_directory=True)

        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            results_folder=str(results_folder),
        )
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "link/evil"

        with pytest.raises(ValueError, match="Refusing to write batch-job results outside"):
            op._prepare_results_for_xcom(mock_job)

        assert not (outside / "evil.jsonl").exists()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test__wait_until_complete_exception_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.get_batch_job.side_effect = Exception()

        with pytest.raises(AirflowException):
            op._wait_until_complete(job=mock.MagicMock())

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_exception_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.create_batch_job.side_effect = Exception()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )

        mock_hook.return_value.create_batch_job.assert_called_once_with(
            source=TEST_BATCH_JOB_INLINED_REQUESTS,
            model=TEST_GEMINI_MODEL,
            create_batch_job_config=None,
        )

    def test_execute_complete_error_status_raises_airflow_exception(self):
        op = GenAIGeminiCreateBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_GEMINI_MODEL,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            input_source=TEST_BATCH_JOB_INLINED_REQUESTS,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        event = {"status": "error", "message": "test-message"}

        with pytest.raises(AirflowException):
            op.execute_complete(context={"ti": mock.MagicMock()}, event=event)


class TestGenAIGeminiGetBatchJobOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiGetBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )
        mock_hook.return_value.get_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_return_value(self, mock_hook):
        expected_return = TEST_BATCH_JOB_RESPONSE

        mock_job = mock.MagicMock()
        mock_job.model_dump.return_value = expected_return
        mock_hook.return_value.get_batch_job.return_value = mock_job

        op = GenAIGeminiGetBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        result = op.execute(context={"ti": mock.MagicMock()})

        assert result == expected_return
        mock_job.model_dump.assert_called_once_with(mode="json")

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_value_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiGetBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.get_batch_job.side_effect = ValueError()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )

        mock_hook.return_value.get_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )


class TestGenAIGeminiListBatchJobsOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiListBatchJobsOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )
        mock_hook.return_value.list_batch_jobs.assert_called_once_with(list_batch_jobs_config=None)


class TestGenAIGeminiDeleteBatchJobOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        mock_hook.return_value.delete_batch_job.return_value = mock.MagicMock(error=False)
        op = GenAIGeminiDeleteBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )
        mock_hook.return_value.delete_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_value_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiDeleteBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.delete_batch_job.side_effect = ValueError()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )

        mock_hook.return_value.delete_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_job_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiDeleteBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.delete_batch_job.return_value = mock.MagicMock(error="Test error")

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )

        mock_hook.return_value.delete_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )


class TestGenAIGeminiCancelBatchJobOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiCancelBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )
        mock_hook.return_value.cancel_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_value_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCancelBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            job_name=TEST_BATCH_JOB_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.cancel_batch_job.side_effect = ValueError()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
            use_vertex_ai=False,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
        )

        mock_hook.return_value.cancel_batch_job.assert_called_once_with(
            job_name=TEST_BATCH_JOB_NAME,
        )


BATCH_JOB_MANAGEMENT_OPERATORS = [
    pytest.param(GenAIGeminiGetBatchJobOperator, {"job_name": TEST_BATCH_JOB_NAME}, id="get"),
    pytest.param(GenAIGeminiListBatchJobsOperator, {}, id="list"),
    pytest.param(GenAIGeminiDeleteBatchJobOperator, {"job_name": TEST_BATCH_JOB_NAME}, id="delete"),
    pytest.param(GenAIGeminiCancelBatchJobOperator, {"job_name": TEST_BATCH_JOB_NAME}, id="cancel"),
]


class TestGenAIGeminiBatchJobManagementOperatorsWithVertexAI:
    @pytest.mark.parametrize(("operator_class", "kwargs"), BATCH_JOB_MANAGEMENT_OPERATORS)
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_uses_vertex_ai(self, mock_hook, operator_class, kwargs):
        mock_hook.return_value.delete_batch_job.return_value = mock.MagicMock(error=None)
        op = operator_class(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location="global",
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            use_vertex_ai=True,
            **kwargs,
        )

        op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=None,
            use_vertex_ai=True,
            project_id=GCP_PROJECT,
            location="global",
        )

    @pytest.mark.parametrize(("operator_class", "kwargs"), BATCH_JOB_MANAGEMENT_OPERATORS)
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_without_api_key_and_vertex_ai_raises(self, mock_hook, operator_class, kwargs):
        op = operator_class(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            **kwargs,
        )

        with pytest.raises(ValueError, match="gemini_api_key is required"):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_not_called()


class TestGenAIGeminiCreateEmbeddingsBatchJobOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            wait_until_complete=False,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        mock_hook.return_value.create_embeddings.assert_called_once_with(
            source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            create_embeddings_config=None,
        )

    def test_execute_retrieve_result_and_not_wait_until_complete_raises_airflow_exception(self):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            wait_until_complete=False,
            retrieve_result=True,
        )

        with pytest.raises(
            AirflowException,
            match=(
                "Retrieving results is possible only if wait_until_complete set to True or in deferrable mode"
            ),
        ):
            op.execute(context={"ti": mock.MagicMock()})

    def test_execute_input_source_not_string_raises_airflow_exception(self):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            wait_until_complete=False,
            results_folder=TEST_FILE_PATH,
        )

        with pytest.raises(
            AirflowException,
            match="results_folder works only when input_source is file name",
        ):
            op.execute(context={"ti": mock.MagicMock()})

    def test_execute_results_folder_not_exists_raises_airflow_exception(self):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_FILE_NAME,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            wait_until_complete=False,
            results_folder=TEST_FILE_PATH,
        )

        with pytest.raises(
            AirflowException,
            match="path to results_folder does not exist, please provide correct path",
        ):
            op.execute(context={"ti": mock.MagicMock()})

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_results_folder_not_exists_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_FILE_NAME,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            results_folder=TEST_FILE_PATH,
        )
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_embed_content_responses = None
        mock_job.dest.file_name = "results-file"

        with pytest.raises(
            AirflowException,
            match="path to results_folder does not exist, please provide correct path",
        ):
            op._prepare_results_for_xcom(mock_job)

        mock_hook.return_value.download_file.assert_not_called()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_writes_inside_results_folder(self, mock_hook, tmp_path):
        results_folder = tmp_path / "results"
        results_folder.mkdir()
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_FILE_NAME,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            results_folder=str(results_folder),
        )
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_embed_content_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "ok"

        results = op._prepare_results_for_xcom(mock_job)

        assert results == str(results_folder.resolve() / "ok.jsonl")
        assert (results_folder / "ok.jsonl").read_text() == "data"

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_rejects_display_name_path_traversal(self, mock_hook, tmp_path):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_FILE_NAME,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            results_folder=str(tmp_path / "results"),
        )
        (tmp_path / "results").mkdir()
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_embed_content_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "../evil"

        with pytest.raises(ValueError, match="Refusing to write batch-job results outside"):
            op._prepare_results_for_xcom(mock_job)

        assert not (tmp_path / "evil.jsonl").exists()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_prepare_results_for_xcom_rejects_display_name_symlink_escape(self, mock_hook, tmp_path):
        results_folder = tmp_path / "results"
        results_folder.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        (results_folder / "link").symlink_to(outside, target_is_directory=True)

        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_FILE_NAME,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            results_folder=str(results_folder),
        )
        mock_hook.return_value.download_file.return_value = b"data"
        mock_job = mock.MagicMock()
        mock_job.dest.inlined_embed_content_responses = None
        mock_job.dest.file_name = "results-file"
        mock_job.display_name = "link/evil"

        with pytest.raises(ValueError, match="Refusing to write batch-job results outside"):
            op._prepare_results_for_xcom(mock_job)

        assert not (outside / "evil.jsonl").exists()

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test__wait_until_complete_exception_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.get_batch_job.side_effect = Exception()

        with pytest.raises(AirflowException):
            op._wait_until_complete(job=mock.MagicMock())

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_exception_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            wait_until_complete=False,
        )

        mock_hook.return_value.create_embeddings.side_effect = Exception()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.create_embeddings.assert_called_once_with(
            source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            create_embeddings_config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"), autospec=True)
    def test_execute_deferrable_creates_job_before_deferring(self, mock_hook):
        mock_hook.return_value.create_embeddings.return_value = BatchJob(name=TEST_BATCH_JOB_NAME)
        mock_ti = mock.MagicMock(spec=["xcom_push"])
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            create_embeddings_config={"display_name": "test-embeddings-job"},
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            retrieve_result=True,
            polling_interval=10,
            deferrable=True,
        )

        with pytest.raises(TaskDeferred) as exc:
            op.execute(context={"ti": mock_ti})

        mock_hook.return_value.create_embeddings.assert_called_once_with(
            source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            create_embeddings_config={"display_name": "test-embeddings-job"},
        )
        mock_ti.xcom_push.assert_called_once_with(key="job_name", value=TEST_BATCH_JOB_NAME)
        assert exc.value.method_name == "execute_complete"
        assert isinstance(exc.value.trigger, GenAIGeminiCreateEmbeddingsBatchJobTrigger)
        assert exc.value.trigger.serialize()[1] == {
            "project_id": GCP_PROJECT,
            "location": GCP_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
            "impersonation_chain": IMPERSONATION_CHAIN,
            "model": EMBEDDING_MODEL,
            "input_source": None,
            "create_embeddings_config": None,
            "gemini_api_key": TEST_GEMINI_API_KEY,
            "retrieve_result": True,
            "polling_interval": 10,
            "results_folder": None,
            "job_name": TEST_BATCH_JOB_NAME,
        }

    def test_execute_complete_error_status_raises_airflow_exception(self):
        op = GenAIGeminiCreateEmbeddingsBatchJobOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            input_source=TEST_EMBEDDINGS_JOB_INLINED_REQUESTS,
            model=EMBEDDING_MODEL,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        event = {"status": "error", "message": "test-message"}

        with pytest.raises(AirflowException):
            op.execute_complete(context={"ti": mock.MagicMock()}, event=event)


class TestGenAIGeminiGetFileOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiGetFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            gemini_api_key=TEST_GEMINI_API_KEY,
            file_name=TEST_FILE_NAME,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        mock_hook.return_value.get_file.assert_called_once_with(
            file_name=TEST_FILE_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_client_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiGetFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            gemini_api_key=TEST_GEMINI_API_KEY,
            file_name=TEST_FILE_NAME,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.get_file.side_effect = ClientError.__new__(ClientError)

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.get_file.assert_called_once_with(
            file_name=TEST_FILE_NAME,
        )


class TestGenAIGeminiUploadFileOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiUploadFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_path=TEST_FILE_PATH,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        mock_hook.return_value.upload_file.assert_called_once_with(
            path_to_file=TEST_FILE_PATH,
            upload_file_config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_runtime_error_raises_runtime_error(self, mock_hook):
        op = GenAIGeminiUploadFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_path=TEST_FILE_PATH,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.upload_file.side_effect = RuntimeError()

        with pytest.raises(RuntimeError):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.upload_file.assert_called_once_with(
            path_to_file=TEST_FILE_PATH,
            upload_file_config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_value_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiUploadFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_path=TEST_FILE_PATH,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.upload_file.side_effect = ValueError()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.upload_file.assert_called_once_with(
            path_to_file=TEST_FILE_PATH,
            upload_file_config=None,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_file_not_found_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiUploadFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_path=TEST_FILE_PATH,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.upload_file.side_effect = FileNotFoundError()

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.upload_file.assert_called_once_with(
            path_to_file=TEST_FILE_PATH,
            upload_file_config=None,
        )


class TestGenAIGeminiListFilesOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiListFilesOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        mock_hook.return_value.list_files.assert_called_once_with()


class TestGenAIGeminiDeleteFileOperator:
    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute(self, mock_hook):
        op = GenAIGeminiDeleteFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_name=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        op.execute(context={"ti": mock.MagicMock()})
        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )
        mock_hook.return_value.delete_file.assert_called_once_with(
            file_name=TEST_FILE_NAME,
        )

    @mock.patch(GEN_AI_PATH.format("GenAIGeminiAPIHook"))
    def test_execute_client_error_raises_airflow_exception(self, mock_hook):
        op = GenAIGeminiDeleteFileOperator(
            task_id=TASK_ID,
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            file_name=TEST_FILE_NAME,
            gemini_api_key=TEST_GEMINI_API_KEY,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        mock_hook.return_value.delete_file.side_effect = ClientError.__new__(ClientError)

        with pytest.raises(AirflowException):
            op.execute(context={"ti": mock.MagicMock()})

        mock_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            gemini_api_key=TEST_GEMINI_API_KEY,
        )

        mock_hook.return_value.delete_file.assert_called_once_with(
            file_name=TEST_FILE_NAME,
        )
