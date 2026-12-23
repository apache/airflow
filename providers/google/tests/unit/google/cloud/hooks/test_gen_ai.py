#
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

import os
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from google.genai.types import (
    Content,
    CreateCachedContentConfig,
    EmbedContentConfig,
    GoogleSearch,
    Part,
    Tool,
)

from airflow.providers.google.cloud.hooks.gen_ai import (
    GenAIGeminiAPIAsyncHook,
    GenAIGeminiAPIHook,
    GenAIGenerativeModelHook,
    get_vertex_ai_http_options,
)

from unit.google.cloud.utils.base_gcp_mock import (
    mock_base_gcp_hook_default_project_id,
)

TEST_GCP_CONN_ID: str = "test-gcp-conn-id"
GCP_PROJECT = "test-project"
GCP_LOCATION = "us-central1"
TEST_UNIVERSE_DOMAIN = "apis-example.goog"

TEST_PROMPT = "In 10 words or less, what is apache airflow?"
TEST_CONTENTS = [TEST_PROMPT]
TEST_LANGUAGE_PRETRAINED_MODEL = "textembedding-gecko"
TEST_TEMPERATURE = 0.0
TEST_MAX_OUTPUT_TOKENS = 256
TEST_TOP_P = 0.8
TEST_TOP_K = 40

TEST_TEXT_EMBEDDING_MODEL = ""
TEST_TEXT_EMBEDDING_CONFIG = EmbedContentConfig(output_dimensionality=10)

TEST_MULTIMODAL_PRETRAINED_MODEL = "gemini-pro"

TEST_GENERATION_CONFIG = {
    "max_output_tokens": TEST_MAX_OUTPUT_TOKENS,
    "top_p": TEST_TOP_P,
    "temperature": TEST_TEMPERATURE,
}
TEST_TOOLS = [Tool(google_search=GoogleSearch())]

TEST_MULTIMODAL_VISION_MODEL = "gemini-pro-vision"

SOURCE_MODEL = "gemini-1.0-pro-002"
TRAIN_DATASET = "gs://cloud-samples-data/ai-platform/generative_ai/sft_train_data.jsonl"

TEST_CACHED_MODEL = "gemini-1.5-pro-002"
TEST_CACHED_SYSTEM_INSTRUCTION = """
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
    system_instruction=TEST_CACHED_SYSTEM_INSTRUCTION,
    display_name="test-cache",
    ttl="3600s",
)

BASE_STRING = "airflow.providers.google.common.hooks.base_google.{}"
GENERATIVE_MODEL_STRING = "airflow.providers.google.cloud.hooks.gen_ai.{}"

TEST_API_KEY = "test-api-key"
TEST_JOB_NAME = "batches/test-job-id"
TEST_MODEL = "models/gemini-2.5-flash"
TEST_BATCH_JOB_SOURCE_INLINE = [
    {"contents": [{"parts": [{"text": "Tell me a one-sentence joke."}], "role": "user"}]},
    {"contents": [{"parts": [{"text": "Why is the sky blue?"}], "role": "user"}]},
]
TEST_EMBEDDINGS_JOB_SOURCE_INLINE = {
    "contents": [{"parts": [{"text": "Why is the sky blue?"}], "role": "user"}]
}
TEST_SOURCE_FILE = "test-bucket/source.jsonl"
TEST_LOCAL_FILE_PATH = "/tmp/data/test_file.json"
TEST_FILE_NAME = "files/test-file-id"

# Mock constants for configuration objects
TEST_LIST_BATCH_JOBS_CONFIG = {"page_size": 10}
TEST_CREATE_BATCH_JOB_CONFIG = {"display_name": "test-job"}
TEST_UPLOAD_FILE_CONFIG = {"display_name": "custom_name", "mime_type": "text/plain"}


def assert_warning(msg: str, warnings):
    assert any(msg in str(w) for w in warnings)


@pytest.mark.parametrize(
    ("universe_domain", "location", "expected_base_url"),
    [
        pytest.param(None, GCP_LOCATION, None, id="default-universe-unset"),
        pytest.param("googleapis.com", GCP_LOCATION, None, id="default-universe-explicit"),
        pytest.param(
            TEST_UNIVERSE_DOMAIN,
            GCP_LOCATION,
            f"https://{GCP_LOCATION}-aiplatform.{TEST_UNIVERSE_DOMAIN}/",
            id="regional",
        ),
        pytest.param(
            TEST_UNIVERSE_DOMAIN, "global", f"https://aiplatform.{TEST_UNIVERSE_DOMAIN}/", id="global"
        ),
        pytest.param(
            TEST_UNIVERSE_DOMAIN,
            "us",
            f"https://aiplatform.us.rep.{TEST_UNIVERSE_DOMAIN}/",
            id="multi-regional",
        ),
        pytest.param(
            TEST_UNIVERSE_DOMAIN, None, f"https://aiplatform.{TEST_UNIVERSE_DOMAIN}/", id="no-location"
        ),
    ],
)
def test_get_vertex_ai_http_options(universe_domain, location, expected_base_url):
    env = {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": universe_domain} if universe_domain else {}
    with mock.patch.dict("os.environ", env, clear=False):
        if universe_domain is None:
            os.environ.pop("GOOGLE_CLOUD_UNIVERSE_DOMAIN", None)
        http_options = get_vertex_ai_http_options(location)

    assert (http_options.base_url if http_options else None) == expected_base_url


class TestGenAIGenerativeModelHookWithDefaultProjectId:
    def dummy_get_credentials(self):
        pass

    def setup_method(self):
        with mock.patch(
            BASE_STRING.format("GoogleBaseHook.__init__"), new=mock_base_gcp_hook_default_project_id
        ):
            self.hook = GenAIGenerativeModelHook(gcp_conn_id=TEST_GCP_CONN_ID)
            self.hook.get_credentials = self.dummy_get_credentials

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": "googleapis.com"})
    @mock.patch("google.genai.Client")
    def test_get_genai_client_passes_connection_credentials(self, mock_client) -> None:
        """get_genai_client must pass Airflow connection credentials to genai.Client, not fall back to ADC."""
        mock_credentials = mock.Mock()
        self.hook.get_credentials = mock.Mock(return_value=mock_credentials)

        self.hook.get_genai_client(project_id=GCP_PROJECT, location=GCP_LOCATION)

        mock_client.assert_called_once_with(
            vertexai=True,
            project=GCP_PROJECT,
            location=GCP_LOCATION,
            credentials=mock_credentials,
            http_options=None,
        )

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": TEST_UNIVERSE_DOMAIN})
    @mock.patch("google.genai.Client", autospec=True)
    def test_get_genai_client_in_non_default_universe(self, mock_client) -> None:
        """Outside the default universe the client must target Vertex AI on the configured universe domain."""
        self.hook.get_genai_client(project_id=GCP_PROJECT, location=GCP_LOCATION)

        http_options = mock_client.call_args.kwargs["http_options"]
        assert http_options.base_url == f"https://{GCP_LOCATION}-aiplatform.{TEST_UNIVERSE_DOMAIN}/"

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGenerativeModelHook.get_genai_client"))
    def test_text_embedding_model_get_embeddings(self, mock_get_client) -> None:
        client_mock = mock_get_client.return_value
        client_mock.models = mock.Mock()
        self.hook.embed_content(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=TEST_CONTENTS,
            model=TEST_TEXT_EMBEDDING_MODEL,
            config=TEST_TEXT_EMBEDDING_CONFIG,
        )
        client_mock.models.embed_content.assert_called_once_with(
            model=TEST_TEXT_EMBEDDING_MODEL,
            contents=TEST_CONTENTS,
            config=TEST_TEXT_EMBEDDING_CONFIG,
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGenerativeModelHook.get_genai_client"))
    def test_generative_model_generate_content(self, mock_get_client) -> None:
        client_mock = mock_get_client.return_value
        client_mock.models = mock.Mock()
        self.hook.generate_content(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            contents=TEST_CONTENTS,
            generation_config=TEST_GENERATION_CONFIG,
            model=TEST_MULTIMODAL_PRETRAINED_MODEL,
        )
        client_mock.models.generate_content.assert_called_once_with(
            model=TEST_MULTIMODAL_PRETRAINED_MODEL,
            contents=TEST_CONTENTS,
            config=TEST_GENERATION_CONFIG,
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGenerativeModelHook.get_genai_client"))
    def test_supervised_fine_tuning_train(self, mock_get_client) -> None:
        client_mock = mock_get_client.return_value
        client_mock.models = mock.Mock()
        self.hook.supervised_fine_tuning_train(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            source_model=SOURCE_MODEL,
            training_dataset=TRAIN_DATASET,
        )
        client_mock.tunings.tune.assert_called_once_with(
            base_model=SOURCE_MODEL,
            training_dataset=TRAIN_DATASET,
            config=None,
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGenerativeModelHook.get_genai_client"))
    def test_count_tokens(self, mock_get_client) -> None:
        client_mock = mock_get_client.return_value
        client_mock.models = mock.Mock()
        self.hook.count_tokens(
            project_id=GCP_PROJECT,
            contents=TEST_CONTENTS,
            location=GCP_LOCATION,
            model=TEST_MULTIMODAL_PRETRAINED_MODEL,
        )
        client_mock.models.count_tokens.assert_called_once_with(
            model=TEST_MULTIMODAL_PRETRAINED_MODEL,
            contents=TEST_CONTENTS,
            config=None,
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGenerativeModelHook.get_genai_client"))
    def test_create_cached_content(self, mock_get_client) -> None:
        client_mock = mock_get_client.return_value
        client_mock.models = mock.Mock()
        self.hook.create_cached_content(
            project_id=GCP_PROJECT,
            location=GCP_LOCATION,
            model=TEST_CACHED_MODEL,
            cached_content_config=CACHED_CONTENT_CONFIG,
        )
        client_mock.caches.create.assert_called_once_with(
            model=TEST_CACHED_MODEL,
            config=CACHED_CONTENT_CONFIG,
        )


class TestGenAIGeminiAPIHook:
    def setup_method(self):
        with mock.patch(
            BASE_STRING.format("GoogleBaseHook.__init__"), new=mock_base_gcp_hook_default_project_id
        ):
            self.hook = GenAIGeminiAPIHook(gemini_api_key=TEST_API_KEY)

    @mock.patch("google.genai.Client")
    def test_get_genai_client(self, mock_client):
        """Test client initialization with correct parameters."""
        self.hook.get_genai_client()

        mock_client.assert_called_once_with(
            api_key=TEST_API_KEY,
            vertexai=False,
        )

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": "googleapis.com"})
    @mock.patch("google.genai.Client")
    def test_get_genai_client_with_vertexai(self, mock_client):
        mock_credentials = mock.Mock()
        self.hook.use_vertex_ai = True
        self.hook._project_id = GCP_PROJECT
        self.hook.location = "global"
        self.hook.get_credentials = mock.Mock(return_value=mock_credentials)

        self.hook.get_genai_client()

        mock_client.assert_called_once_with(
            vertexai=True,
            project=GCP_PROJECT,
            location="global",
            credentials=mock_credentials,
            http_options=None,
        )

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": TEST_UNIVERSE_DOMAIN})
    @mock.patch.object(GenAIGeminiAPIHook, "get_credentials", autospec=True)
    @mock.patch("google.genai.Client", autospec=True)
    def test_get_genai_client_with_vertexai_in_non_default_universe(self, mock_client, mock_get_credentials):
        self.hook.use_vertex_ai = True
        self.hook._project_id = GCP_PROJECT
        self.hook.location = "global"

        self.hook.get_genai_client()

        http_options = mock_client.call_args.kwargs["http_options"]
        assert http_options.base_url == f"https://aiplatform.{TEST_UNIVERSE_DOMAIN}/"

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": TEST_UNIVERSE_DOMAIN})
    @mock.patch("google.genai.Client", autospec=True)
    def test_get_genai_client_with_api_key_ignores_universe(self, mock_client):
        """The Gemini Developer API has no universes; the API-key client must not get a Vertex AI base URL."""
        self.hook.get_genai_client()

        mock_client.assert_called_once_with(api_key=TEST_API_KEY, vertexai=False)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_get_batch_job(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.get_batch_job(job_name=TEST_JOB_NAME)

        client_mock.batches.get.assert_called_once_with(name=TEST_JOB_NAME)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_list_batch_jobs(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.list_batch_jobs(list_batch_jobs_config=TEST_LIST_BATCH_JOBS_CONFIG)

        client_mock.batches.list.assert_called_once_with(config=TEST_LIST_BATCH_JOBS_CONFIG)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_create_batch_job(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.create_batch_job(
            model=TEST_MODEL,
            source=TEST_BATCH_JOB_SOURCE_INLINE,
            create_batch_job_config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

        client_mock.batches.create.assert_called_once_with(
            model=TEST_MODEL, src=TEST_BATCH_JOB_SOURCE_INLINE, config=TEST_CREATE_BATCH_JOB_CONFIG
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_delete_batch_job(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.delete_batch_job(job_name=TEST_JOB_NAME)

        client_mock.batches.delete.assert_called_once_with(name=TEST_JOB_NAME)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_cancel_batch_job(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.cancel_batch_job(job_name=TEST_JOB_NAME)

        client_mock.batches.cancel.assert_called_once_with(name=TEST_JOB_NAME)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_create_embeddings_with_inline_source(self, mock_get_client):
        """Test create_embeddings when source is a dict (inline)."""
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        self.hook.create_embeddings(
            model=TEST_MODEL,
            source=TEST_EMBEDDINGS_JOB_SOURCE_INLINE,
            create_embeddings_config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

        client_mock.batches.create_embeddings.assert_called_once_with(
            model=TEST_MODEL,
            src={"inlined_requests": TEST_EMBEDDINGS_JOB_SOURCE_INLINE},
            config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_create_embeddings_with_file_source(self, mock_get_client):
        """Test create_embeddings when source is a string (file name)."""
        client_mock = mock_get_client.return_value
        client_mock.batches = mock.Mock()

        # Test with str (File name)
        source_file = "/bucket/file.jsonl"
        self.hook.create_embeddings(
            model=TEST_MODEL, source=source_file, create_embeddings_config=TEST_CREATE_BATCH_JOB_CONFIG
        )

        client_mock.batches.create_embeddings.assert_called_once_with(
            model=TEST_MODEL, src={"file_name": source_file}, config=TEST_CREATE_BATCH_JOB_CONFIG
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_upload_file_with_provided_config(self, mock_get_client):
        """Test upload_file when explicit config is provided."""
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        self.hook.upload_file(path_to_file=TEST_LOCAL_FILE_PATH, upload_file_config=TEST_UPLOAD_FILE_CONFIG)

        client_mock.files.upload.assert_called_once_with(
            file=TEST_LOCAL_FILE_PATH, config=TEST_UPLOAD_FILE_CONFIG
        )

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_upload_file_default_config_generation(self, mock_get_client):
        """Test that upload_file generates correct config from filename if config is None."""
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        # Path: /tmp/data/test_file.json -> name: test_file, type: json
        self.hook.upload_file(path_to_file=TEST_LOCAL_FILE_PATH, upload_file_config=None)

        expected_config = {"display_name": "test_file", "mime_type": "json"}

        client_mock.files.upload.assert_called_once_with(file=TEST_LOCAL_FILE_PATH, config=expected_config)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_get_file(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        self.hook.get_file(file_name=TEST_FILE_NAME)

        client_mock.files.get.assert_called_once_with(name=TEST_FILE_NAME)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_download_file(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        self.hook.download_file(file_name=TEST_FILE_NAME)

        client_mock.files.download.assert_called_once_with(file=TEST_FILE_NAME)

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_list_files(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        self.hook.list_files()

        client_mock.files.list.assert_called_once()

    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIHook.get_genai_client"))
    def test_delete_file(self, mock_get_client):
        client_mock = mock_get_client.return_value
        client_mock.files = mock.Mock()

        self.hook.delete_file(file_name=TEST_FILE_NAME)

        client_mock.files.delete.assert_called_once_with(name=TEST_FILE_NAME)


def mock_init(*args, **kwargs):
    pass


class TestGenAIGeminiAPIAsyncHook:
    def setup_method(self, method):
        with mock.patch(BASE_STRING.format("GoogleBaseAsyncHook.__init__"), new=mock_init):
            self.hook = GenAIGeminiAPIAsyncHook(gemini_api_key=TEST_API_KEY)

    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": "googleapis.com"})
    @pytest.mark.asyncio
    @mock.patch("google.genai.Client")
    async def test_get_async_client_with_vertexai(self, mock_client):
        mock_credentials = mock.Mock()
        mock_sync_hook = mock.Mock()
        mock_sync_hook.get_credentials.return_value = mock_credentials
        self.hook.use_vertex_ai = True
        self.hook.project_id = GCP_PROJECT
        self.hook.location = "eu"
        self.hook.get_sync_hook = AsyncMock(return_value=mock_sync_hook)

        await self.hook.get_async_client()

        mock_client.assert_called_once_with(
            vertexai=True,
            project=GCP_PROJECT,
            location="eu",
            credentials=mock_credentials,
            http_options=None,
        )

    @pytest.mark.asyncio
    @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_UNIVERSE_DOMAIN": TEST_UNIVERSE_DOMAIN})
    @mock.patch.object(GenAIGeminiAPIAsyncHook, "get_sync_hook", autospec=True)
    @mock.patch("google.genai.Client", autospec=True)
    async def test_get_async_client_with_vertexai_in_non_default_universe(
        self, mock_client, mock_get_sync_hook
    ):
        mock_get_sync_hook.return_value = mock.create_autospec(GenAIGeminiAPIHook, instance=True)
        self.hook.use_vertex_ai = True
        self.hook.project_id = GCP_PROJECT
        self.hook.location = GCP_LOCATION

        await self.hook.get_async_client()

        http_options = mock_client.call_args.kwargs["http_options"]
        assert http_options.base_url == f"https://{GCP_LOCATION}-aiplatform.{TEST_UNIVERSE_DOMAIN}/"

    @pytest.mark.asyncio
    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIAsyncHook.get_async_client"))
    async def test_get_job(self, mock_client):
        mock_async_client = AsyncMock()
        mock_client.return_value = mock_async_client

        await self.hook.get_batch_job(
            job_name=TEST_JOB_NAME,
        )

        mock_client.assert_called_once()
        mock_async_client.batches.get.assert_called_once_with(
            name=TEST_JOB_NAME,
        )

    @pytest.mark.asyncio
    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIAsyncHook.get_async_client"))
    async def test_create_batch_job(self, mock_client):
        mock_async_client = AsyncMock()
        mock_client.return_value = mock_async_client

        await self.hook.create_batch_job(
            model=TEST_MODEL,
            source=TEST_BATCH_JOB_SOURCE_INLINE,
            create_batch_job_config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

        mock_client.assert_called_once()
        mock_async_client.batches.create.assert_called_once_with(
            model=TEST_MODEL,
            src=TEST_BATCH_JOB_SOURCE_INLINE,
            config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

    @pytest.mark.asyncio
    @mock.patch(GENERATIVE_MODEL_STRING.format("GenAIGeminiAPIAsyncHook.get_async_client"))
    async def test_create_embeddings_job(self, mock_client):
        mock_async_client = AsyncMock()
        mock_client.return_value = mock_async_client

        await self.hook.create_embeddings_batch_job(
            model=TEST_MODEL,
            source=TEST_EMBEDDINGS_JOB_SOURCE_INLINE,
            create_embeddings_config=TEST_CREATE_BATCH_JOB_CONFIG,
        )

        mock_client.assert_called_once()
        mock_async_client.batches.create_embeddings.assert_called_once_with(
            model=TEST_MODEL,
            src={"inlined_requests": TEST_EMBEDDINGS_JOB_SOURCE_INLINE},
            config=TEST_CREATE_BATCH_JOB_CONFIG,
        )
