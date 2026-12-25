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
from unittest.mock import AsyncMock

import pytest
from botocore.exceptions import WaiterError

from airflow.providers.amazon.aws.hooks.bedrock import (
    BedrockAgentCoreControlHook,
    BedrockAgentHook,
    BedrockHook,
)
from airflow.providers.amazon.aws.triggers.bedrock import (
    BedrockAgentRuntimeDeletedTrigger,
    BedrockAgentRuntimeReadyTrigger,
    BedrockBatchInferenceCompletedTrigger,
    BedrockBatchInferenceScheduledTrigger,
    BedrockCustomizeModelCompletedTrigger,
    BedrockIngestionJobTrigger,
    BedrockKnowledgeBaseActiveTrigger,
    BedrockProvisionModelThroughputCompletedTrigger,
)
from airflow.triggers.base import TriggerEvent

from unit.amazon.aws.utils.test_waiter import assert_expected_waiter_type

BASE_TRIGGER_CLASSPATH = "airflow.providers.amazon.aws.triggers.bedrock."
FAILURE_REASON = "Access denied when calling Bedrock. Check your request permissions and retry."


class TestBaseBedrockTrigger:
    EXPECTED_WAITER_NAME: str | None = None

    def test_setup(self):
        # Ensure that all subclasses have an expected waiter name set.
        if self.__class__.__name__ != "TestBaseBedrockTrigger":
            assert isinstance(self.EXPECTED_WAITER_NAME, str)


class TestBedrockCustomizeModelCompletedTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "model_customization_job_complete"
    JOB_NAME = "test_job"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockCustomizeModelCompletedTrigger(job_name=self.JOB_NAME)
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockCustomizeModelCompletedTrigger"
        assert kwargs.get("job_name") == self.JOB_NAME

    @pytest.mark.asyncio
    @mock.patch.object(BedrockHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockCustomizeModelCompletedTrigger(job_name=self.JOB_NAME)

        generator = trigger.run()
        response = await generator.asend(None)

        assert response == TriggerEvent({"status": "success", "job_name": self.JOB_NAME})
        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        mock_get_waiter.return_value.wait.assert_called_once()


class TestBedrockProvisionModelThroughputCompletedTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "provisioned_model_throughput_complete"
    PROVISIONED_MODEL_ID = "provisioned_model_id"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockProvisionModelThroughputCompletedTrigger(
            provisioned_model_id=self.PROVISIONED_MODEL_ID
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockProvisionModelThroughputCompletedTrigger"
        assert kwargs.get("provisioned_model_id") == self.PROVISIONED_MODEL_ID

    @pytest.mark.asyncio
    @mock.patch.object(BedrockHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockProvisionModelThroughputCompletedTrigger(
            provisioned_model_id=self.PROVISIONED_MODEL_ID
        )

        generator = trigger.run()
        response = await generator.asend(None)

        assert response == TriggerEvent(
            {"status": "success", "provisioned_model_id": self.PROVISIONED_MODEL_ID}
        )
        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        mock_get_waiter.return_value.wait.assert_called_once()


class TestBedrockKnowledgeBaseActiveTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "knowledge_base_active"
    KNOWLEDGE_BASE_NAME = "test_kb"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockKnowledgeBaseActiveTrigger(knowledge_base_id=self.KNOWLEDGE_BASE_NAME)
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockKnowledgeBaseActiveTrigger"
        assert kwargs.get("knowledge_base_id") == self.KNOWLEDGE_BASE_NAME

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockKnowledgeBaseActiveTrigger(knowledge_base_id=self.KNOWLEDGE_BASE_NAME)

        generator = trigger.run()
        response = await generator.asend(None)

        assert response == TriggerEvent({"status": "success", "knowledge_base_id": self.KNOWLEDGE_BASE_NAME})
        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        mock_get_waiter.return_value.wait.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentHook, "get_async_conn", autospec=True)
    async def test_run_failure_message_includes_status(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(
            spec=["__call__"],
            side_effect=WaiterError(
                name=self.EXPECTED_WAITER_NAME,
                reason='Waiter encountered a terminal failure state: For expression "knowledgeBase.status"',
                last_response={
                    "knowledgeBase": {
                        "knowledgeBaseId": self.KNOWLEDGE_BASE_NAME,
                        "status": "FAILED",
                        "failureReasons": [FAILURE_REASON],
                    }
                },
            ),
        )
        trigger = BedrockKnowledgeBaseActiveTrigger(knowledge_base_id=self.KNOWLEDGE_BASE_NAME)

        response = await trigger.run().asend(None)

        assert response.payload["status"] == "error"
        assert (
            response.payload["message"].splitlines()[0]
            == f"Bedrock Knowledge Base creation failed.: FAILED - ['{FAILURE_REASON}']"
        )


class TestBedrockIngestionJobTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "ingestion_job_complete"

    KNOWLEDGE_BASE_ID = "test_kb"
    DATA_SOURCE_ID = "test_ds"
    INGESTION_JOB_ID = "test_ingestion_job"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockIngestionJobTrigger(
            knowledge_base_id=self.KNOWLEDGE_BASE_ID,
            data_source_id=self.DATA_SOURCE_ID,
            ingestion_job_id=self.INGESTION_JOB_ID,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockIngestionJobTrigger"
        assert kwargs.get("knowledge_base_id") == self.KNOWLEDGE_BASE_ID
        assert kwargs.get("data_source_id") == self.DATA_SOURCE_ID
        assert kwargs.get("ingestion_job_id") == self.INGESTION_JOB_ID

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockIngestionJobTrigger(
            knowledge_base_id=self.KNOWLEDGE_BASE_ID,
            data_source_id=self.DATA_SOURCE_ID,
            ingestion_job_id=self.INGESTION_JOB_ID,
        )

        generator = trigger.run()
        response = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        assert response == TriggerEvent({"status": "success", "ingestion_job_id": self.INGESTION_JOB_ID})
        mock_get_waiter.return_value.wait.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentHook, "get_async_conn", autospec=True)
    async def test_run_failure_message_includes_status(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(
            spec=["__call__"],
            side_effect=WaiterError(
                name=self.EXPECTED_WAITER_NAME,
                reason='Waiter encountered a terminal failure state: For expression "ingestionJob.status"',
                last_response={
                    "ingestionJob": {
                        "ingestionJobId": self.INGESTION_JOB_ID,
                        "status": "FAILED",
                        "failureReasons": [FAILURE_REASON],
                    }
                },
            ),
        )
        trigger = BedrockIngestionJobTrigger(
            knowledge_base_id=self.KNOWLEDGE_BASE_ID,
            data_source_id=self.DATA_SOURCE_ID,
            ingestion_job_id=self.INGESTION_JOB_ID,
        )

        response = await trigger.run().asend(None)

        assert response.payload["status"] == "error"
        assert (
            response.payload["message"].splitlines()[0]
            == f"Bedrock ingestion job creation failed.: FAILED - ['{FAILURE_REASON}']"
        )


class TestBedrockAgentRuntimeReadyTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "agent_runtime_ready"

    AGENT_RUNTIME_ID = "runtime_id"
    AGENT_RUNTIME_VERSION = "1"
    AGENT_RUNTIME_ARN = "runtime_arn"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockAgentRuntimeReadyTrigger(
            agent_runtime_id=self.AGENT_RUNTIME_ID,
            agent_runtime_version=self.AGENT_RUNTIME_VERSION,
            agent_runtime_arn=self.AGENT_RUNTIME_ARN,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockAgentRuntimeReadyTrigger"
        assert kwargs.get("agent_runtime_id") == self.AGENT_RUNTIME_ID
        assert kwargs.get("agent_runtime_version") == self.AGENT_RUNTIME_VERSION
        assert kwargs.get("agent_runtime_arn") == self.AGENT_RUNTIME_ARN

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentCoreControlHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentCoreControlHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockAgentRuntimeReadyTrigger(
            agent_runtime_id=self.AGENT_RUNTIME_ID,
            agent_runtime_version=self.AGENT_RUNTIME_VERSION,
            agent_runtime_arn=self.AGENT_RUNTIME_ARN,
        )

        generator = trigger.run()
        response = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        assert response == TriggerEvent({"status": "success", "agent_runtime_arn": self.AGENT_RUNTIME_ARN})
        mock_get_waiter.return_value.wait.assert_called_once()


class TestBedrockAgentRuntimeDeletedTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "agent_runtime_deleted"

    AGENT_RUNTIME_ID = "runtime_id"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockAgentRuntimeDeletedTrigger(agent_runtime_id=self.AGENT_RUNTIME_ID)
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockAgentRuntimeDeletedTrigger"
        assert kwargs.get("agent_runtime_id") == self.AGENT_RUNTIME_ID

    @pytest.mark.asyncio
    @mock.patch.object(BedrockAgentCoreControlHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockAgentCoreControlHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockAgentRuntimeDeletedTrigger(agent_runtime_id=self.AGENT_RUNTIME_ID)

        generator = trigger.run()
        response = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        assert response == TriggerEvent({"status": "success", "agent_runtime_id": self.AGENT_RUNTIME_ID})
        mock_get_waiter.return_value.wait.assert_called_once()


class TestBedrockBatchInferenceCompletedTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "batch_inference_complete"

    JOB_ARN = "job_arn"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockBatchInferenceCompletedTrigger(job_arn=self.JOB_ARN)

        classpath, kwargs = trigger.serialize()

        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockBatchInferenceCompletedTrigger"
        assert kwargs.get("job_arn") == self.JOB_ARN

    @pytest.mark.asyncio
    @mock.patch.object(BedrockHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockBatchInferenceCompletedTrigger(job_arn=self.JOB_ARN)

        generator = trigger.run()
        response = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        assert response == TriggerEvent({"status": "success", "job_arn": self.JOB_ARN})
        mock_get_waiter.return_value.wait.assert_called_once()


class TestBedrockBatchInferenceScheduledTrigger(TestBaseBedrockTrigger):
    EXPECTED_WAITER_NAME = "batch_inference_scheduled"

    JOB_ARN = "job_arn"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = BedrockBatchInferenceScheduledTrigger(job_arn=self.JOB_ARN)

        classpath, kwargs = trigger.serialize()

        assert classpath == BASE_TRIGGER_CLASSPATH + "BedrockBatchInferenceScheduledTrigger"
        assert kwargs.get("job_arn") == self.JOB_ARN

    @pytest.mark.asyncio
    @mock.patch.object(BedrockHook, "get_waiter", autospec=True)
    @mock.patch.object(BedrockHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = BedrockBatchInferenceScheduledTrigger(job_arn=self.JOB_ARN)

        generator = trigger.run()
        response = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        assert response == TriggerEvent({"status": "success", "job_arn": self.JOB_ARN})
        mock_get_waiter.return_value.wait.assert_called_once()
