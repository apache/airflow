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
from botocore.client import ClientMeta
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.glue import GlueDataQualityHook, GlueJobHook
from airflow.providers.amazon.aws.hooks.glue_catalog import GlueCatalogHook
from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.triggers.glue import (
    GlueCatalogPartitionTrigger,
    GlueDataQualityRuleRecommendationRunCompleteTrigger,
    GlueDataQualityRuleSetEvaluationRunCompleteTrigger,
    GlueJobCompleteTrigger,
)
from airflow.triggers.base import TriggerEvent

from unit.amazon.aws.utils.boto_specs import get_client_class
from unit.amazon.aws.utils.test_waiter import assert_expected_waiter_type

BASE_TRIGGER_CLASSPATH = "airflow.providers.amazon.aws.triggers.glue."


class TestGlueJobTrigger:
    @pytest.mark.asyncio
    @mock.patch.object(GlueJobHook, "get_waiter", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_wait_job(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="JobRunId",
            verbose=False,
            aws_conn_id="aws_conn_id",
            waiter_max_attempts=3,
            waiter_delay=10,
        )
        generator = trigger.run()
        event = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, "job_complete")
        mock_get_waiter.return_value.wait.assert_called_once()
        assert event.payload["status"] == "success"
        assert event.payload["run_id"] == "JobRunId"

    @pytest.mark.asyncio
    @mock.patch.object(GlueJobHook, "get_waiter", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_wait_job_failed(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        from botocore.exceptions import WaiterError

        mock_get_waiter.return_value.wait = AsyncMock(
            spec=["__call__"],
            side_effect=WaiterError(
                name="job_complete",
                reason="Waiter encountered a terminal failure state",
                last_response={"JobRun": {"JobRunState": "FAILED"}},
            ),
        )

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="JobRunId",
            verbose=False,
            aws_conn_id="aws_conn_id",
            waiter_max_attempts=3,
            waiter_delay=10,
        )
        generator = trigger.run()
        event = await generator.asend(None)

        assert_expected_waiter_type(mock_get_waiter, "job_complete")
        assert event.payload["status"] == "error"
        assert "message" in event.payload
        assert event.payload["run_id"] == "JobRunId"

    def test_serialization(self):
        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="JobRunId",
            verbose=False,
            aws_conn_id="aws_conn_id",
            waiter_max_attempts=3,
            waiter_delay=10,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.glue.GlueJobCompleteTrigger"
        assert kwargs == {
            "job_name": "job_name",
            "run_id": "JobRunId",
            "verbose": False,
            "stop_job_run_on_kill": False,
            "aws_conn_id": "aws_conn_id",
            "waiter_max_attempts": 3,
            "waiter_delay": 10,
        }

    def test_serialization_verbose(self):
        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="JobRunId",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_max_attempts=3,
            waiter_delay=10,
        )
        classpath, kwargs = trigger.serialize()
        assert kwargs["verbose"] is True

    @pytest.mark.asyncio
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_verbose_run_success(self, mock_glue_conn, mock_logs_conn):
        """When verbose=True, the trigger polls job state and fetches CloudWatch logs."""
        glue_client = mock.MagicMock(spec=get_client_class("glue"))
        glue_client.get_job_run = AsyncMock(
            spec=["__call__"],
            side_effect=[
                # First call: log group metadata
                {"JobRun": {"JobRunState": "RUNNING", "LogGroupName": "/aws-glue/python-jobs"}},
                # Second call: state check at top of iteration 1 (RUNNING)
                {"JobRun": {"JobRunState": "RUNNING", "LogGroupName": "/aws-glue/python-jobs"}},
                # Third call: state check at top of iteration 2 (SUCCEEDED)
                {"JobRun": {"JobRunState": "SUCCEEDED", "LogGroupName": "/aws-glue/python-jobs"}},
            ],
        )
        mock_glue_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=glue_client)
        mock_glue_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"],
            return_value={
                "events": [{"timestamp": 1234, "message": "Processing step 1\n"}],
                "nextForwardToken": "token_1",
            },
        )
        mock_logs_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=logs_client)
        mock_logs_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        generator = trigger.run()
        event = await generator.asend(None)

        assert event.payload["status"] == "success"
        assert event.payload["run_id"] == "jr_123"
        # Logs client was called for both output and error streams
        assert logs_client.get_log_events.call_count >= 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("job_run_state", ["FAILED", "TIMEOUT", "STOPPED", "ERROR", "EXPIRED"])
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_verbose_run_failure_states(self, mock_glue_conn, mock_logs_conn, job_run_state):
        """When verbose=True and the run ends in a failure state, the trigger yields an error event."""
        glue_client = mock.MagicMock(spec=get_client_class("glue"))
        glue_client.get_job_run = AsyncMock(
            spec=["__call__"],
            return_value={"JobRun": {"JobRunState": job_run_state, "LogGroupName": "/aws-glue/python-jobs"}},
        )
        mock_glue_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=glue_client)
        mock_glue_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"], return_value={"events": [], "nextForwardToken": "token_1"}
        )
        mock_logs_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=logs_client)
        mock_logs_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        generator = trigger.run()
        event = await generator.asend(None)
        assert event.payload["status"] == "error"
        assert job_run_state in event.payload["message"]
        assert event.payload["run_id"] == "jr_123"

    @pytest.mark.asyncio
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_verbose_run_max_attempts(self, mock_glue_conn, mock_logs_conn):
        """When verbose=True and the job stays RUNNING past max attempts, yields an error event."""
        glue_client = mock.MagicMock(spec=get_client_class("glue"))
        glue_client.get_job_run = AsyncMock(
            spec=["__call__"],
            return_value={"JobRun": {"JobRunState": "RUNNING", "LogGroupName": "/aws-glue/python-jobs"}},
        )
        mock_glue_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=glue_client)
        mock_glue_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"], return_value={"events": [], "nextForwardToken": "token_1"}
        )
        mock_logs_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=logs_client)
        mock_logs_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=2,
        )
        generator = trigger.run()
        event = await generator.asend(None)
        assert event.payload["status"] == "error"
        assert "max attempts" in event.payload["message"]
        assert event.payload["run_id"] == "jr_123"

    @pytest.mark.asyncio
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_verbose_run_cloudwatch_client_error(self, mock_glue_conn, mock_logs_conn):
        """When verbose=True and CloudWatch returns an unexpected ClientError, yields error event."""
        glue_client = mock.MagicMock(spec=get_client_class("glue"))
        glue_client.get_job_run = AsyncMock(
            spec=["__call__"],
            return_value={"JobRun": {"JobRunState": "RUNNING", "LogGroupName": "/aws-glue/python-jobs"}},
        )
        mock_glue_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=glue_client)
        mock_glue_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"],
            side_effect=ClientError(
                {"Error": {"Code": "AccessDeniedException", "Message": "not authorized"}},
                "GetLogEvents",
            ),
        )
        mock_logs_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=logs_client)
        mock_logs_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        generator = trigger.run()
        event = await generator.asend(None)
        assert event.payload["status"] == "error"
        assert "Failed to fetch logs" in event.payload["message"]
        assert "AccessDeniedException" in event.payload["message"]
        assert event.payload["run_id"] == "jr_123"

    @pytest.mark.asyncio
    async def test_forward_logs_resource_not_found(self):
        """_forward_logs handles ResourceNotFoundException gracefully and uses resolved region in URL."""
        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"],
            side_effect=ClientError(
                {"Error": {"Code": "ResourceNotFoundException", "Message": "not found"}},
                "GetLogEvents",
            ),
        )
        logs_client.meta = mock.MagicMock(spec=ClientMeta, region_name="eu-west-1")

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            region_name=None,
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        with mock.patch.object(trigger.log, "warning", autospec=True) as mock_log_warning:
            result = await trigger._forward_logs(logs_client, "/aws-glue/python-jobs/output", "jr_123", None)
        assert result is None
        # Verify the URL uses the resolved region from the client, not self.region_name (which is None)
        url_arg = mock_log_warning.call_args[0][1]
        assert "eu-west-1" in url_arg

    @pytest.mark.asyncio
    async def test_forward_logs_pagination(self):
        """_forward_logs follows nextForwardToken and formats logs like the sync path."""
        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"],
            side_effect=[
                {
                    "events": [{"timestamp": 1, "message": "line 1\n"}],
                    "nextForwardToken": "token_2",
                },
                {
                    "events": [{"timestamp": 2, "message": "line 2\n"}],
                    "nextForwardToken": "token_3",
                },
                {
                    "events": [],
                    "nextForwardToken": "token_3",
                },
            ],
        )

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        with mock.patch.object(trigger.log, "info", autospec=True) as mock_log_info:
            result = await trigger._forward_logs(logs_client, "/aws-glue/python-jobs/output", "jr_123", None)
        assert result == "token_3"
        assert logs_client.get_log_events.call_count == 3
        # Verify log format matches sync path: "Glue Job Run <log_group> Logs:" with tab-indented lines
        log_output = mock_log_info.call_args[0][0]
        assert "Glue Job Run /aws-glue/python-jobs/output Logs:" in log_output
        assert "\tline 1" in log_output
        assert "\tline 2" in log_output

    @pytest.mark.asyncio
    async def test_forward_logs_no_new_events(self):
        """_forward_logs logs 'No new log' when there are no events, matching sync path."""
        logs_client = mock.MagicMock(spec=get_client_class("logs"))
        logs_client.get_log_events = AsyncMock(
            spec=["__call__"], return_value={"events": [], "nextForwardToken": "token_1"}
        )

        trigger = GlueJobCompleteTrigger(
            job_name="job_name",
            run_id="jr_123",
            verbose=True,
            aws_conn_id="aws_conn_id",
            waiter_delay=0,
            waiter_max_attempts=5,
        )
        with mock.patch.object(trigger.log, "info", autospec=True) as mock_log_info:
            result = await trigger._forward_logs(logs_client, "/aws-glue/python-jobs/output", "jr_123", None)
        assert result == "token_1"
        log_output = mock_log_info.call_args[0][0]
        assert "No new log from the Glue Job in /aws-glue/python-jobs/output" in log_output

    def test_serialization_includes_stop_job_run_on_kill(self):
        trigger = GlueJobCompleteTrigger(job_name="job_name", run_id="JobRunId", stop_job_run_on_kill=True)
        _, kwargs = trigger.serialize()
        assert kwargs["stop_job_run_on_kill"] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("response", "expect_error_log"),
        [
            (
                {"SuccessfulSubmissions": [{"JobName": "job_name", "JobRunId": "JobRunId"}], "Errors": []},
                False,
            ),
            (
                {"SuccessfulSubmissions": [], "Errors": [{"JobName": "job_name", "JobRunId": "JobRunId"}]},
                True,
            ),
        ],
    )
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_on_kill_stops_job_run_when_enabled(self, mock_glue_conn, response, expect_error_log):
        glue_client = mock.MagicMock(spec=get_client_class("glue"))
        glue_client.batch_stop_job_run = AsyncMock(spec=["__call__"], return_value=response)
        mock_glue_conn.return_value.__aenter__ = AsyncMock(spec=["__call__"], return_value=glue_client)
        mock_glue_conn.return_value.__aexit__ = AsyncMock(spec=["__call__"], return_value=False)
        trigger = GlueJobCompleteTrigger(job_name="job_name", run_id="JobRunId", stop_job_run_on_kill=True)

        with mock.patch.object(trigger.log, "error", autospec=True) as mock_log_error:
            await trigger.on_kill()

        glue_client.batch_stop_job_run.assert_awaited_once_with(JobName="job_name", JobRunIds=["JobRunId"])
        assert mock_log_error.called is expect_error_log

    @pytest.mark.asyncio
    @mock.patch.object(GlueJobHook, "get_async_conn", autospec=True)
    async def test_on_kill_does_not_stop_when_disabled(self, mock_glue_conn):
        trigger = GlueJobCompleteTrigger(job_name="job_name", run_id="JobRunId", stop_job_run_on_kill=False)
        await trigger.on_kill()
        mock_glue_conn.assert_not_called()


class TestGlueCatalogPartitionSensorTrigger:
    @pytest.mark.asyncio
    @mock.patch.object(GlueCatalogHook, "async_get_partitions", autospec=True)
    async def test_poke(self, mock_async_get_partitions):
        mock_async_get_partitions.return_value = {("2015-01-01",)}
        trigger = GlueCatalogPartitionTrigger(
            database_name="my_database",
            table_name="my_table",
            expression="my_expression",
            aws_conn_id="my_conn_id",
        )
        response = await trigger.poke(client=mock.sentinel.client)

        assert response is True

    def test_serialization(self):
        trigger = GlueCatalogPartitionTrigger(
            database_name="test_database",
            table_name="test_table",
            expression="id=12",
            aws_conn_id="fake_conn_id",
            region_name="eu-west-2",
            verify=True,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.glue.GlueCatalogPartitionTrigger"
        assert kwargs == {
            "database_name": "test_database",
            "table_name": "test_table",
            "expression": "id=12",
            "waiter_delay": 60,
            "aws_conn_id": "fake_conn_id",
            "region_name": "eu-west-2",
            "verify": True,
            "botocore_config": None,
        }


class TestGlueDataQualityEvaluationRunCompletedTrigger:
    EXPECTED_WAITER_NAME = "data_quality_ruleset_evaluation_run_complete"
    RUN_ID = "1234567890abc"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = GlueDataQualityRuleSetEvaluationRunCompleteTrigger(evaluation_run_id=self.RUN_ID)
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "GlueDataQualityRuleSetEvaluationRunCompleteTrigger"
        assert kwargs.get("evaluation_run_id") == self.RUN_ID

    @pytest.mark.asyncio
    @mock.patch.object(GlueDataQualityHook, "get_waiter", autospec=True)
    @mock.patch.object(GlueDataQualityHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = GlueDataQualityRuleSetEvaluationRunCompleteTrigger(evaluation_run_id=self.RUN_ID)

        generator = trigger.run()
        response = await generator.asend(None)

        assert response == TriggerEvent({"status": "success", "evaluation_run_id": self.RUN_ID})
        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        mock_get_waiter.return_value.wait.assert_called_once()


class TestGlueDataQualityRuleRecommendationRunCompleteTrigger:
    EXPECTED_WAITER_NAME = "data_quality_rule_recommendation_run_complete"
    RUN_ID = "1234567890abc"

    def test_serialization(self):
        """Assert that arguments and classpath are correctly serialized."""
        trigger = GlueDataQualityRuleRecommendationRunCompleteTrigger(recommendation_run_id=self.RUN_ID)
        classpath, kwargs = trigger.serialize()
        assert classpath == BASE_TRIGGER_CLASSPATH + "GlueDataQualityRuleRecommendationRunCompleteTrigger"
        assert kwargs.get("recommendation_run_id") == self.RUN_ID

    @pytest.mark.asyncio
    @mock.patch.object(GlueDataQualityHook, "get_waiter", autospec=True)
    @mock.patch.object(GlueDataQualityHook, "get_async_conn", autospec=True)
    async def test_run_success(self, mock_async_conn, mock_get_waiter):
        mock_async_conn.return_value.__aenter__.return_value = mock.sentinel.client
        mock_get_waiter.return_value.wait = AsyncMock(spec=["__call__"])
        trigger = GlueDataQualityRuleRecommendationRunCompleteTrigger(recommendation_run_id=self.RUN_ID)

        generator = trigger.run()
        response = await generator.asend(None)

        assert response == TriggerEvent({"status": "success", "recommendation_run_id": self.RUN_ID})
        assert_expected_waiter_type(mock_get_waiter, self.EXPECTED_WAITER_NAME)
        mock_get_waiter.return_value.wait.assert_called_once()
