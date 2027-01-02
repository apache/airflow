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

import logging
from unittest import mock
from unittest.mock import ANY, patch

import botocore.client
import pytest

from airflow.providers.amazon.aws.hooks.batch_client import BatchClientHook
from airflow.providers.amazon.aws.hooks.batch_waiters import BatchWaitersHook
from airflow.providers.amazon.aws.operators.batch import BatchCreateComputeEnvironmentOperator, BatchOperator

# Use dummy AWS credentials
from airflow.providers.amazon.aws.triggers.batch import (
    BatchCreateComputeEnvironmentTrigger,
    BatchJobTrigger,
)
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred

from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS
from unit.amazon.aws.utils.boto_specs import get_client_class
from unit.amazon.aws.utils.test_deferral import expect_deferral_warning
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

AWS_REGION = "eu-west-1"
AWS_ACCESS_KEY_ID = "airflow_dummy_key"
AWS_SECRET_ACCESS_KEY = "airflow_dummy_secret"

JOB_NAME = "51455483-c62c-48ac-9b88-53a6a725baa3"
JOB_ID = "8ba9d676-4108-4474-9dca-8bbac1da9b19"

RESPONSE_WITHOUT_FAILURES = {
    "jobName": JOB_NAME,
    "jobId": JOB_ID,
}


class TestBatchOperator:
    MAX_RETRIES = 2
    STATUS_RETRIES = 3

    @mock.patch.dict("os.environ", AWS_DEFAULT_REGION=AWS_REGION)
    @mock.patch.dict("os.environ", AWS_ACCESS_KEY_ID=AWS_ACCESS_KEY_ID)
    @mock.patch.dict("os.environ", AWS_SECRET_ACCESS_KEY=AWS_SECRET_ACCESS_KEY)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def setup_method(self, _, get_client_type_mock):
        self.get_client_type_mock = get_client_type_mock
        self.batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            max_retries=self.MAX_RETRIES,
            status_retries=self.STATUS_RETRIES,
            parameters=None,
            retry_strategy={"attempts": 1},
            container_overrides={},
            array_properties=None,
            aws_conn_id="airflow_test",
            region_name="eu-west-1",
            tags={},
            submit_job_timeout=3600,
        )
        self.client_mock = self.get_client_type_mock.return_value
        # We're mocking all actual AWS calls and don't need a connection. This
        # avoids an Airflow warning about connection cannot be found.
        self.batch.hook.get_connection = lambda _: None
        assert self.batch.hook.client == self.client_mock  # setup client property

        # don't pause in unit tests
        self.batch.hook.delay = mock.create_autospec(BatchClientHook.delay, return_value=None)
        self.batch.hook.exponential_delay = mock.create_autospec(
            BatchClientHook.exponential_delay, return_value=0
        )

        # Assign a job ID for most tests, so they don't depend on a job submission.
        assert self.batch.job_id is None
        self.batch.job_id = JOB_ID

        self.mock_context = {"ti": mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})}

    @patch("airflow.providers.amazon.aws.operators.batch.AwsTaskLogFetcher", autospec=True)
    @patch.object(BatchClientHook, "get_job_awslogs_info", autospec=True)
    def test_get_batch_log_fetcher_uses_operator_aws_configuration(
        self, mock_get_job_awslogs_info, log_fetcher_mock
    ):
        mock_get_job_awslogs_info.return_value = {
            "awslogs_region": "us-east-1",
            "awslogs_group": "/aws/batch/job",
            "awslogs_stream_name": "stream1",
        }
        botocore_config = {"read_timeout": 10}
        batch = BatchOperator(
            task_id="test_log_fetcher_configuration",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            awslogs_enabled=True,
            verify="/path/to/ca-bundle.pem",
            botocore_config=botocore_config,
        )

        batch._get_batch_log_fetcher(JOB_ID)

        passed = log_fetcher_mock.call_args.kwargs
        assert passed["verify"] == "/path/to/ca-bundle.pem"
        assert passed["botocore_config"] == botocore_config

    def test_init(self):
        assert self.batch.job_id == JOB_ID
        assert self.batch.job_name == JOB_NAME
        assert self.batch.job_queue == "queue"
        assert self.batch.job_definition == "hello-world"
        assert self.batch.waiters is None
        assert self.batch.hook.max_retries == self.MAX_RETRIES
        assert self.batch.hook.status_retries == self.STATUS_RETRIES
        assert self.batch.parameters == {}
        assert self.batch.retry_strategy == {"attempts": 1}
        assert self.batch.container_overrides == {}
        assert self.batch.array_properties is None
        assert self.batch.node_overrides is None
        assert self.batch.share_identifier is None
        assert self.batch.scheduling_priority_override is None
        assert self.batch.hook.region_name == "eu-west-1"
        assert self.batch.hook.aws_conn_id == "airflow_test"
        assert self.batch.hook.client == self.client_mock
        assert self.batch.tags == {}
        assert self.batch.wait_for_completion is True
        assert self.batch.submit_job_timeout == 3600

        self.get_client_type_mock.assert_called_once_with(ANY, region_name="eu-west-1")

    def test_init_defaults(self):
        """Test constructor default values"""
        batch_job = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
        )
        assert batch_job.job_id is None
        assert batch_job.job_name == JOB_NAME
        assert batch_job.job_queue == "queue"
        assert batch_job.job_definition == "hello-world"
        assert batch_job.waiters is None
        assert batch_job.hook.max_retries == 4200
        assert batch_job.hook.status_retries == 10
        assert batch_job.parameters == {}
        assert batch_job.retry_strategy is None
        assert batch_job.container_overrides is None
        assert batch_job.array_properties is None
        assert batch_job.ecs_properties_override is None
        assert batch_job.eks_properties_override is None
        assert batch_job.node_overrides is None
        assert batch_job.share_identifier is None
        assert batch_job.scheduling_priority_override is None
        assert batch_job.hook.region_name is None
        assert issubclass(type(batch_job.hook.client), botocore.client.BaseClient)
        assert batch_job.tags == {}
        assert batch_job.wait_for_completion is True
        assert batch_job.submit_job_timeout is None

    def test_template_fields_overrides(self):
        validate_template_fields(self.batch)

    @mock.patch.object(BatchClientHook, "get_job_all_awslogs_info", autospec=True)
    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch.object(BatchClientHook, "wait_for_job", autospec=True)
    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    def test_execute_without_failures(
        self, check_mock, wait_mock, job_description_mock, get_job_all_awslogs_info_mock
    ):
        # JOB_ID is in RESPONSE_WITHOUT_FAILURES
        self.client_mock.submit_job.return_value = RESPONSE_WITHOUT_FAILURES
        self.batch.job_id = None
        self.batch.waiters = None  # use default wait
        get_job_all_awslogs_info_mock.return_value = []
        # Use a real dict so "ti" in context works correctly for link persistence
        context = {"ti": mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})}

        self.batch.execute(context)

        self.client_mock.submit_job.assert_called_once_with(
            jobQueue="queue",
            jobName=JOB_NAME,
            containerOverrides={},
            jobDefinition="hello-world",
            parameters={},
            retryStrategy={"attempts": 1},
            tags={},
            timeout={"attemptDurationSeconds": 3600},
        )

        assert self.batch.job_id == JOB_ID
        wait_mock.assert_called_once_with(ANY, JOB_ID)
        check_mock.assert_called_once_with(ANY, JOB_ID)

        # get_job_description called once in _persist_links
        assert job_description_mock.call_count == 1
        # get_job_all_awslogs_info called once in _persist_cloudwatch_link
        get_job_all_awslogs_info_mock.assert_called_once_with(ANY, JOB_ID)

    def test_execute_with_failures(self):
        self.client_mock.submit_job.side_effect = Exception()

        with pytest.raises(AirflowException):
            self.batch.execute(self.mock_context)

        self.client_mock.submit_job.assert_called_once_with(
            jobQueue="queue",
            jobName=JOB_NAME,
            containerOverrides={},
            jobDefinition="hello-world",
            parameters={},
            retryStrategy={"attempts": 1},
            tags={},
            timeout={"attemptDurationSeconds": 3600},
        )

    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch.object(BatchClientHook, "wait_for_job", autospec=True)
    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    def test_execute_with_ecs_overrides(self, check_mock, wait_mock, job_description_mock):
        self.batch.container_overrides = None
        self.batch.ecs_properties_override = {
            "taskProperties": [
                {
                    "containers": [
                        {
                            "command": [
                                "string",
                            ],
                            "environment": [
                                {"name": "string", "value": "string"},
                            ],
                            "name": "string",
                            "resourceRequirements": [
                                {"value": "string", "type": "'GPU'|'VCPU'|'MEMORY'"},
                            ],
                        },
                    ]
                },
            ]
        }
        self.batch.execute(self.mock_context)

        self.client_mock.submit_job.assert_called_once_with(
            jobQueue="queue",
            jobName=JOB_NAME,
            jobDefinition="hello-world",
            ecsPropertiesOverride={
                "taskProperties": [
                    {
                        "containers": [
                            {
                                "command": [
                                    "string",
                                ],
                                "environment": [
                                    {"name": "string", "value": "string"},
                                ],
                                "name": "string",
                                "resourceRequirements": [
                                    {"value": "string", "type": "'GPU'|'VCPU'|'MEMORY'"},
                                ],
                            },
                        ]
                    },
                ]
            },
            parameters={},
            retryStrategy={"attempts": 1},
            tags={},
            timeout={"attemptDurationSeconds": 3600},
        )

    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch.object(BatchClientHook, "wait_for_job", autospec=True)
    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    def test_execute_with_eks_overrides(self, check_mock, wait_mock, job_description_mock):
        self.batch.container_overrides = None
        self.batch.eks_properties_override = {
            "podProperties": [
                {
                    "containers": [
                        {
                            "image": "string",
                            "command": [
                                "string",
                            ],
                            "args": [
                                "string",
                            ],
                            "env": [
                                {"name": "string", "value": "string"},
                            ],
                            "resources": [{"limits": {"string": "string"}, "requests": {"string": "string"}}],
                        },
                    ],
                    "initContainers": [
                        {
                            "image": "string",
                            "command": [
                                "string",
                            ],
                            "args": [
                                "string",
                            ],
                            "env": [
                                {"name": "string", "value": "string"},
                            ],
                            "resources": [{"limits": {"string": "string"}, "requests": {"string": "string"}}],
                        },
                    ],
                    "metadata": {
                        "labels": {"string": "string"},
                    },
                },
            ]
        }
        self.batch.execute(self.mock_context)

        self.client_mock.submit_job.assert_called_once_with(
            jobQueue="queue",
            jobName=JOB_NAME,
            jobDefinition="hello-world",
            eksPropertiesOverride={
                "podProperties": [
                    {
                        "containers": [
                            {
                                "image": "string",
                                "command": [
                                    "string",
                                ],
                                "args": [
                                    "string",
                                ],
                                "env": [
                                    {"name": "string", "value": "string"},
                                ],
                                "resources": [
                                    {"limits": {"string": "string"}, "requests": {"string": "string"}}
                                ],
                            },
                        ],
                        "initContainers": [
                            {
                                "image": "string",
                                "command": [
                                    "string",
                                ],
                                "args": [
                                    "string",
                                ],
                                "env": [
                                    {"name": "string", "value": "string"},
                                ],
                                "resources": [
                                    {"limits": {"string": "string"}, "requests": {"string": "string"}}
                                ],
                            },
                        ],
                        "metadata": {
                            "labels": {"string": "string"},
                        },
                    },
                ]
            },
            parameters={},
            retryStrategy={"attempts": 1},
            tags={},
            timeout={"attemptDurationSeconds": 3600},
        )

    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    def test_wait_job_complete_using_waiters(self, check_mock):
        mock_waiters = mock.Mock(spec=BatchWaitersHook)
        self.batch.waiters = mock_waiters

        self.client_mock.submit_job.return_value = RESPONSE_WITHOUT_FAILURES
        self.client_mock.describe_jobs.return_value = {
            "jobs": [
                {
                    "jobId": JOB_ID,
                    "status": "SUCCEEDED",
                    "logStreamName": "logStreamName",
                    "container": {"logConfiguration": {}},
                }
            ]
        }
        self.batch.execute(self.mock_context)
        mock_waiters.wait_for_job.assert_called_once_with(JOB_ID)
        check_mock.assert_called_once_with(ANY, JOB_ID)

    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    def test_do_not_wait_job_complete(self, check_mock):
        self.batch.wait_for_completion = False

        self.client_mock.submit_job.return_value = RESPONSE_WITHOUT_FAILURES
        self.batch.execute(self.mock_context)

        check_mock.assert_not_called()

    def test_kill_job(self):
        self.client_mock.terminate_job.return_value = {}
        self.batch.on_kill()
        self.client_mock.terminate_job.assert_called_once_with(jobId=JOB_ID, reason="Task killed by the user")

    @pytest.mark.parametrize(
        "override", ["node_overrides", "ecs_properties_override", "eks_properties_override"]
    )
    @patch(
        "airflow.providers.amazon.aws.hooks.batch_client.BatchClientHook.client",
        spec=get_client_class("batch"),
    )
    def test_override_not_sent_if_not_set(self, client_mock, override):
        """
        check that when setting container override or node override, the other key is not sent
        in the API call (which would create a validation error from boto)
        """
        override_arg = {override: {"a": "a"}}
        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            **override_arg,
            # setting those to bypass code that is not relevant here
            do_xcom_push=False,
            wait_for_completion=False,
        )

        batch.execute({})

        expected_args = {
            "jobQueue": "queue",
            "jobName": JOB_NAME,
            "jobDefinition": "hello-world",
            "parameters": {},
            "tags": {},
        }

        py2api = {
            "overrides": "containerOverrides",
            "node_overrides": "nodeOverrides",
            "ecs_properties_override": "ecsPropertiesOverride",
            "eks_properties_override": "eksPropertiesOverride",
        }

        expected_args[py2api[override]] = {"a": "a"}

        client_mock.submit_job.assert_called_once_with(**expected_args)

    def test_cant_set_old_and_new_override_param(self):
        with pytest.raises((TypeError, AirflowException), match="Invalid arguments were passed"):
            _ = BatchOperator(
                task_id="task",
                job_name=JOB_NAME,
                job_queue="queue",
                job_definition="hello-world",
                # can't set both of those, as one is a replacement for the other
                overrides={"a": "b"},
                container_overrides={"a": "b"},
            )

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_defer_if_deferrable_param_set(self, mock_client, mock_get_job_description, wait_for_completion):
        mock_get_job_description.return_value = {"status": "SUBMITTED"}

        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            do_xcom_push=False,
            deferrable=True,
            wait_for_completion=wait_for_completion,
        )

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as exc,
        ):
            batch.execute(self.mock_context)
        assert isinstance(exc.value.trigger, BatchJobTrigger)

    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_defer_but_failed_due_to_job_id_not_found(self, mock_client):
        """Test that a ValueError is raised if job_id is not set before deferral."""
        mock_client.return_value.submit_job.return_value = {
            "jobName": JOB_NAME,
            "jobId": None,
        }

        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            do_xcom_push=False,
            deferrable=True,
        )
        with pytest.raises(ValueError, match="AWS Batch job - job_id was not found"):
            batch.execute(self.mock_context)

    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_defer_but_success_before_deferred(self, mock_client, mock_get_job_description):
        """Test that an AirflowException is raised if job_id is not set before deferral."""
        mock_client.return_value.submit_job.return_value = RESPONSE_WITHOUT_FAILURES
        mock_get_job_description.return_value = {"status": "SUCCEEDED"}

        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            do_xcom_push=False,
            deferrable=True,
        )
        assert batch.execute(self.mock_context) == JOB_ID

    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_defer_but_fail_before_deferred(self, mock_client, mock_get_job_description):
        """Test that an AirflowException is raised if job_id is not set before deferral."""
        mock_client.return_value.submit_job.return_value = RESPONSE_WITHOUT_FAILURES
        mock_get_job_description.return_value = {"status": "FAILED"}

        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            do_xcom_push=False,
            deferrable=True,
        )
        with pytest.raises(AirflowException) as exc:
            batch.execute(self.mock_context)
        assert f"Error while running job: {JOB_ID} is in FAILED state" in str(exc.value)

    @mock.patch.object(BatchClientHook, "get_job_description", autospec=True)
    @mock.patch.object(BatchClientHook, "wait_for_job", autospec=True)
    @mock.patch.object(BatchClientHook, "check_job_success", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.links.batch.BatchJobQueueLink.persist", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.links.batch.BatchJobDefinitionLink.persist", autospec=True)
    def test_monitor_job_with_logs(
        self, job_definition_persist_mock, job_queue_persist_mock, check_mock, wait_mock, job_description_mock
    ):
        batch = BatchOperator(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            awslogs_enabled=True,
        )

        batch.job_id = JOB_ID

        batch.monitor_job(context=None)

        job_description_mock.assert_called_with(ANY, job_id=JOB_ID)
        job_definition_persist_mock.assert_called_once()
        job_queue_persist_mock.assert_called_once()
        wait_mock.assert_called_once()
        assert len(wait_mock.call_args) == 2

    @patch.object(BatchOperator, "log", spec=logging.Logger)
    @patch("airflow.providers.amazon.aws.operators.batch.validate_execute_complete_event", autospec=True)
    @patch.object(BatchClientHook, "check_job_success", autospec=True)
    @patch.object(BatchClientHook, "get_job_awslogs_info", autospec=True)
    @patch.object(BatchClientHook, "get_job_all_awslogs_info", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_execute_complete_success_with_logs(
        self,
        mock_client,
        mock_get_job_all_awslogs_info,
        mock_get_job_awslogs_info,
        mock_check_job_success,
        mock_validate,
        mock_log,
    ):
        # Setup
        mock_validate.return_value = {"status": "success", "job_id": "12345"}
        mock_get_job_awslogs_info.return_value = {
            "awslogs_region": "us-east-1",
            "awslogs_group": "/aws/batch/job",
            "awslogs_stream_name": "stream1",
        }
        mock_get_job_all_awslogs_info.return_value = [
            {"awslogs_group": "/aws/batch/job", "awslogs_stream_name": "stream1"}
        ]
        batch = BatchOperator(
            task_id="test_task",
            job_name=JOB_NAME,
            job_queue="dummy_queue",
            job_definition="dummy_definition",
            deferrable=True,
            awslogs_enabled=True,
            do_xcom_push=True,  # Enable xcom push so _persist_cloudwatch_link runs
        )
        # Add task instance to context
        context = {"ti": mock.MagicMock(spec=["xcom_push"])}

        # Mock the log fetcher
        with patch(
            "airflow.providers.amazon.aws.operators.batch.AwsTaskLogFetcher", autospec=True
        ) as mock_log_fetcher:
            mock_fetcher_instance = mock_log_fetcher.return_value
            mock_fetcher_instance.get_last_log_messages.return_value = ["log line 1", "log line 2"]

            result = batch.execute_complete(context=context, event={"dummy": "event"})

            # Assertion - verify logs were fetched
            mock_get_job_awslogs_info.assert_called_once_with(ANY, "12345")
            mock_log_fetcher.assert_called_once()
            mock_fetcher_instance.get_last_log_messages.assert_called_once_with(10000)

        assert result == "12345"
        mock_get_job_all_awslogs_info.assert_called_once_with(ANY, "12345")
        mock_check_job_success.assert_called_once_with(ANY, "12345")
        mock_log.info.assert_called_with("Job completed successfully for job_id: %s", "12345")

    @patch.object(BatchOperator, "log", spec=logging.Logger)
    @patch("airflow.providers.amazon.aws.operators.batch.validate_execute_complete_event", autospec=True)
    @patch.object(BatchClientHook, "check_job_success", autospec=True)
    @patch.object(BatchClientHook, "get_job_awslogs_info", autospec=True)
    @patch.object(BatchClientHook, "get_job_all_awslogs_info", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_execute_complete_success_without_logs(
        self,
        mock_client,
        mock_get_job_all_awslogs_info,
        mock_get_job_awslogs_info,
        mock_check_job_success,
        mock_validate,
        mock_log,
    ):
        # Setup
        mock_validate.return_value = {"status": "success", "job_id": "12345"}
        mock_get_job_all_awslogs_info.return_value = []
        batch = BatchOperator(
            task_id="test_task",
            job_name=JOB_NAME,
            job_queue="dummy_queue",
            job_definition="dummy_definition",
            deferrable=True,
            awslogs_enabled=False,
            do_xcom_push=True,  # Enable xcom push so _persist_cloudwatch_link runs
        )
        # Add task instance to context
        context = {"ti": mock.MagicMock(spec=["xcom_push"])}

        # Mock the log fetcher to ensure it's not called
        with patch(
            "airflow.providers.amazon.aws.operators.batch.AwsTaskLogFetcher", autospec=True
        ) as mock_log_fetcher:
            result = batch.execute_complete(context=context, event={"dummy": "event"})

            # Verify logs were NOT fetched when awslogs_enabled=False
            mock_get_job_awslogs_info.assert_not_called()
            mock_log_fetcher.assert_not_called()

        # Assertions
        assert result == "12345"
        mock_get_job_all_awslogs_info.assert_called_once_with(ANY, "12345")
        mock_check_job_success.assert_called_once_with(ANY, "12345")
        mock_log.info.assert_called_with("Job completed successfully for job_id: %s", "12345")

    @patch("airflow.providers.amazon.aws.operators.batch.validate_execute_complete_event", autospec=True)
    @patch.object(BatchClientHook, "get_job_awslogs_info", autospec=True)
    @patch.object(BatchClientHook, "get_job_all_awslogs_info", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_execute_complete_failure(
        self, mock_client, mock_get_job_all_awslogs_info, mock_get_job_awslogs_info, mock_validate
    ):
        # Setup
        mock_validate.return_value = {"status": "failed", "job_id": "12345"}
        mock_get_job_awslogs_info.return_value = {
            "awslogs_region": "us-east-1",
            "awslogs_group": "/aws/batch/job",
            "awslogs_stream_name": "stream1",
        }
        mock_get_job_all_awslogs_info.return_value = [
            {"awslogs_group": "/aws/batch/job", "awslogs_stream_name": "stream1"}
        ]
        batch = BatchOperator(
            task_id="test_task",
            job_name=JOB_NAME,
            job_queue="dummy_queue",
            job_definition="dummy_definition",
            deferrable=True,
            awslogs_enabled=True,
        )

        # Assertions - even on failure, logs should be fetched before raising
        context = {"ti": mock.MagicMock(spec=["xcom_push"])}
        with patch(
            "airflow.providers.amazon.aws.operators.batch.AwsTaskLogFetcher", autospec=True
        ) as mock_log_fetcher:
            mock_fetcher_instance = mock_log_fetcher.return_value
            mock_fetcher_instance.get_last_log_messages.return_value = ["error log 1", "error log 2"]

            with pytest.raises(AirflowException, match="Error while running job"):
                batch.execute_complete(context=context, event={"dummy": "event"})

            # Verify logs were fetched even on failure
            mock_get_job_awslogs_info.assert_called_once_with(ANY, "12345")
            mock_fetcher_instance.get_last_log_messages.assert_called_once_with(10000)

    @patch("airflow.providers.amazon.aws.operators.batch.validate_execute_complete_event", autospec=True)
    @patch.object(BatchClientHook, "get_job_awslogs_info", autospec=True)
    @patch.object(BatchClientHook, "get_job_all_awslogs_info", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True)
    def test_execute_complete_failure_without_logs(
        self, mock_client, mock_get_job_all_awslogs_info, mock_get_job_awslogs_info, mock_validate
    ):
        # Setup
        mock_validate.return_value = {"status": "failed", "job_id": "12345"}
        mock_get_job_all_awslogs_info.return_value = [
            {"awslogs_group": "/aws/batch/job", "awslogs_stream_name": "stream1"}
        ]
        batch = BatchOperator(
            task_id="test_task",
            job_name=JOB_NAME,
            job_queue="dummy_queue",
            job_definition="dummy_definition",
            deferrable=True,
            awslogs_enabled=False,  # Logs disabled
            do_xcom_push=True,  # Enable xcom push so _persist_cloudwatch_link runs
        )

        # Assertions - CloudWatch links should still be persisted even on failure without logs
        context = {"ti": mock.MagicMock(spec=["xcom_push"])}
        with patch(
            "airflow.providers.amazon.aws.operators.batch.AwsTaskLogFetcher", autospec=True
        ) as mock_log_fetcher:
            with pytest.raises(AirflowException, match="Error while running job"):
                batch.execute_complete(context=context, event={"dummy": "event"})

            # Verify logs were NOT fetched when awslogs_enabled=False
            mock_get_job_awslogs_info.assert_not_called()
            mock_log_fetcher.assert_not_called()

            # Verify CloudWatch links were still persisted despite failure
            mock_get_job_all_awslogs_info.assert_called_once_with(ANY, "12345")


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="durable execution requires Airflow 3.3+")
class TestBatchOperatorDurable:
    NEW_JOB_ID = "11111111-2222-3333-4444-555555555555"

    @pytest.fixture
    def client(self):
        with mock.patch(
            "airflow.providers.amazon.aws.hooks.batch_client.AwsBaseHook.get_client_type", autospec=True
        ) as m:
            m.return_value.submit_job.return_value = {"jobName": JOB_NAME, "jobId": self.NEW_JOB_ID}
            yield m.return_value

    @pytest.fixture
    def task_store(self):
        store = mock.MagicMock(spec_set=["get", "set"])
        store.get.return_value = None
        return store

    @staticmethod
    def _make_operator(operator_class=BatchOperator, **kwargs):
        return operator_class(
            task_id="task",
            job_name=JOB_NAME,
            job_queue="queue",
            job_definition="hello-world",
            do_xcom_push=False,
            **kwargs,
        )

    @staticmethod
    def _context(task_store):
        return {"ti": mock.MagicMock(spec_set=["stats_tags"], stats_tags={}), "task_state_store": task_store}

    @mock.patch("airflow.providers.amazon.aws.links.batch.BatchJobDetailsLink.persist", autospec=True)
    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_fresh_submit_persists_job_id(self, monitor_mock, link_mock, client, task_store):
        result = self._make_operator().execute(self._context(task_store))

        client.submit_job.assert_called_once()
        link_mock.assert_called_once()
        assert get_non_reserved_task_state_writes(task_store) == [mock.call("batch_job_id", self.NEW_JOB_ID)]
        monitor_mock.assert_called_once()
        assert result == self.NEW_JOB_ID

    @pytest.mark.parametrize("status", ["SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING"])
    @mock.patch("airflow.providers.amazon.aws.links.batch.BatchJobDetailsLink.persist", autospec=True)
    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_reconnects_to_active_job(self, monitor_mock, link_mock, client, task_store, status):
        task_store.get.return_value = JOB_ID
        client.describe_jobs.return_value = {"jobs": [{"jobId": JOB_ID, "status": status}]}
        operator = self._make_operator()

        result = operator.execute(self._context(task_store))

        assert client.describe_jobs.call_args_list[0] == mock.call(jobs=[JOB_ID])
        client.submit_job.assert_not_called()
        assert get_non_reserved_task_state_writes(task_store) == []
        monitor_mock.assert_called_once()
        assert link_mock.call_args.kwargs["job_id"] == JOB_ID
        assert operator.job_id == JOB_ID
        assert result == JOB_ID

    @mock.patch.object(BatchOperator, "_persist_cloudwatch_link", autospec=True)
    @mock.patch.object(BatchOperator, "_persist_links", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.links.batch.BatchJobDetailsLink.persist", autospec=True)
    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_already_succeeded_skips_submit_and_wait(
        self, monitor_mock, link_mock, persist_links_mock, persist_cloudwatch_mock, client, task_store
    ):
        task_store.get.return_value = JOB_ID
        client.describe_jobs.return_value = {"jobs": [{"jobId": JOB_ID, "status": "SUCCEEDED"}]}

        result = self._make_operator().execute(self._context(task_store))

        client.submit_job.assert_not_called()
        monitor_mock.assert_not_called()
        assert link_mock.call_args.kwargs["job_id"] == JOB_ID
        persist_links_mock.assert_called_once()
        persist_cloudwatch_mock.assert_called_once()
        assert result == JOB_ID

    @pytest.mark.parametrize(
        "describe_response",
        [
            pytest.param({"jobs": [{"jobId": JOB_ID, "status": "FAILED"}]}, id="failed"),
            pytest.param({"jobs": []}, id="not-found"),
        ],
    )
    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_resubmits_when_stored_job_not_active(self, monitor_mock, client, task_store, describe_response):
        task_store.get.return_value = JOB_ID
        client.describe_jobs.return_value = describe_response

        result = self._make_operator().execute(self._context(task_store))

        client.submit_job.assert_called_once()
        assert get_non_reserved_task_state_writes(task_store) == [mock.call("batch_job_id", self.NEW_JOB_ID)]
        assert result == self.NEW_JOB_ID

    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_durable_false_does_not_use_task_state_store(self, monitor_mock, client, task_store):
        self._make_operator(durable=False).execute(self._context(task_store))

        client.submit_job.assert_called_once()
        task_store.get.assert_not_called()
        assert get_non_reserved_task_state_writes(task_store) == []

    @pytest.mark.parametrize("durable", [True, False])
    @mock.patch.object(BatchOperator, "monitor_job", autospec=True)
    def test_submit_job_override_returning_none_keeps_job_id(
        self, monitor_mock, client, task_store, caplog, durable
    ):
        class LegacySubmitBatchOperator(BatchOperator):
            def submit_job(self, context):
                super().submit_job(context)

        operator = self._make_operator(operator_class=LegacySubmitBatchOperator, durable=durable)

        result = operator.execute(self._context(task_store))

        monitor_mock.assert_called_once()
        assert operator.job_id == self.NEW_JOB_ID
        assert result == self.NEW_JOB_ID
        assert ("submit_job returned no job id, so a retry will submit a new job" in caplog) is durable


class TestBatchCreateComputeEnvironmentOperator:
    warn_message = "The `status_retries` parameter is unused and should be removed"

    def test_template_fields(self):
        environment_name = "environment_name"
        compute_resources = {}
        service_role = "test_role"
        environment_type = "environment_type"
        environment_state = "state"

        operator = BatchCreateComputeEnvironmentOperator(
            task_id="task",
            compute_environment_name=environment_name,
            environment_type=environment_type,
            state=environment_state,
            compute_resources=compute_resources,
            service_role=service_role,
        )

        validate_template_fields(operator)

    @mock.patch.object(BatchClientHook, "client", spec=get_client_class("batch"))
    def test_execute(self, mock_conn):
        environment_name = "environment_name"
        environment_type = "environment_type"
        environment_state = "environment_state"
        compute_resources = {}
        tags = {}
        operator = BatchCreateComputeEnvironmentOperator(
            task_id="task",
            compute_environment_name=environment_name,
            environment_type=environment_type,
            state=environment_state,
            compute_resources=compute_resources,
            tags=tags,
        )
        operator.execute(None)
        mock_conn.create_compute_environment.assert_called_once_with(
            computeEnvironmentName=environment_name,
            type=environment_type,
            state=environment_state,
            computeResources=compute_resources,
            tags=tags,
        )

    @mock.patch.object(BatchClientHook, "client", spec=get_client_class("batch"))
    def test_defer(self, client_mock):
        client_mock.create_compute_environment.return_value = {"computeEnvironmentArn": "my_arn"}

        operator = BatchCreateComputeEnvironmentOperator(
            task_id="task",
            compute_environment_name="my_env_name",
            environment_type="my_env_type",
            state="my_state",
            compute_resources={},
            max_retries=123456,
            poll_interval=456789,
            deferrable=True,
        )

        with pytest.raises(TaskDeferred) as deferred:
            operator.execute(None)

        assert isinstance(deferred.value.trigger, BatchCreateComputeEnvironmentTrigger)
        assert deferred.value.trigger.waiter_delay == 456789
        assert deferred.value.trigger.attempts == 123456
