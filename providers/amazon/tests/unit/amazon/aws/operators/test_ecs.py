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

import time
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from unittest import mock
from unittest.mock import ANY, MagicMock, PropertyMock

import boto3
import pytest
from botocore.exceptions import ClientError, WaiterError
from botocore.stub import Stubber

from airflow.providers.amazon.aws.exceptions import EcsOperatorError, EcsTaskFailToStart
from airflow.providers.amazon.aws.hooks.ecs import EcsClusterStates, EcsHook
from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.operators.ecs import (
    EcsBaseOperator,
    EcsCreateClusterOperator,
    EcsDeleteClusterOperator,
    EcsDeregisterTaskDefinitionOperator,
    EcsRegisterTaskDefinitionOperator,
    EcsRunTaskOperator,
)
from airflow.providers.amazon.aws.triggers.ecs import TaskDoneTrigger
from airflow.providers.amazon.aws.utils.task_log_fetcher import AwsTaskLogFetcher
from airflow.providers.amazon.version_compat import NOTSET
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowSkipException,
    AirflowTaskTimeout,
    TaskDeferred,
)

from unit.amazon.aws.utils.test_deferral import expect_deferral_warning
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

TASK_ARN = "arn:aws:ecs:us-east-1:123456789012:task/probe/00000000000000000000000000000001"
CLUSTER_NAME = "test_cluster"
CONTAINER_NAME = "e1ed7aac-d9b2-4315-8726-d2432bf11868"
TASK_ID = "d8c67b3c-ac87-4ffe-a847-4785bc3a8b55"
TASK_DEFINITION_NAME = "td_name"
TASK_DEFINITION_CONFIG = {
    "family": "family_name",
    "register_task_kwargs": {
        "cpu": "256",
        "memory": "512",
        "networkMode": "awsvpc",
    },
    "container_definitions": [
        {
            "name": CONTAINER_NAME,
            "image": "ubuntu",
            "workingDirectory": "/usr/bin",
            "entryPoint": ["sh", "-c"],
            "command": ["ls"],
        }
    ],
}
RESPONSE_WITHOUT_FAILURES = {
    "failures": [],
    "tasks": [
        {
            "containers": [
                {
                    "containerArn": f"arn:aws:ecs:us-east-1:012345678910:container/{CONTAINER_NAME}",
                    "lastStatus": "PENDING",
                    "name": "wordpress",
                    "taskArn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                }
            ],
            "desiredStatus": "RUNNING",
            "lastStatus": "PENDING",
            "taskArn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
            "taskDefinitionArn": "arn:aws:ecs:us-east-1:012345678910:task-definition/hello_world:11",
        }
    ],
}
RESPONSE_WITHOUT_NAME = {
    "failures": [],
    "tasks": [
        {
            "containers": [],
            "desiredStatus": "RUNNING",
            "lastStatus": "PENDING",
            "taskArn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
            "taskDefinitionArn": "arn:aws:ecs:us-east-1:012345678910:task-definition/hello_world:11",
        }
    ],
}


WAITERS_TEST_CASES = [
    pytest.param(None, None, id="default-values"),
    pytest.param(3.14, None, id="set-delay-only"),
    pytest.param(None, 42, id="set-max-attempts-only"),
    pytest.param(2.71828, 9000, id="user-defined"),
]


@pytest.fixture
def patch_hook_waiters():
    with mock.patch.object(EcsHook, "get_waiter", autospec=True) as m:
        yield m


class EcsBaseTestCase:
    @pytest.fixture(autouse=True)
    def _setup_test_cases(self, monkeypatch):
        self.client = boto3.client("ecs", region_name="eu-west-3")
        monkeypatch.setattr(EcsHook, "conn", self.client)
        monkeypatch.setenv("AIRFLOW_CONN_AWS_TEST_CONN", '{"conn_type": "aws"}')


class TestEcsBaseOperator(EcsBaseTestCase):
    """Test Base ECS Operator."""

    @pytest.mark.parametrize("aws_conn_id", [None, NOTSET, "aws_test_conn"])
    @pytest.mark.parametrize("region_name", [None, NOTSET, "ca-central-1"])
    def test_initialise_operator(self, aws_conn_id, region_name):
        """Test initialize operator."""
        op_kw = {"aws_conn_id": aws_conn_id, "region_name": region_name}
        op_kw = {k: v for k, v in op_kw.items() if v is not NOTSET}
        op = EcsBaseOperator(task_id="test_ecs_base", **op_kw)

        assert op.aws_conn_id == (aws_conn_id if aws_conn_id is not NOTSET else "aws_default")
        assert op.region_name == (region_name if region_name is not NOTSET else None)

    @pytest.mark.parametrize("aws_conn_id", [None, NOTSET, "aws_test_conn"])
    @pytest.mark.parametrize("region_name", [None, NOTSET, "ca-central-1"])
    def test_initialise_operator_hook(self, aws_conn_id, region_name):
        """Test initialize operator."""
        op_kw = {"aws_conn_id": aws_conn_id, "region_name": region_name}
        op_kw = {k: v for k, v in op_kw.items() if v is not NOTSET}
        op = EcsBaseOperator(task_id="test_ecs_base", **op_kw)

        assert op.hook.aws_conn_id == (aws_conn_id if aws_conn_id is not NOTSET else "aws_default")
        assert op.hook.region_name == (region_name if region_name is not NOTSET else None)

        with mock.patch.object(EcsBaseOperator, "hook", new_callable=mock.PropertyMock) as m:
            mocked_hook = mock.MagicMock(name="MockHook")
            mocked_client = mock.MagicMock(name="Mocklient")
            mocked_hook.conn = mocked_client
            m.return_value = mocked_hook

            assert op.client == mocked_client
            m.assert_called_once()


class TestEcsRunTaskOperator(EcsBaseTestCase):
    def set_up_operator(self, **kwargs):
        self.ecs_operator_args = {
            "task_id": "task",
            "task_definition": "t",
            "cluster": "c",
            "overrides": {},
            "group": "group",
            "placement_constraints": [
                {"expression": "attribute:ecs.instance-type =~ t2.*", "type": "memberOf"}
            ],
            "placement_strategy": [{"field": "memory", "type": "binpack"}],
            "network_configuration": {
                "awsvpcConfiguration": {"securityGroups": ["sg-123abc"], "subnets": ["subnet-123456ab"]}
            },
            "propagate_tags": "TASK_DEFINITION",
        }
        self.ecs = EcsRunTaskOperator(**self.ecs_operator_args, **kwargs)

    def setup_method(self):
        self.set_up_operator()
        self.mock_context = mock.MagicMock()

    def test_init(self):
        assert self.ecs.task_definition == "t"
        assert self.ecs.cluster == "c"
        assert self.ecs.overrides == {}
        assert self.ecs.awslogs_region is None

    @pytest.mark.parametrize(
        ("options", "stop_task", "fetch_logs"),
        [
            pytest.param({}, True, True, id="default-stops-task"),
            pytest.param({"cancel_on_kill": True}, True, True, id="explicit-stop"),
            pytest.param({"cancel_on_kill": False}, False, True, id="preserve-task"),
            pytest.param({"cancel_on_kill": False}, False, False, id="preserve-task-without-logs"),
        ],
    )
    def test_on_kill_stops_log_fetcher_and_respects_task_policy(self, options, stop_task, fetch_logs):
        self.set_up_operator(stop_task_on_failure=False, **options)
        self.ecs.arn = f"arn:aws:ecs:eu-west-3:012345678910:task/{TASK_ID}"
        self.ecs.task_log_fetcher = mock.Mock(spec=AwsTaskLogFetcher) if fetch_logs else None

        with Stubber(self.client) as stubber:
            if stop_task:
                stubber.add_response(
                    "stop_task",
                    {},
                    {"cluster": "c", "task": self.ecs.arn, "reason": "Task killed by the user"},
                )
            self.ecs.on_kill()
            stubber.assert_no_pending_responses()

        if fetch_logs:
            self.ecs.task_log_fetcher.stop.assert_called_once_with()

    def test_on_kill_preserve_task_does_not_create_client(self):
        self.set_up_operator(cancel_on_kill=False)
        self.ecs.arn = f"arn:aws:ecs:eu-west-3:012345678910:task/{TASK_ID}"
        self.ecs.task_log_fetcher = mock.Mock(spec=AwsTaskLogFetcher)

        self.ecs.on_kill()

        self.ecs.task_log_fetcher.stop.assert_called_once_with()
        # ``client`` is a cached_property: it lands in the instance dict only once created.
        assert "client" not in self.ecs.__dict__

    @pytest.mark.parametrize("missing", ["client", "arn"], ids=["missing-client", "missing-arn"])
    def test_on_kill_stops_log_fetcher_without_ecs_task_details(self, missing):
        # Filling the cached_property's slot stands in for a hook that returned no client.
        self.ecs.__dict__["client"] = None if missing == "client" else self.client
        self.ecs.arn = None if missing == "arn" else f"arn:aws:ecs:eu-west-3:012345678910:task/{TASK_ID}"
        self.ecs.task_log_fetcher = mock.Mock(spec=AwsTaskLogFetcher)

        with Stubber(self.client):
            self.ecs.on_kill()

        self.ecs.task_log_fetcher.stop.assert_called_once_with()

    def test_get_task_log_fetcher_uses_region_name_when_awslogs_region_not_set(self):
        self.set_up_operator(
            awslogs_group="awslogs-group", awslogs_stream_prefix="prefix", region_name="region"
        )

        fetcher = self.ecs._get_task_log_fetcher()

        assert fetcher.hook.region_name == "region"

    @pytest.mark.parametrize(
        (
            "launch_type",
            "capacity_provider_strategy",
            "platform_version",
            "tags",
            "volume_configurations",
            "expected_args",
        ),
        [
            [
                "EC2",
                None,
                None,
                None,
                None,
                {"launchType": "EC2"},
            ],
            [
                "EXTERNAL",
                None,
                None,
                None,
                None,
                {"launchType": "EXTERNAL"},
            ],
            [
                "FARGATE",
                None,
                "LATEST",
                None,
                None,
                {"launchType": "FARGATE", "platformVersion": "LATEST"},
            ],
            [
                "EC2",
                None,
                None,
                {"testTagKey": "testTagValue"},
                None,
                {"launchType": "EC2", "tags": [{"key": "testTagKey", "value": "testTagValue"}]},
            ],
            [
                "",
                None,
                None,
                {"testTagKey": "testTagValue"},
                None,
                {"tags": [{"key": "testTagKey", "value": "testTagValue"}]},
            ],
            [
                None,
                {"capacityProvider": "FARGATE_SPOT"},
                "LATEST",
                None,
                None,
                {
                    "capacityProviderStrategy": {"capacityProvider": "FARGATE_SPOT"},
                    "platformVersion": "LATEST",
                },
            ],
            [
                "FARGATE",
                {"capacityProvider": "FARGATE_SPOT", "weight": 123, "base": 123},
                "LATEST",
                None,
                None,
                {
                    "capacityProviderStrategy": {
                        "capacityProvider": "FARGATE_SPOT",
                        "weight": 123,
                        "base": 123,
                    },
                    "platformVersion": "LATEST",
                },
            ],
            [
                "EC2",
                {"capacityProvider": "FARGATE_SPOT"},
                "LATEST",
                None,
                None,
                {
                    "capacityProviderStrategy": {"capacityProvider": "FARGATE_SPOT"},
                    "platformVersion": "LATEST",
                },
            ],
            [
                "FARGATE",
                None,
                None,
                None,
                [
                    {
                        "name": "ebs-volume",
                        "managedEBSVolume": {
                            "volumeType": "gp3",
                            "sizeInGiB": 10,
                        },
                        "roleArn": "arn:aws:iam:1111222333:role/ecsInfrastructureRole",
                    }
                ],
                {
                    "launchType": "FARGATE",
                    "volumeConfigurations": [
                        {
                            "name": "ebs-volume",
                            "managedEBSVolume": {
                                "volumeType": "gp3",
                                "sizeInGiB": 10,
                            },
                            "roleArn": "arn:aws:iam:1111222333:role/ecsInfrastructureRole",
                        }
                    ],
                },
            ],
            [
                None,
                {"capacityProvider": "FARGATE_SPOT"},
                None,
                None,
                [
                    {
                        "name": "ebs-volume",
                        "managedEBSVolume": {
                            "volumeType": "gp3",
                            "sizeInGiB": 10,
                        },
                        "roleArn": "arn:aws:iam:1111222333:role/ecsInfrastructureRole",
                    }
                ],
                {
                    "capacityProviderStrategy": {"capacityProvider": "FARGATE_SPOT"},
                    "volumeConfigurations": [
                        {
                            "name": "ebs-volume",
                            "managedEBSVolume": {
                                "volumeType": "gp3",
                                "sizeInGiB": 10,
                            },
                            "roleArn": "arn:aws:iam:1111222333:role/ecsInfrastructureRole",
                        }
                    ],
                },
            ],
        ],
    )
    @mock.patch.object(EcsRunTaskOperator, "_wait_for_task_ended", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_check_success_task", autospec=True)
    @mock.patch.object(EcsBaseOperator, "client")
    def test_execute_without_failures(
        self,
        client_mock,
        check_mock,
        wait_mock,
        launch_type,
        capacity_provider_strategy,
        platform_version,
        tags,
        volume_configurations,
        expected_args,
    ):
        self.set_up_operator(
            launch_type=launch_type,
            capacity_provider_strategy=capacity_provider_strategy,
            platform_version=platform_version,
            tags=tags,
            volume_configurations=volume_configurations,
        )
        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        self.ecs.execute(mock_context)

        client_mock.run_task.assert_called_once_with(
            cluster="c",
            overrides={},
            startedBy=mock.ANY,  # Can by 'airflow' or 'Airflow'
            taskDefinition="t",
            group="group",
            placementConstraints=[{"expression": "attribute:ecs.instance-type =~ t2.*", "type": "memberOf"}],
            placementStrategy=[{"field": "memory", "type": "binpack"}],
            networkConfiguration={
                "awsvpcConfiguration": {"securityGroups": ["sg-123abc"], "subnets": ["subnet-123456ab"]}
            },
            propagateTags="TASK_DEFINITION",
            **expected_args,
        )

        wait_mock.assert_called_once_with(ANY)
        check_mock.assert_called_once_with(ANY)
        assert self.ecs.arn == f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}"

    def test_task_id_parsing(self):
        id = EcsRunTaskOperator._get_ecs_task_id(f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}")
        assert id == TASK_ID

    @mock.patch.object(EcsBaseOperator, "client")
    def test_execute_warns_when_fetching_logs_without_waiting(self, client_mock, caplog):
        self.set_up_operator(
            awslogs_group="awslogs-group",
            awslogs_stream_prefix="prefix",
            wait_for_completion=False,
        )
        caplog.clear()
        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES
        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with mock.patch("airflow.providers.amazon.aws.operators.ecs.sleep", autospec=True):
            result = self.ecs.execute(mock_context)

        assert result is None
        assert (
            "Trying to get logs without waiting for the task to complete is undefined behavior."
            in caplog.messages
        )

    @mock.patch.object(EcsBaseOperator, "client")
    def test_execute_with_failures(self, client_mock):
        resp_failures = deepcopy(RESPONSE_WITHOUT_FAILURES)
        resp_failures["failures"].append("dummy error")
        client_mock.run_task.return_value = resp_failures

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(EcsOperatorError):
            self.ecs.execute(mock_context)

        client_mock.run_task.assert_called_once_with(
            cluster="c",
            launchType="EC2",
            overrides={},
            startedBy=mock.ANY,  # Can by 'airflow' or 'Airflow'
            taskDefinition="t",
            group="group",
            placementConstraints=[{"expression": "attribute:ecs.instance-type =~ t2.*", "type": "memberOf"}],
            placementStrategy=[{"field": "memory", "type": "binpack"}],
            networkConfiguration={
                "awsvpcConfiguration": {
                    "securityGroups": ["sg-123abc"],
                    "subnets": ["subnet-123456ab"],
                }
            },
            propagateTags="TASK_DEFINITION",
        )

    @mock.patch.object(EcsBaseOperator, "client")
    def test_wait_end_tasks(self, client_mock):
        self.ecs.arn = "arn"

        self.ecs._wait_for_task_ended()
        client_mock.get_waiter.assert_called_once_with("tasks_stopped")
        client_mock.get_waiter.return_value.wait.assert_called_once_with(
            cluster="c", tasks=["arn"], WaiterConfig={"Delay": 6, "MaxAttempts": 1000000}
        )

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_tasks_raises_failed_to_start(self, client_mock):
        self.ecs.arn = "arn"

        client_mock.describe_tasks.return_value = {
            "tasks": [
                {
                    "stopCode": "TaskFailedToStart",
                    "stoppedReason": "Task failed to start",
                    "containers": [{"name": "foo", "lastStatus": "STOPPED"}],
                }
            ]
        }

        with pytest.raises(EcsTaskFailToStart) as ctx:
            self.ecs._check_success_task()

        assert str(ctx.value) == "The task failed to start due to: Task failed to start"
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_check_success_tasks_raises_cloudwatch_logs(self, log_fetcher_mock, client_mock):
        self.ecs.arn = "arn"
        self.ecs.task_log_fetcher = log_fetcher_mock

        log_fetcher_mock.get_last_log_messages.return_value = ["1", "2", "3", "4", "5"]
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "foo", "lastStatus": "STOPPED", "exitCode": 1}]}]
        }

        with pytest.raises(
            Exception,
            match="This task is not in success state - last 10 logs from Cloudwatch:\n1\n2\n3\n4\n5",
        ):
            self.ecs._check_success_task()

        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_check_success_tasks_raises_cloudwatch_logs_empty(self, log_fetcher_mock, client_mock):
        self.ecs.arn = "arn"
        self.ecs.task_log_fetcher = log_fetcher_mock

        log_fetcher_mock.get_last_log_messages.return_value = []
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "foo", "lastStatus": "STOPPED", "exitCode": 1}]}]
        }

        with pytest.raises(
            Exception, match="This task is not in success state - last 10 logs from Cloudwatch:\n"
        ):
            self.ecs._check_success_task()

        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_tasks_raises_logs_disabled(self, client_mock):
        self.ecs.arn = "arn"

        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "foo", "lastStatus": "STOPPED", "exitCode": 1}]}]
        }

        with pytest.raises(
            Exception,
            match=r"This task is not in success state .*'name': 'foo'.*'lastStatus': 'STOPPED'.*'exitCode': 1",
        ):
            self.ecs._check_success_task()

        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_tasks_handles_initialization_failure(self, client_mock):
        self.ecs.arn = "arn"

        # exitCode is missing during some container initialization failures
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "foo", "lastStatus": "STOPPED"}]}]
        }

        with pytest.raises(
            Exception, match=r"This task is not in success state .*'name': 'foo'.*'lastStatus': 'STOPPED'"
        ):
            self.ecs._check_success_task()

        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_tasks_raises_pending(self, client_mock):
        self.ecs.arn = "arn"
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "PENDING"}]}]
        }
        with pytest.raises(
            Exception, match=r"This task is still pending .*'name': 'container-name'.*'lastStatus': 'PENDING'"
        ):
            self.ecs._check_success_task()
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_tasks_raises_multiple(self, client_mock):
        self.ecs.arn = "arn"
        client_mock.describe_tasks.return_value = {
            "tasks": [
                {
                    "containers": [
                        {"name": "foo", "exitCode": 1},
                        {"name": "bar", "lastStatus": "STOPPED", "exitCode": 0},
                    ]
                }
            ]
        }
        self.ecs._check_success_task()
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_host_terminated_raises(self, client_mock):
        self.ecs.arn = "arn"
        client_mock.describe_tasks.return_value = {
            "tasks": [
                {
                    "stoppedReason": "Host EC2 (instance i-1234567890abcdef) terminated.",
                    "containers": [
                        {
                            "containerArn": f"arn:aws:ecs:us-east-1:012345678910:container/{CONTAINER_NAME}",
                            "lastStatus": "RUNNING",
                            "name": "wordpress",
                            "taskArn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                        }
                    ],
                    "desiredStatus": "STOPPED",
                    "lastStatus": "STOPPED",
                    "taskArn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                    "taskDefinitionArn": "arn:aws:ecs:us-east-1:012345678910:task-definition/hello_world:11",
                }
            ]
        }

        with pytest.raises(AirflowException) as ctx:
            self.ecs._check_success_task()

        assert "The task was stopped because the host instance terminated:" in str(ctx.value)
        assert "Host EC2 (" in str(ctx.value)
        assert ") terminated" in str(ctx.value)
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_not_raises(self, client_mock):
        self.ecs.arn = "arn"
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "STOPPED", "exitCode": 0}]}]
        }
        self.ecs._check_success_task()
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_raises_skip_exception(self, client_mock):
        self.ecs.arn = "arn"
        self.ecs.skip_on_exit_code = [2]
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "STOPPED", "exitCode": 2}]}]
        }
        with pytest.raises(AirflowSkipException):
            self.ecs._check_success_task()

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_check_success_task_skip_exception_with_logs(self, log_fetcher_mock, client_mock):
        self.ecs.arn = "arn"
        self.ecs.skip_on_exit_code = [2]
        self.ecs.task_log_fetcher = log_fetcher_mock
        log_fetcher_mock.get_last_log_messages.return_value = ["log1", "log2"]
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "STOPPED", "exitCode": 2}]}]
        }
        with pytest.raises(AirflowSkipException, match="This task is not in success state"):
            self.ecs._check_success_task()

    @mock.patch.object(AwsLogsHook, "conn")
    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_skip_exception_with_missing_log_stream(self, client_mock, logs_conn_mock):
        self.ecs.arn = "arn"
        self.ecs.skip_on_exit_code = [2]
        self.ecs.task_log_fetcher = AwsTaskLogFetcher(
            log_group="group",
            log_stream_name="stream",
            fetch_interval=timedelta(seconds=1),
            logger=self.ecs.log,
        )
        logs_conn_mock.get_log_events.side_effect = ClientError(
            {"Error": {"Code": "ResourceNotFoundException"}}, "GetLogEvents"
        )
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "STOPPED", "exitCode": 2}]}]
        }
        with pytest.raises(AirflowSkipException, match="This task is not in success state"):
            self.ecs._check_success_task()

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_unmatched_exit_code_raises_airflow_exception(self, client_mock):
        """Exit codes not in skip_on_exit_code raise AirflowException."""
        self.ecs.arn = "arn"
        self.ecs.skip_on_exit_code = [2]
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"name": "container-name", "lastStatus": "STOPPED", "exitCode": 1}]}]
        }
        with pytest.raises(AirflowException) as ctx:
            self.ecs._check_success_task()
        assert type(ctx.value) is AirflowException

    @pytest.mark.parametrize(
        ("fail_codes", "skip_codes", "exit_codes", "expected"),
        [
            pytest.param(2, None, [2], AirflowFailException, id="int_match"),
            pytest.param([2, 3], None, [3], AirflowFailException, id="list_match"),
            pytest.param(2, None, [1], AirflowException, id="unmatched_code"),
            pytest.param(1, None, [None], AirflowException, id="missing_exit_code"),
            pytest.param(2, 2, [2], AirflowFailException, id="fail_over_skip"),
            pytest.param(2, 3, [3, 2], AirflowFailException, id="later_container_over_skip"),
        ],
    )
    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_fail_on_exit_code(
        self, client_mock, fail_codes, skip_codes, exit_codes, expected
    ):
        self.set_up_operator(fail_on_exit_code=fail_codes, skip_on_exit_code=skip_codes)
        self.ecs.arn = "arn"
        containers = [
            {"lastStatus": "STOPPED", **({"exitCode": code} if code is not None else {})}
            for code in exit_codes
        ]
        client_mock.describe_tasks.return_value = {"tasks": [{"containers": containers}]}

        with pytest.raises(expected) as raised:
            self.ecs._check_success_task()

        assert type(raised.value) is expected
        client_mock.describe_tasks.assert_called_once_with(cluster="c", tasks=["arn"])

    @mock.patch.object(EcsBaseOperator, "client")
    def test_check_success_task_fail_on_exit_code_preserves_log_tail(self, client_mock):
        self.set_up_operator(fail_on_exit_code=2)
        self.ecs.arn = "arn"
        self.ecs.task_log_fetcher = mock.Mock(spec=AwsTaskLogFetcher)
        self.ecs.task_log_fetcher.get_last_log_messages.return_value = ["COPY_PROBE_123"]
        client_mock.describe_tasks.return_value = {
            "tasks": [{"containers": [{"lastStatus": "STOPPED", "exitCode": 2}]}]
        }

        with pytest.raises(AirflowFailException, match="COPY_PROBE_123"):
            self.ecs._check_success_task()

        self.ecs.task_log_fetcher.get_last_log_messages.assert_called_once_with(
            self.ecs.number_logs_exception
        )

    @pytest.mark.parametrize(
        ("launch_type", "tags"),
        [
            ["EC2", None],
            ["FARGATE", None],
            ["EC2", {"testTagKey": "testTagValue"}],
            ["", {"testTagKey": "testTagValue"}],
        ],
    )
    @pytest.mark.parametrize(
        ("arns", "expected_arn"),
        [
            pytest.param(
                [
                    f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                    "arn:aws:ecs:us-east-1:012345678910:task/d8c67b3c-ac87-4ffe-a847-4785bc3a8b54",
                ],
                f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                id="multiple-arns",
            ),
            pytest.param(
                [
                    f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                ],
                f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                id="simgle-arn",
            ),
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.operators.ecs.generate_uuid", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_wait_for_task_ended", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_check_success_task", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_start_task", autospec=True)
    @mock.patch.object(EcsBaseOperator, "client")
    def test_reattach_successful(
        self, client_mock, start_mock, check_mock, wait_mock, uuid_mock, launch_type, tags, arns, expected_arn
    ):
        """Test reattach on first running Task ARN."""
        mock_ti = mock.MagicMock(name="MockedTaskInstance")
        mock_ti.key.primary = ("mock_dag", "mock_ti", "mock_runid", 42)
        mock_ti.dag_id = "mock_dag"
        mock_ti.task_id = "mock_ti"
        mock_ti.run_id = "mock_runid"
        mock_ti.map_index = 42
        fake_uuid = "01-02-03-04"
        uuid_mock.return_value = fake_uuid

        self.set_up_operator(launch_type=launch_type, tags=tags)
        client_mock.list_tasks.return_value = {"taskArns": arns}

        self.ecs.reattach = True
        self.ecs.execute({"ti": mock_ti})

        uuid_mock.assert_called_once_with("mock_dag", "mock_ti", "mock_runid", "42")

        extend_args = {}
        if launch_type:
            extend_args["launchType"] = launch_type
        if launch_type == "FARGATE":
            extend_args["platformVersion"] = "LATEST"
        if tags:
            extend_args["tags"] = [{"key": k, "value": v} for (k, v) in tags.items()]

        client_mock.list_tasks.assert_called_once_with(
            cluster="c", desiredStatus="RUNNING", startedBy=fake_uuid
        )

        start_mock.assert_not_called()
        wait_mock.assert_called_once_with(ANY)
        check_mock.assert_called_once_with(ANY)
        assert self.ecs.arn == expected_arn

    @pytest.mark.parametrize(
        ("launch_type", "tags"),
        [
            ["EC2", None],
            ["FARGATE", None],
            ["EC2", {"testTagKey": "testTagValue"}],
            ["", {"testTagKey": "testTagValue"}],
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.operators.ecs.generate_uuid", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_wait_for_task_ended", autospec=True)
    @mock.patch.object(EcsRunTaskOperator, "_check_success_task", autospec=True)
    @mock.patch.object(EcsBaseOperator, "client")
    def test_reattach_save_task_arn_xcom(
        self, client_mock, check_mock, wait_mock, uuid_mock, launch_type, tags, caplog
    ):
        """Test no reattach in no running Task started by this Task ID."""
        mock_ti = mock.MagicMock(name="MockedTaskInstance")
        mock_ti.key.primary = ("mock_dag", "mock_ti", "mock_runid", 42)
        fake_uuid = "01-02-03-04"
        uuid_mock.return_value = fake_uuid

        self.set_up_operator(launch_type=launch_type, tags=tags)
        client_mock.list_tasks.return_value = {"taskArns": []}
        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        self.ecs.reattach = True
        self.ecs.execute({"ti": mock_ti})

        extend_args = {}
        if launch_type:
            extend_args["launchType"] = launch_type
        if launch_type == "FARGATE":
            extend_args["platformVersion"] = "LATEST"
        if tags:
            extend_args["tags"] = [{"key": k, "value": v} for (k, v) in tags.items()]

        client_mock.list_tasks.assert_called_once_with(
            cluster="c", desiredStatus="RUNNING", startedBy=fake_uuid
        )
        client_mock.run_task.assert_called_once()
        wait_mock.assert_called_once_with(ANY)
        check_mock.assert_called_once_with(ANY)
        assert self.ecs.arn == f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}"
        assert "No active previously launched task found to reattach" in caplog.messages

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_execute_xcom_with_log(self, log_fetcher_mock, client_mock):
        self.ecs.do_xcom_push = True
        self.ecs.task_log_fetcher = log_fetcher_mock

        log_fetcher_mock.get_last_log_message.return_value = "Log output"

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        assert self.ecs.execute(mock_context) == "Log output"

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_execute_xcom_with_no_log(self, log_fetcher_mock, client_mock):
        self.ecs.do_xcom_push = True
        self.ecs.task_log_fetcher = log_fetcher_mock

        log_fetcher_mock.get_last_log_message.return_value = None

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        assert self.ecs.execute(mock_context) is None

    @mock.patch.object(EcsBaseOperator, "client")
    def test_execute_xcom_with_no_log_fetcher(self, client_mock):
        self.ecs.do_xcom_push = True

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        assert self.ecs.execute(mock_context) is None

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch.object(AwsTaskLogFetcher, "get_last_log_message", return_value="Log output", autospec=True)
    def test_execute_xcom_disabled(self, log_fetcher_mock, client_mock):
        self.ecs.do_xcom_push = False

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        assert self.ecs.execute(mock_context) is None

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(EcsRunTaskOperator, "client")
    def test_with_defer(self, client_mock, wait_for_completion):
        self.ecs.deferrable = True
        self.ecs.wait_for_completion = wait_for_completion

        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as deferred,
        ):
            self.ecs.execute(mock_context)

        assert isinstance(deferred.value.trigger, TaskDoneTrigger)
        assert deferred.value.trigger.task_arn == f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}"

    @mock.patch.object(EcsRunTaskOperator, "client")
    def test_with_defer_passes_awslogs_region_to_trigger(self, client_mock):
        self.set_up_operator(
            awslogs_group="awslogs-group",
            awslogs_region="logs-region",
            awslogs_stream_prefix="prefix",
            region_name="task-region",
            deferrable=True,
        )
        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with (
            pytest.raises(TaskDeferred) as deferred,
            mock.patch("airflow.providers.amazon.aws.operators.ecs.sleep", autospec=True),
        ):
            self.ecs.execute(mock_context)

        assert deferred.value.trigger.region_name == "task-region"
        assert deferred.value.trigger.log_region_name == "logs-region"

    @pytest.mark.parametrize(
        ("options", "expected"),
        [
            pytest.param({}, True, id="default"),
            pytest.param({"cancel_on_kill": False}, False, id="preserve-task"),
        ],
    )
    def test_with_defer_passes_cancel_on_kill_to_trigger(self, monkeypatch, options, expected):
        monkeypatch.setattr(
            self.client,
            "run_task",
            mock.create_autospec(self.client.run_task, return_value=RESPONSE_WITHOUT_FAILURES),
        )
        self.set_up_operator(deferrable=True, **options)

        mock_ti = mock.MagicMock(spec=["xcom_push"])
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(TaskDeferred) as deferred:
            self.ecs.execute(mock_context)

        assert deferred.value.trigger.cancel_on_kill is expected

    def test_with_defer_sets_execution_deadline_from_start_date(self, monkeypatch):
        monkeypatch.setattr(
            self.client,
            "run_task",
            mock.create_autospec(self.client.run_task, return_value=RESPONSE_WITHOUT_FAILURES),
        )
        self.set_up_operator(deferrable=True, execution_timeout=timedelta(minutes=40))
        start_date = datetime.now(UTC) - timedelta(minutes=10)
        mock_ti = mock.MagicMock(spec=["xcom_push", "start_date"])
        mock_ti.start_date = start_date
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(TaskDeferred) as deferred:
            self.ecs.execute(mock_context)

        expected_deadline = start_date.timestamp() + timedelta(minutes=40).total_seconds()
        assert isinstance(deferred.value.trigger.execution_deadline, float)
        assert deferred.value.trigger.execution_deadline == expected_deadline
        # The trigger timeout is a backstop that fires a minute after the remaining 30 minutes.
        assert deferred.value.timeout.total_seconds() == pytest.approx(31 * 60, abs=5)

    def _defer_with_start_date(self, monkeypatch, start_date, **operator_kwargs):
        monkeypatch.setattr(
            self.client,
            "run_task",
            mock.create_autospec(self.client.run_task, return_value=RESPONSE_WITHOUT_FAILURES),
        )
        self.set_up_operator(deferrable=True, **operator_kwargs)
        mock_ti = mock.MagicMock(spec=["xcom_push", "start_date"])
        mock_ti.start_date = start_date
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}
        with pytest.raises(TaskDeferred) as deferred:
            self.ecs.execute(mock_context)
        return deferred.value

    def test_with_defer_after_execution_deadline_waits_only_for_slack(self, monkeypatch):
        start_date = datetime.now(UTC) - timedelta(hours=2)
        deferred = self._defer_with_start_date(
            monkeypatch, start_date, execution_timeout=timedelta(minutes=40), waiter_delay=100
        )

        assert deferred.trigger.execution_deadline == start_date.timestamp() + 40 * 60
        # Slack is two poll intervals when that is longer than a minute.
        assert deferred.timeout == timedelta(seconds=200)

    def test_with_defer_without_start_date_anchors_deadline_on_now(self, monkeypatch):
        deferred = self._defer_with_start_date(monkeypatch, None, execution_timeout=timedelta(minutes=40))

        assert deferred.trigger.execution_deadline == pytest.approx(time.time() + 40 * 60, abs=5)
        assert deferred.timeout.total_seconds() == pytest.approx(41 * 60, abs=5)

    def test_with_defer_keeps_waiter_timeout_when_shorter(self, monkeypatch):
        deferred = self._defer_with_start_date(
            monkeypatch,
            datetime.now(UTC),
            execution_timeout=timedelta(days=1),
            waiter_delay=6,
            waiter_max_attempts=10,
        )

        assert deferred.timeout == timedelta(seconds=10 * 6 + 60)

    def test_with_defer_without_execution_timeout(self, monkeypatch):
        monkeypatch.setattr(
            self.client,
            "run_task",
            mock.create_autospec(self.client.run_task, return_value=RESPONSE_WITHOUT_FAILURES),
        )
        self.set_up_operator(deferrable=True)
        mock_ti = mock.MagicMock(spec=["xcom_push"])
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(TaskDeferred) as deferred:
            self.ecs.execute(mock_context)

        assert deferred.value.trigger.execution_deadline is None
        assert deferred.value.timeout == timedelta(
            seconds=self.ecs.waiter_max_attempts * self.ecs.waiter_delay + 60
        )

    def test_execute_complete_raises_on_timeout_event(self):
        event = {
            "status": "timeout",
            "task_arn": "my_arn",
            "cluster": "test_cluster",
            "message": "ECS task my_arn exceeded the task's execution_timeout while deferred.",
        }
        mock_ti = mock.MagicMock(spec=["xcom_push"])
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(AirflowTaskTimeout, match="exceeded the task's execution_timeout"):
            self.ecs.execute_complete(mock_context, event)

    @mock.patch.object(EcsRunTaskOperator, "client", new_callable=PropertyMock)
    def test_execute_complete(self, client_mock):
        event = {"status": "success", "task_arn": "my_arn", "cluster": "test_cluster"}
        self.ecs.reattach = True

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        self.ecs.execute_complete(mock_context, event)

        # task gets described to assert its success
        client_mock().describe_tasks.assert_called_once_with(cluster="test_cluster", tasks=["my_arn"])

    @mock.patch("airflow.providers.amazon.aws.operators.ecs.AwsLogsHook", spec=True)
    @mock.patch.object(EcsRunTaskOperator, "_check_success_task", autospec=True)
    def test_execute_complete_uses_awslogs_region(self, check_mock, logs_hook_mock):
        self.set_up_operator(
            awslogs_group="awslogs-group",
            awslogs_region="logs-region",
            awslogs_stream_prefix="prefix",
            region_name="task-region",
        )
        logs_hook_mock.return_value.conn.get_log_events.return_value = {"events": [{"message": "Log output"}]}

        result = self.ecs.execute_complete(
            {},
            {
                "status": "success",
                "task_arn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                "cluster": "test_cluster",
            },
        )

        assert result == "Log output"
        check_mock.assert_called_once_with(ANY)
        logs_hook_mock.assert_called_once_with(
            aws_conn_id=self.ecs.aws_conn_id,
            region_name="logs-region",
            verify=self.ecs.verify,
            config=self.ecs.botocore_config,
        )

    @mock.patch("airflow.providers.amazon.aws.operators.ecs.AwsLogsHook", spec=True)
    @mock.patch.object(EcsRunTaskOperator, "_check_success_task", autospec=True)
    def test_execute_complete_log_hook_uses_operator_aws_configuration(self, check_mock, logs_hook_mock):
        botocore_config = {"read_timeout": 10}
        self.set_up_operator(
            awslogs_group="awslogs-group",
            awslogs_region="logs-region",
            awslogs_stream_prefix="prefix",
            region_name="task-region",
            verify="/path/to/ca-bundle.pem",
            botocore_config=botocore_config,
        )
        logs_hook_mock.return_value.conn.get_log_events.return_value = {"events": [{"message": "Log output"}]}

        self.ecs.execute_complete(
            {},
            {
                "status": "success",
                "task_arn": f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                "cluster": "test_cluster",
            },
        )

        logs_hook_mock.assert_called_once_with(
            aws_conn_id=self.ecs.aws_conn_id,
            region_name="logs-region",
            verify="/path/to/ca-bundle.pem",
            config=botocore_config,
        )

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.utils.task_log_fetcher.AwsTaskLogFetcher", autospec=True)
    def test_container_name_in_log_stream(self, client_mock, log_fetcher_mock):
        container_name = "container-name"
        prefix = "prefix"
        self.set_up_operator(
            awslogs_group="awslogs-group", awslogs_stream_prefix=prefix, container_name=container_name
        )

        assert self.ecs._get_logs_stream_name().startswith(f"{prefix}/{container_name}/")

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch("airflow.providers.amazon.aws.operators.ecs.sleep", return_value=None, autospec=True)
    def test_container_name_not_set(self, sleep_mock, client_mock):
        self.set_up_operator(
            awslogs_group="awslogs-group",
            awslogs_stream_prefix="prefix",
            container_name=None,
        )
        client_mock.run_task.return_value = RESPONSE_WITHOUT_NAME
        client_mock.describe_tasks.side_effect = [
            {"tasks": [{"containers": []}]},
            {"tasks": [{"containers": [{"name": "resolved-container"}]}]},
        ]
        self.ecs._start_task()
        assert client_mock.describe_tasks.call_count == 2
        assert self.ecs.container_name == "resolved-container"

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch.object(EcsBaseOperator, "log")
    @mock.patch("airflow.providers.amazon.aws.operators.ecs.sleep", return_value=None, autospec=True)
    def test_container_name_resolution_fails_logs_message(self, sleep_mock, log_mock, client_mock):
        self.set_up_operator(
            awslogs_group="test-group",
            awslogs_stream_prefix="prefix",
            container_name=None,
        )
        client_mock.run_task.return_value = RESPONSE_WITHOUT_NAME
        client_mock.describe_tasks.return_value = {"tasks": [{"containers": [{"name": None}]}]}

        self.ecs._start_task()

        assert client_mock.describe_tasks.call_count == 2
        assert self.ecs.container_name is None
        log_mock.info.assert_called_with(
            "Could not find container name, required for the log stream after 2 tries"
        )

    @mock.patch.object(EcsBaseOperator, "client")
    def test_container_name_not_polled(self, client_mock):
        self.set_up_operator(
            awslogs_group=None,
            awslogs_stream_prefix=None,
            container_name=None,
        )
        client_mock.run_task.return_value = RESPONSE_WITHOUT_NAME
        self.ecs._start_task()
        assert client_mock.describe_tasks.call_count == 0

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch.object(EcsRunTaskOperator, "_wait_for_task_ended", autospec=True)
    @pytest.mark.parametrize(
        "stop_task_on_failure", [True, False], ids=["cleanup-on-failure", "preserve-on-failure"]
    )
    def test_cleanup_on_post_start_failure(self, wait_mock, client_mock, stop_task_on_failure):
        """
        Ensure that if an ECS task is started successfully but a subsequent
        post-start step fails (e.g. DescribeTasks permission denied),
        the operator attempts best-effort cleanup.
        """
        self.set_up_operator(
            launch_type="FARGATE",
            capacity_provider_strategy=None,
            platform_version=None,
            tags=None,
            volume_configurations=None,
            stop_task_on_failure=stop_task_on_failure,
            cancel_on_kill=False,
        )

        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        waiter_error = WaiterError(
            "AccessDeniedException",
            "Not authorized to perform ecs:DescribeTasks",
            {},
        )

        wait_mock.side_effect = waiter_error

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(WaiterError) as exc:
            self.ecs.execute(mock_context)

        # Original exception must propagate unchanged.
        assert exc.value is waiter_error

        if stop_task_on_failure:
            client_mock.stop_task.assert_called_once_with(
                cluster="c",
                task=f"arn:aws:ecs:us-east-1:012345678910:task/{TASK_ID}",
                reason=mock.ANY,
            )
        else:
            client_mock.stop_task.assert_not_called()

    @mock.patch.object(EcsBaseOperator, "client")
    @mock.patch.object(EcsRunTaskOperator, "_wait_for_task_ended", autospec=True)
    def test_cleanup_failure_does_not_mask_original_exception(self, wait_mock, client_mock):
        """
        Ensure that failure during ECS cleanup does not override
        the original post-start exception.
        """
        self.set_up_operator(
            launch_type="FARGATE",
            capacity_provider_strategy=None,
            platform_version=None,
            tags=None,
            volume_configurations=None,
            stop_task_on_failure=True,
        )

        client_mock.run_task.return_value = RESPONSE_WITHOUT_FAILURES

        waiter_error = WaiterError(
            "AccessDeniedException",
            "Not authorized to perform ecs:DescribeTasks",
            {},
        )
        wait_mock.side_effect = waiter_error

        cleanup_error = ClientError(
            error_response={
                "Error": {
                    "Code": "AccessDeniedException",
                    "Message": "Not authorized to perform ecs:StopTask",
                }
            },
            operation_name="StopTask",
        )
        client_mock.stop_task.side_effect = cleanup_error

        mock_ti = mock.MagicMock()
        mock_context = {"ti": mock_ti, "task_instance": mock_ti}

        with pytest.raises(WaiterError) as exc:
            self.ecs.execute(mock_context)

        # Original exception must be preserved.
        assert exc.value is waiter_error

        # Cleanup attempted despite failure.
        client_mock.stop_task.assert_called_once()


class TestEcsCreateClusterOperator(EcsBaseTestCase):
    @pytest.mark.parametrize(("waiter_delay", "waiter_max_attempts"), WAITERS_TEST_CASES)
    def test_execute_with_waiter(self, patch_hook_waiters, waiter_delay, waiter_max_attempts):
        mocked_waiters = mock.MagicMock(name="MockedHookWaitersMethod")
        patch_hook_waiters.return_value = mocked_waiters
        op = EcsCreateClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            wait_for_completion=True,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
        )
        with mock.patch.object(self.client, "create_cluster", autospec=True) as mock_client_method:
            result = op.execute({})
            mock_client_method.assert_called_once_with(clusterName=CLUSTER_NAME)
        patch_hook_waiters.assert_called_once_with(ANY, "cluster_active")

        expected_waiter_config = {}
        if waiter_delay:
            expected_waiter_config["Delay"] = waiter_delay
        if waiter_max_attempts:
            expected_waiter_config["MaxAttempts"] = waiter_max_attempts
        mocked_waiters.wait.assert_called_once_with(clusters=mock.ANY, WaiterConfig=expected_waiter_config)
        assert result is not None

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(EcsCreateClusterOperator, "client")
    def test_execute_deferrable(self, mock_client: MagicMock, wait_for_completion):
        op = EcsCreateClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            deferrable=True,
            wait_for_completion=wait_for_completion,
            waiter_delay=12,
            waiter_max_attempts=34,
        )
        mock_client.create_cluster.return_value = {
            "cluster": {"status": EcsClusterStates.PROVISIONING, "clusterArn": "my arn"}
        }

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as defer,
        ):
            op.execute(context={})

        assert defer.value.trigger.waiter_delay == 12
        assert defer.value.trigger.attempts == 34

    def test_execute_immediate_create(self, patch_hook_waiters):
        """Test if cluster created during initial request."""
        op = EcsCreateClusterOperator(task_id="task", cluster_name=CLUSTER_NAME, wait_for_completion=True)
        with mock.patch.object(self.client, "create_cluster", autospec=True) as mock_client_method:
            mock_client_method.return_value = {"cluster": {"status": "ACTIVE", "foo": "bar"}}
            result = op.execute({})
            mock_client_method.assert_called_once_with(clusterName=CLUSTER_NAME)
        patch_hook_waiters.assert_not_called()
        assert result == {"status": "ACTIVE", "foo": "bar"}

    def test_execute_without_waiter(self, patch_hook_waiters):
        op = EcsCreateClusterOperator(task_id="task", cluster_name=CLUSTER_NAME, wait_for_completion=False)
        with mock.patch.object(self.client, "create_cluster", autospec=True) as mock_client_method:
            result = op.execute({})
            mock_client_method.assert_called_once_with(clusterName=CLUSTER_NAME)
        patch_hook_waiters.assert_not_called()
        assert result is not None

    def test_template_fields(self):
        op = EcsCreateClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            deferrable=True,
            waiter_delay=12,
            waiter_max_attempts=34,
        )

        validate_template_fields(op)


class TestEcsDeleteClusterOperator(EcsBaseTestCase):
    @pytest.mark.parametrize(("waiter_delay", "waiter_max_attempts"), WAITERS_TEST_CASES)
    def test_execute_with_waiter(self, patch_hook_waiters, waiter_delay, waiter_max_attempts):
        mocked_waiters = mock.MagicMock(name="MockedHookWaitersMethod")
        patch_hook_waiters.return_value = mocked_waiters
        op = EcsDeleteClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            wait_for_completion=True,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
        )

        with mock.patch.object(self.client, "delete_cluster", autospec=True) as mock_client_method:
            result = op.execute({})
            mock_client_method.assert_called_once_with(cluster=CLUSTER_NAME)
        patch_hook_waiters.assert_called_once_with(ANY, "cluster_inactive")

        expected_waiter_config = {}
        if waiter_delay:
            expected_waiter_config["Delay"] = waiter_delay
        if waiter_max_attempts:
            expected_waiter_config["MaxAttempts"] = waiter_max_attempts
        mocked_waiters.wait.assert_called_once_with(clusters=mock.ANY, WaiterConfig=expected_waiter_config)
        assert result is not None

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(EcsDeleteClusterOperator, "client")
    def test_execute_deferrable(self, mock_client: MagicMock, wait_for_completion):
        op = EcsDeleteClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            deferrable=True,
            wait_for_completion=wait_for_completion,
            waiter_delay=12,
            waiter_max_attempts=34,
        )
        mock_client.delete_cluster.return_value = {
            "cluster": {"status": EcsClusterStates.DEPROVISIONING, "clusterArn": "my arn"}
        }

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as defer,
        ):
            op.execute(context={})

        assert defer.value.trigger.waiter_delay == 12
        assert defer.value.trigger.attempts == 34

    def test_execute_immediate_delete(self, patch_hook_waiters):
        """Test if cluster deleted during initial request."""
        op = EcsDeleteClusterOperator(task_id="task", cluster_name=CLUSTER_NAME, wait_for_completion=True)
        with mock.patch.object(self.client, "delete_cluster", autospec=True) as mock_client_method:
            mock_client_method.return_value = {"cluster": {"status": "INACTIVE", "foo": "bar"}}
            result = op.execute({})
            mock_client_method.assert_called_once_with(cluster=CLUSTER_NAME)
        patch_hook_waiters.assert_not_called()
        assert result == {"status": "INACTIVE", "foo": "bar"}

    def test_execute_without_waiter(self, patch_hook_waiters):
        op = EcsDeleteClusterOperator(task_id="task", cluster_name=CLUSTER_NAME, wait_for_completion=False)
        with mock.patch.object(self.client, "delete_cluster", autospec=True) as mock_client_method:
            result = op.execute({})
            mock_client_method.assert_called_once_with(cluster=CLUSTER_NAME)
        patch_hook_waiters.assert_not_called()
        assert result is not None

    def test_template_fields(self):
        op = EcsDeleteClusterOperator(
            task_id="task",
            cluster_name=CLUSTER_NAME,
            deferrable=True,
            waiter_delay=12,
            waiter_max_attempts=34,
        )

        validate_template_fields(op)


class TestEcsDeregisterTaskDefinitionOperator(EcsBaseTestCase):
    def test_execute_immediate_delete(self):
        """Test if task definition deleted during initial request."""
        op = EcsDeregisterTaskDefinitionOperator(task_id="task", task_definition=TASK_DEFINITION_NAME)
        with mock.patch.object(
            self.client, "deregister_task_definition", autospec=True
        ) as mock_client_method:
            mock_client_method.return_value = {
                "taskDefinition": {"status": "INACTIVE", "taskDefinitionArn": "foo-bar"}
            }
            result = op.execute({})
            mock_client_method.assert_called_once_with(taskDefinition=TASK_DEFINITION_NAME)
        assert result == "foo-bar"

    def test_template_fields(self):
        op = EcsDeregisterTaskDefinitionOperator(task_id="task", task_definition=TASK_DEFINITION_NAME)

        validate_template_fields(op)


class TestEcsRegisterTaskDefinitionOperator(EcsBaseTestCase):
    def test_execute_immediate_create(self):
        """Test if task definition created during initial request."""
        mock_ti = mock.MagicMock(name="MockedTaskInstance")
        expected_task_definition_config = {
            "family": "family_name",
            "containerDefinitions": [
                {
                    "name": CONTAINER_NAME,
                    "image": "ubuntu",
                    "workingDirectory": "/usr/bin",
                    "entryPoint": ["sh", "-c"],
                    "command": ["ls"],
                }
            ],
            "cpu": "256",
            "memory": "512",
            "networkMode": "awsvpc",
        }
        op = EcsRegisterTaskDefinitionOperator(task_id="task", **TASK_DEFINITION_CONFIG)

        with mock.patch.object(self.client, "register_task_definition", autospec=True) as mock_client_method:
            mock_client_method.return_value = {
                "taskDefinition": {"status": "ACTIVE", "taskDefinitionArn": "foo-bar"}
            }
            result = op.execute({"ti": mock_ti})
            mock_client_method.assert_called_once_with(**expected_task_definition_config)

        mock_ti.xcom_push.assert_called_once_with(key="task_definition_arn", value="foo-bar")
        assert result == "foo-bar"

    def test_template_fields(self):
        op = EcsRegisterTaskDefinitionOperator(task_id="task", **TASK_DEFINITION_CONFIG)

        validate_template_fields(op)
