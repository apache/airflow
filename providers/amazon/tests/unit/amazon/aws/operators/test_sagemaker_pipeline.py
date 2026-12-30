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

from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import ANY

import pytest

from airflow.providers.amazon.aws.hooks.sagemaker import SageMakerHook
from airflow.providers.amazon.aws.operators.sagemaker import (
    SageMakerStartPipelineOperator,
    SageMakerStopPipelineOperator,
)
from airflow.providers.amazon.aws.triggers.sagemaker import SageMakerPipelineTrigger
from airflow.providers.common.compat.sdk import TaskDeferred

from unit.amazon.aws.utils.test_deferral import expect_deferral_warning
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

if TYPE_CHECKING:
    from unittest.mock import MagicMock


REGION_NAME = "eu-west-2"
VERIFY = False
BOTOCORE_CONFIG = {"read_timeout": 42}


class TestSageMakerStartPipelineOperator:
    @mock.patch.object(SageMakerHook, "start_pipeline", autospec=True)
    @mock.patch.object(SageMakerHook, "check_status", autospec=True)
    def test_execute(self, check_status, start_pipeline):
        op = SageMakerStartPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_name="my_pipeline",
            display_name="test_disp_name",
            pipeline_params={"is_a_test": "yes"},
            wait_for_completion=True,
            check_interval=12,
            verbose=False,
        )

        op.execute({})

        start_pipeline.assert_called_once_with(
            ANY,
            pipeline_name="my_pipeline",
            display_name="test_disp_name",
            pipeline_params={"is_a_test": "yes"},
        )
        check_status.assert_called_once()

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(SageMakerHook, "start_pipeline", autospec=True)
    def test_defer(self, start_mock, wait_for_completion):
        op = SageMakerStartPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_name="my_pipeline",
            wait_for_completion=wait_for_completion,
            deferrable=True,
        )

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as defer,
        ):
            op.execute({})

        assert isinstance(defer.value.trigger, SageMakerPipelineTrigger)
        assert defer.value.trigger.waiter_type == SageMakerPipelineTrigger.Type.COMPLETE

    @mock.patch.object(SageMakerHook, "start_pipeline", autospec=True)
    def test_deferred_trigger_receives_hook_configuration(self, start_mock):
        op = SageMakerStartPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_name="my_pipeline",
            wait_for_completion=True,
            deferrable=True,
            region_name=REGION_NAME,
            verify=VERIFY,
            botocore_config=BOTOCORE_CONFIG,
        )

        with pytest.raises(TaskDeferred) as exc:
            op.execute({})

        assert exc.value.trigger.region_name == REGION_NAME
        assert exc.value.trigger.verify == VERIFY
        assert exc.value.trigger.botocore_config == BOTOCORE_CONFIG

    def test_template_fields(self):
        operator = SageMakerStartPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_name="my_pipeline",
        )
        validate_template_fields(operator)


class TestSageMakerStopPipelineOperator:
    @mock.patch.object(SageMakerHook, "stop_pipeline", autospec=True)
    def test_execute(self, stop_pipeline):
        op = SageMakerStopPipelineOperator(
            task_id="test_sagemaker_operator", pipeline_exec_arn="pipeline_arn"
        )

        op.execute({})

        stop_pipeline.assert_called_once_with(
            ANY,
            pipeline_exec_arn="pipeline_arn",
            fail_if_not_running=False,
        )

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(SageMakerHook, "stop_pipeline", autospec=True)
    def test_defer(self, stop_mock: MagicMock, wait_for_completion):
        stop_mock.return_value = "Stopping"
        op = SageMakerStopPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_exec_arn="my_pipeline_arn",
            wait_for_completion=wait_for_completion,
            deferrable=True,
        )

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as defer,
        ):
            op.execute({})

        assert isinstance(defer.value.trigger, SageMakerPipelineTrigger)
        assert defer.value.trigger.waiter_type == SageMakerPipelineTrigger.Type.STOPPED

    @mock.patch.object(SageMakerHook, "stop_pipeline", autospec=True)
    def test_deferred_trigger_receives_hook_configuration(self, stop_mock: MagicMock):
        stop_mock.return_value = "Stopping"
        op = SageMakerStopPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_exec_arn="my_pipeline_arn",
            wait_for_completion=True,
            deferrable=True,
            region_name=REGION_NAME,
            verify=VERIFY,
            botocore_config=BOTOCORE_CONFIG,
        )

        with pytest.raises(TaskDeferred) as exc:
            op.execute({})

        assert exc.value.trigger.region_name == REGION_NAME
        assert exc.value.trigger.verify == VERIFY
        assert exc.value.trigger.botocore_config == BOTOCORE_CONFIG

    def test_template_fields(self):
        operator = SageMakerStopPipelineOperator(
            task_id="test_sagemaker_operator",
            pipeline_exec_arn="my_pipeline_arn",
            deferrable=True,
        )
        validate_template_fields(operator)
