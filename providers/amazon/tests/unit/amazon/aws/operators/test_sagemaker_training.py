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

import inspect
from datetime import datetime
from unittest import mock
from unittest.mock import ANY

import pytest
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.sagemaker import LogState, SageMakerHook
from airflow.providers.amazon.aws.operators import sagemaker
from airflow.providers.amazon.aws.operators.sagemaker import SageMakerBaseOperator, SageMakerTrainingOperator
from airflow.providers.amazon.aws.triggers.sagemaker import (
    SageMakerTrigger,
)
from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.compat.sdk import DAG, AirflowException, TaskDeferred
from airflow.providers.openlineage.extractors import OperatorLineage

from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

EXPECTED_INTEGER_FIELDS: list[list[str]] = [
    ["ResourceConfig", "InstanceCount"],
    ["ResourceConfig", "VolumeSizeInGB"],
    ["StoppingCondition", "MaxRuntimeInSeconds"],
]

CREATE_TRAINING_PARAMS = {
    "AlgorithmSpecification": {"TrainingImage": "image_name", "TrainingInputMode": "File"},
    "RoleArn": "arn:aws:iam:role/test-role",
    "OutputDataConfig": {"S3OutputPath": "output_path"},
    "ResourceConfig": {"InstanceCount": "2", "InstanceType": "ml.c6g.8xlarge", "VolumeSizeInGB": "50"},
    "TrainingJobName": "job_name",
    "HyperParameters": {"k": "10", "feature_dim": "784", "mini_batch_size": "500", "force_dense": "True"},
    "StoppingCondition": {"MaxRuntimeInSeconds": "3600"},
    "InputDataConfig": [
        {
            "ChannelName": "train",
            "DataSource": {
                "S3DataSource": {
                    "S3DataType": "S3Prefix",
                    "S3Uri": "s3_uri",
                    "S3DataDistributionType": "FullyReplicated",
                }
            },
            "CompressionType": "None",
            "RecordWrapperType": "None",
        }
    ],
}


REGION_NAME = "eu-west-2"
VERIFY = False
BOTOCORE_CONFIG = {"read_timeout": 42}


class TestSageMakerTrainingOperator:
    def setup_method(self):
        self.sagemaker = SageMakerTrainingOperator(
            task_id="test_sagemaker_operator",
            config=CREATE_TRAINING_PARAMS.copy(),
            wait_for_completion=False,
            check_interval=5,
        )

    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_integer_fields(self, _, mock_training, mock_desc, __):
        mock_desc.side_effect = [ClientError({"Error": {"Code": "ValidationException"}}, "op"), None]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.execute({})
        assert self.sagemaker.integer_fields == EXPECTED_INTEGER_FIELDS
        for key1, key2 in EXPECTED_INTEGER_FIELDS:
            assert self.sagemaker.config[key1][key2] == int(self.sagemaker.config[key1][key2])

    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_execute_without_check_if_job_exists(self, _, mock_training, mock_desc, __):
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.check_if_job_exists = False
        self.sagemaker._check_if_job_exists = mock.create_autospec(self.sagemaker._check_if_job_exists)
        self.sagemaker.execute({})
        self.sagemaker._check_if_job_exists.assert_not_called()
        mock_training.assert_called_once_with(
            ANY,
            CREATE_TRAINING_PARAMS,
            wait_for_completion=False,
            print_log=False,
            check_interval=5,
            max_ingestion_time=None,
        )

    @staticmethod
    def _task_state_store(stored_job_name=None):
        store = mock.MagicMock(spec_set=["get", "set"])
        store.get.return_value = stored_job_name
        return store

    @pytest.mark.parametrize(
        ("status", "active", "succeeded"),
        [
            ("InProgress", True, False),
            ("Stopping", False, False),
            ("Completed", False, True),
            ("Failed", False, False),
            ("Stopped", False, False),
        ],
    )
    def test_job_status_mapping(self, status, active, succeeded):
        assert self.sagemaker.is_job_active(status) is active
        assert self.sagemaker.is_job_succeeded(status) is succeeded

    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_durable_disabled_ignores_the_stored_job(self, _, mock_training, mock_desc, __):
        mock_desc.side_effect = [ClientError({"Error": {"Code": "ValidationException"}}, "op"), None]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.durable = False
        store = self._task_state_store("previously_running_job")

        self.sagemaker.execute({"task_state_store": store})

        mock_training.assert_called_once()
        store.get.assert_not_called()
        assert get_non_reserved_task_state_writes(store) == []

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_durable_persists_the_submitted_job_name(self, _, mock_training, mock_desc, __):
        mock_desc.side_effect = [ClientError({"Error": {"Code": "ValidationException"}}, "op"), None]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        store = self._task_state_store()

        self.sagemaker.execute({"task_state_store": store})

        assert get_non_reserved_task_state_writes(store) == [
            mock.call("sagemaker_training_job_name", "job_name")
        ]

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @mock.patch.object(SageMakerHook, "configure_s3_resources", autospec=True)
    @mock.patch.object(SageMakerHook, "stop_training_job", autospec=True)
    def test_durable_reconnects_to_a_running_job(
        self, mock_stop, mock_configure_s3, _, mock_training, mock_desc, mock_poll
    ):
        mock_desc.return_value = {"TrainingJobStatus": "InProgress"}
        self.sagemaker.cancel_on_kill = True
        store = self._task_state_store("previously_running_job")
        mock_poll.side_effect = lambda *a, **k: self.sagemaker.on_kill()

        result = self.sagemaker.execute({"task_state_store": store})

        mock_stop.assert_called_once_with(ANY, "previously_running_job")

        mock_training.assert_not_called()
        mock_configure_s3.assert_not_called()
        # autospec leaves the hook instance as args[0], so the job name is args[1].
        assert mock_poll.call_args.args[1] == "previously_running_job"
        assert result == {"Training": ""}
        assert self.sagemaker.serialized_training_data == ""

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "wait_for_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    def test_execute_returns_overridden_serialize_result(self, mock_desc, _):
        class TrimmedTrainingOperator(SageMakerTrainingOperator):
            def serialize_result(self, job_name: str) -> dict[str, dict]:
                return {"trimmed": {"job_name": job_name}}

        mock_desc.return_value = {"TrainingJobStatus": "InProgress"}
        op = TrimmedTrainingOperator(task_id="test_sagemaker_operator", config=CREATE_TRAINING_PARAMS.copy())

        result = op.execute({"task_state_store": self._task_state_store("previously_running_job")})

        assert result == {"trimmed": {"job_name": "previously_running_job"}}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @mock.patch.object(SageMakerHook, "configure_s3_resources", autospec=True)
    def test_durable_returns_the_result_of_an_already_completed_job(
        self, mock_configure_s3, _, mock_training, mock_desc, mock_poll
    ):
        mock_desc.return_value = {"TrainingJobStatus": "Completed"}
        store = self._task_state_store("previously_completed_job")

        result = self.sagemaker.execute({"task_state_store": store})

        mock_training.assert_not_called()
        mock_configure_s3.assert_not_called()
        mock_poll.assert_not_called()
        assert get_non_reserved_task_state_writes(store) == []
        assert result == {"Training": ""}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_durable_resubmits_when_the_stored_job_is_unknown(self, _, mock_training, mock_desc, __):
        # The stored name is unresolvable after a region or connection change.
        # Only the status lookup for the stored name fails; the describe behind serialize_result works.
        mock_desc.side_effect = [ClientError({"Error": {"Code": "ValidationException"}}, "op"), {}]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.check_if_job_exists = False
        store = self._task_state_store("job_from_another_account")

        self.sagemaker.execute({"task_state_store": store})

        mock_training.assert_called_once()
        assert get_non_reserved_task_state_writes(store) == [
            mock.call("sagemaker_training_job_name", "job_name")
        ]

    def test_unknown_job_status_is_neither_active_nor_succeeded(self):
        assert self.sagemaker.is_job_active("NOT_FOUND") is False
        assert self.sagemaker.is_job_succeeded("NOT_FOUND") is False

    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    def test_get_job_status_reraises_other_client_errors(self, mock_desc):
        error = ClientError({"Error": {"Code": "AccessDeniedException"}}, "op")
        mock_desc.side_effect = error

        with pytest.raises(ClientError) as raised:
            self.sagemaker.get_job_status("job_name", {})

        assert raised.value is error

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS,
        reason="ResumableJobMixin reconnect requires task_state_store, available in Airflow 3.3+",
    )
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @pytest.mark.parametrize("stored_status", ["Failed", "Stopped", "Stopping"])
    def test_durable_resubmits_when_the_stored_job_is_not_running(
        self, _, mock_training, mock_desc, __, stored_status
    ):
        mock_desc.return_value = {"TrainingJobStatus": stored_status}
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.check_if_job_exists = False
        store = self._task_state_store("previously_failed_job")

        self.sagemaker.execute({"task_state_store": store})

        mock_training.assert_called_once()
        assert get_non_reserved_task_state_writes(store) == [
            mock.call("sagemaker_training_job_name", "job_name")
        ]

    @pytest.mark.parametrize("durable", [True, False])
    def test_durable_is_a_named_parameter(self, durable):
        # Below 3.3 the compat stand-in's plain mixin __init__ is not wrapped by BaseOperatorMeta,
        # so only the signature assertion catches a regression on the version we run here.
        assert "durable" in inspect.signature(SageMakerTrainingOperator.__init__).parameters

        with DAG(
            dag_id="test_sagemaker_durable_default_args",
            schedule=None,
            start_date=datetime(2024, 1, 1),
            default_args={"durable": durable},
        ):
            operator = SageMakerTrainingOperator(
                task_id="test_sagemaker_operator",
                config=CREATE_TRAINING_PARAMS.copy(),
            )
            mapped = SageMakerTrainingOperator.partial(
                task_id="test_sagemaker_mapped",
                durable=durable,
            ).expand(config=[CREATE_TRAINING_PARAMS.copy()])

        expected = durable if AIRFLOW_V_3_3_PLUS else False
        assert operator.durable is expected
        assert mapped.partial_kwargs["durable"] is durable

    @mock.patch.object(SageMakerHook, "stop_training_job", autospec=True)
    def test_on_kill_does_nothing_by_default(self, mock_stop):
        self.sagemaker._training_job_name = "job_name"

        self.sagemaker.on_kill()

        mock_stop.assert_not_called()

    @mock.patch.object(SageMakerHook, "stop_training_job", autospec=True)
    def test_on_kill_does_nothing_before_the_job_is_submitted(self, mock_stop):
        self.sagemaker.cancel_on_kill = True

        self.sagemaker.on_kill()

        mock_stop.assert_not_called()

    @mock.patch.object(SageMakerHook, "stop_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @mock.patch.object(SageMakerHook, "wait_for_training_job", autospec=True)
    def test_on_kill_stops_a_job_killed_during_submit(self, __, _, mock_training, mock_desc, mock_stop):
        # A kill landing while create_training_job is in flight must still find a name to stop, which
        # only holds while the name is recorded before the submit call.
        sagemaker_op = SageMakerTrainingOperator(
            task_id="test_sagemaker_operator",
            config=CREATE_TRAINING_PARAMS.copy(),
            wait_for_completion=True,
            check_interval=5,
            check_if_job_exists=False,
            print_log=False,
            cancel_on_kill=True,
        )
        mock_training.side_effect = lambda _self, *args, **kwargs: (
            sagemaker_op.on_kill(),
            {"TrainingJobArn": "test_arn", "ResponseMetadata": {"HTTPStatusCode": 200}},
        )[1]

        sagemaker_op.execute({})

        mock_stop.assert_called_once_with(ANY, "job_name")

    @mock.patch.object(SageMakerHook, "stop_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @mock.patch.object(SageMakerHook, "wait_for_training_job", autospec=True)
    def test_on_kill_stops_the_renamed_job(self, __, _, mock_training, mock_desc, mock_stop):
        # The job name is rewritten with a timestamp suffix when one already exists; on_kill has to
        # stop the name that was actually submitted.
        mock_desc.side_effect = [None, ClientError({"Error": {"Code": "ValidationException"}}, "op"), None]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.cancel_on_kill = True

        self.sagemaker.execute({})
        self.sagemaker.on_kill()

        submitted_name = self.sagemaker.config["TrainingJobName"]
        assert submitted_name != "job_name"
        mock_stop.assert_called_once_with(ANY, submitted_name)

    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    def test_execute_with_failure(self, mock_training, mock_desc):
        mock_desc.side_effect = [ClientError({"Error": {"Code": "ValidationException"}}, "op")]
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 404},
        }
        with pytest.raises(AirflowException):
            self.sagemaker.execute({})

    @mock.patch(
        "airflow.providers.amazon.aws.operators.sagemaker.SageMakerTrainingOperator.defer", autospec=True
    )
    @mock.patch.object(
        SageMakerHook,
        "describe_training_job_with_log",
        return_value=(
            LogState.JOB_COMPLETE,
            {
                "TrainingJobStatus": "Completed",
                "ResourceConfig": {"InstanceCount": 1},
                "TrainingEndTime": datetime(2023, 5, 15),
                "TrainingStartTime": datetime(2023, 5, 16),
            },
            50,
        ),
        autospec=True,
    )
    @mock.patch.object(
        SageMakerHook,
        "describe_training_job",
        return_value={
            "TrainingJobStatus": "Completed",
            "ResourceConfig": {"InstanceCount": 1},
            "TrainingEndTime": datetime(2023, 5, 15),
            "TrainingStartTime": datetime(2023, 5, 16),
        },
        autospec=True,
    )
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    def test_operator_complete_before_defer(
        self,
        mock_training,
        mock_describe_training_job,
        mock_describe_training_job_with_log,
        mock_defer,
    ):
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.deferrable = True
        self.sagemaker.wait_for_completion = True
        self.sagemaker.check_if_job_exists = False

        self.sagemaker.execute(context=None)
        assert not mock_defer.called

    @mock.patch.object(
        SageMakerHook,
        "describe_training_job_with_log",
        return_value=(
            LogState.WAIT_IN_PROGRESS,
            {
                "TrainingJobStatus": "Training",
                "ResourceConfig": {"InstanceCount": 1},
                "TrainingEndTime": datetime(2023, 5, 15),
                "TrainingStartTime": datetime(2023, 5, 16),
            },
            50,
        ),
        autospec=True,
    )
    @mock.patch.object(
        SageMakerHook,
        "describe_training_job",
        return_value={
            "TrainingJobStatus": "Training",
            "ResourceConfig": {"InstanceCount": 1},
            "TrainingEndTime": datetime(2023, 5, 15),
            "TrainingStartTime": datetime(2023, 5, 16),
        },
        autospec=True,
    )
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    def test_operator_defer(
        self,
        mock_training,
        mock_describe_training_job,
        mock_describe_training_job_with_log,
    ):
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.deferrable = True
        self.sagemaker.wait_for_completion = True
        self.sagemaker.check_if_job_exists = False
        self.sagemaker.print_log = False

        with pytest.raises(TaskDeferred) as exc:
            self.sagemaker.execute(context=None)
        assert isinstance(exc.value.trigger, SageMakerTrigger), "Trigger is not a SagemakerTrigger"

    @mock.patch.object(
        SageMakerHook,
        "describe_training_job",
        return_value={
            "TrainingJobStatus": "Training",
            "ResourceConfig": {"InstanceCount": 1},
            "TrainingEndTime": datetime(2023, 5, 15),
            "TrainingStartTime": datetime(2023, 5, 16),
        },
        autospec=True,
    )
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    def test_deferred_trigger_receives_hook_configuration(self, mock_training, mock_describe_training_job):
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.deferrable = True
        self.sagemaker.wait_for_completion = True
        self.sagemaker.check_if_job_exists = False
        self.sagemaker.print_log = False
        self.sagemaker.region_name = REGION_NAME
        self.sagemaker.verify = VERIFY
        self.sagemaker.botocore_config = BOTOCORE_CONFIG

        with pytest.raises(TaskDeferred) as exc:
            self.sagemaker.execute(context=None)

        assert exc.value.trigger.region_name == REGION_NAME
        assert exc.value.trigger.verify == VERIFY
        assert exc.value.trigger.botocore_config == BOTOCORE_CONFIG

    @pytest.mark.parametrize("cancel_on_kill", [True, False])
    @mock.patch.object(SageMakerHook, "describe_training_job", autospec=True)
    @mock.patch.object(SageMakerHook, "create_training_job", autospec=True)
    def test_deferred_trigger_receives_stop_on_kill(
        self, mock_training, mock_describe_training_job, cancel_on_kill
    ):
        mock_training.return_value = {
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        mock_describe_training_job.return_value = {"TrainingJobStatus": "InProgress"}
        sagemaker = SageMakerTrainingOperator(
            task_id="test_sagemaker_operator",
            config=CREATE_TRAINING_PARAMS.copy(),
            check_if_job_exists=False,
            print_log=False,
            deferrable=True,
            cancel_on_kill=cancel_on_kill,
        )

        with pytest.raises(TaskDeferred) as exc:
            sagemaker.execute(context=None)

        assert exc.value.trigger.cancel_on_kill is cancel_on_kill

    @mock.patch.object(
        SageMakerHook,
        "describe_training_job",
        return_value={
            "InputDataConfig": [
                {
                    "DataSource": {"S3DataSource": {"S3Uri": "s3://input-bucket/input-path"}},
                }
            ],
            "ModelArtifacts": {"S3ModelArtifacts": "s3://model-bucket/model-path"},
        },
        autospec=True,
    )
    @mock.patch.object(
        SageMakerHook,
        "create_training_job",
        return_value={
            "TrainingJobArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        },
        autospec=True,
    )
    @mock.patch.object(SageMakerBaseOperator, "_check_if_job_exists", return_value=False, autospec=True)
    @mock.patch.object(SageMakerHook, "check_training_status_with_log", autospec=True)
    def test_execute_openlineage_data(self, _, mock_exists, mock_training, mock_desc):
        self.sagemaker.execute({})
        assert self.sagemaker.get_openlineage_facets_on_complete(None) == OperatorLineage(
            inputs=[Dataset(namespace="s3://input-bucket", name="input-path")],
            outputs=[Dataset(namespace="s3://model-bucket", name="model-path")],
        )

    def test_template_fields(self):
        validate_template_fields(self.sagemaker)
