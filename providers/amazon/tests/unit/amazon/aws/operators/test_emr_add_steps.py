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

import itertools
import json
from datetime import timedelta
from pathlib import Path
from unittest.mock import ANY, MagicMock, call, patch

import pytest
from botocore.client import ClientMeta
from botocore.exceptions import ClientError
from jinja2 import StrictUndefined

from airflow.models import DAG, DagRun, TaskInstance
from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.triggers.emr import EmrAddStepsTrigger
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType

from tests_common.test_utils.compat import timezone
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.taskinstance import create_task_instance, render_template_fields
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_3_PLUS
from unit.amazon.aws.utils.boto_specs import get_client_class
from unit.amazon.aws.utils.test_deferral import expect_deferral_warning
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

DEFAULT_DATE = timezone.datetime(2017, 1, 1)
CLIENT_META = MagicMock(spec=ClientMeta, region_name="us-east-1", partition="aws")

ADD_STEPS_SUCCESS_RETURN = {"ResponseMetadata": {"HTTPStatusCode": 200}, "StepIds": ["s-2LH3R5GW3A53T"]}

TEMPLATE_SEARCHPATH = Path(__file__).parents[1].joinpath("config_templates").as_posix()


@pytest.fixture
def mocked_hook_client():
    with patch(
        "airflow.providers.amazon.aws.hooks.emr.EmrHook.conn", spec=get_client_class("emr"), meta=CLIENT_META
    ) as m:
        yield m


def _build_context(**extra):
    return {"ti": MagicMock(spec_set=["stats_tags", "xcom_push"], stats_tags={}), **extra}


class TestEmrAddStepsOperator:
    # When
    _config = [
        {
            "Name": "test_step",
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": ["/usr/lib/spark/bin/run-example", "{{ macros.ds_add(ds, -1) }}", "{{ ds }}"],
            },
        }
    ]

    def setup_method(self):
        self.args = {"owner": "airflow", "start_date": DEFAULT_DATE}
        self.operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=self._config,
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
        )

    def test_init(self):
        op = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=self._config,
        )
        assert op.job_flow_id == "j-8989898989"
        assert op.aws_conn_id == "aws_default"

    @pytest.mark.parametrize(
        ("job_flow_id", "job_flow_name"),
        [
            pytest.param("j-8989898989", "test_cluster", id="both-specified"),
            pytest.param(None, None, id="both-none"),
        ],
    )
    def test_validate_mutually_exclusive_args(self, job_flow_id, job_flow_name):
        error_message = r"Exactly one of job_flow_id or job_flow_name must be specified\."
        with pytest.raises(AirflowException, match=error_message):
            EmrAddStepsOperator(
                task_id="test_validate_mutually_exclusive_args",
                job_flow_id=job_flow_id,
                job_flow_name=job_flow_name,
            )

    @pytest.mark.db_test
    def test_render_template(self, session, clean_dags_dagruns_and_dagbundles, testing_dag_bundle):
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            sync_dag_to_db(self.operator.dag)
            dag_version = DagVersion.get_latest_version(self.operator.dag.dag_id)
            dag_run = DagRun(
                dag_id=self.operator.dag.dag_id,
                logical_date=DEFAULT_DATE,
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                run_after=timezone.utcnow(),
            )
            ti = create_task_instance(
                task=self.operator,
                run_id=dag_run.run_id,
                dag_version_id=dag_version.id,
            )
        else:
            dag_run = DagRun(
                dag_id=self.operator.dag.dag_id,
                execution_date=DEFAULT_DATE,
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
            )
            ti = TaskInstance(task=self.operator)
        ti.dag_run = dag_run
        render_template_fields(ti, self.operator)

        expected_args = [
            {
                "Name": "test_step",
                "ActionOnFailure": "CONTINUE",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": [
                        "/usr/lib/spark/bin/run-example",
                        (DEFAULT_DATE - timedelta(days=1)).strftime("%Y-%m-%d"),
                        DEFAULT_DATE.strftime("%Y-%m-%d"),
                    ],
                },
            }
        ]

        assert self.operator.steps == expected_args

    @pytest.mark.db_test
    def test_render_template_from_file(
        self, mocked_hook_client, session, clean_dags_dagruns_and_dagbundles, testing_dag_bundle
    ):
        dag = DAG(
            dag_id="test_file",
            schedule=None,
            default_args=self.args,
            template_searchpath=TEMPLATE_SEARCHPATH,
            template_undefined=StrictUndefined,
        )

        file_steps = [
            {
                "Name": "test_step1",
                "ActionOnFailure": "CONTINUE",
                "HadoopJarStep": {"Jar": "command-runner.jar", "Args": ["/usr/lib/spark/bin/run-example1"]},
            }
        ]

        mocked_hook_client.add_job_flow_steps.return_value = ADD_STEPS_SUCCESS_RETURN

        test_task = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps="steps.j2.json",
            dag=dag,
            do_xcom_push=False,
        )
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            sync_dag_to_db(dag)
            dag_version = DagVersion.get_latest_version(dag.dag_id)
            dag_run = DagRun(
                dag_id=dag.dag_id,
                logical_date=timezone.utcnow(),
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                run_after=timezone.utcnow(),
            )
            ti = create_task_instance(task=test_task, run_id=dag_run.run_id, dag_version_id=dag_version.id)
        else:
            dag_run = DagRun(
                dag_id=dag.dag_id,
                execution_date=timezone.utcnow(),
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
            )
            ti = TaskInstance(task=test_task)
        ti.dag_run = dag_run
        render_template_fields(ti, test_task)

        assert json.loads(test_task.steps) == file_steps

        # String in job_flow_overrides (i.e. from loaded as a file) is not "parsed" until inside execute()
        test_task.execute(_build_context())

        mocked_hook_client.add_job_flow_steps.assert_called_once_with(
            JobFlowId="j-8989898989", Steps=file_steps
        )

    def test_execute_returns_step_id(self, mocked_hook_client):
        mocked_hook_client.add_job_flow_steps.return_value = ADD_STEPS_SUCCESS_RETURN

        assert self.operator.execute(_build_context()) == ["s-2LH3R5GW3A53T"]

    def test_init_with_cluster_name(self, mocked_hook_client):
        mocked_hook_client.add_job_flow_steps.return_value = ADD_STEPS_SUCCESS_RETURN
        mock_context = _build_context()
        expected_job_flow_id = "j-1231231234"

        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_name="test_cluster",
            cluster_states=["RUNNING", "WAITING"],
            aws_conn_id="aws_default",
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
        )

        with patch(
            "airflow.providers.amazon.aws.hooks.emr.EmrHook.get_cluster_id_by_name",
            return_value=expected_job_flow_id,
            autospec=True,
        ):
            operator.execute(mock_context)

        mocked_ti = mock_context["ti"]
        mocked_ti.assert_has_calls(calls=[call.xcom_push(key="job_flow_id", value=expected_job_flow_id)])

    def test_init_with_nonexistent_cluster_name(self):
        cluster_name = "test_cluster"
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_name=cluster_name,
            cluster_states=["RUNNING", "WAITING"],
            aws_conn_id="aws_default",
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
        )

        with patch(
            "airflow.providers.amazon.aws.hooks.emr.EmrHook.get_cluster_id_by_name",
            return_value=None,
            autospec=True,
        ):
            error_match = rf"No cluster found for name: {cluster_name}"
            with pytest.raises(AirflowException, match=error_match):
                operator.execute(_build_context())

    def test_wait_for_completion(self, mocked_hook_client):
        job_flow_id = "j-8989898989"
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id=job_flow_id,
            aws_conn_id="aws_default",
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
            wait_for_completion=False,
        )

        with patch(
            "airflow.providers.amazon.aws.hooks.emr.EmrHook.add_job_flow_steps", autospec=True
        ) as mock_add_job_flow_steps:
            operator.execute(_build_context())

        mock_add_job_flow_steps.assert_called_once_with(
            ANY,
            job_flow_id=job_flow_id,
            steps=[],
            wait_for_completion=False,
            execution_role_arn=None,
        )

    @pytest.mark.parametrize(
        ("wait_for_completion", "deferrable"),
        [
            pytest.param(False, False, id="no_wait"),
            pytest.param(True, False, id="wait"),
            pytest.param(True, True, id="defer"),
            pytest.param(False, True, id="defer_overrides_no_wait"),
        ],
    )
    @patch("airflow.providers.amazon.aws.operators.emr.get_log_uri", autospec=True)
    @patch("airflow.providers.amazon.aws.hooks.emr.EmrHook.wait_for_steps", autospec=True)
    @patch("airflow.providers.amazon.aws.hooks.emr.EmrHook.add_job_flow_steps", autospec=True)
    def test_emr_add_steps_wait_combinations(
        self, mock_add_job_flow_steps, mock_wait_for_steps, mock_get_log_uri, wait_for_completion, deferrable
    ):
        mock_add_job_flow_steps.return_value = ["test_step_id"]
        mock_get_log_uri.return_value = "test/log/uri"
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
            wait_for_completion=wait_for_completion,
            deferrable=deferrable,
        )
        assert operator.wait_for_completion is wait_for_completion

        with expect_deferral_warning(deferrable=deferrable, wait_for_completion=wait_for_completion):
            if deferrable:
                with pytest.raises(TaskDeferred) as exc:
                    operator.execute(_build_context())
                assert isinstance(exc.value.trigger, EmrAddStepsTrigger)
            else:
                operator.execute(_build_context())

        assert mock_add_job_flow_steps.call_args.kwargs["wait_for_completion"] is False
        assert mock_wait_for_steps.called is (wait_for_completion and not deferrable)

    def test_template_fields(self):
        op = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=self._config,
        )
        validate_template_fields(op)

    @patch(
        "airflow.providers.amazon.aws.operators.emr.inject_parent_job_information_into_spark_properties",
        autospec=True,
    )
    def test_inject_openlineage_parent_job_information(self, mock_inject, mocked_hook_client):
        mock_inject.return_value = {
            "spark.openlineage.parentRunId": "parent-run-id",
            "spark.openlineage.parentJobName": "test_dag_id.test_task",
        }
        mocked_hook_client.add_job_flow_steps.return_value = ADD_STEPS_SUCCESS_RETURN
        steps = [
            {
                "Name": "spark-submit",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["spark-submit", "--deploy-mode", "cluster", "s3://bucket/job.py"],
                },
            },
            {
                "Name": "run-example",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["/usr/lib/spark/bin/run-example", "SparkPi", "10"],
                },
            },
            {
                "Name": "existing-parent-information",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": [
                        "spark-submit",
                        "--conf",
                        "spark.openlineage.parentRunId=existing-run-id",
                        "s3://bucket/job.py",
                    ],
                },
            },
            {
                "Name": "non-spark",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["bash", "-c", "echo done"],
                },
            },
            {
                "Name": "custom-jar",
                "HadoopJarStep": {
                    "Jar": "s3://bucket/job.jar",
                    "Args": ["spark-submit", "application-argument"],
                },
            },
            {
                "Name": "no-arguments",
                "HadoopJarStep": {"Jar": "command-runner.jar"},
            },
        ]
        context = _build_context()
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=steps,
            openlineage_inject_parent_job_info=True,
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
        )

        operator.execute(context)

        submitted_steps = mocked_hook_client.add_job_flow_steps.call_args.kwargs["Steps"]
        assert submitted_steps[0]["HadoopJarStep"]["Args"] == [
            "spark-submit",
            "--conf",
            "spark.openlineage.parentRunId=parent-run-id",
            "--conf",
            "spark.openlineage.parentJobName=test_dag_id.test_task",
            "--deploy-mode",
            "cluster",
            "s3://bucket/job.py",
        ]
        assert submitted_steps[1]["HadoopJarStep"]["Args"] == [
            "/usr/lib/spark/bin/run-example",
            "--conf",
            "spark.openlineage.parentRunId=parent-run-id",
            "--conf",
            "spark.openlineage.parentJobName=test_dag_id.test_task",
            "SparkPi",
            "10",
        ]
        assert submitted_steps[2:] == steps[2:]
        assert operator.steps == steps
        mock_inject.assert_called_once_with({}, context)

    @pytest.mark.parametrize(
        ("enabled", "parent_job_information", "expected_call_count"),
        [
            pytest.param(False, {"spark.openlineage.parentRunId": "parent-run-id"}, 0, id="disabled"),
            pytest.param(True, {}, 1, id="no-parent-information"),
        ],
    )
    @patch(
        "airflow.providers.amazon.aws.operators.emr.inject_parent_job_information_into_spark_properties",
        autospec=True,
    )
    def test_does_not_inject_openlineage_parent_job_information(
        self,
        mock_inject,
        enabled,
        parent_job_information,
        expected_call_count,
        mocked_hook_client,
    ):
        mock_inject.return_value = parent_job_information
        mocked_hook_client.add_job_flow_steps.return_value = ADD_STEPS_SUCCESS_RETURN
        steps = [
            {
                "Name": "spark-submit",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": ["spark-submit", "s3://bucket/job.py"],
                },
            }
        ]
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=steps,
            openlineage_inject_parent_job_info=enabled,
            dag=DAG("test_dag_id", schedule=None, default_args=self.args),
        )

        operator.execute(_build_context())

        submitted_steps = mocked_hook_client.add_job_flow_steps.call_args.kwargs["Steps"]
        assert submitted_steps == steps
        assert mock_inject.call_count == expected_call_count


@pytest.mark.skipif(
    not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
)
@patch("airflow.providers.amazon.aws.hooks.emr.EmrHook.wait_for_steps", autospec=True)
@patch("airflow.providers.amazon.aws.hooks.emr.EmrHook.add_job_flow_steps", autospec=True)
@patch("airflow.providers.amazon.aws.operators.emr.get_log_uri", autospec=True)
class TestEmrAddStepsOperatorDurable:
    STORED = {"job_flow_id": "j-8989898989", "step_ids": ["s-OLD1", "s-OLD2"]}
    NEW = {"job_flow_id": "j-8989898989", "step_ids": ["s-NEW"]}

    @staticmethod
    def _run(mocked_hook_client, stored, step_states=(), describe_error=None, wait_for_completion=True):
        if describe_error:
            mocked_hook_client.describe_step.side_effect = describe_error
        else:
            mocked_hook_client.describe_step.side_effect = itertools.cycle(
                {"Step": {"Status": {"State": state}}} for state in step_states
            )
        task_store = MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = stored
        operator = EmrAddStepsOperator(
            task_id="test_task",
            job_flow_id="j-8989898989",
            aws_conn_id="aws_default",
            steps=[],
            wait_for_completion=wait_for_completion,
        )
        result = operator.execute(_build_context(task_state_store=task_store))
        return result, task_store

    def test_adds_steps_without_reading_stored_ids_when_not_waiting(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client
    ):
        mock_add_steps.return_value = self.NEW["step_ids"]

        result, task_store = self._run(
            mocked_hook_client, self.STORED, ["COMPLETED", "COMPLETED"], wait_for_completion=False
        )

        assert result == self.NEW["step_ids"]
        task_store.get.assert_not_called()
        assert get_non_reserved_task_state_writes(task_store) == []
        mock_wait.assert_not_called()

    def test_persists_cluster_and_step_ids_on_fresh_submit(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client
    ):
        mock_add_steps.return_value = self.NEW["step_ids"]

        result, task_store = self._run(mocked_hook_client, None)

        assert result == self.NEW["step_ids"]
        assert get_non_reserved_task_state_writes(task_store) == [call("emr_add_steps", self.NEW)]
        mock_wait.assert_called_once_with(ANY, "j-8989898989", ["s-NEW"], 30, 60)

    @pytest.mark.parametrize(
        "step_states",
        [
            pytest.param(["RUNNING", "RUNNING"], id="running"),
            pytest.param(["COMPLETED", "PENDING"], id="partly-done"),
        ],
    )
    def test_reconnects_to_active_steps(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client, step_states
    ):
        result, task_store = self._run(mocked_hook_client, self.STORED, step_states)

        assert result == self.STORED["step_ids"]
        mock_add_steps.assert_not_called()
        mock_wait.assert_called_once_with(ANY, "j-8989898989", self.STORED["step_ids"], 30, 60)
        assert get_non_reserved_task_state_writes(task_store) == []

    def test_returns_step_ids_when_steps_already_completed(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client
    ):
        result, _ = self._run(mocked_hook_client, self.STORED, ["COMPLETED", "COMPLETED"])

        assert result == self.STORED["step_ids"]
        mock_add_steps.assert_not_called()
        mock_wait.assert_not_called()

    @pytest.mark.parametrize(
        ("step_states", "describe_error"),
        [
            pytest.param(["COMPLETED", "FAILED"], None, id="failed"),
            pytest.param(["CANCELLED", "COMPLETED"], None, id="cancelled"),
            pytest.param(["CANCEL_PENDING", "PENDING"], None, id="cancel-pending"),
            pytest.param(["FAILED", "RUNNING"], None, id="one-failed-one-running"),
            pytest.param(
                [],
                ClientError(
                    {"Error": {"Code": "InvalidRequestException", "Message": "gone"}}, "DescribeStep"
                ),
                id="not-found",
            ),
        ],
    )
    def test_adds_steps_again_when_stored_steps_did_not_succeed(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client, step_states, describe_error
    ):
        mock_add_steps.return_value = self.NEW["step_ids"]

        result, task_store = self._run(mocked_hook_client, self.STORED, step_states, describe_error)

        assert result == self.NEW["step_ids"]
        mock_add_steps.assert_called_once()
        assert get_non_reserved_task_state_writes(task_store) == [call("emr_add_steps", self.NEW)]

    def test_adds_steps_again_when_stored_steps_are_on_another_cluster(
        self, mock_log_uri, mock_add_steps, mock_wait, mocked_hook_client
    ):
        mock_add_steps.return_value = self.NEW["step_ids"]
        stored_on_old_cluster = {**self.STORED, "job_flow_id": "j-OLDCLUSTER"}

        result, task_store = self._run(mocked_hook_client, stored_on_old_cluster, ["COMPLETED", "COMPLETED"])

        assert result == self.NEW["step_ids"]
        mocked_hook_client.describe_step.assert_not_called()
        assert mock_add_steps.call_args.kwargs["job_flow_id"] == "j-8989898989"
        assert get_non_reserved_task_state_writes(task_store) == [call("emr_add_steps", self.NEW)]
