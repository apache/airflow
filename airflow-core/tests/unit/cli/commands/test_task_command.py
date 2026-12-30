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

import contextlib
import io
import json
import logging
import os
from argparse import ArgumentParser
from contextlib import redirect_stdout
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest
from sqlalchemy import delete, select

from airflow._shared.timezones import timezone
from airflow.cli import cli_parser
from airflow.cli.commands import task_command
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import BaseDagBundle
from airflow.dag_processing.dagbag import DagBag
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.processor import DagFileParsingResult
from airflow.exceptions import AirflowException, DagRunNotFound
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dynamic_region import SENTINEL_REGION_ID, DynamicRegion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG as SdkDAG, BaseOperator, XComArg, task, task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.session import create_session
from airflow.utils.state import State
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_runs, parse_and_sync_to_db
from unit.dag_processing.fake_lang_sdk import fake_coordinator, write_native_file

if TYPE_CHECKING:
    from airflow.models.dag import DAG

pytestmark = pytest.mark.db_test


DEFAULT_DATE = timezone.datetime(2022, 1, 1)
ROOT_FOLDER = Path(__file__).parents[4].resolve()

_RECORDED_MAPPED_VALUES: list[Any] = []


def _get_numbers() -> list[int]:
    return [1, 2, 3]


def _record_value(value: Any) -> Any:
    _RECORDED_MAPPED_VALUES.append(value)
    return value


@task
def _record_mapped_value(value: Any) -> Any:
    return _record_value(value)


def reset(dag_id):
    with create_session() as session:
        session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dag_id))
        session.execute(delete(DagRun).where(DagRun.dag_id == dag_id))
        session.execute(delete(DagModel).where(DagModel.dag_id == dag_id))
        session.execute(delete(SerializedDagModel).where(SerializedDagModel.dag_id == dag_id))


def test_task_states_for_dag_run_projects_map_index_and_identifies_regions(dag_maker, session):
    with dag_maker() as dag:
        BashOperator(task_id="work", bash_command="echo work")
        BashOperator.partial(task_id="mapped").expand(bash_command=["echo mapped"])
    run = dag_maker.create_dagrun()
    loop = DynamicRegion.get_or_create(dag_id=run.dag_id, run_id=run.run_id, node_id="loop", session=session)
    successor = DynamicRegion(
        dag_id=run.dag_id, run_id=run.run_id, node_id="loop", forked_from_region_id=loop.id
    )
    mapped = DynamicRegion.get_or_create(
        dag_id=run.dag_id, run_id=run.run_id, node_id="mapped", session=session
    )
    session.add(successor)
    session.flush()
    work_ti = next(ti for ti in run.task_instances if ti.task_id == "work")
    mapped_ti = next(ti for ti in run.task_instances if ti.task_id == "mapped")
    work_ti.region_id, work_ti.region_index = loop.id, 4
    mapped_ti.region_id, mapped_ti.region_index = mapped.id, 0
    sibling = TaskInstance(
        dag.get_task("work"),
        run_id=run.run_id,
        dag_version_id=work_ti.dag_version_id,
        region_id=successor.id,
        region_index=4,
    )
    session.add(sibling)
    session.flush()

    with redirect_stdout(io.StringIO()) as stdout:
        task_command.task_states_for_dag_run(
            cli_parser.get_parser().parse_args(
                ["tasks", "states-for-dag-run", run.dag_id, run.run_id, "--output", "json"]
            ),
            session=session,
        )

    rows = json.loads(stdout.getvalue())
    assert len(rows) == 3
    assert {(row["region_id"], row["region_index"], row["map_index"]) for row in rows} == {
        (str(loop.id), "4", ""),
        (str(successor.id), "4", ""),
        (str(mapped.id), "0", "0"),
    }


def test_task_states_for_dag_run_lists_only_live_rows_without_region_columns_for_mapped_dag(
    dag_maker, session
):
    with dag_maker():
        BashOperator(task_id="work", bash_command="echo work")
        BashOperator.partial(task_id="mapped").expand(bash_command=["echo a", "echo b"])
    run = dag_maker.create_dagrun()
    work_ti = next(ti for ti in run.task_instances if ti.task_id == "work")
    work_ti.state = State.SUCCESS
    work_ti.archive(reason="cleared", session=session)
    session.flush()
    session.expire(run, ["task_instances"])

    with redirect_stdout(io.StringIO()) as stdout:
        task_command.task_states_for_dag_run(
            cli_parser.get_parser().parse_args(
                ["tasks", "states-for-dag-run", run.dag_id, run.run_id, "--output", "json"]
            ),
            session=session,
        )

    rows = json.loads(stdout.getvalue())
    assert sorted((row["task_id"], row["map_index"]) for row in rows) == [("mapped", "0"), ("mapped", "1")]
    assert all(
        set(row) == {"dag_id", "logical_date", "task_id", "state", "start_date", "end_date", "map_index"}
        for row in rows
    )


def test_task_states_for_dag_run_omits_region_columns_for_unexpanded_xcom_mapped_placeholder(
    dag_maker, session
):
    with dag_maker(serialized=True):
        upstream = PythonOperator(task_id="upstream", python_callable=lambda: [1, 2, 3])
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=upstream.output)
    run = dag_maker.create_dagrun()
    placeholder = session.scalars(
        select(TaskInstance).where(TaskInstance.run_id == run.run_id, TaskInstance.task_id == "mapped")
    ).one()
    assert placeholder.region_id != SENTINEL_REGION_ID
    assert placeholder.region_index == -1

    with redirect_stdout(io.StringIO()) as stdout:
        task_command.task_states_for_dag_run(
            cli_parser.get_parser().parse_args(
                ["tasks", "states-for-dag-run", run.dag_id, run.run_id, "--output", "json"]
            ),
            session=session,
        )

    rows = json.loads(stdout.getvalue())
    assert sorted(row["task_id"] for row in rows) == ["mapped", "upstream"]
    assert all("region_id" not in row and "region_index" not in row for row in rows)


@pytest.mark.parametrize("command", ["state", "failed-deps", "test", "render"])
def test_cli_commands_reuse_existing_regional_mapped_task(dag_maker, session, mocker, capsys, command):
    with dag_maker(dag_id="regional_cli", serialized=True) as dag:
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    dr = dag_maker.create_dagrun(run_id="regional")
    region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id="mapped", session=session
    )
    for ti in dr.task_instances:
        ti.region_id = region.id
        ti.state = State.SUCCESS
    selected = next(ti for ti in dr.task_instances if ti.region_index == 0)
    selected_id = selected.id
    session.commit()
    serialized = dag_maker.serialized_dag
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=serialized)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    run_task = mocker.patch.object(task_command, "_run_task", autospec=True)
    lookup = mocker.spy(task_command, "_get_ti")
    args = cli_parser.get_parser().parse_args(
        ["tasks", command, dag.dag_id, "mapped", dr.run_id, "--map-index", "0"]
    )

    getattr(task_command, f"task_{command.replace('-', '_')}")(args)

    assert lookup.spy_return[0].id == selected_id
    if command == "test":
        assert run_task.call_args.kwargs["ti"].id == selected_id
    elif command == "state":
        assert "success" in capsys.readouterr().out
    session.expire_all()
    rows = session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag.dag_id)).all()
    assert len(rows) == 2
    assert all(ti.region_id == region.id for ti in rows)


@pytest.mark.parametrize("create_if_necessary", [False, "db", "memory"])
@pytest.mark.parametrize("live_rows", [False, True])
def test_cli_lookup_rejects_loop_scope_instead_of_creating_sentinel(
    dag_maker, session, create_if_necessary, live_rows
):
    @task_group
    def body():
        BashOperator(task_id="terminal", bash_command="true")

    with dag_maker(serialized=True):
        group = create_loop(body, max_iterations=2)
    dr = dag_maker.create_dagrun()
    region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id=group.group_id, session=session
    )
    session.add(region)
    session.flush()
    for ti in dr.task_instances:
        ti.region_id, ti.region_index = region.id, 0
    if not live_rows:
        session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dr.dag_id))
    session.commit()
    serialized = dag_maker.serialized_dag

    with pytest.raises(ValueError, match="loop.*scope"):
        task_command._get_ti(
            serialized.get_task(group.terminal_task_id),
            -1,
            logical_date_or_run_id=dr.run_id,
            create_if_necessary=create_if_necessary,
            session=session,
        )

    assert not session.scalars(
        select(TaskInstance).where(TaskInstance.dag_id == dr.dag_id, TaskInstance.region_id != region.id)
    ).all()


@pytest.mark.parametrize("create_if_necessary", ["db", "memory"])
@pytest.mark.parametrize("regional_expansion", [False, True])
def test_cli_missing_mapped_slot_is_created_ad_hoc_in_existing_expansion(
    dag_maker, session, create_if_necessary, regional_expansion
):
    with dag_maker(serialized=True):
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    dr = dag_maker.create_dagrun()
    if regional_expansion:
        region = session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).one()
        expected_region_id = region.id
        session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dr.dag_id))
    else:
        expected_region_id = SENTINEL_REGION_ID
        for ti in dr.task_instances:
            ti.region_id = SENTINEL_REGION_ID
        session.flush()
        session.execute(delete(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id))
        session.execute(
            delete(TaskInstance).where(TaskInstance.dag_id == dr.dag_id, TaskInstance.region_index == 0)
        )
    session.commit()

    ti, _ = task_command._get_ti(
        dag_maker.serialized_dag.get_task("mapped"),
        0,
        logical_date_or_run_id=dr.run_id,
        create_if_necessary=create_if_necessary,
        session=session,
    )

    assert (ti.region_id, ti.region_index) == (expected_region_id, 0)
    assert session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all() == (
        [region] if regional_expansion else []
    )


@pytest.mark.parametrize("create_if_necessary", ["db", "memory"])
def test_cli_xcom_mapped_slot_is_created_ad_hoc_beside_placeholder(dag_maker, session, create_if_necessary):
    with dag_maker(serialized=True):
        upstream = PythonOperator(task_id="upstream", python_callable=lambda: [1, 2, 3])
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=upstream.output)
    dr = dag_maker.create_dagrun()
    placeholder = session.scalars(
        select(TaskInstance).where(TaskInstance.dag_id == dr.dag_id, TaskInstance.task_id == "mapped")
    ).all()
    assert placeholder

    ti, _ = task_command._get_ti(
        dag_maker.serialized_dag.get_task("mapped"),
        2,
        logical_date_or_run_id=dr.run_id,
        create_if_necessary=create_if_necessary,
        session=session,
    )

    assert ti.region_index == 2
    assert ti.task_id == "mapped"
    assert ti.region_id == placeholder[0].region_id != SENTINEL_REGION_ID
    if create_if_necessary == "db":
        assert len(session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all()) == 1


@pytest.mark.parametrize("command", ["test", "render"])
def test_ad_hoc_mapped_task_gets_root_region(dag_maker, session, mocker, command):
    with dag_maker(dag_id="ad_hoc_mapping", serialized=True):
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    run_id = "ad_hoc"
    if command == "test":
        dr = dag_maker.create_dagrun(run_id=run_id)
        session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dr.dag_id))
        session.execute(delete(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id))
        session.add(
            DynamicRegion.get_or_create(
                dag_id=dr.dag_id, run_id=run_id, node_id="other_task", session=session
            )
        )
        session.commit()
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)

    def run_task(*, ti, task, run_triggerer):
        region = session.get(DynamicRegion, ti.region_id)
        assert region is not None
        assert (region.node_id, region.parent_region_id) == ("mapped", None)

    mocker.patch.object(task_command, "_run_task", autospec=True, side_effect=run_task)
    lookup = mocker.spy(task_command, "_get_ti")
    args = cli_parser.get_parser().parse_args(
        ["tasks", command, "ad_hoc_mapping", "mapped", run_id, "--map-index", "0"]
    )

    getattr(task_command, f"task_{command}")(args)

    ti = lookup.spy_return[0]
    assert ti.region_id.int != 0
    assert ti.region_index == 0
    if command == "render":
        assert session.get(DynamicRegion, ti.region_id) is None
        assert not session.scalars(select(DagRun).where(DagRun.dag_id == "ad_hoc_mapping")).all()


def test_task_test_with_xcoms_runs_mapped_task(dag_maker, mocker, session):
    from airflow.sdk.execution_time.xcom import XCom

    _RECORDED_MAPPED_VALUES.clear()
    purge = mocker.spy(XCom, "purge")
    xcoms = [{"task_id": "get_numbers", "value": [1, 2, 3]}]
    with dag_maker(dag_id="test_xcoms_mapped", serialized=True) as dag:
        upstream = PythonOperator(task_id="get_numbers", python_callable=_get_numbers)
        _record_mapped_value.override(task_id="mapped").expand(value=upstream.output)
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    args = cli_parser.get_parser().parse_args(
        [
            "tasks",
            "test",
            dag.dag_id,
            "mapped",
            "--map-index",
            "0",
            "--xcoms",
            json.dumps(xcoms),
        ]
    )

    task_command.task_test(args)

    assert _RECORDED_MAPPED_VALUES == [1]
    purge.assert_called_once()
    assert purge.call_args.args[0].key == "return_value"
    session.expire_all()
    assert not session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id)).all()
    assert not session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag.dag_id)).all()


def test_task_test_with_xcoms_uses_custom_key(dag_maker, mocker, session):
    _RECORDED_MAPPED_VALUES.clear()
    xcoms = [{"task_id": "get_numbers", "key": "numbers", "value": [4, 5]}]
    with dag_maker(dag_id="test_xcoms_custom_key", serialized=True) as dag:
        upstream = PythonOperator(task_id="get_numbers", python_callable=_get_numbers)
        PythonOperator(
            task_id="consume",
            python_callable=_record_value,
            op_args=[XComArg(upstream, key="numbers")],
        )
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    args = cli_parser.get_parser().parse_args(
        [
            "tasks",
            "test",
            dag.dag_id,
            "consume",
            "--xcoms",
            json.dumps(xcoms),
        ]
    )

    task_command.task_test(args)

    assert _RECORDED_MAPPED_VALUES == [[4, 5]]
    session.expire_all()
    assert not session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id)).all()
    assert not session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag.dag_id)).all()


def test_task_test_with_xcoms_rejects_unknown_task(dag_maker, mocker):
    with dag_maker(dag_id="test_xcoms_unknown_task", serialized=True) as dag:
        BashOperator(task_id="work", bash_command="true")
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    args = cli_parser.get_parser().parse_args(
        [
            "tasks",
            "test",
            dag.dag_id,
            "work",
            "--xcoms",
            '[{"task_id": "missing", "value": 1}]',
        ]
    )

    with pytest.raises(AirflowException, match="task not found in Dag"):
        task_command.task_test(args)


def test_task_test_with_xcoms_rejects_mapped_task(dag_maker, mocker):
    with dag_maker(dag_id="test_xcoms_mapped_upstream", serialized=True) as dag:
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    args = cli_parser.get_parser().parse_args(
        [
            "tasks",
            "test",
            dag.dag_id,
            "mapped",
            "--map-index",
            "0",
            "--xcoms",
            '[{"task_id": "mapped", "value": 1}]',
        ]
    )

    with pytest.raises(AirflowException, match="mapped task"):
        task_command.task_test(args)


def test_task_test_with_xcoms_rejects_existing_dag_run(dag_maker, mocker, session):
    with dag_maker(dag_id="test_xcoms_existing_run", serialized=True) as dag:
        BashOperator(task_id="upstream", bash_command="true")
        BashOperator(task_id="downstream", bash_command="true")
    dr = dag_maker.create_dagrun(run_id="existing")
    mocker.patch.object(task_command, "get_db_dag", autospec=True, return_value=dag_maker.serialized_dag)
    mocker.patch.object(task_command, "get_bagged_dag", autospec=True, return_value=dag_maker.dag)
    args = cli_parser.get_parser().parse_args(
        [
            "tasks",
            "test",
            dag.dag_id,
            "downstream",
            dr.run_id,
            "--xcoms",
            '[{"task_id": "upstream", "value": 1}]',
        ]
    )

    with pytest.raises(AirflowException, match="temporary test Dag run"):
        task_command.task_test(args)

    session.expire_all()
    assert session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id)).one().run_id == dr.run_id


@pytest.mark.parametrize("ti_exists", [True, False])
@mock.patch("airflow.models.taskinstance.task_instance_mutation_hook", autospec=True)
def test_get_ti_passes_dag_run_to_task_instance_mutation_hook(mock_hook, dag_maker, session, ti_exists):
    with dag_maker(serialized=True):
        BashOperator(task_id="task", bash_command="true")
    dr = dag_maker.create_dagrun()
    if not ti_exists:
        session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dr.dag_id))
        session.commit()

    ti, _ = task_command._get_ti(
        dag_maker.serialized_dag.get_task("task"),
        -1,
        logical_date_or_run_id=dr.run_id,
        create_if_necessary="db",
        session=session,
    )

    mock_hook.assert_called_with(ti, dag_run=dr)


class TestCliTasks:
    run_id = "TEST_RUN_ID"
    dag_id = "example_python_operator"
    parser: ArgumentParser
    dagbag: DBDagBag
    dag: DAG
    dag_run: DagRun

    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "load_examples"): "True"}):
            parse_and_sync_to_db(os.devnull)
        cls.parser = cli_parser.get_parser()
        clear_db_runs()

        cls.dagbag = DBDagBag()
        with create_session() as session:
            cls.dag = cls.dagbag.get_latest_version_of_dag(cls.dag_id, session=session)
        data_interval = cls.dag.timetable.infer_manual_data_interval(run_after=DEFAULT_DATE)
        cls.dag_run = cls.dag.create_dagrun(
            state=State.RUNNING,
            run_id=cls.run_id,
            run_type=DagRunType.MANUAL,
            logical_date=DEFAULT_DATE,
            data_interval=data_interval,
            run_after=DEFAULT_DATE,
            triggered_by=DagRunTriggeredByType.TEST,
        )

    @classmethod
    def teardown_class(cls) -> None:
        clear_db_runs()

    @conf_vars({("core", "load_examples"): "true"})
    @pytest.mark.execution_timeout(120)
    def test_cli_list_tasks(self, session):
        for dag in self.dagbag.iter_all_latest_version_dags(session=session):
            args = self.parser.parse_args(["tasks", "list", dag.dag_id])
            task_command.task_list(args)

    def test_test(self):
        """Test the `airflow test` command"""
        args = self.parser.parse_args(
            ["tasks", "test", "example_python_operator", "print_the_context", "2018-01-01"]
        )

        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_test(args)

        # Check that prints, and log messages, are shown
        assert "'example_python_operator__print_the_context__20180101'" in stdout.getvalue()

    def test_test_no_logical_date(self):
        """Test the `airflow test` command"""
        args = self.parser.parse_args(["tasks", "test", "example_python_operator", "print_the_context"])

        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_test(args)

        # Check that prints, and log messages, are shown
        assert "example_python_operator" in stdout.getvalue()
        assert "print_the_context" in stdout.getvalue()

    @mock.patch("airflow.cli.commands.task_command.fetch_dag_run_from_run_id_or_logical_date_string")
    def test_task_render_with_custom_timetable(self, mock_fetch_dag_run_from_run_id_or_logical_date_string):
        """
        Test that the `tasks render` CLI command queries the database correctly
        for a DAG with a custom timetable. Verifies that a query is executed to
        fetch the appropriate DagRun and that the database interaction occurs as expected.
        """
        mock_fetch_dag_run_from_run_id_or_logical_date_string.return_value = (None, None)

        task_command.task_render(
            self.parser.parse_args(["tasks", "render", "example_workday_timetable", "run_this", "2022-01-01"])
        )

        mock_fetch_dag_run_from_run_id_or_logical_date_string.assert_called_once()

    def test_test_with_existing_dag_run(self, caplog):
        """Test the `airflow test` command"""
        task_id = "print_the_context"
        args = self.parser.parse_args(["tasks", "test", self.dag_id, task_id, DEFAULT_DATE.isoformat()])
        with caplog.at_level("INFO", logger="airflow.task"):
            task_command.task_test(args)
        ti = self.dag_run.get_task_instance(task_id=task_id)
        assert ti is not None
        assert ti.state == State.SUCCESS

    @pytest.mark.enable_redact
    def test_test_filters_secrets(self, capsys):
        """
        Test ``airflow test`` does not print secrets to stdout.

        Output should be filtered by SecretsMasker.
        """
        # TODO: revisit during https://github.com/apache/airflow/issues/54658
        from airflow.sdk.log import mask_secret

        password = "somepassword1234!"
        mask_secret(password)

        args = self.parser.parse_args(
            ["tasks", "test", "example_python_operator", "print_the_context", "2018-01-01"],
        )

        with mock.patch(
            "airflow.cli.commands.task_command._run_task", side_effect=lambda *_, **__: print(password)
        ):
            task_command.task_test(args)
        assert capsys.readouterr().out.endswith("***\n")

        not_password = "!4321drowssapemos"
        with mock.patch(
            "airflow.cli.commands.task_command._run_task", side_effect=lambda *_, **__: print(not_password)
        ):
            task_command.task_test(args)
        assert capsys.readouterr().out.endswith(f"{not_password}\n")

    def test_cli_test_with_params(self):
        task_command.task_test(
            self.parser.parse_args(
                [
                    "tasks",
                    "test",
                    "example_passing_params_via_test_command",
                    "run_this",
                    DEFAULT_DATE.isoformat(),
                    "--task-params",
                    '{"foo":"bar"}',
                ]
            )
        )
        task_command.task_test(
            self.parser.parse_args(
                [
                    "tasks",
                    "test",
                    "example_passing_params_via_test_command",
                    "also_run_this",
                    DEFAULT_DATE.isoformat(),
                    "--task-params",
                    '{"foo":"bar"}',
                ]
            )
        )

    @pytest.mark.parametrize(
        ("env_var_args", "expected_foo"),
        [
            pytest.param([], "foo=sentinel", id="without-env-vars"),
            pytest.param(["--env-vars", '{"foo":"bar"}'], "foo=bar", id="with-env-vars"),
        ],
    )
    def test_cli_test_with_env_vars(self, monkeypatch, env_var_args, expected_foo):
        # setenv (unlike delenv) always records an undo entry, so task_test's writes to the real
        # process environment cannot leak out; the sentinel proves the command overwrote the key.
        monkeypatch.setenv("AIRFLOW_TEST_MODE", "sentinel")
        monkeypatch.setenv("foo", "sentinel")
        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_test(
                self.parser.parse_args(
                    [
                        "tasks",
                        "test",
                        "example_passing_params_via_test_command",
                        "env_var_test_task",
                        DEFAULT_DATE.isoformat(),
                        *env_var_args,
                    ]
                )
            )
        output = stdout.getvalue()
        assert expected_foo in output
        assert "AIRFLOW_TEST_MODE=True" in output

    @mock.patch(
        "airflow.providers.standard.triggers.file.glob", return_value=["/tmp/temporary_file_for_testing"]
    )
    @mock.patch("airflow.providers.standard.sensors.filesystem.FileSensor.poke", return_value=False)
    def test_cli_test_with_deferrable_operator(self, mock_poke, mock_glob, caplog):
        mock_stat = mock.MagicMock()
        mock_stat.st_mtime = 0
        mock_path_instance = mock.MagicMock()
        mock_path_instance.is_file = mock.AsyncMock(return_value=True)
        mock_path_instance.stat = mock.AsyncMock(return_value=mock_stat)
        mock_anyio_path = mock.MagicMock(return_value=mock_path_instance)

        with mock.patch("airflow.providers.standard.triggers.file.anyio.Path", mock_anyio_path):
            with caplog.at_level(level=logging.INFO):
                task_command.task_test(
                    self.parser.parse_args(
                        [
                            "tasks",
                            "test",
                            "example_sensors",
                            "wait_for_file_async",
                            DEFAULT_DATE.isoformat(),
                        ]
                    )
                )
                output = caplog.text
        assert "Found File /tmp/temporary_file_for_testing" in output

    def test_task_render(self):
        """
        tasks render should render and displays templated fields for a given task
        """
        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_render(
                self.parser.parse_args(["tasks", "render", "tutorial", "templated", "2016-01-01"])
            )

        output = stdout.getvalue()

        assert 'echo "2016-01-01"' in output
        assert 'echo "2016-01-08"' in output

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_task_render_handles_detached_dagrun(self, dag_maker, session):
        """Test that task_render handles DagRun with unloaded consumed_asset_events relationship."""
        from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun as DagRunPydantic

        with dag_maker(dag_id="test_detached", session=session):
            pass

        dr = dag_maker.create_dagrun()
        session.commit()
        # Detach: this would cause DetachedInstanceError before fix
        session.expunge(dr)

        # This should not raise DetachedInstanceError
        pydantic_dr = DagRunPydantic.model_validate(dr)
        assert pydantic_dr.consumed_asset_events == []
        assert pydantic_dr.note is None

        args = self.parser.parse_args(["tasks", "render", "tutorial", "templated", "2016-01-01"])

        with redirect_stdout(io.StringIO()):
            task_command.task_render(args)

    @pytest.mark.db_test
    def test_task_render_handles_expired_dagrun(self, dag_maker, session):
        """Test that model_validate extracts state from an expired DagRun instance."""
        from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun as DagRunPydantic
        from airflow.utils.state import DagRunState

        with dag_maker(dag_id="test_expired", session=session):
            pass

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        session.commit()
        # After commit, SQLAlchemy expires all attributes — _state is no longer in insp.dict
        # but the instance is still attached, so direct access triggers a lazy reload.

        pydantic_dr = DagRunPydantic.model_validate(dr)
        assert pydantic_dr.state == DagRunState.RUNNING

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_mapped_task_render(self):
        """
        tasks render should render and displays templated fields for a given mapping task
        """
        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_render(
                self.parser.parse_args(
                    [
                        "tasks",
                        "render",
                        "test_mapped_classic",
                        "consumer_literal",
                        "2022-01-01",
                        "--map-index",
                        "0",
                    ]
                )
            )
        # the dag test_mapped_classic has op_args=[[1], [2], [3]], so the first mapping task should have
        # op_args=[1]
        output = stdout.getvalue()
        assert "[1]" in output
        assert "[2]" not in output
        assert "[3]" not in output
        assert "property: op_args" in output

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_mapped_task_render_out_of_range_map_index(self):
        """Raise RuntimeError when map_index exceeds the parse-time mapped count."""
        with pytest.raises(RuntimeError) as exc_info:
            task_command.task_render(
                self.parser.parse_args(
                    [
                        "tasks",
                        "render",
                        "test_mapped_classic",
                        "consumer_literal",
                        "2022-01-01",
                        "--map-index",
                        "5",
                    ]
                )
            )
        assert exc_info.value.args == (
            "map_index 5 is out of range. Task 'consumer_literal' has 3 mapped instance(s) [0..2].",
        )

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_mapped_task_render_boundary_map_index(self):
        """Render should succeed for the last valid map_index (count - 1)."""
        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_render(
                self.parser.parse_args(
                    [
                        "tasks",
                        "render",
                        "test_mapped_classic",
                        "consumer_literal",
                        "2022-01-01",
                        "--map-index",
                        "2",
                    ]
                )
            )
        output = stdout.getvalue()
        assert "[3]" in output
        assert "property: op_args" in output

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_mapped_task_render_dynamic_skips_validation(self):
        """Dynamic (XCom-based) mapping should skip map_index validation."""
        # consumer depends on XCom from make_arg_lists, so parse-time count
        # is not available. Validation should be skipped (NotFullyPopulated).
        # The render may fail for other reasons, but not with our
        # "out of range" RuntimeError.
        with pytest.raises(Exception, match=".*") as exc_info:
            task_command.task_render(
                self.parser.parse_args(
                    [
                        "tasks",
                        "render",
                        "test_mapped_classic",
                        "consumer",
                        "2022-01-01",
                        "--map-index",
                        "999",
                    ]
                )
            )
        assert "out of range" not in str(exc_info.value)

    def test_mapped_task_render_with_template(self, dag_maker):
        """
        tasks render should render and displays templated fields for a given mapping task
        """
        with dag_maker() as dag:
            templated_command = """
            {% for i in range(5) %}
                echo "{{ ds }}"
                echo "{{ macros.ds_add(ds, 7)}}"
            {% endfor %}
            """
            commands = [templated_command, "echo 1"]
            BashOperator.partial(task_id="some_command").expand(bash_command=commands)
        sync_dag_to_db(dag)

        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_render(
                self.parser.parse_args(
                    [
                        "tasks",
                        "render",
                        "test_dag",
                        "some_command",
                        "2022-01-01",
                        "--map-index",
                        "0",
                    ]
                ),
                dag=dag,
            )

        output = stdout.getvalue()
        assert 'echo "2022-01-01"' in output
        assert 'echo "2022-01-08"' in output

    def test_task_state(self):
        task_command.task_state(
            self.parser.parse_args(
                ["tasks", "state", self.dag_id, "print_the_context", DEFAULT_DATE.isoformat()]
            )
        )

    def test_task_states_for_dag_run(self):
        # Build a minimal DAG inline rather than importing one from the
        # standard provider's example_dags. The test only asserts CLI
        # behaviour around a known dag_id/task_id pair, so reproducing the
        # name and a single task is enough and keeps this core test
        # decoupled from the standard provider's example DAGs.
        from airflow.sdk import DAG

        with DAG(
            dag_id="example_python_operator",
            schedule=None,
            start_date=timezone.datetime(2021, 1, 1),
        ) as dag2:
            BashOperator(task_id="print_the_context", bash_command="echo hello")

        lazy_deserialized_dag2 = LazyDeserializedDAG.from_dag(dag2)

        SerializedDagModel.write_dag(lazy_deserialized_dag2, bundle_name="testing")

        dag2 = DagSerialization.from_dict(lazy_deserialized_dag2.data)
        task2 = dag2.get_task(task_id="print_the_context")

        default_date2 = timezone.datetime(2016, 1, 9)
        dag2.clear()
        data_interval = dag2.timetable.infer_manual_data_interval(run_after=default_date2)
        dagrun = dag2.create_dagrun(
            run_id="test",
            state=State.RUNNING,
            logical_date=default_date2,
            data_interval=data_interval,
            run_after=default_date2,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.CLI,
        )
        dag_version = DagVersion.get_latest_version(dag2.dag_id)
        ti2 = TaskInstance(task2, run_id=dagrun.run_id, dag_version_id=dag_version.id)
        ti2.set_state(State.SUCCESS)
        ti_start = ti2.start_date
        ti_end = ti2.end_date

        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_states_for_dag_run(
                self.parser.parse_args(
                    [
                        "tasks",
                        "states-for-dag-run",
                        "example_python_operator",
                        default_date2.isoformat(),
                        "--output",
                        "json",
                    ]
                )
            )
        actual_out = json.loads(stdout.getvalue())

        assert len(actual_out) == 1
        assert actual_out[0] == {
            "dag_id": "example_python_operator",
            "logical_date": "2016-01-09T00:00:00+00:00",
            "task_id": "print_the_context",
            "state": "success",
            "start_date": ti_start.isoformat(),
            "end_date": ti_end.isoformat(),
        }

    @pytest.mark.parametrize(
        ("task_regex", "expected_task_ids"),
        [
            ("^runme_[02]$", {"runme_0", "runme_2"}),
            ("unme_[02]", {"runme_0", "runme_2"}),
            ("runme_0|also_run_this", {"runme_0", "also_run_this"}),
        ],
    )
    @mock.patch("airflow.cli.commands.task_command.SerializedDAG.clear_dags", autospec=True)
    def test_task_clear_task_regex_matches_as_regex(self, mock_clear_dags, task_regex, expected_task_ids):
        args = self.parser.parse_args(
            ["tasks", "clear", "example_bash_operator", "--task-regex", task_regex, "--yes"]
        )
        task_command.task_clear(args)

        (dags,) = mock_clear_dags.call_args.args
        assert set(dags[0].task_ids) == expected_task_ids

    @pytest.mark.parametrize(
        ("extra_args", "clear_dags_result", "expected_stdout"),
        [
            pytest.param(["--yes"], 0, "Nothing to clear.\n", id="yes-nothing-cleared"),
            pytest.param(["--yes"], 3, "", id="yes-tasks-cleared"),
            pytest.param([], [], "Nothing to clear.\n", id="prompt-nothing-to-clear"),
        ],
    )
    @mock.patch("airflow.cli.commands.task_command.SerializedDAG.clear_dags", autospec=True)
    def test_task_clear_reports_nothing_to_clear(
        self, mock_clear_dags, capsys, extra_args, clear_dags_result, expected_stdout
    ):
        mock_clear_dags.return_value = clear_dags_result
        args = self.parser.parse_args(["tasks", "clear", "example_bash_operator", *extra_args])
        task_command.task_clear(args)

        assert capsys.readouterr().out == expected_stdout

    def test_task_clear_task_regex_invalid_pattern_reported_before_dag_lookup(self):
        args = self.parser.parse_args(["tasks", "clear", "no_such_dag", "--task-regex", "runme_[", "--yes"])
        with pytest.raises(SystemExit, match=r"Invalid --task-regex 'runme_\['"):
            task_command.task_clear(args)

    def test_task_states_for_dag_run_when_dag_run_not_exists(self):
        """
        task_states_for_dag_run should return an AirflowException when invalid dag id is passed
        """
        with pytest.raises(DagRunNotFound):
            task_command.task_states_for_dag_run(
                self.parser.parse_args(
                    [
                        "tasks",
                        "states-for-dag-run",
                        "not_exists_dag",
                        timezone.datetime(2016, 1, 9).isoformat(),
                        "--output",
                        "json",
                    ]
                )
            )

    def test_task_render_for_multi_line_properties(self, dag_maker):
        """
        tasks render should render and displays templated fields for a given task
        """
        with redirect_stdout(io.StringIO()) as stdout:
            task_command.task_render(
                self.parser.parse_args(["tasks", "render", "tutorial", "templated", "2016-01-01"])
            )

        output = stdout.getvalue()
        # no indentation before property name
        assert "# property: bash_command" in output.split("\n")


@mock.patch.object(LangSDKDagFileProcessorProcess, "run", autospec=True)
@mock.patch("airflow.utils.cli.DagBundlesManager", autospec=True)
def test_cli_list_tasks_of_a_native_dag(mock_manager, mock_run, tmp_path):
    native_file = write_native_file(tmp_path / "dags.native")
    with SdkDAG("native_dag", schedule=None) as native_dag:
        BaseOperator(task_id="load")
        BaseOperator(task_id="extract")
    mock_run.return_value = DagFileParsingResult(
        fileloc=os.fspath(native_file), serialized_dags=[LazyDeserializedDAG.from_dag(native_dag)]
    )
    bundle = mock.MagicMock(spec=BaseDagBundle, path=tmp_path, version=None)
    bundle.name = "testing"
    mock_manager.return_value.get_bundle.return_value = bundle
    args = cli_parser.get_parser().parse_args(["tasks", "list", "native_dag", "--bundle-name", "testing"])

    with fake_coordinator(), redirect_stdout(io.StringIO()) as stdout:
        task_command.task_list(args)

    assert stdout.getvalue().splitlines()[-2:] == ["extract", "load"]


class TestLogsfromTaskRunCommand:
    def setup_method(self) -> None:
        self.dag_id = "test_logging_dag"
        self.task_id = "test_task"
        self.run_id = "test_run"
        self.dag_path = os.path.join(ROOT_FOLDER, "dags", "test_logging_in_dag.py")
        reset(self.dag_id)
        self.logical_date = timezone.datetime(2017, 1, 1)
        self.logical_date_str = self.logical_date.isoformat()
        self.task_args = ["tasks", "run", self.dag_id, self.task_id, "--local", self.logical_date_str]
        self.log_dir = conf.get_mandatory_value("logging", "base_log_folder")
        self.log_filename = f"dag_id={self.dag_id}/run_id={self.run_id}/task_id={self.task_id}/attempt=1.log"
        self.ti_log_file_path = os.path.join(self.log_dir, self.log_filename)
        # Clearing the cache before calling it
        cli_parser.get_parser.cache_clear()
        self.parser = cli_parser.get_parser()

        dag = DagBag().get_dag(self.dag_id)
        data_interval = dag.timetable.infer_manual_data_interval(run_after=self.logical_date)
        self.dr = dag.create_dagrun(
            run_id=self.run_id,
            logical_date=self.logical_date,
            data_interval=data_interval,
            run_after=self.logical_date,
            start_date=timezone.utcnow(),
            state=State.RUNNING,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        self.tis = self.dr.get_task_instances()
        assert len(self.tis) == 1
        self.ti = self.tis[0]

        root = self.root_logger = logging.getLogger()
        self.root_handlers = root.handlers.copy()
        self.root_filters = root.filters.copy()
        self.root_level = root.level

        with contextlib.suppress(OSError):
            os.remove(self.ti_log_file_path)

    def teardown_method(self) -> None:
        root = self.root_logger
        root.setLevel(self.root_level)
        root.handlers[:] = self.root_handlers
        root.filters[:] = self.root_filters

        reset(self.dag_id)
        with contextlib.suppress(OSError):
            os.remove(self.ti_log_file_path)

    def assert_log_line(self, text, logs_list, expect_from_logging_mixin=False):
        """
        Get Log Line and assert only 1 Entry exists with the given text. Also check that
        "logging_mixin" line does not appear in that log line to avoid duplicate logging as below:

        [2020-06-24 16:47:23,537] {logging_mixin.py:91} INFO - [2020-06-24 16:47:23,536] {python.py:135}
        """
        log_lines = [log for log in logs_list if text in log]
        assert len(log_lines) == 1
        log_line = log_lines[0]
        if not expect_from_logging_mixin:
            # Logs from print statement still show with logging_mixing as filename
            # Example: [2020-06-24 17:07:00,482] {logging_mixin.py:91} INFO - Log from Print statement
            assert "logging_mixin.py" not in log_line
        return log_line
