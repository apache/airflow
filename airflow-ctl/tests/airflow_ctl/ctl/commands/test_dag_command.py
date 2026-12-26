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

import datetime
import json
from types import SimpleNamespace
from unittest import mock
from unittest.mock import Mock, call, create_autospec

import httpx
import pytest

from airflowctl.api.client import Client, ClientKind
from airflowctl.api.datamodels.generated import ClearTaskInstancesBody, DAGResponse, DagSchedulingState
from airflowctl.api.operations import DagRunOperations, ServerResponseError, TasksOperations
from airflowctl.ctl import cli_parser
from airflowctl.ctl.commands import dag_command


def _make_server_error(status_code: int) -> ServerResponseError:
    request = httpx.Request("GET", "http://testserver/api/v2/dags/test_dag/dagRuns/test_run")
    response = httpx.Response(status_code, request=request, json={"detail": "boom"})
    return ServerResponseError(message="boom", request=request, response=response)


def _normalize_rich_output(text: str) -> str:
    return " ".join(text.split())


class TestDagCommands:
    parser = cli_parser.get_parser()
    dag_id = "test_dag"
    dag_display_name = "dag_display_name"
    dag_response_paused = DAGResponse(
        dag_id=dag_id,
        dag_display_name=dag_display_name,
        is_paused=False,
        is_pause_locked=False,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary="timetable_summary",
        timetable_description="timetable_description",
        timetable_partitioned=False,
        timetable_periodic=True,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=True,
        has_import_errors=True,
        next_dagrun_logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        owners=["apache-airflow"],
        is_backfillable=True,
        file_token="file_token",
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
    )

    dag_response_unpaused = DAGResponse(
        dag_id=dag_id,
        dag_display_name=dag_display_name,
        is_paused=True,
        is_pause_locked=False,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary="timetable_summary",
        timetable_description="timetable_description",
        timetable_partitioned=False,
        timetable_periodic=True,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=True,
        has_import_errors=True,
        next_dagrun_logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        owners=["apache-airflow"],
        is_backfillable=True,
        file_token="file_token",
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
    )

    dag_response_draining = DAGResponse(
        dag_id=dag_id,
        dag_display_name=dag_display_name,
        is_paused=False,
        is_pause_locked=False,
        scheduling_state=DagSchedulingState.DRAINING,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary="timetable_summary",
        timetable_description="timetable_description",
        timetable_partitioned=False,
        timetable_periodic=True,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=True,
        has_import_errors=True,
        next_dagrun_logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        owners=["apache-airflow"],
        is_backfillable=True,
        file_token="file_token",
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
    )

    dag_response_no_schedule = DAGResponse(
        dag_id=dag_id,
        dag_display_name=dag_display_name,
        is_paused=True,
        is_pause_locked=False,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary=None,
        timetable_description=None,
        timetable_partitioned=False,
        timetable_periodic=False,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=False,
        has_import_errors=False,
        next_dagrun_logical_date=None,
        next_dagrun_data_interval_start=None,
        next_dagrun_data_interval_end=None,
        next_dagrun_run_after=None,
        owners=["apache-airflow"],
        is_backfillable=False,
        file_token="file_token",
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
    )

    @staticmethod
    def _dag_run(
        dag_run_id: str,
        *,
        logical_date: datetime.datetime | None = datetime.datetime(2025, 1, 1, 0, 0, 0),
        partition_key: str | None = None,
        partition_date: datetime.datetime | None = datetime.datetime(2025, 1, 1, 0, 0, 0),
    ):
        return SimpleNamespace(
            dag_run_id=dag_run_id,
            logical_date=logical_date,
            partition_key=partition_key,
            partition_date=partition_date,
        )

    @staticmethod
    def _api_client_mock():
        api_client = Mock(spec_set=["dag_runs", "tasks"])
        api_client.dag_runs = create_autospec(DagRunOperations, instance=True, spec_set=True)
        api_client.tasks = create_autospec(TasksOperations, instance=True, spec_set=True)
        return api_client

    def test_pause_dag(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=self.dag_response_paused.model_dump(mode="json"),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        assert self.dag_response_paused.is_paused is False
        dag_response_dict = dag_command.pause(
            self.parser.parse_args(["dags", "pause", self.dag_id]),
            api_client=api_client,
        )
        assert dag_response_dict["is_paused"] is False

    def test_pause_fail(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "DAG not found"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.pause(
                self.parser.parse_args(["dags", "pause", self.dag_id]),
                api_client=api_client,
            )

    def test_pause_fail_prints_server_error_containing_markup(self, api_client_maker, capsys):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "bad [/x] value"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.pause(
                self.parser.parse_args(["dags", "pause", self.dag_id]),
                api_client=api_client,
            )

        assert "[/x]" in capsys.readouterr().err

    def test_pause_fail_prints_dag_id_containing_markup(self, capsys):
        api_client = Mock(spec=Client)
        api_client.dags.update.side_effect = _make_server_error(404)

        with pytest.raises(SystemExit):
            dag_command.pause(
                self.parser.parse_args(["dags", "pause", "my_dag[/y]"]),
                api_client=api_client,
            )

        assert "my_dag[/y]" in capsys.readouterr().err

    def test_unpause_dag(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=self.dag_response_unpaused.model_dump(mode="json"),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        assert self.dag_response_unpaused.is_paused is True
        dag_response_dict = dag_command.unpause(
            self.parser.parse_args(["dags", "unpause", self.dag_id]),
            api_client=api_client,
        )
        assert dag_response_dict["is_paused"] is True

    def test_unpause_fail(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "DAG not found"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.unpause(
                self.parser.parse_args(["dags", "unpause", self.dag_id]),
                api_client=api_client,
            )

    def test_drain_dag(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=self.dag_response_draining.model_dump(mode="json"),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        dag_response_dict = dag_command.drain(
            self.parser.parse_args(["dags", "drain", self.dag_id]),
            api_client=api_client,
        )
        assert dag_response_dict["scheduling_state"] == DagSchedulingState.DRAINING

    @pytest.mark.parametrize(("operation", "is_pause_locked"), [("lock", True), ("unlock", False)])
    def test_lock_unlock_dag(self, operation, is_pause_locked, api_client_maker):
        response_json = self.dag_response_unpaused.model_dump(mode="json")
        response_json["is_pause_locked"] = is_pause_locked
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=response_json,
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        dag_response_dict = getattr(dag_command, operation)(
            self.parser.parse_args(["dags", operation, self.dag_id]),
            api_client=api_client,
        )
        assert dag_response_dict["is_pause_locked"] is is_pause_locked

    def test_drain_fail(self, api_client_maker, monkeypatch):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "DAG not found"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.drain(
                self.parser.parse_args(["dags", "drain", self.dag_id]),
                api_client=api_client,
            )

    @pytest.mark.parametrize(
        ("operation", "response_attr"),
        [
            ("pause", "dag_response_paused"),
            ("unpause", "dag_response_unpaused"),
            ("drain", "dag_response_draining"),
        ],
    )
    def test_update_dag_state_json_output_is_parseable(
        self, operation, response_attr, api_client_maker, capsys
    ):
        response_json = getattr(self, response_attr).model_dump(mode="json")
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=response_json,
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        getattr(dag_command, operation)(
            self.parser.parse_args(["dags", operation, self.dag_id, "--output", "json"]),
            api_client=api_client,
        )
        captured = capsys.readouterr()
        output = json.loads(captured.out)[0]
        assert output["dag_id"] == self.dag_id
        assert output["scheduling_state"] == response_json["scheduling_state"]
        assert output["last_parsed_time"] == response_json["last_parsed_time"]
        assert _normalize_rich_output(captured.err) == (
            f"Dag {operation} successful {self.dag_id} Further Dag details:"
        )

    @pytest.mark.parametrize("operation", ["pause", "unpause", "drain"])
    def test_update_dag_state_error_goes_to_stderr(self, operation, api_client_maker, capsys):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "DAG not found"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit) as exc_info:
            getattr(dag_command, operation)(
                self.parser.parse_args(["dags", operation, self.dag_id, "--output", "json"]),
                api_client=api_client,
            )
        assert exc_info.value.code == 1
        captured = capsys.readouterr()
        error_message = f"Error while trying to {operation} Dag {self.dag_id}"
        assert error_message in _normalize_rich_output(captured.err)
        assert error_message not in _normalize_rich_output(captured.out)

    def test_next_execution(self, api_client_maker, capsys):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=self.dag_response_paused.model_dump(mode="json"),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        dag_command.next_execution(
            self.parser.parse_args(["dags", "next-execution", self.dag_id, "--output", "json"]),
            api_client=api_client,
        )
        assert json.loads(capsys.readouterr().out) == [
            {
                "next_dagrun_logical_date": "2025-01-01T00:00:00",
                "next_dagrun_data_interval_start": "2025-01-01T00:00:00",
                "next_dagrun_data_interval_end": "2025-01-01T00:00:00",
                "next_dagrun_run_after": "2025-01-01T00:00:00",
            }
        ]

    def test_next_execution_no_schedule(self, api_client_maker):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json=self.dag_response_no_schedule.model_dump(mode="json"),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        result = dag_command.next_execution(
            self.parser.parse_args(["dags", "next-execution", self.dag_id]),
            api_client=api_client,
        )
        assert result is None

    def test_next_execution_fail_prints_dag_id_containing_markup(self, capsys):
        api_client = Mock(spec=Client)
        api_client.dags.get.side_effect = _make_server_error(404)

        with pytest.raises(SystemExit):
            dag_command.next_execution(
                self.parser.parse_args(["dags", "next-execution", "my_dag[/y]"]),
                api_client=api_client,
            )

        assert "my_dag[/y]" in capsys.readouterr().out

    def test_next_execution_fail_prints_server_error_containing_markup(self, api_client_maker, capsys):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "bad [/x] value"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.next_execution(
                self.parser.parse_args(["dags", "next-execution", self.dag_id]),
                api_client=api_client,
            )

        assert "[/x]" in capsys.readouterr().out

    def test_next_execution_fail(self, api_client_maker):
        api_client = api_client_maker(
            path=f"/api/v2/dags/{self.dag_id}",
            response_json={"detail": "DAG not found"},
            expected_http_status_code=404,
            kind=ClientKind.CLI,
        )
        with pytest.raises(SystemExit):
            dag_command.next_execution(
                self.parser.parse_args(["dags", "next-execution", self.dag_id]),
                api_client=api_client,
            )

    def test_state_by_run_id(self, capsys):
        api_client = mock.MagicMock()
        api_client.dag_runs.get.return_value = mock.MagicMock(state="success", conf={})

        dag_command.state(
            self.parser.parse_args(["dags", "state", self.dag_id, "test_run"]),
            api_client=api_client,
        )

        assert capsys.readouterr().out.strip() == "success"
        api_client.dag_runs.get.assert_called_once_with(
            dag_id=self.dag_id,
            dag_run_id="test_run",
            suppress_error_log=True,
        )
        api_client.dag_runs.list.assert_not_called()

    def test_state_by_logical_date(self, capsys):
        api_client = mock.MagicMock()
        logical_date = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)
        api_client.dag_runs.list.return_value.dag_runs = [
            mock.MagicMock(state="failed", conf={"reason": "[red]test[/red]"})
        ]

        dag_command.state(
            self.parser.parse_args(
                ["dags", "state", self.dag_id, "--logical-date", logical_date.isoformat()]
            ),
            api_client=api_client,
        )

        assert capsys.readouterr().out.strip() == 'failed, {"reason": "[red]test[/red]"}'
        api_client.dag_runs.list.assert_called_once_with(
            dag_id=self.dag_id,
            logical_date_gte=logical_date,
            logical_date_lte=logical_date,
            order_by="-id",
            limit=1,
            suppress_error_log=True,
        )
        api_client.dag_runs.get.assert_not_called()

    @pytest.mark.parametrize(
        "extra_args",
        [
            [],
            ["test_run", "--logical-date", "2025-01-01T00:00:00+00:00"],
        ],
        ids=["neither", "both"],
    )
    def test_state_requires_exactly_one_of_run_id_and_logical_date(self, extra_args, capsys):
        api_client = mock.MagicMock()

        with pytest.raises(SystemExit) as ctx:
            dag_command.state(
                self.parser.parse_args(["dags", "state", self.dag_id, *extra_args]),
                api_client=api_client,
            )

        assert ctx.value.code == 1
        api_client.dag_runs.get.assert_not_called()
        assert _normalize_rich_output(capsys.readouterr().out) == (
            "Provide either run_id or --logical-date, but not both"
        )

    @pytest.mark.parametrize(
        ("logical_date", "expected_message"),
        [
            ("not-a-date", "Invalid --logical-date: 'not-a-date'"),
            ("2025-01-01T00:00:00", "--logical-date must include a timezone offset"),
        ],
        ids=["unparsable", "naive"],
    )
    def test_state_rejects_bad_logical_date(self, logical_date, expected_message, capsys):
        api_client = mock.MagicMock()

        with pytest.raises(SystemExit) as ctx:
            dag_command.state(
                self.parser.parse_args(["dags", "state", self.dag_id, "--logical-date", logical_date]),
                api_client=api_client,
            )

        assert ctx.value.code == 1
        api_client.dag_runs.list.assert_not_called()
        assert _normalize_rich_output(capsys.readouterr().out) == expected_message

    @pytest.mark.parametrize("list_failure", ["no_matching_run", "dag_not_found_404"])
    def test_state_dag_run_not_found_by_logical_date(self, list_failure, capsys):
        api_client = mock.MagicMock()
        if list_failure == "no_matching_run":
            api_client.dag_runs.list.return_value.dag_runs = []
        else:
            api_client.dag_runs.list.side_effect = _make_server_error(404)

        with pytest.raises(SystemExit) as ctx:
            dag_command.state(
                self.parser.parse_args(
                    ["dags", "state", self.dag_id, "--logical-date", "2025-01-01T00:00:00+00:00"]
                ),
                api_client=api_client,
            )

        assert ctx.value.code == 1
        api_client.dag_runs.get.assert_not_called()
        assert _normalize_rich_output(capsys.readouterr().out) == (
            "Dag run for test_dag with logical date '2025-01-01T00:00:00+00:00' not found"
        )

    def test_state_dag_run_not_found_by_run_id(self, capsys):
        api_client = mock.MagicMock()
        api_client.dag_runs.get.side_effect = _make_server_error(404)

        with pytest.raises(SystemExit) as ctx:
            dag_command.state(
                self.parser.parse_args(["dags", "state", self.dag_id, "missing_run"]),
                api_client=api_client,
            )

        assert ctx.value.code == 1
        api_client.dag_runs.list.assert_not_called()
        assert _normalize_rich_output(capsys.readouterr().out) == (
            "Dag run 'missing_run' of Dag 'test_dag' not found"
        )

    def test_state_reraises_non_404_dag_run_get_error(self):
        api_client = mock.MagicMock()
        api_client.dag_runs.get.side_effect = error = _make_server_error(500)

        with pytest.raises(ServerResponseError) as ctx:
            dag_command.state(
                self.parser.parse_args(["dags", "state", self.dag_id, "test_run"]),
                api_client=api_client,
            )

        assert ctx.value is error
        api_client.dag_runs.list.assert_not_called()

    def test_state_reraises_non_404_dag_run_list_error(self):
        api_client = mock.MagicMock()
        api_client.dag_runs.list.side_effect = error = _make_server_error(500)

        with pytest.raises(ServerResponseError) as ctx:
            dag_command.state(
                self.parser.parse_args(
                    ["dags", "state", self.dag_id, "--logical-date", "2025-01-01T00:00:00+00:00"]
                ),
                api_client=api_client,
            )

        assert ctx.value is error
        api_client.dag_runs.get.assert_not_called()

    @pytest.mark.parametrize(("extra_args", "keep_task_state"), [([], False), (["--keep-task-state"], True)])
    def test_clear_by_run_id(self, extra_args, keep_task_state):
        api_client = self._api_client_mock()
        api_client.dag_runs.get.return_value = self._dag_run("scheduled__2025-01-01")
        api_client.tasks.clear.return_value = SimpleNamespace(total_entries=2)

        result = dag_command.clear(
            self.parser.parse_args(
                ["dags", "clear", self.dag_id, "--run-id", "scheduled__2025-01-01", "--yes", *extra_args]
            ),
            api_client=api_client,
        )

        assert result == {"dag_run_count": 1, "cleared_task_instances": 2}
        api_client.dag_runs.get.assert_called_once_with(
            dag_id=self.dag_id, dag_run_id="scheduled__2025-01-01"
        )
        api_client.tasks.clear.assert_called_once_with(
            dag_id=self.dag_id,
            clear_task_instances=ClearTaskInstancesBody(
                dag_run_id="scheduled__2025-01-01",
                dry_run=False,
                only_failed=False,
                only_running=False,
                reset_dag_runs=True,
                keep_task_state=keep_task_state,
            ),
        )

    def test_clear_by_partition_key_filters_exact_match_and_paginates(self):
        api_client = self._api_client_mock()
        api_client.dag_runs.list.side_effect = [
            SimpleNamespace(
                dag_runs=[
                    self._dag_run(
                        "scheduled__2025-01-01",
                        logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
                        partition_key="customer-a",
                    ),
                    self._dag_run(
                        "scheduled__2025-01-02",
                        logical_date=datetime.datetime(2025, 1, 2, 0, 0, 0),
                        partition_key="customer-a-suffix",
                    ),
                ],
                total_entries=3,
            ),
            SimpleNamespace(
                dag_runs=[
                    self._dag_run(
                        "scheduled__2025-01-03",
                        logical_date=datetime.datetime(2025, 1, 3, 0, 0, 0),
                        partition_key="customer-a",
                    )
                ],
                total_entries=3,
            ),
        ]
        api_client.tasks.clear.side_effect = [
            SimpleNamespace(total_entries=1),
            SimpleNamespace(total_entries=2),
        ]

        result = dag_command.clear(
            self.parser.parse_args(["dags", "clear", self.dag_id, "--partition-key", "customer-a", "--yes"]),
            api_client=api_client,
        )

        assert result == {"dag_run_count": 2, "cleared_task_instances": 3}
        assert api_client.dag_runs.list.call_args_list == [
            call(
                dag_id=self.dag_id,
                offset=0,
                order_by="partition_date",
                partition_key_pattern="customer-a",
            ),
            call(
                dag_id=self.dag_id,
                offset=2,
                order_by="partition_date",
                partition_key_pattern="customer-a",
            ),
        ]
        assert api_client.tasks.clear.call_args_list == [
            call(
                dag_id=self.dag_id,
                clear_task_instances=ClearTaskInstancesBody(
                    dag_run_id="scheduled__2025-01-01",
                    dry_run=False,
                    only_failed=False,
                    only_running=False,
                    reset_dag_runs=True,
                ),
            ),
            call(
                dag_id=self.dag_id,
                clear_task_instances=ClearTaskInstancesBody(
                    dag_run_id="scheduled__2025-01-03",
                    dry_run=False,
                    only_failed=False,
                    only_running=False,
                    reset_dag_runs=True,
                ),
            ),
        ]

    def test_clear_by_partition_date_uses_partition_date_filters(self):
        api_client = self._api_client_mock()
        api_client.dag_runs.list.return_value = SimpleNamespace(
            dag_runs=[self._dag_run("scheduled__2025-01-01")],
            total_entries=1,
        )
        api_client.tasks.clear.return_value = SimpleNamespace(total_entries=1)

        result = dag_command.clear(
            self.parser.parse_args(
                [
                    "dags",
                    "clear",
                    self.dag_id,
                    "--partition-date-start",
                    "2025-01-01",
                    "--partition-date-end",
                    "2025-01-02",
                    "--only-running",
                    "--yes",
                ]
            ),
            api_client=api_client,
        )

        assert result == {"dag_run_count": 1, "cleared_task_instances": 1}
        api_client.dag_runs.list.assert_called_once_with(
            dag_id=self.dag_id,
            offset=0,
            order_by="partition_date",
            partition_date_gte=datetime.date(2025, 1, 1),
            partition_date_lte=datetime.date(2025, 1, 2),
        )
        api_client.tasks.clear.assert_called_once_with(
            dag_id=self.dag_id,
            clear_task_instances=ClearTaskInstancesBody(
                dag_run_id="scheduled__2025-01-01",
                dry_run=False,
                only_failed=False,
                only_running=True,
                reset_dag_runs=True,
            ),
        )

    @pytest.mark.parametrize(
        ("start", "end"),
        [
            pytest.param("2025-01-01T08:00:00+08:00", "2025-01-02T17:00:00+08:00", id="aware"),
            pytest.param("2025-01-01T00:00:00", "2025-01-02T00:00:00", id="naive"),
        ],
    )
    def test_clear_by_partition_date_uses_calendar_dates_from_datetimes(self, start, end):
        api_client = self._api_client_mock()
        api_client.dag_runs.list.return_value = SimpleNamespace(
            dag_runs=[self._dag_run("scheduled__2025-01-01")],
            total_entries=1,
        )
        api_client.tasks.clear.return_value = SimpleNamespace(total_entries=1)

        result = dag_command.clear(
            self.parser.parse_args(
                [
                    "dags",
                    "clear",
                    self.dag_id,
                    "--partition-date-start",
                    start,
                    "--partition-date-end",
                    end,
                    "--yes",
                ]
            ),
            api_client=api_client,
        )

        assert result == {"dag_run_count": 1, "cleared_task_instances": 1}
        api_client.dag_runs.list.assert_called_once_with(
            dag_id=self.dag_id,
            offset=0,
            order_by="partition_date",
            partition_date_gte=datetime.date(2025, 1, 1),
            partition_date_lte=datetime.date(2025, 1, 2),
        )

    def test_clear_prompts_before_clearing(self, monkeypatch):
        api_client = self._api_client_mock()
        api_client.dag_runs.get.return_value = self._dag_run("scheduled__2025-01-01")
        monkeypatch.setattr("builtins.input", lambda _: "n")

        result = dag_command.clear(
            self.parser.parse_args(["dags", "clear", self.dag_id, "--run-id", "scheduled__2025-01-01"]),
            api_client=api_client,
        )

        assert result == {"dag_run_count": 1, "cleared_task_instances": 0, "cancelled": True}
        api_client.tasks.clear.assert_not_called()

    @pytest.mark.parametrize("run_id", ["run_[/x]", "run[abc]"])
    def test_clear_prompt_lists_run_id_containing_markup(self, run_id, monkeypatch, capsys):
        api_client = self._api_client_mock()
        api_client.dag_runs.get.return_value = self._dag_run(run_id)
        monkeypatch.setattr("builtins.input", lambda _: "n")

        dag_command.clear(
            self.parser.parse_args(["dags", "clear", self.dag_id, "--run-id", run_id]),
            api_client=api_client,
        )

        assert f"- {run_id} (" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "command",
        [
            ["dags", "clear", dag_id],
            ["dags", "clear", dag_id, "--run-id", "run", "--partition-key", "key"],
            [
                "dags",
                "clear",
                dag_id,
                "--partition-date-start",
                "2025-01-01",
            ],
            [
                "dags",
                "clear",
                dag_id,
                "--run-id",
                "run",
                "--only-failed",
                "--only-running",
            ],
            [
                "dags",
                "clear",
                dag_id,
                "--partition-date-start",
                "2025-01-02",
                "--partition-date-end",
                "2025-01-01",
            ],
            [
                "dags",
                "clear",
                dag_id,
                "--partition-date-start",
                "not-a-date",
                "--partition-date-end",
                "2025-01-01",
            ],
        ],
    )
    def test_clear_validates_selectors(self, command):
        api_client = self._api_client_mock()

        with pytest.raises(SystemExit):
            dag_command.clear(self.parser.parse_args(command), api_client=api_client)

        api_client.dag_runs.list.assert_not_called()
        api_client.tasks.clear.assert_not_called()
