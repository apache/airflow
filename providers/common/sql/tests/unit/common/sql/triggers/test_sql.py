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
import uuid
from decimal import Decimal
from unittest import mock

import pytest
from asgiref.sync import sync_to_async

from airflow.models.connection import Connection
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.common.sql.triggers.sql import (
    DEFAULT_MAX_RESULT_BYTES,
    SQLExecuteQueryTrigger,
    SqlSensorTrigger,
)

try:
    import importlib.util

    if not importlib.util.find_spec("airflow.sdk.bases.hook"):
        raise ImportError

    BASEHOOK_PATCH_PATH = "airflow.sdk.bases.hook.BaseHook"
except ImportError:
    BASEHOOK_PATCH_PATH = "airflow.hooks.base.BaseHook"
from tests_common.test_utils.operators.run_deferrable import run_trigger
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS


@pytest.fixture
def mock_get_connection():
    with mock.patch(f"{BASEHOOK_PATCH_PATH}.get_connection") as get_connection:
        yield get_connection


@pytest.fixture
def db_hook(mock_get_connection):
    hook = mock.MagicMock(spec=DbApiHook)
    mock_get_connection.return_value.get_hook.return_value = hook
    return hook


class TestSQLExecuteQueryTrigger:
    def _make_trigger(self, **kwargs):
        defaults = {
            "sql": "SELECT 1",
            "conn_id": "test_conn",
            "autocommit": False,
            "split_statements": False,
            "return_last": True,
        }
        defaults.update(kwargs)
        return SQLExecuteQueryTrigger(**defaults)

    def _make_mock_hook(self, supports_async_execution: bool = True):
        mock_hook = mock.MagicMock(spec=DbApiHook)
        mock_hook.arun = mock.AsyncMock(spec=DbApiHook.arun)
        mock_hook.supports_async_execution = supports_async_execution
        return mock_hook

    def test_serialize(self):
        trigger = self._make_trigger(
            autocommit=True,
            parameters={"p": 1},
            fetch_results=True,
            split_statements=True,
            return_last=False,
            hook_params={"foo": "bar"},
            database="reporting",
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.common.sql.triggers.sql.SQLExecuteQueryTrigger"
        assert kwargs == {
            "sql": "SELECT 1",
            "conn_id": "test_conn",
            "autocommit": True,
            "parameters": {"p": 1},
            "fetch_results": True,
            "split_statements": True,
            "return_last": False,
            "read_only": False,
            "hook_params": {"foo": "bar"},
            "database": "reporting",
            "max_result_bytes": DEFAULT_MAX_RESULT_BYTES,
        }

    def test_run_fetch_results_returns_rows_and_descriptions(self):
        rows = [("val1",), ("val2",)]
        descriptions = [(("col1", 23, None, None, None, None, None),)]
        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = rows
        mock_hook.descriptions = descriptions
        trigger = self._make_trigger(fetch_results=True)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        # The built-in fetch handler is used; no user handler runs in the triggerer.
        assert mock_hook.arun.await_args.kwargs["handler"] is fetch_all_handler
        assert len(events) == 1
        assert events[0].payload == {
            "status": "success",
            "results": rows,
            "descriptions": [[["col1", 23, None, None, None, None, None]]],
        }

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Requires Airflow 3.2+")
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(Decimal("1234.5600"), id="numeric"),
            pytest.param(datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.UTC), id="timestamptz"),
            pytest.param(uuid.UUID("12345678-1234-5678-1234-567812345678"), id="uuid"),
        ],
    )
    def test_run_results_survive_event_payload_round_trip(self, value):
        from airflow.sdk.serde import deserialize, serialize

        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = [(value,)]
        mock_hook.descriptions = [(("col", 23, None, None, None, None, None),)]
        trigger = self._make_trigger(fetch_results=True)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        round_tripped = deserialize(serialize({"event": events[0].payload}))
        assert [tuple(row) for row in round_tripped["event"]["results"]] == [(value,)]

    @pytest.mark.parametrize(
        "rows",
        [
            pytest.param([(b"\x00\xff",)], id="bytes"),
            pytest.param([(bytearray(b"\x00"),)], id="bytearray"),
            pytest.param([(memoryview(b"\x00"),)], id="memoryview"),
            pytest.param([({"k": b"\x00"},)], id="nested-in-mapping"),
            pytest.param([[(b"\x00",)], [("a",)]], id="multiple-statements"),
        ],
    )
    def test_run_yields_failure_event_for_binary_results(self, rows):
        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = rows
        trigger = self._make_trigger(fetch_results=True)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == "failure"
        assert "deferrable=False" in events[0].payload["message"]

    @pytest.mark.parametrize(
        ("max_result_bytes", "expected_status"),
        [
            pytest.param(100, "success", id="within-limit"),
            pytest.param(10, "failure", id="over-limit"),
            pytest.param(None, "success", id="no-limit"),
        ],
    )
    def test_run_enforces_max_result_bytes(self, max_result_bytes, expected_status):
        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = [("a" * 50,)]  # 56 bytes as JSON
        mock_hook.descriptions = [(("col", 23, None, None, None, None, None),)]
        trigger = self._make_trigger(fetch_results=True, max_result_bytes=max_result_bytes)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == expected_status
        if expected_status == "failure":
            assert "max_result_bytes" in events[0].payload["message"]
            assert "triggerer log" in events[0].payload["message"]

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Requires Airflow 3.2+")
    def test_serde_does_not_support_bytes(self):
        from airflow.sdk.serde import serialize

        # If this fails, serde now supports bytes: delete the binary-data check in
        # SQLExecuteQueryTrigger.run and its failure-event test.
        with pytest.raises(TypeError):
            serialize(b"\x00")

    def test_run_without_fetch_results_returns_no_results(self):
        mock_hook = self._make_mock_hook()
        trigger = self._make_trigger(fetch_results=False)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        assert mock_hook.arun.await_args.kwargs["handler"] is None
        assert len(events) == 1
        assert events[0].payload == {"status": "success"}

    def test_run_returns_rows_for_trigger_serialized_before_fetch_results_existed(self):
        rows = [("val1",), ("val2",)]
        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = rows
        mock_hook.descriptions = []
        old_kwargs = {"sql": "SELECT 1", "conn_id": "test_conn", "hook_params": None, "parameters": None}
        trigger = SQLExecuteQueryTrigger(**old_kwargs)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == "success"
        assert events[0].payload["results"] == rows

    def test_jsonsafe_descriptions_stringifies_non_native_type_codes(self):
        class _Type:
            def __str__(self):
                return "CUSTOM_TYPE"

        descriptions = [(("col", _Type(), None, None, None, None, None),), None]
        assert SQLExecuteQueryTrigger._jsonsafe_descriptions(descriptions) == [
            [["col", "CUSTOM_TYPE", None, None, None, None, None]],
            None,
        ]

    def test_run_yields_error_event_on_exception(self):
        mock_hook = self._make_mock_hook()
        mock_hook.arun.side_effect = Exception("DB error")
        trigger = self._make_trigger(fetch_results=True)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == "failure"
        assert "DB error" in events[0].payload["message"]

    def test_run_falls_back_to_sync_execution_for_hooks_without_async_support(self):
        rows = [("val1",), ("val2",)]
        descriptions = [(("col1", 23, None, None, None, None, None),)]
        mock_hook = self._make_mock_hook(supports_async_execution=False)
        mock_hook.run.return_value = rows
        mock_hook.descriptions = descriptions
        trigger = self._make_trigger(fetch_results=True)
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            events = run_trigger(trigger)

        mock_hook.arun.assert_not_called()
        assert mock_hook.run.call_args.kwargs["handler"] is fetch_all_handler
        assert len(events) == 1
        assert events[0].payload == {
            "status": "success",
            "results": rows,
            "descriptions": [[["col1", 23, None, None, None, None, None]]],
        }

    @mock.patch(f"{BASEHOOK_PATCH_PATH}.get_connection")
    def test_get_hook_raises_when_hook_is_not_dbapihook(self, mock_get_connection):
        mock_connection = mock.MagicMock(spec=Connection)
        mock_connection.get_hook.return_value = object()  # not a DbApiHook
        mock_get_connection.return_value = mock_connection
        trigger = self._make_trigger()
        events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == "failure"

    def test_aget_hook_raises_when_read_only_requested_without_async_support(self):
        mock_hook = self._make_mock_hook(supports_async_execution=False)
        trigger = self._make_trigger(read_only=True)
        with mock.patch(
            "airflow.providers.common.sql.triggers.sql.get_async_hook",
            autospec=True,
            return_value=mock_hook,
        ):
            events = run_trigger(trigger)

        assert len(events) == 1
        assert events[0].payload["status"] == "failure"
        assert "does not support read-only execution" in events[0].payload["message"]

    def test_aget_hook_passes_hook_params(self):
        mock_hook = self._make_mock_hook()
        trigger = self._make_trigger(hook_params={"foo": "bar"})
        with mock.patch(
            "airflow.providers.common.sql.triggers.sql.get_async_hook",
            autospec=True,
            return_value=mock_hook,
        ) as mock_get_async_hook:
            run_trigger(trigger)

        mock_get_async_hook.assert_awaited_once_with("test_conn", hook_params={"foo": "bar"})

    @pytest.mark.parametrize(
        ("conn_type", "attribute"),
        [
            pytest.param("postgres", "database", id="postgres"),
            pytest.param("mysql", "schema", id="other"),
        ],
    )
    @pytest.mark.asyncio
    async def test_aget_hook_applies_database(self, conn_type, attribute):
        mock_hook = self._make_mock_hook()
        mock_hook.conn_type = conn_type
        trigger = self._make_trigger(database="reporting")
        with mock.patch(
            "airflow.providers.common.sql.triggers.sql.get_async_hook",
            autospec=True,
            return_value=mock_hook,
        ):
            hook = await trigger.aget_hook()

        assert getattr(hook, attribute) == "reporting"

    def test_run_passes_parameters(self):
        mock_hook = self._make_mock_hook()
        mock_hook.arun.return_value = [(1,)]
        trigger = self._make_trigger(sql="SELECT %(id)s", parameters={"id": 1})
        with mock.patch.object(trigger, "aget_hook", autospec=True, return_value=mock_hook):
            run_trigger(trigger)

        assert mock_hook.arun.await_args.kwargs["parameters"] == {"id": 1}


def make_sensor_trigger(**kwargs) -> SqlSensorTrigger:
    return SqlSensorTrigger(
        sql="SELECT count(*) FROM orders WHERE ds = %(ds)s",
        conn_id="test_conn_id",
        poke_interval=30,
        parameters={"ds": "2026-01-01"},
        **kwargs,
    )


class TestSqlSensorTrigger:
    def test_serialize_round_trip(self):
        trigger = make_sensor_trigger(hook_params={"schema": "s"}, fail_on_empty=True)

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.common.sql.triggers.sql.SqlSensorTrigger"
        assert kwargs == {
            "sql": "SELECT count(*) FROM orders WHERE ds = %(ds)s",
            "conn_id": "test_conn_id",
            "autocommit": False,
            "fetch_results": False,
            "split_statements": False,
            "return_last": True,
            "read_only": False,
            "database": None,
            "max_result_bytes": DEFAULT_MAX_RESULT_BYTES,
            "hook_params": {"schema": "s"},
            "parameters": {"ds": "2026-01-01"},
            "poke_interval": 30,
            "fail_on_empty": True,
        }
        assert SqlSensorTrigger(**kwargs).serialize() == (classpath, kwargs)

    def test_polls_in_a_thread_until_first_cell_is_truthy(self, mock_get_connection, db_hook):
        db_hook.get_records.side_effect = [[], [(0,)], [(None,)], [(7,), (8,)]]
        module = "airflow.providers.common.sql.triggers.sql"
        trigger = make_sensor_trigger()

        with (
            mock.patch(f"{module}.sync_to_async", wraps=sync_to_async) as mock_sync_to_async,
            mock.patch(f"{module}.asyncio.sleep") as sleep,
        ):
            events = run_trigger(trigger)

        assert [event.payload for event in events] == [{"status": "success"}]
        assert (
            db_hook.get_records.call_args_list
            == [mock.call("SELECT count(*) FROM orders WHERE ds = %(ds)s", {"ds": "2026-01-01"})] * 4
        )
        assert sleep.await_args_list == [mock.call(30)] * 4
        assert mock_get_connection.call_count == 4
        assert mock_sync_to_async.call_args_list == [mock.call(trigger._poll, thread_sensitive=False)] * 4

    @pytest.mark.parametrize(
        ("get_records", "message"),
        [
            pytest.param(
                {"side_effect": [[], [(1,)]]},
                "No rows returned, raising as per fail_on_empty flag",
                id="empty",
            ),
            pytest.param(
                {"side_effect": RuntimeError("connection refused")}, "connection refused", id="error"
            ),
        ],
    )
    def test_yields_failure(self, db_hook, get_records, message):
        db_hook.get_records.configure_mock(**get_records)

        with mock.patch("airflow.providers.common.sql.triggers.sql.asyncio.sleep"):
            events = run_trigger(make_sensor_trigger(fail_on_empty=True))

        assert [event.payload for event in events] == [{"status": "failure", "message": message}]
