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

import json
import logging
from unittest import mock

import pytest
from requests import Response, Session
from trino.exceptions import TrinoUserError
from trino.transaction import IsolationLevel

from airflow.models import Connection
from airflow.providers.trino.hooks.trino import TrinoHook


def make_response(
    query_id, *, running=False, data=None, info_uri="default", error=False, headers=None, update_type=None
):
    payload = {
        "id": query_id,
        "infoUri": f"https://monitor.example/query/{query_id}" if info_uri == "default" else info_uri,
        "stats": {"state": "RUNNING" if running else "FINISHED"},
    }
    if running:
        payload["nextUri"] = f"http://trino.example/v1/statement/{query_id}/next"
    if data is not None:
        payload["columns"] = [
            {"name": "value", "type": "bigint", "typeSignature": {"rawType": "bigint", "arguments": []}}
        ]
        payload["data"] = data
    if error:
        payload["error"] = {"errorType": "USER_ERROR", "errorName": "QUERY_FAILED", "message": "failed later"}
    if update_type:
        payload.update(updateType=update_type, updateCount=1)
    response = Response()
    response.status_code = 200
    response._content = json.dumps(payload).encode()
    response.headers.update(headers or {})
    return response


@pytest.fixture
def send(monkeypatch):
    send = mock.create_autospec(Session.send)
    monkeypatch.setattr(Session, "send", send)
    return send


@pytest.fixture
def hook(monkeypatch):
    hook = TrinoHook()
    monkeypatch.setattr(
        hook,
        "get_connection",
        mock.create_autospec(
            hook.get_connection,
            return_value=Connection(conn_type="trino", host="trino.example", login="user"),
        ),
    )
    hook._log = mock.create_autospec(logging.Logger, instance=True)
    return hook


def get_query_logs(hook):
    return [call.args[1] for call in hook.log.info.call_args_list if call.args[0] == "Trino query URL: %s"]


@pytest.mark.parametrize("sql", ["SELECT 1", "CREATE TABLE t AS SELECT 1", "INSERT INTO t VALUES (1)"])
@pytest.mark.parametrize("fail_later", [False, True])
def test_log_before_execute_returns(hook, send, sql, fail_later):
    def respond(session, request, **kwargs):
        if request.method == "POST":
            return make_response("query", running=True)
        assert get_query_logs(hook) == ["https://monitor.example/query/query"]
        return make_response("query", error=fail_later)

    send.side_effect = respond
    with hook.get_conn() as conn:
        cursor = conn.cursor()
        if fail_later:
            with pytest.raises(TrinoUserError, match="failed later"):
                cursor.execute(sql)
        else:
            assert cursor.execute(sql) is cursor
            assert cursor.fetchall() == []
        assert get_query_logs(hook) == ["https://monitor.example/query/query"]


def test_once_per_query_with_polling_and_cursor_reuse(hook, send):
    send.side_effect = [
        make_response(query_id, running=running)
        for query_id in ("first", "second")
        for running in (True, True, False)
    ]
    with hook.get_conn() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.execute("SELECT 2")
    assert get_query_logs(hook) == [
        "https://monitor.example/query/first",
        "https://monitor.example/query/second",
    ]


@pytest.mark.parametrize("sql", ["SELECT 1; SELECT 2", ["SELECT 1", "SELECT 2"]])
def test_run_multiple_statements(hook, send, sql):
    send.side_effect = [make_response("first"), make_response("second")]
    hook.run(sql)
    assert get_query_logs(hook) == [
        "https://monitor.example/query/first",
        "https://monitor.example/query/second",
    ]


@pytest.mark.parametrize("method", ["get_records", "get_first", "get_cursor", "pandas", "polars"])
def test_hook_execution_paths(hook, send, method):
    send.return_value = make_response("query", data=[[1]])
    if method == "get_cursor":
        cursor = hook.get_cursor()
        with cursor.connection:
            cursor.execute("SELECT 1")
            assert cursor.fetchall() == [[1]]
    elif method in ("pandas", "polars"):
        assert hook.get_df("SELECT 1", df_type=method).shape == (1, 1)
    else:
        assert getattr(hook, method)("SELECT 1") == ([1] if method == "get_first" else [[1]])
    assert get_query_logs(hook) == ["https://monitor.example/query/query"]


@pytest.mark.parametrize("legacy", [False, True, None, "fallback"])
@mock.patch("trino.dbapi.must_use_legacy_prepared_statements", autospec=True)
def test_parameterized_query_suppresses_client_helpers(cache, hook, send, legacy):
    cache.get.return_value = None
    statements = []

    def respond(session, request, **kwargs):
        if request.method == "GET":
            assert get_query_logs(hook) == ["https://monitor.example/query/user"]
            return make_response("user")
        sql = request.body.decode()
        statements.append(sql)
        if sql == "EXECUTE IMMEDIATE 'SELECT 1'":
            return make_response("probe", error=legacy == "fallback")
        if sql.startswith("EXECUTE "):
            return make_response("user", running=True)
        return make_response("helper")

    send.side_effect = respond
    with hook.get_conn() as conn:
        conn.legacy_prepared_statements = None if legacy == "fallback" else legacy
        conn.cursor().execute("SELECT ?", [1])
    assert get_query_logs(hook) == ["https://monitor.example/query/user"]
    if legacy is True or legacy == "fallback":
        assert [sql.split()[0] for sql in statements[-3:]] == ["PREPARE", "EXECUTE", "DEALLOCATE"]
        if legacy == "fallback":
            assert len(statements) == 4
    else:
        assert statements[-1] == "EXECUTE IMMEDIATE 'SELECT ?' USING 1"
        if legacy is None:
            assert len(statements) == 2


@pytest.mark.parametrize("info_uri", [None, ""])
def test_missing_url_does_not_reuse_previous_url(hook, send, info_uri):
    send.side_effect = [make_response("first"), make_response("second", info_uri=info_uri)]
    with hook.get_conn() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.execute("SELECT 2")
    assert get_query_logs(hook) == ["https://monitor.example/query/first"]


def test_log_sql_false_disables_query_url(hook, send):
    hook.log_sql = False
    send.return_value = make_response("query")
    hook.run("SELECT 1")
    assert get_query_logs(hook) == []


def test_executemany(hook, send):
    send.side_effect = [make_response(query_id, update_type="INSERT") for query_id in ("first", "second")]
    with hook.get_conn() as conn:
        conn.legacy_prepared_statements = False
        conn.cursor().executemany("INSERT INTO t VALUES (?)", [[1], [2]])
    assert get_query_logs(hook) == [
        "https://monitor.example/query/first",
        "https://monitor.example/query/second",
    ]


def test_error_during_fetch_keeps_query_url(hook, send):
    send.side_effect = [
        make_response("query", running=True, data=[[1]]),
        make_response("query", error=True),
    ]
    with hook.get_conn() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        with pytest.raises(TrinoUserError, match="failed later"):
            cursor.fetchall()
    assert get_query_logs(hook) == ["https://monitor.example/query/query"]


def test_fetches_all_result_pages(hook, send):
    send.side_effect = [
        make_response("query", running=True, data=[[1]]),
        make_response("query", data=[[2]]),
    ]
    assert hook.get_records("SELECT value FROM t") == [[1], [2]]
    assert get_query_logs(hook) == ["https://monitor.example/query/query"]


def test_submission_error_does_not_log_url(hook, send):
    send.return_value = make_response("query", error=True)
    with pytest.raises(TrinoUserError, match="failed later"):
        hook.run("SELECT 1")
    assert get_query_logs(hook) == []


@pytest.mark.parametrize("log_sql", [False, True])
@pytest.mark.parametrize("cursor_style", ["row", "segment"])
def test_preserves_caller_stats_callback(hook, send, log_sql, cursor_style):
    hook.log_sql = log_sql
    send.return_value = make_response("query")
    stats_callback = mock.Mock(spec=lambda stats: None)
    with hook.get_conn() as conn:
        cursor = conn.cursor(cursor_style, True, stats_callback)
        cursor.execute("SELECT 1")
    stats_callback.assert_called_once_with({"queryId": "query", "state": "FINISHED"})


@pytest.mark.parametrize("finish", ["commit", "rollback"])
def test_transactions(hook, send, finish):
    hook.get_connection.return_value.extra = json.dumps({"isolation_level": "READ_COMMITTED"})
    send.side_effect = [
        make_response("begin", headers={"X-Trino-Started-Transaction-Id": "transaction"}),
        make_response("query"),
        make_response("end"),
    ]
    conn = hook.get_conn()
    try:
        assert conn.isolation_level == IsolationLevel.READ_COMMITTED
        conn.cursor().execute("SELECT 1")
        getattr(conn, finish)()
        assert conn.transaction is None
    finally:
        conn.close()
    assert get_query_logs(hook) == ["https://monitor.example/query/query"]
    assert send.call_args_list[1].args[1].headers["X-Trino-Transaction-Id"] == "transaction"
    assert send.call_args_list[-1].args[1].body.decode() == finish.upper()


def test_cancellation_after_early_result(hook, send):
    cancelled = Response()
    cancelled.status_code = 204
    send.side_effect = [make_response("query", running=True, data=[[1]]), cancelled]
    with hook.get_conn() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        assert get_query_logs(hook) == ["https://monitor.example/query/query"]
        cursor.cancel()
    assert send.call_args.args[1].method == "DELETE"
