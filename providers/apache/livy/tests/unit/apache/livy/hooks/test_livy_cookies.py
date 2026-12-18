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
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from airflow.models import Connection
from airflow.providers.apache.livy.hooks.livy import BatchState, LivyHook
from airflow.providers.common.compat.sdk import AirflowException


@pytest.fixture
def cookie_livy_server(mocker):
    state = {"expected_cookie": "owner", "status_code": 200, "requests": []}

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def handle_request(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            cookies = SimpleCookie(self.headers.get("Cookie", ""))
            cookie = cookies.get("BIGipServer_livy")
            value = cookie.value if cookie else None
            state["requests"].append((self.path, value))
            is_submission = self.command == "POST" and self.path == "/batches"
            status = 201 if is_submission else state["status_code"]
            body = {"id": 42, "state": "success", "total": 1, "log": ["finished"]}
            if self.path.startswith("/batches/") and value != state["expected_cookie"]:
                status = 404
                body = {"msg": "Session '42' not found."}
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            if is_submission:
                self.send_header("Set-Cookie", "BIGipServer_livy=owner; Path=/batches")
            else:
                action = state.pop("cookie_action", None)
                if action == "rotate":
                    self.send_header("Set-Cookie", "BIGipServer_livy=rotated; Path=/batches")
                elif action == "delete":
                    self.send_header("Set-Cookie", "BIGipServer_livy=; Path=/batches; Max-Age=0")
            self.end_headers()
            self.wfile.write(payload)
            self.close_connection = True

        do_POST = handle_request
        do_GET = handle_request
        do_DELETE = handle_request

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    mocker.patch.object(
        LivyHook,
        "get_connection",
        new=classmethod(
            mocker.create_autospec(
                LivyHook.get_connection.__func__,
                return_value=Connection(conn_id="cookie_livy", host=f"http://127.0.0.1:{server.server_port}"),
            )
        ),
    )
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize(
    ("method", "args", "expected"),
    [
        ("get_batch", (42,), {"id": 42, "state": "success", "total": 1, "log": ["finished"]}),
        ("get_batch_state", (42,), BatchState.SUCCESS),
        ("get_batch_logs", (42, 0, 100), {"id": 42, "state": "success", "total": 1, "log": ["finished"]}),
        ("delete_batch", (42,), {"id": 42, "state": "success", "total": 1, "log": ["finished"]}),
    ],
)
def test_submission_cookie_survives_new_connections(cookie_livy_server, method, args, expected):
    hook = LivyHook(livy_conn_id="cookie_livy")
    assert hook.post_batch(file="test.jar") == 42

    assert getattr(hook, method)(*args) == expected
    assert cookie_livy_server["requests"][1][1] == "owner"


def test_cookie_rotation_and_deletion(cookie_livy_server):
    hook = LivyHook(livy_conn_id="cookie_livy")
    hook.post_batch(file="test.jar")
    cookie_livy_server["cookie_action"] = "rotate"
    hook.get_batch(42)
    cookie_livy_server["expected_cookie"] = "rotated"
    cookie_livy_server["cookie_action"] = "delete"
    hook.get_batch(42)
    cookie_livy_server["expected_cookie"] = None
    hook.get_batch(42)

    assert [cookie for _, cookie in cookie_livy_server["requests"]] == [None, "owner", "rotated", None]


def test_error_response_updates_cookies(cookie_livy_server):
    hook = LivyHook(livy_conn_id="cookie_livy", extra_options={"check_response": True})
    hook.post_batch(file="test.jar")
    cookie_livy_server["status_code"] = 401
    cookie_livy_server["cookie_action"] = "rotate"
    with pytest.raises(AirflowException):
        hook.get_batch(42)
    cookie_livy_server["status_code"] = 200
    cookie_livy_server["expected_cookie"] = "rotated"

    assert hook.get_batch(42)["state"] == "success"
    assert cookie_livy_server["requests"][-1][1] == "rotated"


def test_cookies_are_isolated_between_hooks(cookie_livy_server):
    owner_hook = LivyHook(livy_conn_id="cookie_livy")
    owner_hook.post_batch(file="test.jar")
    other_hook = LivyHook(livy_conn_id="cookie_livy")
    with pytest.raises(AirflowException):
        other_hook.get_batch(42)

    assert owner_hook.get_batch(42)["state"] == "success"
    assert [cookie for _, cookie in cookie_livy_server["requests"]] == [None, None, "owner"]


def test_retained_cookie_keeps_path_scope(cookie_livy_server):
    hook = LivyHook(livy_conn_id="cookie_livy")
    hook.post_batch(file="test.jar")
    assert hook.get_batch(42)["state"] == "success"
    hook.run_method("/unrelated")

    assert cookie_livy_server["requests"][-1] == ("/unrelated", None)
