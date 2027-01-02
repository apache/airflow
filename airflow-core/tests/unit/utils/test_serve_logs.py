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

from datetime import timedelta
from pathlib import Path

import jwt
import pytest
import time_machine
from fastapi.testclient import TestClient

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.tokens import JWTGenerator
from airflow.config_templates.airflow_local_settings import DEFAULT_LOGGING_CONFIG
from airflow.utils.serve_logs import create_app

from tests_common.test_utils.config import conf_vars

LOG_DATA = "Airflow log data" * 20


@pytest.fixture
def client_without_config(tmp_path):
    with conf_vars(
        {
            ("logging", "base_log_folder"): tmp_path.as_posix(),
            ("api_auth", "jwt_leeyway"): "0",
        }
    ):
        app = create_app()
        yield TestClient(app)


@pytest.fixture
def client_with_config():
    with conf_vars(
        {
            (
                "logging",
                "logging_config_class",
            ): "airflow.config_templates.airflow_local_settings.DEFAULT_LOGGING_CONFIG",
            ("api_auth", "jwt_leeyway"): "0",
        }
    ):
        app = create_app()
        yield TestClient(app)


@pytest.fixture(params=["client_without_config", "client_with_config"])
def client(request):
    return request.getfixturevalue(request.param)


@pytest.fixture
def sample_log(request, tmp_path):
    client = request.getfixturevalue("client")

    if client == request.getfixturevalue("client_without_config"):
        base_log_dir = tmp_path
    elif client == request.getfixturevalue("client_with_config"):
        base_log_dir = Path(DEFAULT_LOGGING_CONFIG["handlers"]["task"]["base_log_folder"])
    else:
        raise ValueError(f"Unknown client fixture: {client}")
    base_log_dir.mkdir(exist_ok=True, parents=True)
    f = base_log_dir.joinpath("sample.log")
    f.write_text(LOG_DATA)
    return f


@pytest.fixture
def jwt_generator(secret_key):
    return JWTGenerator(
        secret_key=secret_key,
        valid_for=5,
        audience="task-instance-logs",
    )


@pytest.fixture
def different_audience(secret_key):
    return JWTGenerator(
        secret_key=secret_key,
        valid_for=30,
        audience="different-audience",
    )


@pytest.mark.usefixtures("sample_log")
class TestServeLogs:
    def test_forbidden_no_auth(self, client: TestClient):
        assert client.get("/log/sample.log").status_code == 403

    def test_should_serve_file(self, client: TestClient, jwt_generator):
        response = client.get(
            "/log/sample.log",
            headers={
                "Authorization": jwt_generator.generate({"filename": "sample.log"}),
            },
        )
        assert response.text == LOG_DATA
        assert response.status_code == 200

    def test_forbidden_different_logname(self, client: TestClient, jwt_generator):
        response = client.get(
            "/log/sample.log",
            headers={
                "Authorization": jwt_generator.generate({"filename": "different.log"}),
            },
        )
        assert response.status_code == 403

    def test_forbidden_lstrip_character_overlap(self, client: TestClient, jwt_generator):
        # The request path and the JWT filename intersect on the set {/, l, o, g}:
        # str.lstrip("/log/") on "/log/log_sample.log" returns "_sample.log",
        # which would have matched the JWT, but StaticFiles serves "log_sample.log".
        # removeprefix preserves the literal prefix so the two paths agree.
        response = client.get(
            "/log/log_sample.log",
            headers={
                "Authorization": jwt_generator.generate({"filename": "_sample.log"}),
            },
        )
        assert response.status_code == 403

    def test_forbidden_expired(self, client: TestClient, jwt_generator):
        with time_machine.travel("2010-01-14"):
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 403
        )

    def test_forbidden_future(self, client: TestClient, jwt_generator):
        with time_machine.travel(timezone.utcnow() + timedelta(seconds=3600)):
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 403
        )

    def test_ok_with_short_future_skew(self, client: TestClient, jwt_generator):
        print(f"Ts= {timezone.utcnow().timestamp()}")
        with time_machine.travel(timezone.utcnow() + timedelta(seconds=1)):
            print(f"Ts with travvel = {timezone.utcnow().timestamp()}")
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 200
        )

    def test_ok_with_short_past_skew(self, client: TestClient, jwt_generator):
        with time_machine.travel(timezone.utcnow() - timedelta(seconds=31)):
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 200
        )

    def test_forbidden_with_long_future_skew(self, client: TestClient, jwt_generator):
        with time_machine.travel(timezone.utcnow() + timedelta(seconds=40)):
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 403
        )

    def test_forbidden_with_long_past_skew(self, client: TestClient, jwt_generator):
        with time_machine.travel(timezone.utcnow() - timedelta(seconds=40)):
            token = jwt_generator.generate({"filename": "sample.log"})
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 403
        )

    def test_wrong_audience(self, client: TestClient, different_audience):
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": different_audience.generate({"filename": "sample.log"}),
                },
            ).status_code
            == 403
        )

    @pytest.mark.parametrize("claim_to_remove", ["iat", "exp", "nbf", "aud"])
    def test_missing_claims(self, claim_to_remove: str, client: TestClient, secret_key):
        jwt_dict = {
            "aud": "task-instance-logs",
            "iat": timezone.utcnow(),
            "nbf": timezone.utcnow(),
            "exp": timezone.utcnow() + timedelta(seconds=30),
        }
        del jwt_dict[claim_to_remove]
        jwt_dict.update({"filename": "sample.log"})
        token = jwt.encode(
            jwt_dict,
            secret_key,
            algorithm="HS512",
        )
        assert (
            client.get(
                "/log/sample.log",
                headers={
                    "Authorization": token,
                },
            ).status_code
            == 403
        )


class TestServeGrowingLogs:
    @pytest.mark.asyncio
    async def test_growing_log_file_does_not_exceed_content_length(self, tmp_path, jwt_generator):
        initial_content = b"log line\n" * 10_000  # > 64 KiB FileResponse.chunk_size
        appended_content = b"new line written while streaming\n" * 100
        log_file = tmp_path / "growing.log"
        log_file.write_bytes(initial_content)

        with conf_vars(
            {
                ("logging", "base_log_folder"): tmp_path.as_posix(),
                ("api_auth", "jwt_leeyway"): "0",
            }
        ):
            app = create_app()

        token = jwt_generator.generate({"filename": "growing.log"})
        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/log/growing.log",
            "raw_path": b"/log/growing.log",
            "query_string": b"",
            "headers": [(b"authorization", token.encode())],
            "server": ("testserver", 8793),
        }

        declared_content_length: int | None = None
        received_chunks: list[bytes] = []
        appended = False

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            nonlocal declared_content_length, appended
            if message["type"] == "http.response.start":
                assert message["status"] == 200
                headers = {k.lower(): v for k, v in message["headers"]}
                declared_content_length = int(headers[b"content-length"])
            elif message["type"] == "http.response.body":
                if not appended:
                    with log_file.open("ab") as f:
                        f.write(appended_content)
                    appended = True
                received_chunks.append(message.get("body", b""))

        await app(scope, receive, send)

        body = b"".join(received_chunks)
        assert declared_content_length == len(initial_content)
        assert len(body) == declared_content_length
        assert body == initial_content

    @pytest.mark.asyncio
    async def test_growing_empty_log_file_does_not_exceed_content_length(self, tmp_path, jwt_generator):
        log_file = tmp_path / "empty.log"
        log_file.write_bytes(b"")

        with conf_vars(
            {
                ("logging", "base_log_folder"): tmp_path.as_posix(),
                ("api_auth", "jwt_leeyway"): "0",
            }
        ):
            app = create_app()

        token = jwt_generator.generate({"filename": "empty.log"})
        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/log/empty.log",
            "raw_path": b"/log/empty.log",
            "query_string": b"",
            "headers": [(b"authorization", token.encode())],
            "server": ("testserver", 8793),
        }

        declared_content_length: int | None = None
        received_chunks: list[bytes] = []

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            nonlocal declared_content_length
            if message["type"] == "http.response.start":
                assert message["status"] == 200
                headers = {k.lower(): v for k, v in message["headers"]}
                declared_content_length = int(headers[b"content-length"])
                # File grows after stat() and response headers are sent, before body is read.
                log_file.write_bytes(b"written right after stat\n")
            elif message["type"] == "http.response.body":
                received_chunks.append(message.get("body", b""))

        await app(scope, receive, send)

        body = b"".join(received_chunks)
        assert declared_content_length == 0
        assert body == b""

    def test_range_and_head_requests_still_work(self, tmp_path, jwt_generator):
        log_file = tmp_path / "sample.log"
        log_file.write_text(LOG_DATA)

        with conf_vars(
            {
                ("logging", "base_log_folder"): tmp_path.as_posix(),
                ("api_auth", "jwt_leeyway"): "0",
            }
        ):
            app = create_app()
            client = TestClient(app)
            token = jwt_generator.generate({"filename": "sample.log"})

            head_resp = client.head("/log/sample.log", headers={"Authorization": token})
            assert head_resp.status_code == 200
            assert int(head_resp.headers["content-length"]) == len(LOG_DATA)

            range_resp = client.get(
                "/log/sample.log",
                headers={"Authorization": token, "Range": "bytes=0-15"},
            )
            assert range_resp.status_code == 206
            assert range_resp.text == LOG_DATA[:16]
            assert range_resp.headers["content-range"] == f"bytes 0-15/{len(LOG_DATA)}"

    @pytest.mark.asyncio
    async def test_client_disconnect_closes_file_immediately(self, tmp_path, jwt_generator, monkeypatch):
        import anyio

        log_file = tmp_path / "disconnect.log"
        log_file.write_bytes(b"log line\n" * 20_000)

        opened_files: list = []
        real_open_file = anyio.open_file

        async def tracking_open_file(*args, **kwargs):
            handle = await real_open_file(*args, **kwargs)
            opened_files.append(handle)
            return handle

        monkeypatch.setattr(anyio, "open_file", tracking_open_file)

        with conf_vars(
            {
                ("logging", "base_log_folder"): tmp_path.as_posix(),
                ("api_auth", "jwt_leeyway"): "0",
            }
        ):
            app = create_app()

        token = jwt_generator.generate({"filename": "disconnect.log"})
        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/log/disconnect.log",
            "raw_path": b"/log/disconnect.log",
            "query_string": b"",
            "headers": [(b"authorization", token.encode())],
            "server": ("testserver", 8793),
        }

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        with anyio.CancelScope() as cancel_scope:

            async def send(message):
                if message["type"] == "http.response.body":
                    cancel_scope.cancel()
                    await anyio.lowlevel.checkpoint()

            await app(scope, receive, send)

        assert len(opened_files) == 1
        assert opened_files[0].wrapped.closed is True

    @pytest.mark.asyncio
    async def test_handle_simple_reuses_passed_async_file(self, tmp_path, monkeypatch):
        import anyio

        from airflow.utils.serve_logs.log_server import _BoundedFileResponse

        initial_content = b"log line\n" * 10_000
        appended_content = b"appended mid-transfer\n" * 100
        log_file = tmp_path / "passed.log"
        log_file.write_bytes(initial_content)

        response = _BoundedFileResponse(log_file, stat_result=log_file.stat())
        received_chunks: list[bytes] = []
        appended = False

        async def send(message):
            nonlocal appended
            if message["type"] == "http.response.body":
                if not appended:
                    with log_file.open("ab") as f:
                        f.write(appended_content)
                    appended = True
                received_chunks.append(message.get("body", b""))

        passed_file = await anyio.open_file(log_file, mode="rb")
        try:

            async def fail_open_file(*args, **kwargs):
                raise AssertionError("_handle_simple should reuse the passed AsyncFile instead of reopening")

            monkeypatch.setattr(anyio, "open_file", fail_open_file)
            await response._handle_simple(send, False, passed_file)
            assert passed_file.wrapped.closed is False
        finally:
            await passed_file.aclose()

        assert b"".join(received_chunks) == initial_content
