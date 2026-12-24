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

import asyncio
import fcntl
import getpass
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from unittest import mock

import psutil
import pytest
import uvicorn
import yaml
from sqlalchemy.exc import OperationalError
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route, WebSocketRoute
from starlette.testclient import TestClient
from starlette.websockets import WebSocket, WebSocketDisconnect

import airflow
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.local_run import ui_server
from airflow.local_run.runner import ConfigSetupError
from airflow.local_run.ui import (
    COMPONENT_LOGGING_LEVEL_VARIABLE,
    PROJECT_ENVIRONMENT,
    PROJECT_SERVER_ENVIRONMENT,
    SERVER_ONLY_ENVIRONMENT,
    try_lock_server,
    write_ui_file,
)


@pytest.fixture(autouse=True)
def restore_sys_path(monkeypatch):
    """``main`` adds the project to the path."""
    monkeypatch.setattr(sys, "path", list(sys.path))


@pytest.fixture
def mock_get_auth_manager() -> Iterator[mock.MagicMock]:
    with mock.patch.object(ui_server, "get_auth_manager", autospec=True) as mock_get_auth_manager:
        mock_get_auth_manager.return_value.generate_jwt.return_value = "local-token"
        yield mock_get_auth_manager


async def accept_websocket(websocket: WebSocket) -> None:
    await websocket.accept()
    await websocket.close()


@pytest.fixture
def client(mock_get_auth_manager) -> Iterator[TestClient]:
    """The served app around a stand-in for Airflow's, which echoes the credentials it receives."""
    echo = Starlette(
        routes=[
            *(
                Route(
                    path,
                    lambda request: JSONResponse(request.headers.getlist("authorization")),
                    methods=["GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"],
                )
                for path in ("/", "/execution/task-instances")
            ),
            WebSocketRoute("/ws", accept_websocket),
        ]
    )
    with mock.patch.object(ui_server, "create_app", autospec=True, return_value=echo) as mock_create_app:
        yield TestClient(ui_server.build_app())
    mock_create_app.assert_called_once_with(apps="core,execution")


@pytest.mark.parametrize(
    ("host", "expected_status"),
    [
        pytest.param("127.0.0.1:8080", 200, id="loopback-address"),
        pytest.param("localhost:8080", 200, id="localhost"),
        pytest.param("evil.example:8080", 400, id="rebound-name"),
        pytest.param("127.0.0.1.evil.example", 400, id="loopback-lookalike"),
    ],
)
def test_only_loopback_host_names_are_served(client, host, expected_status):
    assert client.get("/", headers={"Host": host}).status_code == expected_status


def test_every_request_is_served_as_the_local_user_an_admin(client, mock_get_auth_manager):
    response = client.get("/", headers={"Host": "127.0.0.1:8080", "Authorization": "Bearer other-token"})

    assert response.json() == ["Bearer local-token"]
    mock_get_auth_manager.return_value.generate_jwt.assert_called_once_with(
        SimpleAuthManagerUser(username=getpass.getuser(), role="ADMIN")
    )


@pytest.mark.parametrize("error", [KeyError("getpwuid(): uid not found: 1500"), OSError("no passwd entry")])
@mock.patch.object(getpass, "getuser", autospec=True)
def test_a_user_the_system_has_no_name_for_is_served_as_local(mock_getuser, error, mock_get_auth_manager):
    mock_getuser.side_effect = error
    served = []

    async def app(scope, receive, send):
        served.append(scope)

    asyncio.run(ui_server.LocalUserMiddleware(app)({"type": "http", "path": "/", "headers": []}, None, None))

    mock_get_auth_manager.return_value.generate_jwt.assert_called_once_with(
        SimpleAuthManagerUser(username="local", role="ADMIN")
    )
    assert served[0]["headers"] == [(b"authorization", b"Bearer local-token")]


@pytest.mark.parametrize(
    ("method", "headers", "expected_status"),
    [
        pytest.param("GET", {"Sec-Fetch-Site": "cross-site"}, 200, id="safe-method-from-another-site"),
        pytest.param("POST", {}, 200, id="program"),
        pytest.param("POST", {"Sec-Fetch-Site": "same-origin"}, 200, id="own-page"),
        pytest.param(
            "POST",
            {"Sec-Fetch-Site": "same-origin", "Origin": "http://evil.example"},
            200,
            id="own-page-whatever-its-origin",
        ),
        pytest.param("POST", {"Sec-Fetch-Site": "same-site"}, 403, id="page-on-another-port"),
        pytest.param("POST", {"Sec-Fetch-Site": "cross-site"}, 403, id="page-of-another-site"),
        pytest.param("POST", {"Sec-Fetch-Site": "none"}, 403, id="no-page"),
        pytest.param("POST", {"Origin": "http://127.0.0.1:8080"}, 200, id="own-origin"),
        pytest.param(
            "POST",
            {"Origin": "http://localhost:8080", "Host": "localhost:8080"},
            200,
            id="own-origin-by-name",
        ),
        pytest.param("POST", {"Origin": "http://localhost:8080"}, 403, id="origin-of-the-other-name"),
        pytest.param("POST", {"Origin": "http://127.0.0.1:9999"}, 403, id="origin-on-another-port"),
        pytest.param("POST", {"Origin": "http://evil.example"}, 403, id="origin-of-another-site"),
        pytest.param("POST", {"Origin": "null"}, 403, id="opaque-origin"),
        pytest.param("PUT", {"Sec-Fetch-Site": "cross-site"}, 403, id="put"),
        pytest.param("PATCH", {"Sec-Fetch-Site": "cross-site"}, 403, id="patch"),
        pytest.param("DELETE", {"Sec-Fetch-Site": "cross-site"}, 403, id="delete"),
    ],
)
def test_changes_are_accepted_only_from_the_servers_own_pages(client, method, headers, expected_status):
    response = client.request(method, "/", headers={"Host": "127.0.0.1:8080", **headers})

    assert response.status_code == expected_status
    if expected_status == 403:
        assert response.json() == {"detail": "This server accepts changes only from its own pages."}


def test_websocket_from_another_site_is_refused(client):
    headers = {"Host": "127.0.0.1:8080"}
    with client.websocket_connect("/ws", headers={**headers, "Origin": "http://127.0.0.1:8080"}):
        pass

    with pytest.raises(WebSocketDisconnect) as refused:
        with client.websocket_connect("/ws", headers={**headers, "Origin": "http://evil.example"}):
            pass
    assert refused.value.code == 1008


def test_execution_api_requests_keep_their_task_token(client, mock_get_auth_manager):
    response = client.get(
        "/execution/task-instances", headers={"Host": "127.0.0.1:8080", "Authorization": "Bearer task-token"}
    )

    assert response.json() == ["Bearer task-token"]
    mock_get_auth_manager.return_value.generate_jwt.assert_not_called()


def test_ignore_files_keep_the_dag_processor_out_of_folders_tools_keep(tmp_path):
    home = tmp_path / ".airflow"
    tool_folders = [".airflow", ".git", "node_modules", ".venv", "services/api/env"]
    for folder in [*tool_folders, ".github", "dags", "services/api/src"]:
        (tmp_path / folder).mkdir(parents=True)
    for venv in (".venv", "services/api/env"):
        (tmp_path / venv / "pyvenv.cfg").touch()

    ui_server.write_ignore_files(tmp_path, home)

    written = sorted(
        path.parent.relative_to(tmp_path).as_posix() for path in tmp_path.rglob(".airflowignore")
    )
    assert written == sorted(tool_folders)
    assert (home / ".airflowignore").read_text() == "*\n"


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write to any folder")
@mock.patch.object(ui_server, "report", autospec=True)
def test_folders_that_cannot_be_written_or_read_do_not_stop_the_server(mock_report, tmp_path):
    home = tmp_path / ".airflow"
    home.mkdir()
    venv = tmp_path / ".venv"
    venv.mkdir()
    (venv / "pyvenv.cfg").touch()
    unreadable = tmp_path / "private"
    unreadable.mkdir()
    venv.chmod(0o555)
    unreadable.chmod(0)
    try:
        ui_server.write_ignore_files(tmp_path, home)
    finally:
        venv.chmod(0o755)
        unreadable.chmod(0o755)

    assert (home / ".airflowignore").exists()
    assert not (venv / ".airflowignore").exists()
    (message,) = mock_report.call_args.args
    assert message.startswith(f"Warning: the Dag processor will look for Dags in {venv}: cannot write")


@pytest.mark.parametrize("name", sorted(SERVER_ONLY_ENVIRONMENT))
def test_components_share_the_servers_environment_except_its_own_settings(monkeypatch, name):
    monkeypatch.setenv("AIRFLOW__API_AUTH__JWT_SECRET", "server-secret")
    monkeypatch.setenv(name, SERVER_ONLY_ENVIRONMENT[name])

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    assert env["AIRFLOW__API_AUTH__JWT_SECRET"] == "server-secret"
    assert env["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"] == "http://127.0.0.1:8080/execution/"
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    assert env["AIRFLOW__DAG_PROCESSOR__USE_EXECUTION_API"] == "False"
    assert name not in env


@pytest.mark.parametrize(
    ("name", "neutral"),
    [
        pytest.param("AIRFLOW__API__BASE_URL", "", id="base_url"),
        pytest.param("AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGINS", "", id="access_control_allow_origins"),
        pytest.param(
            "AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGIN_REGEX", "", id="access_control_allow_origin_regex"
        ),
        pytest.param("AIRFLOW__API__ACCESS_CONTROL_ALLOW_METHODS", "", id="access_control_allow_methods"),
        pytest.param("AIRFLOW__API__ACCESS_CONTROL_ALLOW_HEADERS", "", id="access_control_allow_headers"),
        pytest.param("AIRFLOW__API__SSL_CERT", "", id="ssl_cert"),
        pytest.param("AIRFLOW__API__SSL_KEY", "", id="ssl_key"),
        pytest.param("AIRFLOW__API__SSL_CA_FILE", "", id="ssl_ca_file"),
        pytest.param("AIRFLOW__API__CLIENT_SSL_CERT", "", id="client_ssl_cert"),
        pytest.param("AIRFLOW__API__CLIENT_SSL_KEY", "", id="client_ssl_key"),
        pytest.param("AIRFLOW__TRIGGERER__QUEUES_ENABLED", "False", id="queues_enabled"),
    ],
)
def test_server_and_components_are_given_the_projects_value_of(monkeypatch, name, neutral):
    assert PROJECT_SERVER_ENVIRONMENT[name] == neutral
    monkeypatch.setenv(name, neutral)

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    assert env[name] == neutral


def test_every_api_option_is_either_the_servers_or_follows_the_shell():
    """The settings the server decides for itself are the contract; a new option must be sorted into it."""
    decided_by_the_server = {
        "access_control_allow_headers",
        "access_control_allow_methods",
        "access_control_allow_origin_regex",
        "access_control_allow_origins",
        "base_url",
        "client_ssl_cert",
        "client_ssl_key",
        "host",
        "ssl_ca_file",
        "ssl_cert",
        "ssl_key",
    }
    # Options of ``airflow api-server`` and of the deployment's own address, which the project's server does not read.
    not_read_by_the_project_server = {
        "log_config",
        "port",
        "server_type",
        "ssl_ciphers",
        "ssl_cert_reqs",
        "worker_refresh_batch_size",
        "worker_refresh_interval",
        "worker_timeout",
        "workers",
    }
    follow_the_shell = {
        "auto_refresh_interval",
        "client_use_public_certs",
        "dag_cache_size",
        "dag_cache_ttl",
        "default_match_anywhere",
        "default_wrap",
        "enable_swagger_ui",
        "expose_config",
        "expose_stacktrace",
        "fallback_page_limit",
        "grid_view_sorting_order",
        "hide_paused_dags_by_default",
        "instance_name",
        "log_fetch_timeout_sec",
        "log_stream_buffer_size",
        "maximum_page_limit",
        "regexp_query_timeout",
        "require_confirmation_dag_change",
        "secret_key",
        "theme",
    }
    config_file = Path(airflow.__file__).parent / "config_templates" / "config.yml"
    api_options = set(yaml.safe_load(config_file.read_text())["api"]["options"])

    assert api_options == decided_by_the_server | not_read_by_the_project_server | follow_the_shell
    assert {
        f"AIRFLOW__API__{option.upper()}" for option in decided_by_the_server
    } <= PROJECT_SERVER_ENVIRONMENT.keys()
    assert (
        not {
            f"AIRFLOW__API__{option.upper()}" for option in follow_the_shell | not_read_by_the_project_server
        }
        & PROJECT_SERVER_ENVIRONMENT.keys()
    )


def test_components_read_the_projects_values_whatever_deprecated_names_the_shell_has(monkeypatch, tmp_path):
    for name, value in {
        "AIRFLOW__WEBSERVER__WEB_SERVER_SSL_CERT": "/deployment/server.pem",
        "AIRFLOW__WEBSERVER__WEB_SERVER_SSL_KEY": "/deployment/server.key",
        "AIRFLOW__WEBSERVER__BASE_URL": "https://airflow.example.com/airflow/",
        "AIRFLOW__API__SSL_CERT_CMD": "echo /deployment/server.pem",
        "AIRFLOW__API__SSL_KEY_SECRET": "deployment-key",
        **PROJECT_ENVIRONMENT,
    }.items():
        monkeypatch.setenv(name, value)
    env = ui_server.build_component_environment("http://127.0.0.1:8080/") | {"AIRFLOW_HOME": str(tmp_path)}
    read_settings = (
        "import json; from airflow.configuration import conf; "
        "print(json.dumps([conf.get('api', 'ssl_cert'), conf.get('api', 'ssl_key'), conf.get('api', 'base_url')]))"
    )

    result = subprocess.run(
        [sys.executable, "-c", read_settings], env=env, capture_output=True, text=True, check=True
    )

    assert json.loads(result.stdout.splitlines()[-1]) == ["", "", ""]


@pytest.fixture
def shell_without_proxy(monkeypatch):
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)


@pytest.mark.usefixtures("shell_without_proxy")
@pytest.mark.parametrize("proxy", ["HTTP_PROXY", "https_proxy", "ALL_PROXY", "Http_Proxy"])
@pytest.mark.parametrize(
    ("shell", "expected"),
    [
        pytest.param({}, "127.0.0.1,localhost", id="no-exceptions"),
        pytest.param({"NO_PROXY": "example.com"}, "example.com,127.0.0.1,localhost", id="upper-case"),
        pytest.param({"no_proxy": "example.com"}, "example.com,127.0.0.1,localhost", id="lower-case"),
        pytest.param(
            {"NO_PROXY": "upper.example", "no_proxy": "lower.example"},
            "lower.example,127.0.0.1,localhost",
            id="both-lower-case-first",
        ),
        pytest.param({"NO_PROXY": "*"}, "*", id="wildcard-upper-case"),
        pytest.param({"no_proxy": "*"}, "*", id="wildcard-lower-case"),
        pytest.param({"no_proxy": "", "NO_PROXY": "*"}, "*", id="wildcard-after-an-empty-lower-case"),
        pytest.param(
            {"NO_PROXY": "*,example.com"}, "*,example.com,127.0.0.1,localhost", id="wildcard-in-list"
        ),
    ],
)
def test_components_reach_the_loopback_without_the_proxy_of_the_shell(monkeypatch, proxy, shell, expected):
    monkeypatch.setenv(proxy, "http://proxy.example.com:3128")
    for name, value in shell.items():
        monkeypatch.setenv(name, value)

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    assert env["NO_PROXY"] == env["no_proxy"] == expected
    assert env[proxy] == "http://proxy.example.com:3128"


@pytest.mark.usefixtures("shell_without_proxy")
@pytest.mark.parametrize(
    ("shell", "shell_bypasses_outside_host"),
    [
        pytest.param({}, False, id="no-exceptions"),
        pytest.param({"NO_PROXY": "example.com"}, False, id="list"),
        pytest.param({"NO_PROXY": "*"}, True, id="wildcard-upper-case"),
        pytest.param({"no_proxy": "*"}, True, id="wildcard-lower-case"),
    ],
)
def test_components_read_the_proxy_exceptions_of_the_shell_as_the_shell_does(
    monkeypatch, shell, shell_bypasses_outside_host
):
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.example.com:3128")
    for name, value in shell.items():
        monkeypatch.setenv(name, value)
    shell_env = dict(os.environ)

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    def bypasses_the_proxy(environ: dict[str, str], host: str) -> bool:
        # What urllib and so requests read. A proxy is named in every environment here, so ``proxy_bypass`` reads
        # it and does not ask the operating system.
        with mock.patch.dict(os.environ, environ, clear=True):
            return bool(urllib.request.proxy_bypass(host))

    assert bypasses_the_proxy(shell_env, "outside.example.org") is shell_bypasses_outside_host
    assert bypasses_the_proxy(env, "outside.example.org") is shell_bypasses_outside_host
    assert bypasses_the_proxy(env, "127.0.0.1")
    assert bypasses_the_proxy(env, "localhost")


@pytest.mark.usefixtures("shell_without_proxy")
@pytest.mark.parametrize("shell", [{}, {"NO_PROXY": "example.com"}, {"HTTP_PROXY": "", "https_proxy": ""}])
def test_components_are_left_as_they_are_when_no_proxy_is_named(monkeypatch, shell):
    for name, value in shell.items():
        monkeypatch.setenv(name, value)

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    names = ("NO_PROXY", "no_proxy", "HTTP_PROXY", "http_proxy", "https_proxy")
    assert {name: env.get(name) for name in names} == {name: shell.get(name) for name in names}


def test_components_log_at_the_level_the_project_chose(monkeypatch):
    monkeypatch.setenv(
        "AIRFLOW__LOGGING__LOGGING_LEVEL", PROJECT_SERVER_ENVIRONMENT["AIRFLOW__LOGGING__LOGGING_LEVEL"]
    )
    monkeypatch.setenv(COMPONENT_LOGGING_LEVEL_VARIABLE, "DEBUG")

    env = ui_server.build_component_environment("http://127.0.0.1:8080/")

    assert env["AIRFLOW__LOGGING__LOGGING_LEVEL"] == "DEBUG"
    assert COMPONENT_LOGGING_LEVEL_VARIABLE not in env


@mock.patch.object(ui_server.subprocess, "Popen", autospec=True)
def test_each_server_keeps_the_previous_servers_component_logs(mock_popen, tmp_path):
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "scheduler.log").write_text("previous server")
    (tmp_path / "logs" / "scheduler.log.1").write_text("the server before")

    ui_server.start_components(tmp_path, "http://127.0.0.1:8080/")

    assert (tmp_path / "logs" / "scheduler.log.1").read_text() == "previous server"
    assert (tmp_path / "logs" / "scheduler.log").read_text() == ""
    assert mock_popen.call_count == len(ui_server.COMPONENTS)


@mock.patch.object(ui_server.subprocess, "Popen", autospec=True)
def test_components_start_without_the_folder_of_the_server_on_the_path(mock_popen, tmp_path):
    ui_server.start_components(tmp_path, "http://127.0.0.1:8080/")

    assert {tuple(call.args[0][:4]) for call in mock_popen.call_args_list} == {
        (sys.executable, "-P", "-m", ui_server.COMPONENTS_MODULE)
    }


@mock.patch.object(ui_server.subprocess, "Popen", autospec=True)
def test_each_component_is_told_which_server_started_it(mock_popen, tmp_path):
    ui_server.start_components(tmp_path, "http://127.0.0.1:8080/")

    assert [call.args[0][-2:] for call in mock_popen.call_args_list] == [
        [name, str(os.getpid())] for name in ui_server.COMPONENTS
    ]


# Prints the worker's pid only once its SIGTERM handler is installed.
COMPONENT_WITH_WORKER = """
import signal, subprocess, sys, time

signal.signal(signal.SIGTERM, signal.SIG_IGN if sys.argv[2] == "ignore" else signal.SIG_DFL)
worker = subprocess.Popen(
    [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print(flush=True); time.sleep(60)"],
    stdout=subprocess.PIPE,
    process_group=0 if sys.argv[1] == "group" else None,
    start_new_session=sys.argv[1] == "session",
)
worker.stdout.readline()
print(worker.pid, flush=True)
time.sleep(60)
"""


def start_component_with_worker(
    *, worker_group: str = "same", ignore_sigterm: bool = True
) -> tuple[subprocess.Popen, int]:
    component = subprocess.Popen(
        [sys.executable, "-c", COMPONENT_WITH_WORKER, worker_group, "ignore" if ignore_sigterm else "exit"],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    assert component.stdout is not None
    return component, int(component.stdout.readline())


def wait_for_exit(pid: int) -> bool:
    with suppress(psutil.NoSuchProcess):
        psutil.Process(pid).wait(timeout=10)
    return not psutil.pid_exists(pid)


@mock.patch.object(ui_server, "COMPONENT_STOP_TIMEOUT", 1.0)
def test_a_component_that_does_not_stop_is_killed_with_its_workers():
    stops = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
    stubborn, worker_pid = start_component_with_worker()

    ui_server.stop_components([stops, stubborn])

    assert stops.returncode == -signal.SIGTERM
    assert stubborn.returncode == -signal.SIGKILL
    assert wait_for_exit(worker_pid)


def test_stopping_components_ends_the_wait_when_forced():
    stubborn, worker_pid = start_component_with_worker()
    started = time.monotonic()

    ui_server.stop_components([stubborn], should_force=lambda: True)

    assert time.monotonic() - started < ui_server.COMPONENT_STOP_TIMEOUT
    assert stubborn.returncode == -signal.SIGKILL
    assert wait_for_exit(worker_pid)


@pytest.mark.parametrize("worker_group", ["group", "session"])
@pytest.mark.parametrize(("ignore_sigterm", "force"), [(True, False), (True, True), (False, False)])
@mock.patch.object(ui_server, "COMPONENT_STOP_TIMEOUT", 0.1)
@mock.patch.object(ui_server, "COMPONENT_POLL_INTERVAL", 0.01)
def test_stopping_components_kills_tasks_outside_the_component_group(worker_group, ignore_sigterm, force):
    component, worker_pid = start_component_with_worker(
        worker_group=worker_group, ignore_sigterm=ignore_sigterm
    )
    worker = psutil.Process(worker_pid)
    try:
        ui_server.stop_components([component], should_force=lambda: force)

        assert component.returncode == (-signal.SIGKILL if ignore_sigterm else -signal.SIGTERM)
        assert wait_for_exit(worker_pid)
    finally:
        with suppress(psutil.NoSuchProcess):
            worker.kill()
            worker.wait(timeout=10)
        if component.poll() is None:
            component.kill()
        component.wait(timeout=10)
        if component.stdout is not None:
            component.stdout.close()


@mock.patch.object(ui_server, "report", autospec=True)
@mock.patch.object(ui_server, "COMPONENT_POLL_INTERVAL", 0.01)
def test_a_component_that_stops_while_serving_is_reported(mock_report, tmp_path):
    stop = threading.Event()
    exited = subprocess.Popen([sys.executable, "-c", "raise SystemExit(3)"])
    running = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    exited.wait()
    mock_report.side_effect = lambda message: stop.set()
    try:
        ui_server.watch_components({"scheduler": exited, "triggerer": running}, tmp_path, stop)
    finally:
        running.kill()
        running.wait()

    mock_report.assert_called_once_with(
        "The scheduler stopped (exit code 3), so the project's Dags are not scheduled until the server is "
        f"restarted. Its log: {tmp_path / 'logs' / 'scheduler.log'}"
    )


@mock.patch.object(ui_server, "report_abandoned_runs", autospec=True)
@mock.patch.object(ui_server, "fail_abandoned_runs", autospec=True)
@mock.patch.object(ui_server, "create_session", autospec=True)
@mock.patch.object(ui_server, "ABANDONED_RUN_CHECK_INTERVAL", 0)
def test_abandoned_runs_are_checked_until_stopped(
    mock_create_session, mock_fail_abandoned_runs, mock_report_abandoned_runs, tmp_path
):
    stop = threading.Event()
    session = mock_create_session.return_value.__enter__.return_value
    # A failed check is logged and the next one still runs.
    mock_fail_abandoned_runs.side_effect = [OperationalError("SELECT", {}, Exception("locked")), ["run"]]
    mock_report_abandoned_runs.side_effect = lambda runs: stop.set()

    ui_server.check_abandoned_runs(tmp_path, stop)

    assert mock_fail_abandoned_runs.call_args_list == [mock.call(tmp_path, session=session)] * 2
    mock_report_abandoned_runs.assert_called_once_with(["run"])


@mock.patch.object(ui_server, "report_abandoned_runs", autospec=True)
@mock.patch.object(ui_server, "fail_abandoned_runs", autospec=True)
@mock.patch.object(ui_server, "create_session", autospec=True)
@mock.patch.object(ui_server, "ABANDONED_RUN_CHECK_INTERVAL", 0)
def test_abandoned_runs_are_checked_under_the_project_lock(
    mock_create_session, mock_fail_abandoned_runs, mock_report_abandoned_runs, tmp_path
):
    stop = threading.Event()
    held = []

    def fail_abandoned_runs(home, *, session):
        # Another open file of the lock is refused only while the check holds it.
        with open(home / ".lock", "w") as lock_file:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                held.append(True)
            else:
                held.append(False)
        stop.set()
        return []

    mock_fail_abandoned_runs.side_effect = fail_abandoned_runs

    ui_server.check_abandoned_runs(tmp_path, stop)

    assert held == [True]


@mock.patch.object(
    ui_server, "ensure_database", autospec=True, side_effect=ConfigSetupError("created by a newer Airflow")
)
def test_server_finds_the_modules_of_the_project_after_those_of_python(_, tmp_path, monkeypatch):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))

    ui_server.main([])

    assert sys.path[-1] == str(tmp_path.parent)


@mock.patch.object(
    ui_server, "ensure_database", autospec=True, side_effect=ConfigSetupError("created by a newer Airflow")
)
def test_database_it_cannot_use_is_refused_with_the_setup_code(_, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))

    assert ui_server.main([]) == 4
    assert capsys.readouterr().err == "Error: created by a newer Airflow\n"


@mock.patch.object(ui_server, "ensure_database", autospec=True)
def test_server_is_refused_while_another_is_starting(mock_ensure_database, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    starting = try_lock_server(tmp_path)
    assert starting is not None

    with starting:
        assert ui_server.main([]) == 2

    assert capsys.readouterr().err == (
        f"Error: a server for {tmp_path.parent} is starting or stopping; run this again in a moment.\n"
    )
    mock_ensure_database.assert_not_called()


@mock.patch.object(ui_server, "ensure_database", autospec=True)
def test_server_is_refused_while_another_serves(mock_ensure_database, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    with socket.socket() as serving:
        serving.bind(("127.0.0.1", 0))
        serving.listen()
        url = f"http://127.0.0.1:{serving.getsockname()[1]}/"
        write_ui_file(tmp_path, url)
        running = try_lock_server(tmp_path)
        assert running is not None

        with running:
            assert ui_server.main([]) == 0

    assert capsys.readouterr().out == f"The UI for {tmp_path.parent} is already running: {url}\n"
    mock_ensure_database.assert_not_called()


@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
@mock.patch.object(ui_server, "build_app", autospec=True)
@mock.patch.object(ui_server, "ensure_database", autospec=True)
def test_port_in_use_is_refused(mock_ensure_database, mock_build_app, tmp_path, monkeypatch, capsys, host):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    with socket.socket() as taken:
        taken.bind((host, 0))
        taken.listen()
        port = taken.getsockname()[1]

        assert ui_server.main([str(port)]) == 2

    err = capsys.readouterr().err
    assert err.startswith(f"Error: cannot serve on 127.0.0.1:{port} (")
    assert err.endswith("choose another port, or leave out --port to use a free one.\n")
    mock_build_app.assert_not_called()


@mock.patch.object(ui_server, "install_hangup_handler", autospec=True)
@mock.patch.object(ui_server, "ProjectServer", autospec=True)
@mock.patch.object(ui_server, "write_ignore_files", autospec=True)
@mock.patch.object(ui_server, "build_app", autospec=True)
@mock.patch.object(ui_server, "ensure_database", autospec=True)
def test_port_of_a_stopped_server_is_served_again(
    mock_ensure_database,
    mock_build_app,
    mock_write_ignore_files,
    mock_project_server,
    mock_install_hangup_handler,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    with socket.socket() as stopped:
        # As the server sets it: Linux keeps the connection's TIME_WAIT from a rebind unless both sockets set it.
        stopped.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        stopped.bind(("127.0.0.1", 0))
        stopped.listen()
        port = stopped.getsockname()[1]
        with socket.create_connection(("127.0.0.1", port)) as client:
            connection, _ = stopped.accept()
            # Closed by the server first, as a stopping server does, so it stays on the port in TIME_WAIT.
            connection.close()
            client.recv(1)

    assert ui_server.main([str(port)]) == 0

    (sock,) = mock_project_server.return_value.run.call_args.kwargs["sockets"]
    with sock:
        assert sock.getsockname() == ("127.0.0.1", port)
    mock_install_hangup_handler.assert_called_once_with(mock_project_server.return_value)


@pytest.fixture
def restore_hangup_handler():
    saved = signal.getsignal(signal.SIGHUP)
    yield
    signal.signal(signal.SIGHUP, saved)


@pytest.mark.usefixtures("restore_hangup_handler")
def test_closed_terminal_stops_the_server_as_sigterm_does():
    server = mock.create_autospec(uvicorn.Server, instance=True)
    signal.signal(signal.SIGHUP, signal.SIG_DFL)

    ui_server.install_hangup_handler(server)
    signal.getsignal(signal.SIGHUP)(signal.SIGHUP, mock.sentinel.frame)

    server.handle_exit.assert_called_once_with(signal.SIGTERM, mock.sentinel.frame)


@pytest.mark.usefixtures("restore_hangup_handler")
def test_hangup_that_was_ignored_on_purpose_stays_ignored():
    signal.signal(signal.SIGHUP, signal.SIG_IGN)

    ui_server.install_hangup_handler(mock.create_autospec(uvicorn.Server, instance=True))

    assert signal.getsignal(signal.SIGHUP) is signal.SIG_IGN
