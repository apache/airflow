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
"""
Find the UI serving a project's history.

``airflow standalone --project`` records the address of the server it starts in ``.airflow/ui.json``.
"""

from __future__ import annotations

import fcntl
import json
import os
import socket
import sys
from pathlib import Path
from typing import TextIO
from urllib.parse import quote, urlsplit

UI_FILE_NAME = "ui.json"
UI_LOCK_NAME = "ui.lock"

LOGGING_LEVEL_VARIABLE = "AIRFLOW__LOGGING__LOGGING_LEVEL"
# Carries the logging level of the project to the components, as the server's own replaces it.
COMPONENT_LOGGING_LEVEL_VARIABLE = "_AIRFLOW_LOCAL_RUN_COMPONENT_LOGGING_LEVEL"

# The server's own settings, which its components do not get.
SERVER_ONLY_ENVIRONMENT = {
    "_AIRFLOW_PROCESS_CONTEXT": "server",
    "AIRFLOW__CORE__AUTH_MANAGER": (
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    ),
    # The server makes every request the local user's itself; with no users nobody can log in as anyone else,
    # and the auth manager generates and prints no password.
    "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "False",
    "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "",
    # Not a file of a deployment, which the auth manager would create; empty, it keeps its own in .airflow/.
    "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE": "",
    # The server binds 127.0.0.1 whatever this says; the default 0.0.0.0 makes the auth manager warn of a
    # production setup.
    "AIRFLOW__API__HOST": "127.0.0.1",
    # Otherwise a line per request and per migration step buries the address on the terminal. The components
    # log at the default level, which their tasks log at too.
    LOGGING_LEVEL_VARIABLE: "WARNING",
}

# Settings the server and its components, and so the tasks they run, must all have as set here. Set to a
# value, even an empty one, they also hide the deprecated names of the same option, which a missing variable
# would not.
PROJECT_ENVIRONMENT = {
    # A path in the base URL of a deployment moves the app to that path, where the components' calls to
    # /execution/ on the server's own address are not found.
    "AIRFLOW__API__BASE_URL": "",
    # A deployment's CORS settings would let the pages of its sites read what the server gives its local user.
    "AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGINS": "",
    "AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGIN_REGEX": "",
    "AIRFLOW__API__ACCESS_CONTROL_ALLOW_METHODS": "",
    "AIRFLOW__API__ACCESS_CONTROL_ALLOW_HEADERS": "",
    # The server and the components talk plain HTTP on the loopback, but every Execution API client of a
    # component loads the certificate files of a deployment, and fails the task when this machine has none.
    "AIRFLOW__API__SSL_CERT": "",
    "AIRFLOW__API__SSL_KEY": "",
    "AIRFLOW__API__SSL_CA_FILE": "",
    "AIRFLOW__API__CLIENT_SSL_CERT": "",
    "AIRFLOW__API__CLIENT_SSL_KEY": "",
    # The project's triggerer takes the triggers that have no queue; with this on, a deferred task of a
    # scheduled run stamps its own queue on its trigger, which no triggerer of the project takes.
    "AIRFLOW__TRIGGERER__QUEUES_ENABLED": "False",
}

PROJECT_SERVER_ENVIRONMENT = SERVER_ONLY_ENVIRONMENT | PROJECT_ENVIRONMENT

# Hosts the components reach without the proxy their shell may name.
LOOPBACK_HOSTS = ("127.0.0.1", "localhost")
PROXY_VARIABLES = frozenset({"http_proxy", "https_proxy", "all_proxy"})

# Long enough for a loopback connection on a busy machine; a run waits this long when the server hangs.
CONNECT_TIMEOUT_SECONDS = 0.5


def build_module_command(module: str, *args: str) -> list[str]:
    """
    Return the command that runs ``module`` with this interpreter, as the ``airflow`` command would.

    ``-P`` keeps the folder that the command starts in off the path, as the ``airflow`` command does. Otherwise a
    file of the project that is named like a module of Python or Airflow, such as ``logging.py``, would be
    imported in its place.
    """
    return [sys.executable, "-P", "-m", module, *args]


def append_project_to_path(home: Path) -> None:
    """Make the project's modules importable by the classes that settings name, after those of Python and Airflow."""
    sys.path.append(str(home.parent))


def get_ui_file(home: Path) -> Path:
    return home / UI_FILE_NAME


def get_ui_lock(home: Path) -> Path:
    return home / UI_LOCK_NAME


def try_lock_server(home: Path) -> TextIO | None:
    """
    Take the lock that the one server of the project holds for as long as it lives, if no other holds it.

    ``ui.json`` is written once a server serves, which takes seconds, and tells nothing of a server that is
    starting. The operating system releases the lock however the server ends. Keep the file open to hold it.
    """
    lock_file = get_ui_lock(home).open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.close()
        return None
    except BaseException:
        lock_file.close()
        raise
    return lock_file


def write_ui_file(home: Path, url: str) -> None:
    path = get_ui_file(home)
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps({"url": url, "pid": os.getpid()}))
    os.replace(tmp, path)


def remove_ui_file(home: Path) -> None:
    """Remove the record if this process wrote it; another server may have replaced it since."""
    if read_ui_record(home).get("pid") == os.getpid():
        get_ui_file(home).unlink(missing_ok=True)


def read_ui_record(home: Path) -> dict:
    try:
        record = json.loads(get_ui_file(home).read_text())
    except (OSError, ValueError):
        return {}
    return record if isinstance(record, dict) else {}


def read_live_ui_url(home: Path) -> str | None:
    """
    Return the URL of the UI serving ``home``, or ``None`` when no recorded server is still serving.

    A server that was killed leaves its record behind, and its port may since serve something else, so both
    its process and its port are checked.
    """
    record = read_ui_record(home)
    url, pid = record.get("url"), record.get("pid")
    if not isinstance(url, str) or not isinstance(pid, int) or not is_process_alive(pid):
        return None
    address = urlsplit(url)
    try:
        with socket.create_connection((address.hostname, address.port), timeout=CONNECT_TIMEOUT_SECONDS):
            pass
    except (OSError, ValueError):
        return None
    return url


def is_process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    # The server runs as this user, so a process of another user's that has its pid is not the server.
    except (ProcessLookupError, PermissionError):
        return False
    return True


def build_run_url(ui_url: str, dag_id: str, run_id: str) -> str:
    """Return the UI page of a Dag run, e.g. ``http://127.0.0.1:8080/dags/example/runs/manual__...``."""
    # ``:`` and ``+`` are valid in a path and keep a run ID with a timestamp readable in a terminal.
    return f"{ui_url.rstrip('/')}/dags/{quote(dag_id, safe='')}/runs/{quote(run_id, safe=':+')}"
