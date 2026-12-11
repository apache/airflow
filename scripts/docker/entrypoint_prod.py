#!/usr/python/bin/python -I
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
Entrypoint of the Airflow PROD image (/entrypoint) - see docker-stack-docs/entrypoint.rst.

It runs with the base image's Python in isolated mode and uses the standard library only. It prepares
the container (user, umask, PYTHONPATH for root), optionally waits for the database and the Celery
broker, migrates the database, creates the admin user and installs additional requirements, and then
replaces itself with the command - "bash", "python" or an "airflow" command - so that dumb-init
delivers the signals straight to it.
"""

from __future__ import annotations

import os
import platform
import pwd
import re
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable, MutableMapping, Sequence
from urllib.parse import urlsplit

AIRFLOW_COMPONENTS_WITH_DB_CHECK = ("scheduler", "dag-processor", "triggerer", "api-server")
BASH_C_AIRFLOW_COMPONENT = re.compile(
    r"(^|\s)(exec\s+)?airflow\s+(scheduler|dag-processor|triggerer|api-server)(\s|$)"
)
DEFAULT_PORTS = {"postgres": 5432, "mysql": 3306, "mssql": 1433, "redis": 6379, "amqp": 5672}
DOCS_URL = "https://airflow.apache.org/docs/docker-stack/entrypoint.html"


class EntrypointExit(Exception):
    def __init__(self, code: int):
        super().__init__(code)
        self.code = code


def eprint(*lines: str) -> None:
    for line in lines:
        print(line, file=sys.stderr, flush=True)


def shell_quote(value: str) -> str:
    """Quote like bash's ${VAR@Q}, which the error messages always showed."""
    return "'" + value.replace("'", "'\\''") + "'"


def get_airflow_command_to_run(args: Sequence[str]) -> str:
    command = args[0] if args else ""
    if command == "airflow":
        return args[1] if len(args) > 1 else ""
    if command in ("bash", "sh") and len(args) > 2 and args[1] == "-c":
        match = BASH_C_AIRFLOW_COMPONENT.search(args[2])
        if match:
            return match.group(3)
    return command


def run_check_with_retries(
    description: str, check: Callable[[], tuple[bool, str]], max_count: int, sleep_time: float
) -> None:
    countdown = max_count
    while True:
        succeeded, last_check_result = check()
        if succeeded:
            print(flush=True)
            return
        print(".", end="", flush=True)
        countdown -= 1
        if countdown == 0:
            print()
            print(f"ERROR! Maximum number of retries ({max_count}) reached.")
            print()
            print("Last check result:")
            print(f"$ {description}")
            print(last_check_result)
            print(flush=True)
            raise EntrypointExit(1)
        time.sleep(sleep_time)


def check_command(command: Sequence[str]) -> Callable[[], tuple[bool, str]]:
    def check() -> tuple[bool, str]:
        result = subprocess.run(list(command), capture_output=True, text=True, check=False)
        return result.returncode == 0, (result.stdout + result.stderr).rstrip("\n")

    return check


def check_nc(host: str, port: str) -> Callable[[], tuple[bool, str]]:
    def check() -> tuple[bool, str]:
        # Only a forward lookup: netcat without -n also does a reverse one, and fails when the name it
        # gets back differs, even though the host is reachable - which misleads when a service is slow
        # to start.
        try:
            ip = socket.gethostbyname(host)
        except OSError as error:
            return False, str(error)
        return check_command(["nc", "-zvvn", ip, port])()

    return check


def wait_for_connection(
    connection_url: str, environ: MutableMapping[str, str], max_count: int, sleep: float
) -> None:
    """Wait until the host and port of the backend in the URL accept connections."""
    url = urlsplit(connection_url)
    backend = environ.get("BACKEND") or url.scheme
    print(f"BACKEND={backend}")
    detected_port = str(url.port or "")
    if not detected_port:
        detected_port = next(
            (str(port) for prefix, port in DEFAULT_PORTS.items() if backend.startswith(prefix)), ""
        )
    # The DB parameters can be overridden by environment variables
    db_host = environ.get("DB_HOST") or url.hostname or "localhost"
    print(f"DB_HOST={db_host}")
    db_port = environ.get("DB_PORT") or detected_port
    print(f"DB_PORT={db_port}", flush=True)
    if db_host and db_port:
        run_check_with_retries(
            f"run_nc {shell_quote(db_host)} {shell_quote(db_port)}",
            check_nc(db_host, db_port),
            max_count,
            sleep,
        )
    else:
        eprint(
            "The connection details to the broker could not be determined. Connectivity checks were skipped."
        )


def get_airflow_config(section: str, key: str) -> str:
    # Only stdout is captured, as by the shell's $(...): errors go straight to the container's stderr.
    return subprocess.run(
        ["airflow", "config", "get-value", section, key], stdout=subprocess.PIPE, text=True, check=True
    ).stdout.strip()


def create_www_user(environ: MutableMapping[str, str]) -> None:
    # The command variables (*_CMD) have priority over the plain ones for sensitive values.
    password = ""
    if environ.get("_AIRFLOW_WWW_USER_PASSWORD_CMD"):
        # The command may hold a secret, so neither it nor its output is ever printed. Only stdout is
        # captured; its stderr goes straight to the container's stderr, as in the shell's $(...). It runs
        # in bash, as the bash entrypoint's "eval" did - /bin/sh is dash, which rejects bash syntax.
        result = subprocess.run(
            ["/bin/bash", "-c", environ.pop("_AIRFLOW_WWW_USER_PASSWORD_CMD")],
            stdout=subprocess.PIPE,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            eprint(f"ERROR! _AIRFLOW_WWW_USER_PASSWORD_CMD failed with exit code {result.returncode}")
            raise EntrypointExit(result.returncode)
        password = result.stdout.rstrip("\n")
    elif environ.get("_AIRFLOW_WWW_USER_PASSWORD"):
        password = environ.pop("_AIRFLOW_WWW_USER_PASSWORD")
    if not password:
        print()
        print(
            "ERROR! Airflow Admin password not set via _AIRFLOW_WWW_USER_PASSWORD or "
            "_AIRFLOW_WWW_USER_PASSWORD_CMD variables!"
        )
        print(flush=True)
        raise EntrypointExit(1)
    if "FabAuthManager" in get_airflow_config("core", "auth_manager"):
        subprocess.run(
            [
                "airflow",
                "users",
                "create",
                "--username",
                environ.get("_AIRFLOW_WWW_USER_USERNAME", "admin"),
                "--firstname",
                environ.get("_AIRFLOW_WWW_USER_FIRSTNAME", "Airflow"),
                "--lastname",
                environ.get("_AIRFLOW_WWW_USER_LASTNAME", "Admin"),
                "--email",
                environ.get("_AIRFLOW_WWW_USER_EMAIL", "airflowadmin@example.com"),
                "--role",
                environ.get("_AIRFLOW_WWW_USER_ROLE", "Admin"),
                "--password",
                password,
            ],
            check=False,
        )
    else:
        print("Skipping user creation as auth manager different from Fab is used", flush=True)


def create_system_user_if_missing(environ: MutableMapping[str, str]) -> None:
    """
    Add the arbitrary UID OpenShift starts the container with to /etc/passwd, with /home/airflow as HOME.

    The image gives group 0 the same permissions as the "airflow" user, so any UID with GID 0 works once
    it has a user - and the HOME where Airflow's packages are installed.
    """
    try:
        pwd.getpwuid(os.getuid())
        return
    except KeyError:
        pass
    user_home = environ.get("AIRFLOW_USER_HOME_DIR", "")
    if os.access("/etc/passwd", os.W_OK):
        user_name = environ.get("USER_NAME") or "default"
        with open("/etc/passwd", "a") as passwd:
            passwd.write(f"{user_name}:x:{os.getuid()}:0:{user_name} user:{user_home}:/sbin/nologin\n")
    environ["HOME"] = user_home


def set_pythonpath_for_root_user(environ: MutableMapping[str, str]) -> None:
    # Airflow is installed for the "airflow" user, so root only sees it on PYTHONPATH.
    if os.getuid() != 0:
        return
    python_version = f"{sys.version_info.major}.{sys.version_info.minor}"
    site_packages = (
        f"{environ.get('AIRFLOW_USER_HOME_DIR', '')}/.local/lib/python{python_version}/site-packages"
    )
    environ["PYTHONPATH"] = f"{site_packages}:{environ.get('PYTHONPATH', '')}"
    eprint("The container is run as root user. For security, consider using a regular user account.")


def check_uid_gid() -> None:
    if os.getegid() == 0:
        return
    uid, gid = os.geteuid(), os.getegid()
    if uid == 50000:
        eprint(
            "",
            "WARNING! You should run the image with GID (Group ID) set to 0",
            "         even if you use 'airflow' user (UID=50000)",
            "",
            f" You started the image with UID={uid} and GID={gid}",
            "",
            " This is to make sure you can run the image with an arbitrary UID in the future.",
            "",
            " See more about it in the Airflow's docker image documentation",
            f"     {DOCS_URL}",
            "",
        )
        return
    eprint(
        "",
        "ERROR! You should run the image with GID=0",
        "",
        f" You started the image with UID={uid} and GID={gid}",
        "",
        "The image should always be run with GID (Group ID) set to 0 regardless of the UID used.",
        " This is to make sure you can run the image with an arbitrary UID.",
        "",
        " See more about it in the Airflow's docker image documentation",
        f"     {DOCS_URL}",
    )
    raise EntrypointExit(1)


def install_additional_requirements(requirements: str) -> None:
    eprint(
        "",
        f"!!!!!  Installing additional requirements: '{requirements}' !!!!!!!!!!!!",
        "",
        "WARNING: This is a development/test feature only. NEVER use it in production!",
        "         Instead, build a custom image as described in",
        "",
        "         https://airflow.apache.org/docs/docker-stack/build.html",
        "",
        "         Adding requirements at container startup is fragile and is done every time",
        "         the container starts, so it is only useful for testing and trying out",
        "         of adding dependencies.",
        "",
    )
    result = subprocess.run(
        ["pip", "install", "--root-user-action", "ignore", *requirements.split()], check=False
    )
    if result.returncode != 0:
        raise EntrypointExit(result.returncode)


def get_int(environ: MutableMapping[str, str], name: str, default: str) -> int:
    value = environ.get(name) or default
    try:
        return int(value)
    except ValueError:
        eprint(f"ERROR! {name} should be an integer, not '{value}'.")
        raise EntrypointExit(1) from None


def exec_command(command: str, args: Sequence[str]) -> None:
    sys.stdout.flush()
    sys.stderr.flush()
    # Python ignores SIGPIPE and SIGXFSZ at startup and exec keeps ignored signals ignored, so without
    # this the command would not get the default dispositions it had under the bash entrypoint - and a
    # shell cannot trap a signal that was ignored when it started.
    for signal_number in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(signal_number, signal.SIG_DFL)
    os.execvp(command, [command, *args])


def run(args: list[str], environ: MutableMapping[str, str]) -> None:
    airflow_command = args[0] if args else ""
    airflow_command_to_run = get_airflow_command_to_run(args)
    # Works around https://github.com/apache/airflow/issues/17546 - "libstdc++.so.6: cannot allocate
    # memory in static TLS block" - at the cost of a slightly slower start of every binary.
    environ["LD_PRELOAD"] = f"/usr/lib/{platform.machine()}-linux-gnu/libstdc++.so.6"
    # PythonVirtualenvOperator creates virtualenvs, which pip's --user default would break.
    environ.pop("PIP_USER", None)
    check_uid_gid()
    # Group-writable files, so that a volume stays writable when it is reused with another UID (and GID 0).
    os.umask(0o002)
    max_count = get_int(environ, "CONNECTION_CHECK_MAX_COUNT", "20")
    sleep_time = get_int(environ, "CONNECTION_CHECK_SLEEP_TIME", "3")
    create_system_user_if_missing(environ)
    set_pythonpath_for_root_user(environ)
    if max_count > 0 and airflow_command_to_run in AIRFLOW_COMPONENTS_WITH_DB_CHECK:
        run_check_with_retries(
            "airflow db check", check_command(["airflow", "db", "check"]), max_count, sleep_time
        )
    if environ.get("_AIRFLOW_DB_UPGRADE") or environ.get("_AIRFLOW_DB_MIGRATE"):
        subprocess.run(["airflow", "db", "migrate"], check=False)
    if environ.get("_AIRFLOW_DB_UPGRADE"):
        eprint(
            "WARNING: Environment variable '_AIRFLOW_DB_UPGRADE' is deprecated please use '_AIRFLOW_DB_MIGRATE' instead"
        )
    if environ.get("_AIRFLOW_WWW_USER_CREATE"):
        create_www_user(environ)
    if environ.get("_PIP_ADDITIONAL_REQUIREMENTS"):
        install_additional_requirements(environ["_PIP_ADDITIONAL_REQUIREMENTS"])
    if airflow_command == "bash":
        exec_command("/bin/bash", args[1:])
    if airflow_command == "python":
        exec_command("python", args[1:])
    # "docker run IMAGE airflow scheduler" and "docker run IMAGE scheduler" work the same way.
    if airflow_command == "airflow":
        args = args[1:]
        airflow_command = args[0] if args else ""
    # Only a subset of the components use the broker.
    if airflow_command in ("scheduler", "celery") and max_count > 0:
        if get_airflow_config("core", "executor") == "CeleryExecutor":
            wait_for_connection(get_airflow_config("celery", "broker_url"), environ, max_count, sleep_time)
    if not args and environ.get("_AIRFLOW_DB_MIGRATE") == "true":
        print(
            "[INFO] No commands passed and _AIRFLOW_DB_MIGRATE=true. Exiting script with code 0.", flush=True
        )
        raise EntrypointExit(0)
    exec_command("airflow", args)


def main(args: list[str], environ: MutableMapping[str, str]) -> int:
    try:
        run(args, environ)
    except EntrypointExit as exit_:
        return exit_.code
    except subprocess.CalledProcessError as error:
        # Like "set -e" in the shell version: the failed command already wrote its errors to stderr, and
        # neither the command nor its output is repeated, as a command may hold a secret.
        return error.returncode or 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
