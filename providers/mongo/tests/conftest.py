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
import os
import time
import warnings

import pytest
from pymongo import MongoClient
from testcontainers.mongodb import MongoDbContainer

# In CI only: disable the testcontainers "ryuk" reaper. Ryuk reaps spawned
# containers a short time after the controlling connection drops; on long provider /
# Airflow-compat test runs that can reap the session-scoped MongoDB container
# *before* the mongo tests execute, producing a cascade of "Connection refused"
# errors at the setup of every TestMongoHook test (the container started fine early
# in the session, then vanished by the time the mongo module ran). The fixture stops
# the container itself (see ``container.stop()`` below) and CI runners are ephemeral,
# so the reaper is unnecessary and harmful there. Locally we keep ryuk enabled so an
# abandoned container from an interrupted run is still cleaned up. Set before any
# ``MongoDbContainer`` is created so testcontainers picks it up.
if os.environ.get("CI", "").lower() == "true" or os.environ.get("GITHUB_ACTIONS", "").lower() == "true":
    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

pytest_plugins = "tests_common.pytest_plugin"

# Pinned to a specific major to keep the image tag stable and avoid drifting
# under us when Docker Hub re-resolves :latest on every run.
MONGO_IMAGE = "mongo:8.0"


MAX_START_ATTEMPTS = 3
PING_TIMEOUT_SECONDS = 30
LOG_TAIL_LINES = 50


def _wait_for_mongo_ready(url: str, timeout: int = PING_TIMEOUT_SECONDS) -> None:
    """Poll mongod via ``ping`` until it answers or the timeout expires.

    ``MongoDbContainer.start()`` only waits for the ``waiting for connections``
    log line, which mongod can emit a few milliseconds before the TCP listener
    is actually accepting on the published port. Under
    ``--resolution lowest-direct`` (testcontainers 4.12.0, pymongo 4.13.2) we
    occasionally observed every ``TestMongoHook`` test failing with
    ``Connection refused`` on the very first ``MongoHook.get_conn()`` call.
    Actively pinging mongod after the log gate closes the gap.
    """
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with MongoClient(url, serverSelectionTimeoutMS=2000, connectTimeoutMS=2000) as client:
                client.admin.command("ping")
            return
        except Exception as exc:
            last_exc = exc
            time.sleep(1)
    raise TimeoutError(f"mongod at {url} did not answer ping within {timeout}s") from last_exc


def _describe_container(container: MongoDbContainer) -> str:
    """Return the container's state, image, port mapping and log tail for a failure message.

    Each part is collected on its own: a container that is already gone must still
    produce whatever the other parts can tell.
    """
    lines: list[str] = []
    try:
        wrapped = container.get_wrapped_container()
        wrapped.reload()
        state = wrapped.attrs.get("State", {})
        lines.append(
            f"state: status={state.get('Status')} exit_code={state.get('ExitCode')} "
            f"oom_killed={state.get('OOMKilled')} error={state.get('Error')!r}"
        )
        lines.append(f"image: {MONGO_IMAGE} ({wrapped.attrs.get('Image')})")
    except Exception as exc:
        lines.append(f"state: unavailable ({exc!r})")
    try:
        lines.append(
            f"port: {container.get_container_host_ip()}:{container.get_exposed_port(container.port)} -> {container.port}"
        )
    except Exception as exc:
        lines.append(f"port: unavailable ({exc!r})")
    try:
        stdout, stderr = container.get_logs()
        for name, raw in (("stdout", stdout), ("stderr", stderr)):
            tail = raw.decode(errors="replace").splitlines()[-LOG_TAIL_LINES:]
            lines.append(f"{name} (last {len(tail)} lines):")
            lines.extend(f"  {line}" for line in tail)
    except Exception as exc:
        lines.append(f"logs: unavailable ({exc!r})")
    return "\n".join(lines)


@pytest.fixture(scope="session")
def mongodb_container():
    # Retry both the container start (transient Docker Hub failures such as
    # registry-auth timeouts) and the readiness ping (a container that logs
    # "waiting for connections" and then stops listening), so one bad container
    # does not cascade into setup errors across the whole mongo test suite.
    for attempt in range(1, MAX_START_ATTEMPTS + 1):
        container = MongoDbContainer(MONGO_IMAGE)
        try:
            container.start()
            url = container.get_connection_url()
            _wait_for_mongo_ready(url)
        except Exception as exc:
            details = _describe_container(container)
            with contextlib.suppress(Exception):
                container.stop()
            message = f"MongoDB container attempt {attempt}/{MAX_START_ATTEMPTS} failed: {exc!r}\n{details}"
            if attempt == MAX_START_ATTEMPTS:
                raise RuntimeError(message) from exc
            warnings.warn(message, stacklevel=1)
            time.sleep(5 * attempt)
            continue
        try:
            yield url
        finally:
            container.stop()
        return
