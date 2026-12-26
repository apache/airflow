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
import os
import sys
import zipfile
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

# We should set these before loading _any_ of the rest of airflow so that the
# unit test mode config is set as early as possible.
assert "airflow" not in sys.modules, "No airflow module can be imported before these lines"

pytest_plugins = "tests_common.pytest_plugin"

# Ignore files that are really test dags to be ignored by pytest
collect_ignore = [
    "tests/unit/dags/subdir1/test_ignore_this.py",
    "tests/unit/dags/test_invalid_dup_task.py",
    "tests/unit/dags_corrupted/test_impersonation_custom.py",
    "tests_common/test_utils/perf/dags/elastic_dag.py",
]


@contextmanager
def _config_bundles(bundles: dict[str, Path | str]):
    from tests_common.test_utils.config import conf_vars

    bundle_config = []
    for name, path in bundles.items():
        bundle_config.append(
            {
                "name": name,
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(path), "refresh_interval": 0},
            }
        )
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config)}):
        yield


@pytest.fixture
def configure_dag_bundles():
    """Configure arbitrary DAG bundles with the provided paths"""
    return _config_bundles


@pytest.fixture
def configure_testing_dag_bundle():
    """Configure a "testing" DAG bundle with the provided path"""

    @contextmanager
    def _config_bundle(path_to_parse: Path | str):
        with _config_bundles({"testing": path_to_parse}):
            yield

    return _config_bundle


@pytest.fixture
def test_zip_path(tmp_path: Path):
    TEST_DAGS_FOLDER = Path(__file__).parent / "unit" / "dags"
    test_zip_folder = TEST_DAGS_FOLDER / "test_zip"
    zipped = tmp_path / "test_zip.zip"
    with zipfile.ZipFile(zipped, "w") as zf:
        for root, _, files in os.walk(test_zip_folder):
            for file in files:
                zf.write(os.path.join(root, file), os.path.relpath(os.path.join(root, file), test_zip_folder))

    return os.fspath(zipped)


if TYPE_CHECKING:
    # Static checkers do not know about pytest fixtures' types and return,
    # In case if them distributed through third party packages.
    # This hack should help with autosuggestion in IDEs.
    from pytest_mock import MockerFixture
    from requests_mock.contrib.fixture import Fixture as RequestsMockFixture
    from time_machine import TimeMachineFixture

    # pytest-mock
    @pytest.fixture
    def mocker() -> MockerFixture:
        """Function scoped mocker."""

    @pytest.fixture(scope="class")
    def class_mocker() -> MockerFixture:
        """Class scoped mocker."""

    @pytest.fixture(scope="module")
    def module_mocker() -> MockerFixture:
        """Module scoped mocker."""

    @pytest.fixture(scope="package")
    def package_mocker() -> MockerFixture:
        """Package scoped mocker."""

    @pytest.fixture(scope="session")
    def session_mocker() -> MockerFixture:
        """Session scoped mocker."""

    # requests-mock
    @pytest.fixture
    def requests_mock() -> RequestsMockFixture: ...

    # time-machine
    @pytest.fixture  # type: ignore[no-redef]
    def time_machine() -> TimeMachineFixture: ...


@pytest.fixture
def in_process_execution_api():
    """
    Provide an in-process Execution API server with its own async engine.

    Pooled async connections are bound to the event loop that opened them. A fresh engine keeps the
    server's loop from checking out connections that earlier tests opened on other loops.
    """
    import asyncio
    from contextlib import asynccontextmanager

    import httpx2
    from a2wsgi import ASGIMiddleware
    from fastapi.testclient import TestClient

    from airflow import settings
    from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI

    previous_engine, previous_session_factory = settings.async_engine, settings.AsyncSession
    disposed = False
    try:
        api = InProcessExecutionAPI()
        app = api.app
        settings._configure_async_session()
        engine = settings.async_engine
        original_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def lifespan(app):
            nonlocal disposed
            try:
                async with original_lifespan(app):
                    yield
            finally:
                disposed = True
                if engine is not None:
                    await engine.dispose()

        app.router.lifespan_context = lifespan
        # TestClient owns the lifespan and loop, so cleanup cannot be delayed until transport collection.
        with TestClient(app) as client:
            assert client.portal is not None
            loop = client.portal.call(asyncio.get_running_loop)
            with httpx2.WSGITransport(app=ASGIMiddleware(app, loop=loop)) as transport:
                api.transport = transport
                yield api
    finally:
        try:
            if not disposed:
                # Setup failed before the lifespan started; this engine has no loop-bound connections yet.
                engine = settings.async_engine
                if engine is not None and engine is not previous_engine:
                    asyncio.run(engine.dispose())
        finally:
            settings.async_engine, settings.AsyncSession = previous_engine, previous_session_factory


@pytest.fixture(autouse=True)
def _release_cadwyn_route_caches():
    """
    Let the Execution API apps that a test built be garbage collected.

    Cadwyn 9.0.0 to 9.2.0 keep every route that has migrated a request body, and through it its app,
    in two module-level caches for the rest of the process; reported at
    https://github.com/zmievsa/cadwyn/issues/706. Remove once the minimum Cadwyn version has the fix;
    tracked at https://github.com/apache/airflow/issues/78884
    """
    yield
    cadwyn_enums = sys.modules.get("cadwyn_core.structure.versions._enums")
    for name in ("_CAN_BODY_HAVE_LAZY_ITERATORS", "_CAN_LAZY_ITEMS_BE_PLAIN_ENUM_COPIES"):
        if isinstance(cache := getattr(cadwyn_enums, name, None), dict):
            cache.clear()


@pytest.fixture(autouse=True)
def _reset_in_process_api():
    """
    Remove what a test added to the cached InProcessExecutionAPI, and keep the API itself.

    Building a new one per test costs seconds, and about 50 MiB that the process never gives back.
    """
    yield
    supervisor_module = sys.modules.get("airflow.sdk.execution_time.supervisor")
    if supervisor_module is None:
        return
    in_process_api_server = supervisor_module.in_process_api_server
    if in_process_api_server.cache_info().currsize:
        from airflow.api_fastapi.common.dagbag import dag_bag_from_app

        in_process_api_server().app.dependency_overrides.pop(dag_bag_from_app, None)
