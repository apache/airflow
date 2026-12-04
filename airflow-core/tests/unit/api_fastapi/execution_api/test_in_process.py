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

import os
import subprocess
import sys
import threading
from textwrap import dedent
from unittest import mock

import pytest

from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI


def test_construction_defers_execution_api_imports():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            dedent("""
                import sys

                modules = {'svcs', 'cadwyn', 'fastapi', 'aiohttp', 'airflow.api_fastapi.execution_api.app'}

                from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI

                api = InProcessExecutionAPI()
                loaded = modules.intersection(sys.modules)
                assert not loaded, f'{loaded} imported eagerly by InProcessExecutionAPI'

                from airflow.dag_processing.manager import DagFileProcessorManager

                manager = DagFileProcessorManager(max_runs=1)
                loaded = modules.intersection(sys.modules)
                assert not loaded, f'{loaded} imported eagerly by DagFileProcessorManager'
            """),
        ],
        env={**os.environ, "_AIRFLOW__AS_LIBRARY": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_app_reexports_in_process_api():
    from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI as legacy_api
    from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI

    assert legacy_api is InProcessExecutionAPI


@pytest.mark.parametrize("only_version", [None, "2025-01-01"])
@mock.patch("airflow.api_fastapi.execution_api.app.create_task_execution_api_app", autospec=True)
def test_app_passes_only_version_through(mock_create_app, only_version):
    from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI

    InProcessExecutionAPI(only_version=only_version).app

    assert mock_create_app.call_args.kwargs["only_version"] == only_version


def test_positional_arguments_keep_their_fields():
    api = InProcessExecutionAPI(None, None, True)

    assert api.serve_while_debugger_paused is True
    assert api.only_version is None


@pytest.mark.parametrize("serve_while_debugger_paused", [True, False])
def test_transport_loop_thread_debugger_marker(serve_while_debugger_paused):
    before = set(threading.enumerate())

    # Held until the assertion: dropping the transport stops and joins the loop thread.
    transport = InProcessExecutionAPI(serve_while_debugger_paused=serve_while_debugger_paused).transport

    (thread,) = {t for t in threading.enumerate() if t.name == "InProcessExecutionAPI-loop"} - before
    assert getattr(thread, "pydev_do_not_trace", False) is serve_while_debugger_paused
    del transport
