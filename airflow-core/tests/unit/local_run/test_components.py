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
import signal
import sys
import threading
from unittest import mock

import pytest

from airflow.local_run import components


@pytest.fixture(autouse=True)
def project_home(tmp_path, monkeypatch):
    """The home a component starts in; ``main`` adds the project to the path, which is restored."""
    home = tmp_path / ".airflow"
    monkeypatch.setenv("AIRFLOW_HOME", str(home))
    monkeypatch.setattr(sys, "path", list(sys.path))
    return home


@mock.patch.object(components, "exit_with_parent", autospec=True)
@mock.patch.object(components, "run_scheduler", autospec=True)
def test_component_finds_the_modules_of_the_project_after_those_of_python(
    mock_run_scheduler, mock_exit_with_parent, project_home
):
    components.main(["scheduler", "1234"])

    assert sys.path[-1] == str(project_home.parent)


@mock.patch.object(components, "exit_with_parent", autospec=True)
@mock.patch.object(components, "run_scheduler", autospec=True)
def test_scheduler_is_the_projects_own(mock_run_scheduler, mock_exit_with_parent):
    components.main(["scheduler", "1234"])

    mock_run_scheduler.assert_called_once_with()
    mock_exit_with_parent.assert_called_once_with(1234)


@pytest.mark.parametrize(
    ("name", "argv"),
    [
        pytest.param("dag-processor", ["dag-processor"], id="dag-processor"),
        pytest.param("triggerer", ["triggerer", "--skip-serve-logs"], id="triggerer"),
    ],
)
@mock.patch.object(components, "exit_with_parent", autospec=True)
@mock.patch.object(components, "get_parser", autospec=True)
def test_other_components_run_their_own_command(mock_get_parser, mock_exit_with_parent, name, argv):
    components.main([name, "1234"])

    parse_args = mock_get_parser.return_value.parse_args
    parse_args.assert_called_once_with(argv)
    parse_args.return_value.func.assert_called_once_with(parse_args.return_value)


@mock.patch.object(os, "kill", autospec=True)
def test_component_stops_once_the_server_has_gone(mock_kill):
    stopped = threading.Event()
    mock_kill.side_effect = lambda pid, signum: stopped.set()

    # No process has this parent, as none has once its parent has gone.
    components.exit_with_parent(-1, interval=0.01)

    assert stopped.wait(timeout=5)
    mock_kill.assert_called_once_with(os.getpid(), signal.SIGTERM)


def test_component_keeps_running_while_the_server_lives():
    server_pid, stopped, looked, gone = 4242, threading.Event(), threading.Event(), threading.Event()
    asked = []

    def get_parent_pid():
        asked.append(None)
        if len(asked) > 3:
            looked.set()
        return 1 if gone.is_set() else server_pid

    with mock.patch.object(components, "os", autospec=True) as mock_os:
        mock_os.getpid.return_value = 99
        mock_os.getppid.side_effect = get_parent_pid
        mock_os.kill.side_effect = lambda pid, signum: stopped.set()

        components.exit_with_parent(server_pid, interval=0.01)
        assert looked.wait(timeout=5)
        mock_os.kill.assert_not_called()
        # Ends the watching thread, which has nothing else to end it.
        gone.set()
        assert stopped.wait(timeout=5)

    mock_os.kill.assert_called_once_with(99, signal.SIGTERM)
