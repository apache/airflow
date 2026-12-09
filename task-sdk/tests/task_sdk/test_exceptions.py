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
import textwrap

import pytest

from airflow.sdk.exceptions import NodeNotFound, TaskNotFound


def test_node_not_found_is_subclass_of_task_not_found():
    assert issubclass(NodeNotFound, TaskNotFound)


def test_node_not_found_is_subclass_of_key_error():
    assert issubclass(NodeNotFound, KeyError)


def test_node_not_found_caught_as_key_error():
    with pytest.raises(KeyError):
        raise NodeNotFound("missing_task")


def test_node_not_found_caught_as_task_not_found():
    with pytest.raises(TaskNotFound):
        raise NodeNotFound("missing_task")


def test_node_not_found_str_suppresses_key_error_repr():
    assert str(NodeNotFound("missing")) == "missing"


def test_removed_in_airflow4_warning_attributed_to_dag_file_is_shown():
    """Runs in a subprocess because pytest replaces the warning filters a process starts with."""
    script = textwrap.dedent(
        """
        import warnings

        from airflow.sdk.exceptions import RemovedInAirflow4Warning

        with warnings.catch_warnings(record=True) as shown:
            for category in (DeprecationWarning, RemovedInAirflow4Warning):
                warnings.warn_explicit(
                    "deprecated",
                    category,
                    filename="/dags/my_dag.py",
                    lineno=1,
                    module="unusual_prefix_0123_my_dag",
                )
        print(",".join(w.category.__name__ for w in shown))
        """
    )
    env = {key: value for key, value in os.environ.items() if key != "PYTHONWARNINGS"}

    result = subprocess.run(
        [sys.executable, "-c", script], env=env, capture_output=True, text=True, check=True
    )

    assert result.stdout.splitlines()[-1] == "RemovedInAirflow4Warning"
