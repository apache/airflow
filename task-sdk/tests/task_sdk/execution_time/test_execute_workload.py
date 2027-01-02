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
from unittest import mock

import pytest
from uuid6 import uuid7

from airflow.executors import workloads
from airflow.executors.workloads.base import BundleInfo
from airflow.executors.workloads.callback import CallbackDTO
from airflow.models.callback import CallbackFetchMethod
from airflow.sdk.exceptions import CallbackAlreadyStartedError
from airflow.sdk.execution_time import execute_workload


@mock.patch.object(execute_workload, "execute_workload", autospec=True)
def test_duplicate_callback_delivery_exits_with_tempfail(mock_execute, monkeypatch):
    workload = workloads.ExecuteCallback(
        callback=CallbackDTO(
            id=uuid7(),
            fetch_method=CallbackFetchMethod.DAG_ATTRIBUTE,
            data={"path": "", "kwargs": {}},
        ),
        dag_rel_path="dag.py",
        bundle_info=BundleInfo(name="bundle"),
        token="token",
        log_path=None,
    )
    monkeypatch.setattr("sys.argv", ["execute_workload", "--json-string", workload.model_dump_json()])
    mock_execute.side_effect = CallbackAlreadyStartedError("started elsewhere")

    with pytest.raises(SystemExit) as exit_info:
        execute_workload.main()

    assert exit_info.value.code == os.EX_TEMPFAIL
