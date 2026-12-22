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
from types import SimpleNamespace
from unittest import mock

from sqlalchemy.engine import Result
from sqlalchemy.orm import Session

from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.serialization.definitions.operatorlink import (
    SerializedStaticOperatorLink,
    SerializedXComOperatorLink,
)


@mock.patch("airflow.serialization.definitions.operatorlink.create_session", autospec=True)
def test_static_operator_link_returns_url_without_reading_xcom(create_session):
    link = SerializedStaticOperatorLink(name="Docs", url="https://docs.example.com/operator")
    ti_key = TaskInstanceKey(dag_id="example", task_id="task", run_id="run", try_number=1, map_index=-1)

    assert link.get_link(None, ti_key=ti_key) == "https://docs.example.com/operator"

    create_session.assert_not_called()


@mock.patch("airflow.serialization.definitions.operatorlink.create_session", autospec=True)
def test_operator_link_lookup_is_bounded(create_session):
    session = mock.create_autospec(Session, instance=True)
    create_session.return_value.__enter__.return_value = session
    result = mock.create_autospec(Result, instance=True)
    result.first.return_value = SimpleNamespace(value='"https://example.com/task"')
    session.execute.return_value = result
    link = SerializedXComOperatorLink(name="Example", xcom_key="_link_example")
    ti_key = TaskInstanceKey(dag_id="example", task_id="task", run_id="run", try_number=1, map_index=-1)

    assert link.get_link(None, ti_key=ti_key) == "https://example.com/task"

    session.execute.assert_called_once()
    statement = session.execute.call_args.args[0]
    assert "LIMIT 1" in str(statement.compile(compile_kwargs={"literal_binds": True}))


@mock.patch("airflow.sdk.serde.deserialize", autospec=True)
@mock.patch("airflow.serialization.definitions.operatorlink.create_session", autospec=True)
def test_operator_link_renders_airflow_class_payload(create_session, serde_deserialize):
    session = mock.create_autospec(Session, instance=True)
    create_session.return_value.__enter__.return_value = session
    result = mock.create_autospec(Result, instance=True)
    payload = {
        "__classname__": "airflow.sdk.definitions.asset.AssetAlias",
        "__version__": 0,
        "__data__": {"name": "x", "group": "asset"},
    }
    result.first.return_value = SimpleNamespace(value=json.dumps(payload))
    session.execute.return_value = result
    link = SerializedXComOperatorLink(name="Example", xcom_key="_link_example")
    ti_key = TaskInstanceKey(dag_id="example", task_id="task", run_id="run", try_number=1, map_index=-1)

    assert link.get_link(None, ti_key=ti_key) == "AssetAlias(name='x', group='asset')"
    serde_deserialize.assert_not_called()
