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

from unittest import mock

import pytest

from airflow.providers.apache.iotdb.operators.iotdb import IoTDBOperator


class TestIoTDBOperator:
    def test_template_fields(self):
        assert "sql" in IoTDBOperator.template_fields
        assert "iotdb_conn_id" in IoTDBOperator.template_fields

    def test_execute(self):
        with mock.patch("airflow.providers.apache.iotdb.operators.iotdb.IoTDBHook") as hook_cls:
            hook = hook_cls.return_value
            hook.run.return_value = [(1, "a")]
            operator = IoTDBOperator(
                task_id="test_iotdb",
                sql="SELECT * FROM t",
                iotdb_conn_id="my_iotdb",
                sql_dialect="tree",
            )

            assert operator.execute({}) == [(1, "a")]

        hook_cls.assert_called_once_with(iotdb_conn_id="my_iotdb", sql_dialect="tree")
        hook.run.assert_called_once_with("SELECT * FROM t")
        hook.close.assert_called_once()

    def test_execute_closes_hook_on_error(self):
        with mock.patch("airflow.providers.apache.iotdb.operators.iotdb.IoTDBHook") as hook_cls:
            hook_cls.return_value.run.side_effect = RuntimeError("boom")
            operator = IoTDBOperator(task_id="test_iotdb", sql="SELECT * FROM t")

            with pytest.raises(RuntimeError, match="boom"):
                operator.execute({})

        hook_cls.return_value.close.assert_called_once()

    def test_execute_passes_hook_params(self):
        with mock.patch("airflow.providers.apache.iotdb.operators.iotdb.IoTDBHook") as hook_cls:
            operator = IoTDBOperator(
                task_id="test_iotdb",
                sql="SELECT * FROM t",
                iotdb_conn_id="my_iotdb",
                sql_dialect="table",
                hook_params={"ca_certs": "ca.pem", "fetch_size": 100},
            )

            operator.execute({})

        hook_cls.assert_called_once_with(
            iotdb_conn_id="my_iotdb",
            sql_dialect="table",
            ca_certs="ca.pem",
            fetch_size=100,
        )
