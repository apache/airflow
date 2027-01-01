#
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
#
from __future__ import annotations

from datetime import date, datetime, timedelta
from unittest import mock
from unittest.mock import patch

import pytest

from airflow.models import DAG
from airflow.providers.common.compat.sdk import AirflowException, timezone
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.databricks.sensors.databricks_partition import DatabricksPartitionSensor

TASK_ID = "db-partition-sensor"
DEFAULT_CONN_ID = "databricks_default"
HOST = "xx.cloud.databricks.com"
HOST_WITH_SCHEME = "https://xx.cloud.databricks.com"
PERSONAL_ACCESS_TOKEN = "token"

DEFAULT_SCHEMA = "schema1"
DEFAULT_CATALOG = "catalog1"
DEFAULT_TABLE = "table1"
DEFAULT_HTTP_PATH = "/sql/1.0/warehouses/xxxxx"
DEFAULT_SQL_WAREHOUSE = "sql_warehouse_default"
DEFAULT_CALLER = "TestDatabricksPartitionSensor"
DEFAULT_PARTITION = {"date": "2023-01-01"}
DEFAULT_DATE = timezone.datetime(2017, 1, 1)

TIMESTAMP_TEST = datetime.now() - timedelta(days=30)

sql_sensor = DatabricksPartitionSensor(
    databricks_conn_id=DEFAULT_CONN_ID,
    sql_warehouse_name=DEFAULT_SQL_WAREHOUSE,
    task_id=TASK_ID,
    table_name=DEFAULT_TABLE,
    schema=DEFAULT_SCHEMA,
    catalog=DEFAULT_CATALOG,
    partitions=DEFAULT_PARTITION,
    handler=fetch_all_handler,
)


class TestDatabricksPartitionSensor:
    def setup_method(self):
        args = {"owner": "airflow", "start_date": DEFAULT_DATE}
        self.dag = DAG("test_dag_id", schedule=None, default_args=args)

        self.partition_sensor = DatabricksPartitionSensor(
            task_id=TASK_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            sql_warehouse_name=DEFAULT_SQL_WAREHOUSE,
            dag=self.dag,
            schema=DEFAULT_SCHEMA,
            catalog=DEFAULT_CATALOG,
            table_name=DEFAULT_TABLE,
            partitions={"date": "2023-01-01"},
            partition_operator="=",
            timeout=30,
            poke_interval=15,
        )

    def test_init(self):
        assert self.partition_sensor.databricks_conn_id == "databricks_default"
        assert self.partition_sensor.task_id == "db-partition-sensor"
        assert self.partition_sensor._sql_warehouse_name == "sql_warehouse_default"
        assert self.partition_sensor.poke_interval == 15

    @pytest.mark.parametrize(
        argnames=("sensor_poke_result", "expected_poke_result"), argvalues=[(True, True), (False, False)]
    )
    @patch.object(DatabricksPartitionSensor, "poke")
    def test_poke(self, mock_poke, sensor_poke_result, expected_poke_result):
        mock_poke.return_value = sensor_poke_result
        assert self.partition_sensor.poke({}) == expected_poke_result

    @patch.object(DatabricksPartitionSensor, "poke")
    def test_partition_sensor(self, patched_poke):
        patched_poke.return_value = True
        assert self.partition_sensor.poke({})

    @patch("airflow.providers.databricks.sensors.databricks_partition.DatabricksPartitionSensor._sql_sensor")
    def test_fail__generate_partition_query(self, _sql_sensor):
        table_name = "test"
        _sql_sensor.return_value = [[[], [], [], [], [], [], [], []]]
        with pytest.raises(AirflowException, match=f"Table {table_name} does not have partitions"):
            self.partition_sensor._generate_partition_query(
                prefix="", suffix="", joiner_val="", table_name=table_name
            )

    @patch("airflow.providers.databricks.sensors.databricks_partition.DatabricksPartitionSensor._sql_sensor")
    def test_fail__generate_partition_query_with_partition_col_mismatch(self, _sql_sensor):
        partition_col = "non_existent_col"
        partition_columns = ["col1", "col2"]
        _sql_sensor.return_value = [[[], [], [], [], [], [], [], partition_columns]]
        with pytest.raises(AirflowException, match=f"Column {partition_col} not part of table partitions"):
            self.partition_sensor._generate_partition_query(
                prefix="", suffix="", joiner_val="", table_name="", opts={partition_col: "1"}
            )

    @patch("airflow.providers.databricks.sensors.databricks_partition.DatabricksPartitionSensor._sql_sensor")
    def test_fail__generate_partition_query_with_missing_opts(
        self,
        _sql_sensor,
    ):
        _sql_sensor.return_value = [[[], [], [], [], [], [], [], ["col1", "col2"]]]
        with pytest.raises(AirflowException, match="No partitions specified to check with the sensor."):
            self.partition_sensor._generate_partition_query(
                prefix="", suffix="", joiner_val="", table_name=""
            )

    @pytest.mark.parametrize(
        ("value", "condition"),
        [
            pytest.param("2026-12-24", "ds='2026-12-24'", id="str"),
            pytest.param(20261224, "ds=20261224", id="int"),
            pytest.param(date(2026, 12, 24), "ds='2026-12-24'", id="date"),
            pytest.param(datetime(2026, 12, 24, 1, 2, 3), "ds='2026-12-24 01:02:03.000000'", id="datetime"),
        ],
    )
    @patch.object(DatabricksPartitionSensor, "_sql_sensor", autospec=True)
    def test_partition_query_filters_on_every_partition(self, mock_sql_sensor, value, condition):
        mock_sql_sensor.return_value = [[None] * 7 + [["ds", "region"]]]
        self.partition_sensor.partitions = {"ds": value, "region": "eu"}

        self.partition_sensor._check_table_partitions()

        mock_sql_sensor.assert_called_with(
            self.partition_sensor,
            f"SELECT 1 FROM catalog1.schema1.table1 WHERE {condition} AND region='eu'  LIMIT 1",
        )

    @pytest.mark.parametrize("value", [None, {"day": 24}])
    @patch.object(DatabricksPartitionSensor, "_sql_sensor", autospec=True)
    def test_unsupported_partition_value_raises(self, mock_sql_sensor, value):
        mock_sql_sensor.return_value = [[None] * 7 + [["ds", "region"]]]
        self.partition_sensor.partitions = {"ds": value, "region": "eu"}

        with pytest.raises(
            TypeError, match=f"Unsupported type {type(value).__name__} for partition column ds"
        ):
            self.partition_sensor._check_table_partitions()

    @patch(
        "airflow.providers.databricks.sensors.databricks_partition.DatabricksPartitionSensor"
        "._check_table_partitions",
        autospec=True,
    )
    @pytest.mark.parametrize("partition_result", [[], None, False])
    def test_poke_returns_false_when_partition_not_found(self, _check_table_partitions, partition_result):
        _check_table_partitions.return_value = partition_result
        assert self.partition_sensor.poke(context={}) is False

    @patch(
        "airflow.providers.databricks.sensors.databricks_partition.DatabricksPartitionSensor"
        "._check_table_partitions",
        autospec=True,
    )
    def test_poke_keeps_waiting_until_partition_arrives(self, _check_table_partitions):
        _check_table_partitions.side_effect = [[], [], [[1]]]

        for expected in (False, False, True):
            assert self.partition_sensor.poke(context={}) is expected

        assert _check_table_partitions.call_count == 3

    def _make_sensor(self, **kwargs):
        return DatabricksPartitionSensor(
            task_id=TASK_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            sql_warehouse_name=DEFAULT_SQL_WAREHOUSE,
            table_name=DEFAULT_TABLE,
            schema=DEFAULT_SCHEMA,
            catalog=DEFAULT_CATALOG,
            partitions=DEFAULT_PARTITION,
            **kwargs,
        )

    def test_query_tags_defaults(self):
        sensor = self._make_sensor()
        assert sensor.query_tags == {}
        assert sensor.include_airflow_query_tags is True

    def test_query_tags_in_template_fields(self):
        assert "query_tags" in DatabricksPartitionSensor.template_fields

    def test_query_tags_stored(self):
        sensor = self._make_sensor(query_tags={"team": "data"})
        assert sensor.query_tags == {"team": "data"}

    def test_poke_sets_query_tags_on_hook(self):
        sensor = self._make_sensor(query_tags={"env": "test"}, include_airflow_query_tags=False)
        with patch.object(sensor, "_check_table_partitions", return_value=[True]):
            sensor.poke(context=None)
        assert sensor._get_hook.query_tags == {"env": "test"}

    def test_poke_no_tags_when_disabled_and_no_custom(self):
        sensor = self._make_sensor(include_airflow_query_tags=False)
        with patch.object(sensor, "_check_table_partitions", return_value=[True]):
            sensor.poke(context=None)
        assert sensor._get_hook.query_tags is None

    def test_poke_includes_airflow_tags_from_context(self):
        sensor = self._make_sensor(query_tags={"custom": "value"})
        mock_ti = mock.MagicMock(spec=["dag_id", "task_id", "run_id", "try_number", "map_index"])
        mock_ti.dag_id = "my_dag"
        mock_ti.task_id = "my_task"
        mock_ti.run_id = "run_1"
        mock_ti.try_number = 1
        mock_ti.map_index = -1
        mock_context = {"ti": mock_ti}

        with patch.object(sensor, "_check_table_partitions", return_value=[True]):
            sensor.poke(context=mock_context)

        tags = sensor._get_hook.query_tags
        assert tags is not None
        assert tags["airflow_dag_id"] == "my_dag"
        assert tags["custom"] == "value"

    def test_custom_tags_override_airflow_tags(self):
        sensor = self._make_sensor(query_tags={"airflow_dag_id": "overridden"})
        mock_ti = mock.MagicMock(spec=["dag_id", "task_id", "run_id", "try_number", "map_index"])
        mock_ti.dag_id = "original"
        mock_ti.task_id = "t"
        mock_ti.run_id = "r"
        mock_ti.try_number = 1
        mock_ti.map_index = -1

        with patch.object(sensor, "_check_table_partitions", return_value=[True]):
            sensor.poke(context={"ti": mock_ti})

        assert sensor._get_hook.query_tags["airflow_dag_id"] == "overridden"
