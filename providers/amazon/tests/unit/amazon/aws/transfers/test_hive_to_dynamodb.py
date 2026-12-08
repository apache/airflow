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
from __future__ import annotations

import datetime
import json
from unittest import mock
from unittest.mock import ANY

from tests_common.test_utils.markers import skip_module_on_python_315_without

skip_module_on_python_315_without("airflow.providers.apache.hive")

import pandas as pd  # noqa: E402
import polars as pl  # noqa: E402
import pytest  # noqa: E402
from moto import mock_aws  # noqa: E402

import airflow.providers.amazon.aws.transfers.hive_to_dynamodb  # noqa: E402
from airflow.models.dag import DAG  # noqa: E402
from airflow.providers.amazon.aws.hooks.dynamodb import DynamoDBHook  # noqa: E402

DEFAULT_DATE = datetime.datetime(2015, 1, 1)
DEFAULT_DATE_ISO = DEFAULT_DATE.isoformat()
DEFAULT_DATE_DS = DEFAULT_DATE_ISO[:10]


class TestHiveToDynamoDBOperator:
    def setup_method(self):
        args = {"owner": "airflow", "start_date": DEFAULT_DATE}
        dag = DAG("test_dag_id", schedule=None, default_args=args)
        self.dag = dag
        self.sql = "SELECT 1"
        self.hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")

    @staticmethod
    def process_data(data, *args, **kwargs):
        return json.loads(data.to_json(orient="records"))

    @mock_aws
    def test_get_conn_returns_a_boto3_connection(self):
        hook = DynamoDBHook(aws_conn_id="aws_default")
        assert hook.get_conn() is not None

    @mock.patch(
        "airflow.providers.apache.hive.hooks.hive.HiveServer2Hook.get_df",
        return_value=pd.DataFrame(data=[("1", "sid")], columns=["id", "name"]),
        autospec=True,
    )
    @mock_aws
    def test_get_records_with_schema(self, mock_get_df):
        # this table needs to be created in production
        self.hook.get_conn().create_table(
            TableName="test_airflow",
            KeySchema=[
                {"AttributeName": "id", "KeyType": "HASH"},
            ],
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )

        operator = airflow.providers.amazon.aws.transfers.hive_to_dynamodb.HiveToDynamoDBOperator(
            sql=self.sql,
            table_name="test_airflow",
            task_id="hive_to_dynamodb_check",
            table_keys=["id"],
            dag=self.dag,
        )

        operator.execute(None)

        table = self.hook.get_conn().Table("test_airflow")
        table.meta.client.get_waiter("table_exists").wait(TableName="test_airflow")
        assert table.item_count == 1

    @mock.patch(
        "airflow.providers.apache.hive.hooks.hive.HiveServer2Hook.get_df",
        return_value=pd.DataFrame(data=[("1", "sid"), ("1", "gupta")], columns=["id", "name"]),
        autospec=True,
    )
    @mock_aws
    def test_pre_process_records_with_schema(self, mock_get_df):
        # this table needs to be created in production
        self.hook.get_conn().create_table(
            TableName="test_airflow",
            KeySchema=[
                {"AttributeName": "id", "KeyType": "HASH"},
            ],
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )

        operator = airflow.providers.amazon.aws.transfers.hive_to_dynamodb.HiveToDynamoDBOperator(
            sql=self.sql,
            table_name="test_airflow",
            task_id="hive_to_dynamodb_check",
            table_keys=["id"],
            pre_process=self.process_data,
            dag=self.dag,
        )

        operator.execute(None)

        table = self.hook.get_conn().Table("test_airflow")
        table.meta.client.get_waiter("table_exists").wait(TableName="test_airflow")
        assert table.item_count == 1

    @pytest.mark.parametrize("df_type", ["pandas", "polars"])
    @mock_aws
    def test_df_type_parameter(self, df_type):
        if df_type == "polars" and pl is None:
            pytest.skip("Polars not installed")

        if df_type == "pandas":
            test_df = pd.DataFrame(data=[("1", "sid")], columns=["id", "name"])
        else:
            test_df = pl.DataFrame({"id": ["1"], "name": ["sid"]})

        with mock.patch(
            "airflow.providers.apache.hive.hooks.hive.HiveServer2Hook.get_df",
            return_value=test_df,
            autospec=True,
        ) as mock_get_df:
            self.hook.get_conn().create_table(
                TableName="test_airflow",
                KeySchema=[
                    {"AttributeName": "id", "KeyType": "HASH"},
                ],
                AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
                ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
            )

            operator = airflow.providers.amazon.aws.transfers.hive_to_dynamodb.HiveToDynamoDBOperator(
                sql=self.sql,
                table_name="test_airflow",
                task_id="hive_to_dynamodb_check",
                table_keys=["id"],
                df_type=df_type,
                dag=self.dag,
            )

            operator.execute(None)
            mock_get_df.assert_called_once_with(ANY, self.sql, schema="default", df_type=df_type)

            table = self.hook.get_conn().Table("test_airflow")
            table.meta.client.get_waiter("table_exists").wait(TableName="test_airflow")
            assert table.item_count == 1
