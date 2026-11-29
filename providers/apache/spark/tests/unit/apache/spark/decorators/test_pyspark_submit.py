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
import os
import sys
from unittest import mock

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import task
else:
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]
from airflow.models import Connection
from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook
from airflow.providers.common.compat.sdk import DAG

pytestmark = pytest.mark.need_serialized_dag


class TestPySparkSubmitDecorator:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="spark_yarn", conn_type="spark", host="yarn", extra='{"queue": "root.default"}'
            )
        )

    @pytest.fixture
    def submitted(self):
        """Record what spark-submit got: the application path and the script it pointed to."""
        record: dict = {}

        def submit(hook, application="", **kwargs):
            record["hook"] = hook
            record["application"] = application
            with open(application) as script_file:
                record["script"] = script_file.read()

        with mock.patch.object(SparkSubmitHook, "submit", autospec=True, side_effect=submit):
            yield record

    @staticmethod
    def run_script(script: str) -> mock.MagicMock:
        """Run a generated script as ``__main__`` against a mocked ``pyspark.sql`` and return the session."""
        pyspark_sql = mock.MagicMock()
        with mock.patch.dict(
            sys.modules, {"pyspark": mock.MagicMock(sql=pyspark_sql), "pyspark.sql": pyspark_sql}
        ):
            exec(compile(script, "<pyspark_submit script>", "exec"), {"__name__": "__main__"})
        return pyspark_sql.SparkSession.builder.getOrCreate.return_value

    @pytest.mark.db_test
    def test_submits_function_as_script(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn", deploy_mode="client", executor_memory="2g")
        def count_rows(spark, table: str, limit: int = 10):
            spark.sql(f"SELECT * FROM {table} LIMIT {limit}").count()

        with dag_maker():
            count_rows(table="sales", limit=5)

        dag_maker.run_ti("count_rows")

        assert submitted["application"].endswith("count_rows.py")
        assert not os.path.exists(submitted["application"])
        assert "@task.pyspark_submit" not in submitted["script"]
        assert submitted["hook"]._conn_id == "spark_yarn"
        assert submitted["hook"]._deploy_mode == "client"
        assert submitted["hook"]._executor_memory == "2g"

        session = self.run_script(submitted["script"])
        session.sql.assert_called_once_with("SELECT * FROM sales LIMIT 5")
        session.stop.assert_called_once_with()

    @pytest.mark.db_test
    def test_injects_spark_context(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def parallelize(sc):
            sc.parallelize([1, 2, 3]).count()

        with dag_maker():
            parallelize()

        dag_maker.run_ti("parallelize")

        session = self.run_script(submitted["script"])
        session.sparkContext.parallelize.assert_called_once_with([1, 2, 3])

    @pytest.mark.db_test
    def test_function_without_spark_parameters(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def no_spark(value):
            assert value == "x"

        with dag_maker():
            no_spark("x")

        dag_maker.run_ti("no_spark")

        session = self.run_script(submitted["script"])
        session.stop.assert_called_once_with()

    @pytest.mark.db_test
    def test_renders_arguments_before_writing_script(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def load(spark, path):
            spark.read.parquet(path)

        with dag_maker():
            load(path="s3://bucket/{{ task.task_id }}")

        dag_maker.run_ti("load")

        session = self.run_script(submitted["script"])
        session.read.parquet.assert_called_once_with("s3://bucket/load")

    @pytest.mark.db_test
    def test_return_value_is_not_pushed_to_xcom(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def returns(spark) -> dict:
            return {"a": 1}

        with dag_maker():
            returns()

        ti = dag_maker.run_ti("returns")
        assert ti.xcom_pull() is None

    @pytest.mark.db_test
    def test_arguments_must_be_json_serializable(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(spark, when):
            pass

        with dag_maker():
            f(when=datetime.date(2026, 1, 1))

        with pytest.raises(TypeError, match="must be JSON serializable"):
            dag_maker.run_ti("f")
        assert submitted == {}

    @pytest.mark.parametrize("argument", ["application", "application_args"])
    def test_application_arguments_raise(self, argument):
        @task.pyspark_submit(conn_id="spark_yarn", **{argument: "x"})
        def f(spark):
            pass

        with pytest.raises(ValueError, match=f"does not accept '{argument}'"):
            with DAG(dag_id="pyspark_submit_dag"):
                f()

    def test_multiple_outputs_raises(self):
        with pytest.raises(ValueError, match="does not support multiple_outputs"):
            task.pyspark_submit(conn_id="spark_yarn", multiple_outputs=True)

    @pytest.mark.parametrize(
        ("args", "kwargs", "key"),
        [
            ((), {"spark": 1}, "spark"),
            ((), {"sc": 1}, "sc"),
            ((1,), {}, "spark"),
        ],
    )
    def test_passing_injected_arguments_raises(self, args, kwargs, key):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(spark, sc=None):
            pass

        with pytest.raises(ValueError, match=f"injects '{key}'"):
            with DAG(dag_id="pyspark_submit_dag"):
                f(*args, **kwargs)

    def test_airflow_context_parameter_raises(self):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(spark, ds):
            pass

        with pytest.raises(ValueError, match="Pass 'ds' when calling the function"):
            with DAG(dag_id="pyspark_submit_dag"):
                f()

    @pytest.mark.db_test
    def test_airflow_context_parameter_passed_explicitly(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(spark, ds):
            spark.sql(ds)

        with dag_maker():
            f(ds="{{ ds }}")

        dag_maker.run_ti("f")

        session = self.run_script(submitted["script"])
        (query,), _ = session.sql.call_args
        assert query == dag_maker.dag_run.logical_date.strftime("%Y-%m-%d")

    @pytest.mark.db_test
    def test_positional_arguments_after_spark(self, dag_maker, submitted):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(table, spark):
            spark.table(table)

        with dag_maker():
            f("sales")

        dag_maker.run_ti("f")

        session = self.run_script(submitted["script"])
        session.table.assert_called_once_with("sales")

    def test_missing_argument_after_spark_raises(self):
        @task.pyspark_submit(conn_id="spark_yarn")
        def f(spark, path):
            pass

        with DAG(dag_id="pyspark_submit_dag"):
            f(path="a")
            with pytest.raises(ValueError, match="Pass 'path' when calling the function"):
                f()
