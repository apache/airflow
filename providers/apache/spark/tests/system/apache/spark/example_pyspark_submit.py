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

import typing

import pendulum

if typing.TYPE_CHECKING:
    from pyspark.sql import SparkSession

try:
    from airflow.sdk import dag, task
except ImportError:
    # Airflow 2 path
    from airflow.decorators import dag, task  # type: ignore[attr-defined,no-redef]


@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
)
def example_pyspark_submit():
    """
    ### Example PySpark submit DAG
    This is an example DAG which submits a decorated function with spark-submit
    """

    # [START task_pyspark_submit]
    @task.pyspark_submit(conn_id="spark_default", executor_memory="1g", num_executors=2)
    def count_people(spark: SparkSession, min_age: int, output_path: str):
        df = spark.createDataFrame(
            [
                (1, "John Doe", 21),
                (2, "Jane Doe", 22),
                (3, "Joe Bloggs", 23),
            ],
            ["id", "name", "age"],
        )
        df.filter(df.age >= min_age).write.mode("overwrite").parquet(output_path)

    # [END task_pyspark_submit]

    count_people(min_age=22, output_path="/tmp/people/{{ ds }}")


# work around mypy
dag = example_pyspark_submit()  # type: ignore


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
