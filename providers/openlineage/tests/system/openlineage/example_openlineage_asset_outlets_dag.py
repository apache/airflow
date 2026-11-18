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
"""
Dag whose task events must list every asset its tasks update, with the partition keys of their asset events.

``declare_assets`` declares the assets the other tasks refer to, so they exist when those tasks run. ``use_refs``
refers to them by uri in its inlets and by name in its outlets, and its events show them resolved to their name
and uri, as datasets and in the ``airflow`` run facet. Neither has partition keys.

On Airflow 3.3+, ``add_partitions`` adds partition keys to two of its outlets at runtime, one of them a ref, and
leaves its third outlet without any. COMPLETE carries the keys, START does not, as the task has not added them
yet. The asset event of ``child_trigger`` starts a run of the child for that partition, whose outlets, including
the asset added through an alias, carry the partition key of the Dag run on START and COMPLETE.
``wait_for_child_dag_run`` waits for the COMPLETE of that run, so ``check_events`` sees every event of it. The
child ends in ``__notrigger`` so the harness does not trigger it.
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.providers.common.compat.assets import Asset, AssetAlias
from airflow.providers.common.compat.sdk import Variable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor

from system.openlineage.constants import DEFAULT_DAGRUN_TIMEOUT
from system.openlineage.expected_events import AIRFLOW_VERSION, get_expected_event_file_path
from system.openlineage.operator import OpenLineageTestOperator

DAG_ID = "openlineage_asset_outlets_dag"
CHILD_DAG_ID = f"{DAG_ID}_child__notrigger"


def _asset(stem: str) -> Asset:
    return Asset(name=f"{DAG_ID}_{stem}", uri=f"file://host/dir/{DAG_ID}_{stem}.txt")


SOURCE = _asset("source")
TARGET = _asset("target")
PARTITIONED = _asset("partitioned")
CHILD_TRIGGER = _asset("child_trigger")
CHILD_OUTPUT = _asset("child_output")
CHILD_ALIASED = _asset("child_aliased")
CHILD_ALIAS = AssetAlias(f"{DAG_ID}_child_alias")
CHILD_PARTITION_KEY = "2026-11-18"

# add_partitions() on outlet events is only available on Airflow 3.3+
HAS_RUNTIME_PARTITIONS = (AIRFLOW_VERSION.major, AIRFLOW_VERSION.minor) >= (3, 3)


def _add_partitions(outlet_events):
    outlet_events[Asset.ref(name=PARTITIONED.name)].add_partitions(["2026-11-01", "2026-11-02"])
    outlet_events[CHILD_TRIGGER].add_partitions(CHILD_PARTITION_KEY)


def _write_child_outlets(outlet_events):
    outlet_events[CHILD_ALIAS].add(CHILD_ALIASED)


def _is_child_dag_run_complete():
    return Variable.get(f"{CHILD_DAG_ID}.event.complete", default=None) is not None


if HAS_RUNTIME_PARTITIONS:
    from airflow.sdk import PartitionedAssetTimetable

    with DAG(
        dagrun_timeout=DEFAULT_DAGRUN_TIMEOUT,
        dag_id=CHILD_DAG_ID,
        start_date=datetime(2021, 1, 1),
        schedule=PartitionedAssetTimetable(assets=CHILD_TRIGGER),
        catchup=False,
        default_args={"retries": 0},
    ):
        PythonOperator(
            task_id="write_child_outlets",
            python_callable=_write_child_outlets,
            outlets=[CHILD_OUTPUT, CHILD_ALIAS],
        )

with DAG(
    dagrun_timeout=DEFAULT_DAGRUN_TIMEOUT,
    dag_id=DAG_ID,
    start_date=datetime(2021, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
) as dag:
    declare_assets = BashOperator(
        task_id="declare_assets", bash_command="exit 0;", outlets=[SOURCE, TARGET, PARTITIONED]
    )
    use_refs = BashOperator(
        task_id="use_refs",
        bash_command="exit 0;",
        inlets=[Asset.ref(uri=SOURCE.uri)],
        outlets=[Asset.ref(name=TARGET.name)],
    )
    check_events = OpenLineageTestOperator(
        task_id="check_events", file_path=get_expected_event_file_path(DAG_ID)
    )
    declare_assets >> use_refs

    if HAS_RUNTIME_PARTITIONS:
        add_partitions = PythonOperator(
            task_id="add_partitions",
            python_callable=_add_partitions,
            outlets=[Asset.ref(name=PARTITIONED.name), CHILD_TRIGGER, TARGET],
        )
        wait_for_child_dag_run = PythonSensor(
            task_id="wait_for_child_dag_run",
            python_callable=_is_child_dag_run_complete,
            poke_interval=2,
            timeout=180,
            mode="poke",
        )
        use_refs >> add_partitions >> wait_for_child_dag_run >> check_events
    else:
        use_refs >> check_events


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
