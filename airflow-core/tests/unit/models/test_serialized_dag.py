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
"""Unit tests for SerializedDagModel."""

from __future__ import annotations

import copy
import logging
from datetime import timedelta
from unittest import mock

import pendulum
import pytest
from sqlalchemy import delete, func, select, update

import airflow.example_dags as example_dags_module
import airflow.models.serialized_dag as serialized_dag_module
from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow.dag_processing.dagbag import DagBag
from airflow.models.asset import AssetActive, AssetAliasModel, AssetModel
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagcode import DagCode
from airflow.models.deadline_alert import DeadlineAlert as DAM
from airflow.models.serialized_dag import SerializedDagModel as SDM
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset, AssetAlias, task as task_decorator
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import (
    DAGRUN_QUEUED_TIMING,
    EVALUATION_TIMING_FIELD,
    DeadlineAlert,
    DeadlineReference,
)
from airflow.sdk.importers.base import DagSourceCode
from airflow.serialization.dag_dependency import DagDependency
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.settings import json
from airflow.utils.hashlib_wrapper import md5
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils import db
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import create_scheduler_dag, sync_dag_to_db
from unit.models import DEFAULT_DATE

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.db_test


async def empty_callback_for_deadline():
    """Used in a number of tests to confirm that Deadlines and DeadlineAlerts function correctly."""
    pass


# To move it to a shared module.
def make_example_dags(module):
    """Loads Dags from a module for test."""
    from airflow.models.dagbundle import DagBundleModel
    from airflow.utils.session import create_session

    with create_session() as session:
        if (
            session.scalar(
                select(func.count()).select_from(DagBundleModel).where(DagBundleModel.name == "testing")
            )
            == 0
        ):
            testing = DagBundleModel(name="testing")
            session.add(testing)

    dagbag = DagBag(module.__path__[0])

    dags = [LazyDeserializedDAG(data=DagSerialization.to_dict(dag)) for dag in dagbag.dags.values()]
    SerializedDAG.bulk_write_to_db("testing", None, dags)
    return dagbag.dags


class TestSerializedDagModel:
    """Unit tests for SerializedDagModel."""

    SERIALIZED_DAG_STATS = "airflow.models.serialized_dag.stats"
    TEST_BUNDLE_NAME = "testing"

    @pytest.fixture(
        autouse=True,
        params=[
            pytest.param(False, id="raw-serialized_dags"),
            pytest.param(True, id="compress-serialized_dags"),
        ],
    )
    def setup_test_cases(self, request, monkeypatch):
        db.clear_db_dags()
        db.clear_db_runs()
        db.clear_db_serialized_dags()
        # The module reads the config once at import time, so conf_vars alone leaves the already
        # bound constant untouched and the compressed branch never runs.
        monkeypatch.setattr(serialized_dag_module, "_COMPRESS_SERIALIZED_DAGS", request.param)
        with conf_vars({("core", "compress_serialized_dags"): str(request.param)}):
            yield
        db.clear_db_serialized_dags()

    def _write_example_dags(self):
        example_dags = make_example_dags(example_dags_module)
        for dag in example_dags.values():
            SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing")
        return example_dags

    def test_write_dag(self, testing_dag_bundle):
        """DAGs can be written into database"""
        example_dags = self._write_example_dags()

        with create_session() as session:
            for dag in example_dags.values():
                assert SDM.has_dag(dag.dag_id)
                result = session.scalar(select(SDM).where(SDM.dag_id == dag.dag_id))

                assert result.dag_version.dag_code.fileloc == dag.fileloc
                # Verifies JSON schema.
                DagSerialization.validate_schema(result.data)

    def test_write_dag_when_python_callable_name_changes(self, dag_maker, session):
        def my_callable():
            pass

        with dag_maker("dag1"):
            PythonOperator(task_id="task1", python_callable=my_callable)
        dag_maker.create_dagrun(run_id="test1")

        with dag_maker("dag1"):
            PythonOperator(task_id="task1", python_callable=lambda x: None)
        dag_maker.create_dagrun(run_id="test2", logical_date=pendulum.datetime(2025, 1, 1))
        assert len(session.scalars(select(DagVersion)).all()) == 2

        with dag_maker("dag2"):

            @task_decorator
            def my_callable():
                pass

            my_callable()
        dag_maker.create_dagrun(run_id="test3", logical_date=pendulum.datetime(2025, 1, 2))

        with dag_maker("dag2"):

            @task_decorator
            def my_callable2():
                pass

            my_callable2()
        assert len(session.scalars(select(DagVersion)).all()) == 4

    def test_serialized_dag_is_updated_if_dag_is_changed(self, testing_dag_bundle):
        """Test Serialized DAG is updated if DAG is changed"""
        example_dags = make_example_dags(example_dags_module)
        example_params_trigger_ui = example_dags.get("example_params_trigger_ui")
        dag_updated = SDM.write_dag(
            dag=LazyDeserializedDAG.from_dag(example_params_trigger_ui),
            bundle_name=self.TEST_BUNDLE_NAME,
        )
        assert dag_updated is True

        s_dag = SDM.get(example_params_trigger_ui.dag_id)
        s_dag.dag.create_dagrun(
            run_id="test1",
            run_after=pendulum.datetime(2025, 1, 1, tz="UTC"),
            state=DagRunState.QUEUED,
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )

        # Test that if DAG is not changed, Serialized DAG is not re-written and last_updated
        # column is not updated
        dag_updated = SDM.write_dag(
            dag=LazyDeserializedDAG.from_dag(example_params_trigger_ui),
            bundle_name=self.TEST_BUNDLE_NAME,
        )
        s_dag_1 = SDM.get(example_params_trigger_ui.dag_id)

        assert s_dag_1.dag_hash == s_dag.dag_hash
        assert s_dag.created_at == s_dag_1.created_at
        assert dag_updated is False

        # Update DAG
        example_params_trigger_ui.tags.add("new_tag")
        assert example_params_trigger_ui.tags == {"example", "new_tag", "params"}

        dag_updated = SDM.write_dag(
            dag=LazyDeserializedDAG.from_dag(example_params_trigger_ui),
            bundle_name=self.TEST_BUNDLE_NAME,
        )
        s_dag_2 = SDM.get(example_params_trigger_ui.dag_id)

        assert s_dag.created_at != s_dag_2.created_at
        assert s_dag.dag_hash != s_dag_2.dag_hash
        assert s_dag_2.data["dag"]["tags"] == ["example", "new_tag", "params"]
        assert dag_updated is True

    def test_serialization_metric_incremented_on_new_write(self, testing_dag_bundle):
        """A brand new serialized DAG write emits the ``dag.serialization.version_created`` metric."""
        dag = make_example_dags(example_dags_module).get("example_params_trigger_ui")
        with mock.patch(self.SERIALIZED_DAG_STATS) as mock_stats:
            assert SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is True

        mock_stats.incr.assert_called_once_with(
            "dag.serialization.version_created",
            tags={"dag_id": dag.dag_id, "bundle_name": self.TEST_BUNDLE_NAME},
        )

    def test_serialization_metric_not_incremented_when_unchanged(self, testing_dag_bundle):
        """Re-writing an unchanged DAG must not emit any serialization metric."""
        dag = make_example_dags(example_dags_module).get("example_params_trigger_ui")
        assert SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is True

        with mock.patch(self.SERIALIZED_DAG_STATS) as mock_stats:
            assert (
                SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is False
            )

        mock_stats.incr.assert_not_called()

    def test_serialization_metric_incremented_on_inplace_update(self, dag_maker, session):
        """Updating a DAG version in place (no dag runs) emits the metric once."""
        with dag_maker("metric_dag", bundle_name=self.TEST_BUNDLE_NAME) as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)
        # Change the DAG so the hash differs; with no dag runs this updates in place.
        PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)

        with mock.patch(self.SERIALIZED_DAG_STATS) as mock_stats:
            assert SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is True

        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1
        mock_stats.incr.assert_called_once_with(
            "dag.serialization.version_updated",
            tags={"dag_id": "metric_dag", "bundle_name": self.TEST_BUNDLE_NAME},
        )

    def test_serialization_metric_incremented_on_new_version(self, dag_maker, session):
        """Writing a new DAG version (existing run) emits the metric once."""
        with dag_maker("metric_dag", bundle_name=self.TEST_BUNDLE_NAME) as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)
        dag_maker.create_dagrun(run_id="run1", logical_date=pendulum.datetime(2025, 1, 1))
        PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)

        with mock.patch(self.SERIALIZED_DAG_STATS) as mock_stats:
            assert SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is True

        assert session.scalar(select(func.count()).select_from(DagVersion)) == 2
        mock_stats.incr.assert_called_once_with(
            "dag.serialization.version_created",
            tags={"dag_id": "metric_dag", "bundle_name": self.TEST_BUNDLE_NAME},
        )

    @mock.patch("airflow._shared.observability.metrics.stats._export_legacy_names", True)
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_serialization_metric_exports_new_and_legacy_names(self, mock_get_backend, testing_dag_bundle):
        """Serializing a DAG emits both the tagged serialization metric and its legacy name."""
        mock_backend = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_backend
        dag = make_example_dags(example_dags_module).get("example_params_trigger_ui")

        assert SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=self.TEST_BUNDLE_NAME) is True

        mock_backend.incr.assert_has_calls(
            [
                mock.call(f"dag.serialization.version_created.{dag.dag_id}.{self.TEST_BUNDLE_NAME}"),
                mock.call(
                    "dag.serialization.version_created",
                    tags={"dag_id": dag.dag_id, "bundle_name": self.TEST_BUNDLE_NAME},
                ),
            ]
        )

    def test_read_dags(self):
        """DAGs can be read from database."""
        example_dags = self._write_example_dags()
        serialized_dags = SDM.read_all_dags()
        assert len(example_dags) == len(serialized_dags)
        for dag_id, dag in example_dags.items():
            serialized_dag = serialized_dags[dag_id]

            assert serialized_dag.dag_id == dag.dag_id
            assert set(serialized_dag.task_dict) == set(dag.task_dict)

    def test_read_all_dags_only_picks_the_latest_serdags(self, session):
        example_dags = self._write_example_dags()
        serialized_dags = SDM.read_all_dags()
        assert len(example_dags) == len(serialized_dags)

        dag = example_dags.get("example_params_trigger_ui")
        create_scheduler_dag(dag=dag).create_dagrun(
            run_id="test1",
            run_after=pendulum.datetime(2025, 1, 1, tz="UTC"),
            state=DagRunState.QUEUED,
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )

        dag.doc_md = "new doc string"
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing")
        serialized_dags2 = SDM.read_all_dags()
        sdags = session.scalars(select(SDM)).all()
        # assert only the latest SDM is returned
        assert len(sdags) != len(serialized_dags2)

    def test_order_of_dag_params_is_stable(self):
        """
        This asserts that we have logic in place which guarantees the order
        of the params is maintained - even if the backend (e.g. MySQL) mutates
        the serialized DAG JSON.
        """
        example_dags = make_example_dags(example_dags_module)
        example_params_trigger_ui = example_dags.get("example_params_trigger_ui")
        before = list(example_params_trigger_ui.params.keys())

        SDM.write_dag(LazyDeserializedDAG.from_dag(example_params_trigger_ui), bundle_name="testing")
        retrieved_dag = SDM.get_dag("example_params_trigger_ui")
        after = list(retrieved_dag.params.keys())

        assert before == after

    @pytest.mark.db_test
    def test_order_of_deps_is_consistent(self, session):
        """
        Previously the 'dag_dependencies' node in serialized dag was converted to list from set.
        This caused the order, and thus the hash value, to be unreliable, which could produce
        excessive dag parsing.
        """

        db.clear_db_assets()
        session.add_all([AssetModel(id=i, uri=f"test://asset{i}/", name=f"{i}") for i in range(1, 6)])
        session.add_all([AssetModel(id=i, uri=f"test://asset{i}/", name=f"{i}*") for i in (0, 6)])
        session.commit()

        first_dag_hash = None
        for _ in range(10):
            with DAG(
                dag_id="example",
                start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
                schedule=[
                    Asset(uri="test://asset1", name="1"),
                    Asset(uri="test://asset2", name="2"),
                    Asset(uri="test://asset3", name="3"),
                    Asset(uri="test://asset4", name="4"),
                    Asset(uri="test://asset5", name="5"),
                ],
            ) as dag6:
                BashOperator(
                    task_id="any",
                    outlets=[Asset(uri="test://asset0", name="0*"), Asset(uri="test://asset6", name="6*")],
                    bash_command="sleep 5",
                )
            deps_order = [x["label"] for x in DagSerialization.serialize_dag(dag6)["dag_dependencies"]]
            # in below assert, 0 and 6 both come at end because "source" is different for them and source
            # is the first field in DagDependency class
            assert deps_order == ["1", "2", "3", "4", "5", "0*", "6*"]

            # for good measure, let's check that the dag hash is consistent
            dag_json = json.dumps(DagSerialization.to_dict(dag6), sort_keys=True).encode("utf-8")
            this_dag_hash = md5(dag_json).hexdigest()

            # set first dag hash on first pass
            if first_dag_hash is None:
                first_dag_hash = this_dag_hash

            # dag hash should not change without change in structure (we're in a loop)
            assert this_dag_hash == first_dag_hash
        db.clear_db_assets()

    def test_example_dag_hashes_are_always_consistent(self, session):
        """
        This test asserts that the hashes of the example dags are always consistent.
        """

        def get_hash_set():
            example_dags = self._write_example_dags()
            ordered_example_dags = dict(sorted(example_dags.items()))
            hashes = set()
            dag_hash_map = {}
            for dag_id in ordered_example_dags.keys():
                smd = session.execute(select(SDM.dag_hash).where(SDM.dag_id == dag_id)).one()
                hashes.add(smd.dag_hash)
                dag_hash_map[dag_id] = smd.dag_hash
            # TODO: Remove this logging once the origin of flaky test is identified and fixed.
            # Log (dag_id, hash) pairs for debugging flaky test failures.
            for dag_id, dag_hash in sorted(dag_hash_map.items()):
                logger.info("(%s, %s)", dag_id, dag_hash)
            return hashes

        first_hashes = get_hash_set()
        # assert that the hashes are the same
        assert first_hashes == get_hash_set()

    def test_get_latest_serdag_versions(self, dag_maker, session):
        # first dag
        with dag_maker("dag1") as dag:
            EmptyOperator(task_id="task1")
        sync_dag_to_db(dag, session=session)
        dag_maker.create_dagrun()
        with dag_maker("dag1") as dag:
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")
        sync_dag_to_db(dag, session=session)
        dag_maker.create_dagrun(run_id="test2", logical_date=pendulum.datetime(2025, 1, 1))
        # second dag
        with dag_maker("dag2") as dag:
            EmptyOperator(task_id="task1")
        sync_dag_to_db(dag, session=session)
        dag_maker.create_dagrun(run_id="test3", logical_date=pendulum.datetime(2025, 1, 2))
        with dag_maker("dag2") as dag:
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")
        sync_dag_to_db(dag, session=session)

        # Total serdags should be 4
        assert session.scalar(select(func.count()).select_from(SDM)) == 4

        latest_versions = SDM.get_latest_serialized_dags(dag_ids=["dag1", "dag2"], session=session)
        assert len(latest_versions) == 2

    def _seed_two_versions(self, dag_maker, session, dag_id):
        """Create two serialized versions of ``dag_id`` (version 1 has task instances)."""
        with dag_maker(dag_id) as dag:
            EmptyOperator(task_id="task1")
        sync_dag_to_db(dag, session=session)
        dag_maker.create_dagrun()
        with dag_maker(dag_id) as dag:
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")
        sync_dag_to_db(dag, session=session)

    def test_get_latest_serialized_dags_returns_one_row_per_dag_under_created_at_tie(
        self, dag_maker, session
    ):
        """A created_at tie must not yield duplicate rows; the max version_number wins."""
        self._seed_two_versions(dag_maker, session, "tie_dag")
        # Force both serialized_dag rows to share a created_at (e.g. frozen clock / same second).
        session.execute(
            update(SDM).where(SDM.dag_id == "tie_dag").values(created_at=pendulum.datetime(2025, 1, 1))
        )
        session.commit()

        latest = SDM.get_latest_serialized_dags(dag_ids=["tie_dag"], session=session)

        assert len(latest) == 1
        assert latest[0].dag_version.version_number == 2

    def test_get_returns_latest_version_when_created_at_ordering_disagrees(self, dag_maker, session):
        """SDM.get (latest_item_select_object) must pick the max version_number, not max created_at."""
        self._seed_two_versions(dag_maker, session, "tie_dag2")
        v1 = DagVersion.get_version("tie_dag2", 1, session=session)
        v2 = DagVersion.get_version("tie_dag2", 2, session=session)
        # Invert created_at: version 1's serdag looks "newer" than version 2's.
        session.execute(
            update(SDM).where(SDM.dag_version_id == v1.id).values(created_at=pendulum.datetime(2025, 1, 2))
        )
        session.execute(
            update(SDM).where(SDM.dag_version_id == v2.id).values(created_at=pendulum.datetime(2025, 1, 1))
        )
        session.commit()

        assert SDM.get("tie_dag2", session=session).dag_version.version_number == 2

    def test_new_dag_versions_are_not_created_if_no_dagruns(self, dag_maker, session):
        with dag_maker("dag1") as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)
        assert session.scalar(select(func.count()).select_from(SDM)) == 1
        sdm1 = SDM.get(dag.dag_id, session=session)
        dag_hash = sdm1.dag_hash
        created_at = sdm1.created_at
        last_updated = sdm1.last_updated
        # new task
        PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="dag_maker")
        sdm2 = SDM.get(dag.dag_id, session=session)

        assert sdm2.dag_hash != dag_hash  # first recorded serdag
        assert sdm2.created_at == created_at
        assert sdm2.last_updated != last_updated
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1
        assert session.scalar(select(func.count()).select_from(SDM)) == 1

    def test_new_dag_versions_are_created_if_there_is_a_dagrun(self, dag_maker, session):
        with dag_maker("dag1") as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)
        dag_maker.create_dagrun(run_id="test3", logical_date=pendulum.datetime(2025, 1, 2))
        assert session.scalar(select(func.count()).select_from(SDM)) == 1
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1
        # new task
        PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="dag_maker")

        assert session.scalar(select(func.count()).select_from(DagVersion)) == 2
        assert session.scalar(select(func.count()).select_from(SDM)) == 2

    def test_example_dag_sorting_serialised_dag(self, session):
        """
        This test asserts if different dag ids -- simple or complex, can be sorted
        """
        example_dags = self._write_example_dags()

        for _, dag in example_dags.items():
            # flip the tags, the sorting function should sort it alphabetically
            if dag.tags:
                dag.tags = sorted(dag.tags, reverse=True)
            sorted_dag = SDM._sort_serialized_dag_dict(dag)
            assert sorted_dag == dag

    def test_get_dependencies(self, session):
        self._write_example_dags()
        dag_id = "consumes_asset_decorator"

        dependencies = SDM.get_dag_dependencies(session=session)
        assert dag_id in dependencies

        # Simulate deleting the DAG from file.
        session.execute(update(DagModel).where(DagModel.dag_id == dag_id).values(is_stale=True))
        dependencies = SDM.get_dag_dependencies(session=session)
        assert dag_id not in dependencies

    def test_get_dependencies_with_asset_ref(self, dag_maker, session):
        asset_name = "name"
        asset_uri = "test://assets/1"
        asset_id = 1

        db.clear_db_assets()
        session.add_all(
            [
                AssetModel(id=asset_id, uri=asset_uri, name=asset_name),
                AssetActive(uri=asset_uri, name=asset_name),
            ]
        )
        session.commit()
        with dag_maker(
            dag_id="test_get_dependencies_with_asset_ref_example",
            start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
            schedule=[Asset.ref(uri=asset_uri), Asset.ref(uri="test://no-such-asset/")],
        ) as dag:
            BashOperator(task_id="any", bash_command="sleep 5")
        sync_dag_to_db(dag, session=session)

        dependencies = SDM.get_dag_dependencies(session=session)
        assert dependencies == {
            "test_get_dependencies_with_asset_ref_example": [
                DagDependency(
                    source="asset",
                    target="test_get_dependencies_with_asset_ref_example",
                    label=asset_name,
                    dependency_type="asset",
                    dependency_id=f"{asset_id}",
                ),
                DagDependency(
                    source="asset-uri-ref",
                    target="test_get_dependencies_with_asset_ref_example",
                    label="test://no-such-asset/",
                    dependency_type="asset-uri-ref",
                    dependency_id="test://no-such-asset/",
                ),
            ]
        }

        db.clear_db_assets()

    def test_get_dependencies_with_asset_alias(self, dag_maker, session):
        db.clear_db_assets()

        asset_name = "name"
        asset_uri = "test://asset1"
        asset_id = 1

        asset_model = AssetModel(id=asset_id, uri=asset_uri, name=asset_name)
        aam1 = AssetAliasModel(name="alias_1")  # resolve to asset
        aam2 = AssetAliasModel(name="alias_2")  # resolve to nothing

        session.add_all([aam1, aam2, asset_model, AssetActive.for_asset(asset_model)])
        aam1.assets.append(asset_model)
        session.commit()

        with dag_maker(
            dag_id="test_get_dependencies_with_asset_alias",
            start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
            schedule=[AssetAlias(name="alias_1"), AssetAlias(name="alias_2")],
        ) as dag:
            BashOperator(task_id="any", bash_command="sleep 5")
        sync_dag_to_db(dag, session=session)

        dependencies = SDM.get_dag_dependencies(session=session)
        assert dependencies == {
            "test_get_dependencies_with_asset_alias": [
                DagDependency(
                    source="asset",
                    target="asset-alias:alias_1",
                    label="name",
                    dependency_type="asset",
                    dependency_id="1",
                ),
                DagDependency(
                    source="asset:1",
                    target="test_get_dependencies_with_asset_alias",
                    label="alias_1",
                    dependency_type="asset-alias",
                    dependency_id="alias_1",
                ),
                DagDependency(
                    source="asset-alias",
                    target="test_get_dependencies_with_asset_alias",
                    label="alias_2",
                    dependency_type="asset-alias",
                    dependency_id="alias_2",
                ),
            ]
        }

        db.clear_db_assets()

    @pytest.mark.parametrize(
        ("provide_interval", "new_task", "should_write"),
        [
            (True, True, False),
            (True, False, False),
            (False, True, True),
            (False, False, False),
        ],
    )
    def test_min_update_interval_is_respected(self, provide_interval, new_task, should_write, dag_maker):
        min_update_interval = 10 if provide_interval else 0
        with dag_maker("dag1") as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)

        if new_task:
            PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="dag_maker",
            min_update_interval=min_update_interval,
        )
        assert did_write is should_write

    @pytest.mark.parametrize(
        ("new_bundle_version", "should_write"),
        [
            pytest.param("v2", True, id="bundle-version-changed"),
            pytest.param("v1", False, id="bundle-version-unchanged"),
        ],
    )
    def test_min_update_interval_applies_only_within_bundle_version(
        self, new_bundle_version, should_write, dag_maker, session
    ):
        with dag_maker("dag1", bundle_version="v1") as dag:
            EmptyOperator(task_id="task1")
        EmptyOperator(task_id="task2", dag=dag)

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="dag_maker",
            bundle_version=new_bundle_version,
            min_update_interval=10,
            session=session,
        )

        assert did_write is should_write
        assert ("task2" in SDM.get_dag("dag1", session=session).task_ids) is should_write
        assert DagVersion.get_latest_version("dag1", session=session).bundle_version == new_bundle_version

    def test_prefetch_dag_write_metadata_multiple_dags(self, dag_maker, session):
        """Test that _prefetch_dag_write_metadata returns correct metadata for multiple DAGs."""
        with dag_maker("prefetch_multi_dag1"):
            EmptyOperator(task_id="task1")
        with dag_maker("prefetch_multi_dag2"):
            EmptyOperator(task_id="task1")

        result = SDM._prefetch_dag_write_metadata(
            ["prefetch_multi_dag1", "prefetch_multi_dag2"], session=session
        )

        assert len(result) == 2
        for dag_id in ("prefetch_multi_dag1", "prefetch_multi_dag2"):
            metadata = result[dag_id]
            assert metadata.last_updated is not None
            assert metadata.dag_hash is not None
            assert metadata.dag_version is not None
            assert metadata.dag_version.dag_id == dag_id

    def test_prefetch_dag_write_metadata_returns_latest_version(self, dag_maker, session):
        """Test that _prefetch_dag_write_metadata returns the latest DagVersion."""
        with dag_maker("prefetch_version_dag") as dag:
            PythonOperator(task_id="task1", python_callable=lambda: None)
        # Create a dagrun so that writing a changed DAG creates a new version
        dag_maker.create_dagrun(run_id="run1", logical_date=pendulum.datetime(2025, 1, 1))

        # Modify the DAG (add a task) and write again to create version 2
        PythonOperator(task_id="task2", python_callable=lambda: None, dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="dag_maker")

        assert (
            session.scalar(
                select(func.count()).select_from(DagVersion).where(DagVersion.dag_id == dag.dag_id)
            )
            == 2
        )

        result = SDM._prefetch_dag_write_metadata([dag.dag_id], session=session)
        metadata = result[dag.dag_id]
        assert metadata.dag_version is not None
        assert metadata.dag_version.version_number == 2

    def test_new_dag_version_created_when_bundle_name_changes_and_hash_unchanged(self, dag_maker, session):
        """Test that new dag_version is created if bundle_name changes but DAG is unchanged."""
        # Create and write initial DAG
        initial_bundle = "bundleA"
        with dag_maker("test_dag_update_bundle", bundle_name=initial_bundle) as dag:
            EmptyOperator(task_id="task1")

        # Create TIs
        dag_maker.create_dagrun(run_id="test_run")

        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1

        # Write the same DAG (no changes, so hash is the same) with a new bundle_name
        new_bundle = "bundleB"
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=new_bundle)

        # There should now be two versions of the DAG
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 2

    def test_bundle_version_refreshed_in_place_when_hash_unchanged_and_unreferenced(self, dag_maker, session):
        """When no task instance or Dag run references the latest Dag version,
        ``write_dag`` refreshes its bundle metadata in place instead of creating a new version.
        """
        with dag_maker("test_dag_bundle_version_refresh_unreferenced", bundle_name="bundleA") as dag:
            EmptyOperator(task_id="task1")

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            version_data={"manifest": "A"},
            dag_source_code=DagSourceCode(source_code="# commit A", language="python"),
            session=session,
        )
        assert did_write is True
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1
        latest = DagVersion.get_latest_version(dag.dag_id, session=session)
        assert latest.bundle_version == "commit_A"
        assert latest.version_data == {"manifest": "A"}

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_B",
            version_data={"manifest": "B"},
            dag_source_code=DagSourceCode(source_code="# commit B", language="python"),
            session=session,
        )

        assert did_write is True
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1
        assert session.scalar(select(func.count()).select_from(SDM).where(SDM.dag_id == dag.dag_id)) == 1
        assert (
            session.scalar(
                select(func.count()).select_from(DagCode).where(DagCode.dag_version_id == latest.id)
            )
            == 1
        )
        latest = DagVersion.get_latest_version(dag.dag_id, session=session)
        assert latest.bundle_version == "commit_B"
        assert latest.version_data == {"manifest": "B"}
        code = session.scalar(select(DagCode).where(DagCode.dag_version_id == latest.id))
        assert code is not None
        assert code.source_code == "# commit B"

    def test_new_dag_version_created_when_bundle_version_changes_with_task_instances(
        self, dag_maker, session
    ):
        """A bundle metadata change on a Dag version referenced by task instances must create
        a new Dag version so the referenced version keeps its bundle pointer and source code.
        """
        with dag_maker(
            "test_dag_bundle_version_preserved_with_tis",
            bundle_name="bundleA",
            bundle_version="commit_A",
        ) as dag:
            EmptyOperator(task_id="task1")

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            version_data={"manifest": "A"},
            dag_source_code=DagSourceCode(source_code="# commit A", language="python"),
            session=session,
        )
        assert did_write is True
        dr = dag_maker.create_dagrun(run_id="run_on_commit_a")
        # Clear created_dag_version_id so this test uniquely exercises the TaskInstance check.
        dr.created_dag_version_id = None
        session.flush()
        v1_before = DagVersion.get_latest_version(dag.dag_id, session=session)
        assert v1_before is not None
        assert (
            session.scalar(
                select(func.count())
                .select_from(TaskInstance)
                .where(TaskInstance.dag_version_id == v1_before.id)
            )
            == 1
        )

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_B",
            version_data={"manifest": "B"},
            dag_source_code=DagSourceCode(source_code="# commit B", language="python"),
            session=session,
        )
        session.flush()

        assert did_write is True
        versions = session.scalars(
            select(DagVersion).where(DagVersion.dag_id == dag.dag_id).order_by(DagVersion.version_number)
        ).all()
        assert len(versions) == 2
        v1, v2 = versions
        assert v1.bundle_version == "commit_A"
        assert v1.version_data == {"manifest": "A"}
        assert v2.bundle_version == "commit_B"
        assert v2.version_data == {"manifest": "B"}
        code_v1 = session.scalar(select(DagCode).where(DagCode.dag_version_id == v1.id))
        code_v2 = session.scalar(select(DagCode).where(DagCode.dag_version_id == v2.id))
        assert code_v1 is not None
        assert code_v2 is not None
        assert code_v1.source_code == "# commit A"
        assert code_v2.source_code == "# commit B"

    def test_new_dag_version_created_when_bundle_version_changes_with_dag_run_only(self, dag_maker, session):
        """A Dag version referenced only by a Dag run (with zero task instances) must not be
        overwritten in place when bundle metadata changes.
        """
        with dag_maker(
            "test_dag_bundle_version_preserved_with_dagrun_only",
            bundle_name="bundleA",
            bundle_version="commit_A",
        ) as dag:
            pass

        SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            version_data={"manifest": "A"},
            session=session,
        )
        dr = dag_maker.create_dagrun(run_id="empty_dag_run")
        session.flush()
        v1 = DagVersion.get_latest_version(dag.dag_id, session=session)
        assert v1 is not None
        assert dr.created_dag_version_id == v1.id
        assert (
            session.scalar(
                select(func.count()).select_from(TaskInstance).where(TaskInstance.dag_id == dag.dag_id)
            )
            == 0
        )

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_B",
            version_data={"manifest": "B"},
            session=session,
        )
        session.flush()

        assert did_write is True
        versions = session.scalars(
            select(DagVersion).where(DagVersion.dag_id == dag.dag_id).order_by(DagVersion.version_number)
        ).all()
        assert len(versions) == 2
        assert versions[0].bundle_version == "commit_A"
        assert versions[0].version_data == {"manifest": "A"}
        assert versions[1].bundle_version == "commit_B"
        assert versions[1].version_data == {"manifest": "B"}

    def test_new_dag_version_created_when_only_version_data_changes_on_referenced_version(
        self, dag_maker, session
    ):
        """A ``version_data`` change on a referenced Dag version must preserve the original manifest."""
        with dag_maker(
            "test_dag_version_data_preserved_when_referenced",
            bundle_name="bundleA",
            bundle_version="commit_A",
        ) as dag:
            EmptyOperator(task_id="task1")

        SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            version_data={"manifest": "A"},
            session=session,
        )
        dag_maker.create_dagrun(run_id="run_on_manifest_a")
        session.flush()

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            version_data={"manifest": "B"},
            session=session,
        )
        session.flush()

        assert did_write is True
        versions = session.scalars(
            select(DagVersion).where(DagVersion.dag_id == dag.dag_id).order_by(DagVersion.version_number)
        ).all()
        assert len(versions) == 2
        assert versions[0].bundle_version == "commit_A"
        assert versions[0].version_data == {"manifest": "A"}
        assert versions[1].bundle_version == "commit_A"
        assert versions[1].version_data == {"manifest": "B"}

    def test_new_dag_version_with_deadline_creates_new_alert_on_bundle_change(
        self, testing_dag_bundle, session
    ):
        """Falling through on a bundle change with reused deadlines must mint a fresh alert UUID."""
        dag_id = "test_deadline_new_version_on_bundle_change"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, bundle_name="testing", bundle_version="commit_A", session=session)
        scheduler_dag.create_dagrun(
            run_id="run_with_deadline",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()

        v1 = DagVersion.get_latest_version(dag_id, session=session)
        assert v1 is not None
        orig_serdag = session.scalar(select(SDM).where(SDM.dag_version_id == v1.id))
        orig_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert orig_alert is not None

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="testing",
            bundle_version="commit_B",
            session=session,
        )
        session.commit()

        assert did_write is True
        session.expunge_all()
        versions = session.scalars(
            select(DagVersion).where(DagVersion.dag_id == dag_id).order_by(DagVersion.version_number)
        ).all()
        assert len(versions) == 2
        assert versions[0].bundle_version == "commit_A"
        assert versions[1].bundle_version == "commit_B"
        new_serdag = session.scalar(select(SDM).where(SDM.dag_version_id == versions[1].id))
        assert new_serdag is not None
        new_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == new_serdag.id))
        assert new_alert is not None
        assert new_alert.id != orig_alert.id
        assert new_serdag.data["dag"]["deadline"] == [str(new_alert.id)]
        assert new_serdag.dag_hash == SDM.hash(new_serdag.data)
        assert session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id)) is not None

    def test_write_dag_unchanged_with_same_bundle_version_skips_write(self, dag_maker, session):
        """A re-parse with identical content and identical bundle metadata is a no-op."""
        with dag_maker("test_dag_unchanged_noop", bundle_name="bundleA", bundle_version="commit_A") as dag:
            EmptyOperator(task_id="task1")
        dag_maker.create_dagrun(run_id="test_run")

        did_write = SDM.write_dag(
            LazyDeserializedDAG.from_dag(dag),
            bundle_name="bundleA",
            bundle_version="commit_A",
            session=session,
        )

        assert did_write is False
        assert session.scalar(select(func.count()).select_from(DagVersion)) == 1

    def test_hash_method_removes_fileloc_and_remains_consistent(self):
        """Test that the hash method removes fileloc before hashing."""
        test_data = {
            "__version": 1,
            "dag": {
                "fileloc": "/path/to/dag.py",
                "dag_id": "test_dag",
                "tasks": {
                    "task1": {"task_id": "task1"},
                },
            },
        }

        hash_with_fileloc = SDM.hash(test_data)

        # Modify only the top-level dag.fileloc path (simulating file location changes)
        test_data["dag"]["fileloc"] = "/different/path/to/dag.py"

        # Get hash with different top-level fileloc (should be the same)
        hash_with_different_fileloc = SDM.hash(test_data)

        # Hashes should be identical since top-level dag.fileloc is removed before hashing
        assert hash_with_fileloc == hash_with_different_fileloc

        # Verify that the original data still has fileloc (method shouldn't modify original)
        assert "fileloc" in test_data["dag"]
        assert test_data["dag"]["fileloc"] == "/different/path/to/dag.py"

    def test_hash_method_removes_bundle_name_and_remains_consistent(self):
        """Test that the hash method removes bundle_name before hashing."""
        test_data = {
            "__version": 1,
            "dag": {
                "bundle_name": "bundle_a",
                "dag_id": "test_dag",
                "tasks": {
                    "task1": {"task_id": "task1"},
                },
            },
        }

        hash_with_bundle_name = SDM.hash(test_data)

        test_data["dag"]["bundle_name"] = "bundle_b"

        hash_with_different_bundle_name = SDM.hash(test_data)

        assert hash_with_bundle_name == hash_with_different_bundle_name

        # Verify original data is not mutated by hash()
        assert test_data["dag"]["bundle_name"] == "bundle_b"

    def test_hash_method_consistent_with_dict_ordering_in_template_fields(self, dag_maker):
        from airflow.sdk.bases.operator import BaseOperator

        class MyCustomOp(BaseOperator):
            template_fields = ("env_vars",)

            def __init__(self, *, task_id: str, **kwargs):
                super().__init__(task_id=task_id, **kwargs)
                self.env_vars = {"KEY1": "value1", "KEY2": "value2", "KEY3": "value3"}

        # Create first DAG with env_vars in one order
        with dag_maker("test_dag") as dag1:
            MyCustomOp(task_id="task1")

        serialized_dag_1 = DagSerialization.to_dict(dag1)

        # Create second DAG with env_vars in different order
        with dag_maker("test_dag") as dag2:
            task = MyCustomOp(task_id="task1")
            # Recreate dict with different insertion order
            task.env_vars = {"KEY3": "value3", "KEY1": "value1", "KEY2": "value2"}

        serialized_dag_2 = DagSerialization.to_dict(dag2)

        # Verify that the original env_vars have different ordering
        env_vars_1 = None
        env_vars_2 = None
        for task in serialized_dag_1["dag"]["tasks"]:
            if task["__var"]["task_id"] == "task1":
                env_vars_1 = task["__var"].get("env_vars")
        for task in serialized_dag_2["dag"]["tasks"]:
            if task["__var"]["task_id"] == "task1":
                env_vars_2 = task["__var"].get("env_vars")

        assert env_vars_1 is not None, "serialized_dag_1 should have env_vars"
        assert env_vars_2 is not None, "serialized_dag_2 should have env_vars"
        # The serialized env_vars should be sorted dicts (or strings if truncated)
        # If they're dicts, verify they're sorted; if strings, they should be equal due to sorting
        if isinstance(env_vars_1, dict) and isinstance(env_vars_2, dict):
            # Both should be sorted dictionaries with same content
            assert list(env_vars_1.keys()) == sorted(env_vars_1.keys())
            assert list(env_vars_2.keys()) == sorted(env_vars_2.keys())
            assert env_vars_1 == env_vars_2, "Sorted dicts should be equal regardless of original order"
        elif isinstance(env_vars_1, str) and isinstance(env_vars_2, str):
            # If truncated to strings, they should be equal due to sorting
            assert env_vars_1 == env_vars_2, "String representations should be equal due to sorting"

        hash_1 = SDM.hash(serialized_dag_1)
        hash_2 = SDM.hash(serialized_dag_2)

        # Hashes should be identical
        assert hash_1 == hash_2, "Hashes should be identical when dicts are sorted consistently"

    def test_dynamic_dag_update_preserves_null_check(self, dag_maker, session):
        """
        Test that dynamic DAG update gracefully handles case where SerializedDagModel doesn't exist.
        This preserves the null-check fix from PR #56422 and tests the direct UPDATE path.
        """
        with dag_maker(dag_id="test_missing_serdag", serialized=True, session=session):
            EmptyOperator(task_id="task1")

        # Write the DAG first
        lazy_dag = LazyDeserializedDAG.from_dag(dag_maker.dag)
        SDM.write_dag(
            dag=lazy_dag,
            bundle_name="test_bundle",
            bundle_version=None,
            session=session,
        )
        session.commit()

        # Get the dag_version
        dag_version = session.scalar(
            select(DagVersion).where(DagVersion.dag_id == "test_missing_serdag").limit(1)
        )
        assert dag_version is not None

        # Manually delete SerializedDagModel (simulates edge case)
        session.execute(delete(SDM).where(SDM.dag_id == "test_missing_serdag"))
        session.commit()

        # Verify no SerializedDagModel exists
        assert SDM.get("test_missing_serdag", session=session) is None

        # Try to update - should return False gracefully (not crash)
        result = SDM.write_dag(
            dag=lazy_dag,
            bundle_name="test_bundle",
            bundle_version=None,
            min_update_interval=None,
            session=session,
        )

        assert result is False  # Should return False when SerializedDagModel is missing

    def test_dynamic_dag_update_success(self, dag_maker, session):
        """
        Test that dynamic DAG update successfully updates the serialized DAG hash
        when no task instances exist.
        """
        with dag_maker(dag_id="test_dynamic_success", session=session) as dag:
            EmptyOperator(task_id="task1")

        # Write the DAG first
        lazy_dag = LazyDeserializedDAG.from_dag(dag)
        result1 = SDM.write_dag(
            dag=lazy_dag,
            bundle_name="test_bundle",
            bundle_version=None,
            session=session,
        )
        session.commit()

        assert result1 is True
        initial_sdag = SDM.get("test_dynamic_success", session=session)
        assert initial_sdag is not None
        initial_hash = initial_sdag.dag_hash

        # Modify the DAG (add a task)
        EmptyOperator(task_id="task2", dag=dag)
        lazy_dag_updated = LazyDeserializedDAG.from_dag(dag)

        # Write again - should use UPDATE path (no task instances yet)
        result2 = SDM.write_dag(
            dag=lazy_dag_updated,
            bundle_name="test_bundle",
            bundle_version=None,
            session=session,
        )
        session.commit()

        # Verify update succeeded
        assert result2 is True
        updated_sdag = SDM.get("test_dynamic_success", session=session)
        assert updated_sdag.dag_hash != initial_hash  # Hash should change
        assert len(updated_sdag.dag.task_dict) == 2  # Should have 2 tasks now

    def test_write_dag_atomicity_on_dagcode_failure(self, dag_maker, session):
        """
        Test that SerializedDagModel.write_dag maintains atomicity.

        If DagCode.write_code fails, the entire transaction should rollback,
        including the DagVersion. This test verifies that DagVersion is not
        committed separately, which would leave orphaned records.

        This test would fail if DagVersion.write_dag() was used (which commits
        immediately), because the DagVersion would be persisted even though
        the rest of the transaction failed.
        """
        from airflow.models.dagcode import DagCode

        with dag_maker("test_atomicity_dag"):
            EmptyOperator(task_id="task1")

        dag = dag_maker.dag
        initial_version_count = session.scalar(
            select(func.count()).select_from(DagVersion).where(DagVersion.dag_id == dag.dag_id)
        )
        assert initial_version_count == 1, "Should have one DagVersion after initial write"
        dag_maker.create_dagrun()  # ensure the second dag version is created

        EmptyOperator(task_id="task2", dag=dag)
        modified_lazy_dag = LazyDeserializedDAG.from_dag(dag)

        # Mock DagCode.write_code to raise an exception
        with mock.patch.object(
            DagCode, "write_code", side_effect=RuntimeError("Simulated DagCode.write_code failure")
        ):
            with pytest.raises(RuntimeError, match="Simulated DagCode.write_code failure"):
                SDM.write_dag(
                    dag=modified_lazy_dag,
                    bundle_name="testing",
                    bundle_version=None,
                    session=session,
                )
            session.rollback()

            # Verify that no new DagVersion was committed
            # Use a fresh session to ensure we're reading from committed data
            with create_session() as fresh_session:
                final_version_count = fresh_session.scalar(
                    select(func.count()).select_from(DagVersion).where(DagVersion.dag_id == dag.dag_id)
                )
                assert final_version_count == initial_version_count, (
                    "DagVersion should not be committed when DagCode.write_code fails"
                )

                sdag = SDM.get(dag.dag_id, session=fresh_session)
                assert sdag is not None, "Original SerializedDagModel should still exist"
                assert len(sdag.dag.task_dict) == 1, (
                    "SerializedDagModel should not be updated when write fails"
                )

    def test_deadline_interval_change_triggers_new_serdag(self, testing_dag_bundle, session):
        dag_id = "test_interval_change"

        # Create a new Dag with a deadline and create a dagrun as a baseline.
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, session=session)
        scheduler_dag.create_dagrun(
            run_id="test1",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()
        orig_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))

        # Modify the Dag's deadline interval.
        dag.deadline = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=10),
            callback=AsyncCallback(empty_callback_for_deadline),
        )

        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        new_serdag_count = session.scalar(select(func.count()).select_from(SDM).where(SDM.dag_id == dag_id))
        new_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        new_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == new_serdag.id))

        # There should be a second serdag with a new hash and the new interval.
        assert new_serdag_count == 2
        assert new_serdag.dag_hash != orig_serdag.dag_hash
        assert new_alert.interval["__data__"] == 600.0

    def test_deadline_name_change_updates_db_and_returns_true(self, testing_dag_bundle, session):
        """Name-only deadline change: UUID reused, DB row updated, write_dag returns True."""
        dag_id = "test_deadline_name_change"

        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
                name="original name",
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, session=session)
        scheduler_dag.create_dagrun(
            run_id="test1",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()

        orig_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        orig_hash = orig_serdag.dag_hash
        orig_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        orig_uuid = orig_alert.id

        # Change only the name — reference, interval, and callback are identical.
        dag.deadline = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=5),
            callback=AsyncCallback(empty_callback_for_deadline),
            name="updated name",
        )

        did_write = SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        # write_dag must report True because a DB write (name UPDATE) did occur.
        assert did_write is True

        serdag_count = session.scalar(select(func.count()).select_from(SDM).where(SDM.dag_id == dag_id))
        latest_serdag = session.scalar(
            select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc())
        )
        updated_alert = session.scalar(select(DAM).where(DAM.id == orig_uuid))

        # No new SerializedDagModel row — UUID was reused so the hash is unchanged.
        assert serdag_count == 1
        assert latest_serdag.dag_hash == orig_hash

        # The DeadlineAlert row must still use the same UUID.
        assert updated_alert is not None
        assert updated_alert.id == orig_uuid

        # The name must have been updated in the DB.
        assert updated_alert.name == "updated name"

    def test_non_deadline_edit_creates_deadline_alert_for_new_serdag(self, testing_dag_bundle, session):
        """Non-deadline Dag edit must create deadline_alert rows for the new serialized_dag row."""
        dag_id = "test_deadline_orphan"

        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, session=session)

        # Create a dagrun so the existing dag_version has task instances,
        # forcing write_dag into the INSERT branch (new serialized_dag row).
        scheduler_dag.create_dagrun(
            run_id="test1",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()

        orig_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        orig_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert orig_alert is not None

        # Add a second task (non-deadline change) — deadline definition is untouched.
        EmptyOperator(task_id="task2", dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        new_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        assert new_serdag.id != orig_serdag.id, "A new serialized_dag row should have been created"

        new_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == new_serdag.id))
        assert new_alert is not None, (
            f"serialized_dag {new_serdag.id} has deadline UUIDs in JSON but no deadline_alert row links to it"
        )

        # The old alert should still be intact for the old serialized_dag.
        old_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert old_alert is not None

    def test_write_dag_hashes_the_dag_once_when_inserting(self, testing_dag_bundle, session):
        """The hash computed for change detection is reused for the new row rather than recomputed."""
        dag_id = "test_hash_once_insert"
        dag = DAG(dag_id=dag_id)
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, session=session)

        # Task instances on the current version force write_dag to insert a new row.
        scheduler_dag.create_dagrun(
            run_id="test1",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()

        EmptyOperator(task_id="task2", dag=dag)
        with mock.patch.object(SDM, "hash", wraps=SDM.hash) as hash_spy:
            SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        assert hash_spy.call_count == 1
        assert session.scalar(select(func.count()).where(SDM.dag_id == dag_id)) == 2
        # Expunge so ``data`` is read back from the row rather than the cache ``__init__`` populated.
        session.expunge_all()
        serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        assert serdag.dag_hash == SDM.hash(serdag.data)

    def test_write_dag_hashes_the_dag_once_when_updating_in_place(self, testing_dag_bundle, session):
        """The in-place UPDATE branch reuses the hash too."""
        dag_id = "test_hash_once_update"
        dag = DAG(dag_id=dag_id)
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()
        original_hash = session.scalar(select(SDM.dag_hash).where(SDM.dag_id == dag_id))

        # No task instances exist for the current version, so a changed Dag updates the row in place.
        EmptyOperator(task_id="task2", dag=dag)
        with mock.patch.object(SDM, "hash", wraps=SDM.hash) as hash_spy:
            SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        assert hash_spy.call_count == 1
        assert session.scalar(select(func.count()).where(SDM.dag_id == dag_id)) == 1
        # Expunge so ``data`` is read back from the row rather than the cache ``__init__`` populated.
        session.expunge_all()
        serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        # Without this the test would also pass if write_dag had done nothing at all: one hash is
        # computed for change detection either way and an unwritten row is trivially consistent.
        assert serdag.dag_hash != original_hash
        assert serdag.dag_hash == SDM.hash(serdag.data)

    def test_deadline_uuid_regeneration_keeps_hash_consistent(self, testing_dag_bundle, session):
        """Regenerated deadline UUIDs rewrite dag.data, so the stored hash must describe the rewrite."""
        dag_id = "test_hash_deadline_regenerated"

        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        scheduler_dag = sync_dag_to_db(dag, session=session)

        # Task instances on the current version force write_dag down the INSERT branch, where the
        # reused deadline UUIDs are regenerated after the change-detection hash was computed.
        scheduler_dag.create_dagrun(
            run_id="test1",
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
            triggered_by=DagRunTriggeredByType.TEST,
            run_type=DagRunType.MANUAL,
        )
        session.commit()

        session.expunge_all()
        original = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        original_deadlines = list(original.data["dag"]["deadline"])

        # Non-deadline edit, so the deadline definitions still match and their UUIDs are reused.
        EmptyOperator(task_id="task2", dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        # Expunge so ``data`` is read back from the row rather than the cache ``__init__`` populated.
        session.expunge_all()
        serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc()))
        # Proves the reuse branch actually ran: it swaps the reused UUIDs for fresh ones after the
        # change-detection hash was taken. Without this the hash assertion holds vacuously when
        # write_dag does nothing.
        assert serdag.data["dag"]["deadline"] != original_deadlines
        assert serdag.dag_hash == SDM.hash(serdag.data)

    def test_non_deadline_edit_preserves_alert_in_update_branch(self, testing_dag_bundle, session):
        """UPDATE branch (no task instances): existing deadline_alert stays linked after non-deadline edit."""
        dag_id = "test_deadline_update_branch"

        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        # No dagrun created — dag_version has no task instances, so write_dag
        # takes the UPDATE branch (in-place update of the existing serialized_dag row).
        orig_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        orig_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert orig_alert is not None

        EmptyOperator(task_id="task2", dag=dag)
        SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        # Same row was updated in place — only one serialized_dag should exist.
        serdag_count = session.scalar(select(func.count()).select_from(SDM).where(SDM.dag_id == dag_id))
        assert serdag_count == 1

        updated_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == updated_serdag.id))
        assert alert is not None, "deadline_alert must still be linked after UPDATE-branch re-serialization"

    def test_deadline_reuse_skips_write_when_hash_matches(self, testing_dag_bundle, session):
        """When nothing changed, write_dag short-circuits and existing alerts remain valid."""
        dag_id = "test_deadline_noop"

        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        orig_serdag = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        orig_alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert orig_alert is not None

        # Re-serialize the exact same Dag — nothing changed.
        did_write = SDM.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session)
        session.commit()

        assert did_write is False

        alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == orig_serdag.id))
        assert alert is not None
        assert alert.id == orig_alert.id

    def test_write_dag_with_deadline_passes_schema_validation(self, testing_dag_bundle, session):
        """The persisted serialized Dag for a deadline-bearing Dag must satisfy the JSON schema.

        write_dag stores ``data["dag"]["deadline"]`` as a list of UUID strings referencing
        deadline_alert rows, so the schema has to accept that persisted form and not only the
        list-of-dicts form produced before the dict->UUID rewrite.
        """
        dag_id = "test_deadline_schema_valid"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        result = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        persisted_deadline = result.data["dag"]["deadline"]
        assert isinstance(persisted_deadline, list)
        assert persisted_deadline
        assert all(isinstance(ref, str) for ref in persisted_deadline)

        # Must not raise: the stored UUID-reference form has to satisfy the serialized Dag schema.
        DagSerialization.validate_schema(result.data)

    def test_write_dag_persists_evaluation_timing(self, testing_dag_bundle, session):
        """The stored alert must record when the reference is anchored, not just its class name."""
        dag_id = "test_deadline_evaluation_timing"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        serialized_dag = session.scalar(select(SDM).where(SDM.dag_id == dag_id))
        alert = session.scalar(select(DAM).where(DAM.serialized_dag_id == serialized_dag.id))
        assert alert.reference[EVALUATION_TIMING_FIELD] == DAGRUN_QUEUED_TIMING

    def test_write_dag_refreshes_alert_predating_a_serialized_reference_field(
        self, testing_dag_bundle, session
    ):
        """An alert stored before a reference field existed keeps its row and gains the field."""
        dag_id = "test_deadline_reference_field_added"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        def _count_versions() -> int:
            return session.scalar(
                select(func.count()).select_from(DagVersion).where(DagVersion.dag_id == dag_id)
            )

        alert = session.scalar(select(DAM))
        alert_id = alert.id
        versions_before = _count_versions()

        # Mimic a row written by a version that did not serialize the evaluation timing yet.
        alert.reference = {k: v for k, v in alert.reference.items() if k != EVALUATION_TIMING_FIELD}
        session.commit()

        sync_dag_to_db(dag, session=session)
        session.commit()

        alerts = session.scalars(select(DAM)).all()
        assert [stored.id for stored in alerts] == [alert_id]
        assert alerts[0].reference[EVALUATION_TIMING_FIELD] == DAGRUN_QUEUED_TIMING
        assert _count_versions() == versions_before

    def test_write_dag_does_not_mutate_caller_deadline_data(self, testing_dag_bundle, session):
        """write_dag must not rewrite the caller's LazyDeserializedDAG deadline in place.

        The dict->UUID replacement in ``_generate_deadline_uuids`` has to happen on a copy so a
        LazyDeserializedDAG the caller still references keeps its original list-of-dicts deadline.
        """
        dag_id = "test_deadline_no_mutation"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)
        sync_dag_to_db(dag, session=session)
        session.commit()

        # Change the interval so write_dag regenerates UUIDs (the dict->UUID rewrite path)
        # rather than reusing the existing ones.
        dag.deadline = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=10),
            callback=AsyncCallback(empty_callback_for_deadline),
        )
        lazy_dag = LazyDeserializedDAG.from_dag(dag)
        original_deadline = copy.deepcopy(lazy_dag.data["dag"]["deadline"])
        assert original_deadline
        assert all(isinstance(item, dict) for item in original_deadline)

        SDM.write_dag(lazy_dag, bundle_name="testing", session=session)
        session.commit()

        assert lazy_dag.data["dag"]["deadline"] == original_deadline

    def test_sync_dag_to_db_returns_db_normalized_deadline_ids(self, testing_dag_bundle, session):
        """sync_dag_to_db must return a SerializedDAG with the DB-normalized deadline UUIDs. Verify that the UUIDs returned by sync_dag_to_db match the persisted deadline_alert rows in the DB."""
        dag_id = "test_sync_dag_to_db_deadline_ids"
        dag = DAG(
            dag_id=dag_id,
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        EmptyOperator(task_id="task1", dag=dag)

        scheduler_dag = sync_dag_to_db(dag, session=session)
        session.commit()

        latest_serdag = session.scalar(
            select(SDM).where(SDM.dag_id == dag_id).order_by(SDM.created_at.desc())
        )
        assert latest_serdag is not None

        persisted_alerts = session.scalars(select(DAM).where(DAM.serialized_dag_id == latest_serdag.id)).all()

        persisted_uuids = {str(alert.id) for alert in persisted_alerts}
        returned_uuids = scheduler_dag.deadline or []

        assert returned_uuids
        assert all(isinstance(ref, str) for ref in returned_uuids)
        assert len(returned_uuids) == len(set(returned_uuids))
        assert set(returned_uuids) == persisted_uuids
