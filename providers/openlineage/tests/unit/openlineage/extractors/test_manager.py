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

import dataclasses
import functools
import tempfile
from typing import TYPE_CHECKING, Any
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from openlineage.client.event_v2 import Dataset as OpenLineageDataset
from openlineage.client.facet_v2 import (
    documentation_dataset,
    ownership_dataset,
    schema_dataset,
)

from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.providers.common.compat.lineage.entities import Column, File, Table, User
from airflow.providers.common.compat.sdk import BaseOperator, Context, ObjectStoragePath
from airflow.providers.common.sql.hooks.lineage import SqlJobHookLineageExtra
from airflow.providers.openlineage.extractors import OperatorLineage
from airflow.providers.openlineage.extractors.manager import (
    ExtractorManager,
    _is_hook_lineage_collector_created,
)
from airflow.providers.openlineage.utils.emission_policy import DatasetFilter, EmissionPolicy, Rule
from airflow.providers.openlineage.utils.utils import Asset, AssetAlias, OutletPartitionKeys
from airflow.utils.state import State, TaskInstanceState

from tests_common.test_utils.compat import DateTimeSensor, PythonOperator
from tests_common.test_utils.markers import skip_if_force_lowest_dependencies_marker, skip_if_not_installed
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_5_PLUS

if TYPE_CHECKING:
    try:
        from airflow.sdk.api.datamodels._generated import AssetEventDagRunReference, TIRunContext
    except ImportError:
        AssetEventDagRunReference = TIRunContext = Any  # type: ignore[misc, assignment]

_SQL_FN_PATH = "airflow.providers.openlineage.utils.sql_hook_lineage.emit_lineage_from_sql_extras"


@pytest.fixture
def hook_lineage_collector():
    from airflow.providers.common.compat.sdk import HookLineageCollector

    from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS

    hlc = HookLineageCollector()
    patch_target = "airflow.lineage.hook.get_hook_lineage_collector"
    if AIRFLOW_V_3_2_PLUS:
        patch_target = "airflow.sdk.lineage.get_hook_lineage_collector"
    if AIRFLOW_V_3_0_PLUS:
        with patch(patch_target, return_value=hlc):
            from airflow.providers.common.compat.lineage.hook import get_hook_lineage_collector

            yield get_hook_lineage_collector()
    else:
        from airflow.lineage import hook
        from airflow.providers.common.compat.lineage.hook import get_hook_lineage_collector

        hook._hook_lineage_collector = hlc

        yield get_hook_lineage_collector()

        hook._hook_lineage_collector = None


@pytest.mark.parametrize(
    ("uri", "dataset"),
    (
        (
            "s3://bucket1/dir1/file1",
            OpenLineageDataset(namespace="s3://bucket1", name="dir1/file1"),
        ),
        (
            "gs://bucket2/dir2/file2",
            OpenLineageDataset(namespace="gs://bucket2", name="dir2/file2"),
        ),
        (
            "gcs://bucket3/dir3/file3",
            OpenLineageDataset(namespace="gs://bucket3", name="dir3/file3"),
        ),
        (
            "hdfs://namenodehost:8020/file1",
            OpenLineageDataset(namespace="hdfs://namenodehost:8020", name="file1"),
        ),
        (
            "hdfs://namenodehost/file2",
            OpenLineageDataset(namespace="hdfs://namenodehost", name="file2"),
        ),
        (
            "file://localhost/etc/fstab",
            OpenLineageDataset(namespace="file://localhost", name="etc/fstab"),
        ),
        (
            "file:///etc/fstab",
            OpenLineageDataset(namespace="file://", name="etc/fstab"),
        ),
        ("https://test.com", OpenLineageDataset(namespace="https", name="test.com")),
        (
            "https://test.com?param1=test1&param2=test2",
            OpenLineageDataset(namespace="https", name="test.com"),
        ),
        ("file:test.csv", None),
        ("not_an_url", None),
    ),
)
def test_convert_to_ol_dataset_from_object_storage_uri(uri, dataset):
    result = ExtractorManager.convert_to_ol_dataset_from_object_storage_uri(uri)
    assert result == dataset


@pytest.mark.parametrize(
    ("obj", "dataset"),
    (
        (
            OpenLineageDataset(namespace="n1", name="f1"),
            OpenLineageDataset(namespace="n1", name="f1"),
        ),
        (
            File(url="s3://bucket1/dir1/file1"),
            OpenLineageDataset(namespace="s3://bucket1", name="dir1/file1"),
        ),
        (
            File(url="gs://bucket2/dir2/file2"),
            OpenLineageDataset(namespace="gs://bucket2", name="dir2/file2"),
        ),
        (
            File(url="gcs://bucket3/dir3/file3"),
            OpenLineageDataset(namespace="gs://bucket3", name="dir3/file3"),
        ),
        (
            File(url="hdfs://namenodehost:8020/file1"),
            OpenLineageDataset(namespace="hdfs://namenodehost:8020", name="file1"),
        ),
        (
            File(url="hdfs://namenodehost/file2"),
            OpenLineageDataset(namespace="hdfs://namenodehost", name="file2"),
        ),
        (
            File(url="file://localhost/etc/fstab"),
            OpenLineageDataset(namespace="file://localhost", name="etc/fstab"),
        ),
        (
            File(url="file:///etc/fstab"),
            OpenLineageDataset(namespace="file://", name="etc/fstab"),
        ),
        (
            File(url="https://test.com"),
            OpenLineageDataset(namespace="https", name="test.com"),
        ),
        (
            Table(cluster="c1", database="d1", name="t1"),
            OpenLineageDataset(namespace="c1", name="d1.t1"),
        ),
        ("gs://bucket2/dir2/file2", None),
        ("not_an_url", None),
    ),
)
def test_convert_to_ol_dataset(obj, dataset):
    result = ExtractorManager.convert_to_ol_dataset(obj)
    assert result == dataset


def test_convert_to_ol_dataset_from_table_with_columns_and_owners():
    table = Table(
        cluster="c1",
        database="d1",
        name="t1",
        columns=[
            Column(name="col1", description="desc1", data_type="type1"),
            Column(name="col2", description="desc2", data_type="type2"),
        ],
        owners=[
            User(email="mike@company.com", first_name="Mike", last_name="Smith"),
            User(email="theo@company.com", first_name="Theo"),
            User(email="smith@company.com", last_name="Smith"),
            User(email="jane@company.com"),
        ],
        description="test description",
    )
    expected_facets = {
        "schema": schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(
                    name="col1",
                    type="type1",
                    description="desc1",
                ),
                schema_dataset.SchemaDatasetFacetFields(
                    name="col2",
                    type="type2",
                    description="desc2",
                ),
            ]
        ),
        "ownership": ownership_dataset.OwnershipDatasetFacet(
            owners=[
                ownership_dataset.Owner(name="user:Mike Smith <mike@company.com>", type=""),
                ownership_dataset.Owner(name="user:Theo <theo@company.com>", type=""),
                ownership_dataset.Owner(name="user:Smith <smith@company.com>", type=""),
                ownership_dataset.Owner(name="user:<jane@company.com>", type=""),
            ]
        ),
        "documentation": documentation_dataset.DocumentationDatasetFacet(description="test description"),
    }
    result = ExtractorManager.convert_to_ol_dataset_from_table(table)
    assert result.namespace == "c1"
    assert result.name == "d1.t1"
    assert result.facets == expected_facets


def test_convert_to_ol_dataset_table():
    table = Table(
        cluster="c1",
        database="d1",
        name="t1",
        columns=[
            Column(name="col1", description="desc1", data_type="type1"),
            Column(name="col2", description="desc2", data_type="type2"),
        ],
        owners=[
            User(email="mike@company.com", first_name="Mike", last_name="Smith"),
            User(email="theo@company.com", first_name="Theo"),
            User(email="smith@company.com", last_name="Smith"),
            User(email="jane@company.com"),
        ],
    )
    expected_facets = {
        "schema": schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(
                    name="col1",
                    type="type1",
                    description="desc1",
                ),
                schema_dataset.SchemaDatasetFacetFields(
                    name="col2",
                    type="type2",
                    description="desc2",
                ),
            ]
        ),
        "ownership": ownership_dataset.OwnershipDatasetFacet(
            owners=[
                ownership_dataset.Owner(name="user:Mike Smith <mike@company.com>", type=""),
                ownership_dataset.Owner(name="user:Theo <theo@company.com>", type=""),
                ownership_dataset.Owner(name="user:Smith <smith@company.com>", type=""),
                ownership_dataset.Owner(name="user:<jane@company.com>", type=""),
            ]
        ),
    }

    result = ExtractorManager.convert_to_ol_dataset(table)
    assert result.namespace == "c1"
    assert result.name == "d1.t1"
    assert result.facets == expected_facets


@skip_if_force_lowest_dependencies_marker
def test_extractor_manager_uses_hook_level_lineage(hook_lineage_collector):
    dagrun = MagicMock()
    task = MagicMock()
    del task.get_openlineage_facets_on_start
    del task.get_openlineage_facets_on_complete
    ti = MagicMock()

    hook_lineage_collector.add_input_asset(None, uri="s3://bucket/input_key")
    hook_lineage_collector.add_output_asset(None, uri="s3://bucket/output_key")
    extractor_manager = ExtractorManager()
    metadata = extractor_manager.extract_metadata(
        dagrun=dagrun, task=task, task_instance_state=None, task_instance=ti
    )

    assert metadata.inputs == [OpenLineageDataset(namespace="s3://bucket", name="input_key")]
    assert metadata.outputs == [OpenLineageDataset(namespace="s3://bucket", name="output_key")]


def test_extractor_manager_does_not_use_hook_level_lineage_when_operator(
    hook_lineage_collector,
):
    class FakeSupportedOperator(BaseOperator):
        def execute(self, context: Context) -> Any:
            pass

        def get_openlineage_facets_on_start(self):
            return OperatorLineage(
                inputs=[OpenLineageDataset(namespace="s3://bucket", name="proper_input_key")]
            )

    dagrun = MagicMock()
    task = FakeSupportedOperator(task_id="test_task_extractor")
    ti = MagicMock()
    hook_lineage_collector.add_input_asset(None, uri="s3://bucket/input_key")

    extractor_manager = ExtractorManager()
    metadata = extractor_manager.extract_metadata(
        dagrun=dagrun, task=task, task_instance_state=None, task_instance=ti
    )

    # s3://bucket/input_key not here - use data from operator
    assert metadata.inputs == [OpenLineageDataset(namespace="s3://bucket", name="proper_input_key")]
    assert metadata.outputs == []


@pytest.mark.parametrize("hook_lineage", [True, False])
def test_extract_metadata_extractor_empty_result_uses_hook_lineage_when_enabled(hook_lineage):
    """
    Extractor found but returned empty inputs/outputs: hook lineage should be merged when
    ``hook_lineage=True`` and skipped (falling back to inlets/outlets) when ``hook_lineage=False``.
    """
    from airflow.providers.openlineage.utils.emission_policy import EmissionPolicy

    class FakeSupportedOperator(BaseOperator):
        def execute(self, context: Context) -> Any:
            pass

        def get_openlineage_facets_on_complete(self, task_instance):
            return OperatorLineage()

    hook_input = OpenLineageDataset(namespace="s3://bucket", name="hook_input")
    dagrun = MagicMock()
    task = FakeSupportedOperator(task_id="test_task_hook_lineage_policy")
    ti = MagicMock()

    controls = EmissionPolicy(
        emit=True,
        extract_operator_metadata=True,
        include_source_code=True,
        hook_lineage=hook_lineage,
        include_full_task_info=False,
    )

    with mock.patch.object(
        ExtractorManager, "get_hook_lineage", return_value=OperatorLineage(inputs=[hook_input])
    ):
        extractor_manager = ExtractorManager()
        metadata = extractor_manager.extract_metadata(
            dagrun=dagrun, task=task, task_instance_state=None, task_instance=ti, controls=controls
        )

    if hook_lineage:
        assert hook_input in metadata.inputs
    else:
        assert hook_input not in metadata.inputs


@pytest.mark.parametrize("hook_lineage", [True, False])
def test_extract_metadata_no_extractor_emits_unknown_source_and_inlets_outlets(
    hook_lineage, hook_lineage_collector
):
    """
    Regression: when no extractor matches and no hook lineage is collected, the no-extractor
    fallback must still emit the ``unknownSourceAttribute`` run facet AND extract manually
    declared inlets/outlets — for both ``hook_lineage=True`` (default) and ``hook_lineage=False``.
    """
    from airflow.providers.openlineage.utils.emission_policy import EmissionPolicy

    inlets = [OpenLineageDataset(namespace="namespace1", name="name1")]
    outlets = [OpenLineageDataset(namespace="namespace2", name="name2")]

    class FakeUnsupportedOperator(BaseOperator):
        def execute(self, context: Context) -> Any:
            pass

    dagrun = MagicMock()
    task = FakeUnsupportedOperator(task_id="unsupported_task", inlets=inlets, outlets=outlets)
    ti = MagicMock()

    controls = EmissionPolicy(
        emit=True,
        extract_operator_metadata=True,
        include_source_code=True,
        hook_lineage=hook_lineage,
        include_full_task_info=False,
    )

    extractor_manager = ExtractorManager()
    metadata = extractor_manager.extract_metadata(
        dagrun=dagrun, task=task, task_instance_state=None, task_instance=ti, controls=controls
    )

    assert "unknownSourceAttribute" in metadata.run_facets
    assert metadata.inputs == inlets
    assert metadata.outputs == outlets


@pytest.mark.skipif(not AIRFLOW_V_3_5_PLUS, reason=".iterate() is available from Airflow 3.5")
def test_extract_metadata_of_an_iterated_operator_falls_back_to_its_inlets_and_outlets():
    """
    An iterated operator is run by an IterableOperator, which has none of the wrapped operator's
    attributes: the wrapped operator's extractor must not be picked for it, so the declared
    inlets and outlets are emitted rather than dropped on the extractor's AttributeError.
    """
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG

    inlets = [OpenLineageDataset(namespace="namespace1", name="name1")]
    outlets = [OpenLineageDataset(namespace="namespace2", name="name2")]
    with DAG("iterated_bash"):
        task = BashOperator.partial(task_id="bash", inlets=inlets, outlets=outlets).iterate(
            bash_command=["echo 1", "echo 2"]
        )

    extractor_manager = ExtractorManager()
    assert extractor_manager.get_extractor_class(task) is None

    metadata = extractor_manager.extract_metadata(
        # spec=DagRun would evaluate DagRun.duration's SQL expression, which opens a DB session.
        dagrun=MagicMock(spec=["run_id"]),
        task=task,
        task_instance_state=None,
        task_instance=MagicMock(spec=TaskInstance),
    )

    assert metadata.inputs == inlets
    assert metadata.outputs == outlets


def test_get_extractor_supports_legacy_custom_extractor_signature():
    """
    Regression: custom extractors may use the historically-public ``__init__(self, operator)``
    signature. ``_get_extractor`` must construct them without passing ``source_code_enabled`` as
    a constructor kwarg (which would raise ``TypeError`` and drop the whole task event), and set
    the flag afterward.
    """
    from airflow.providers.openlineage.extractors.base import BaseExtractor

    class LegacyExtractor(BaseExtractor):
        def __init__(self, operator):  # legacy signature - no source_code_enabled kwarg
            self.operator = operator

        @classmethod
        def get_operator_classnames(cls):
            return ["LegacyOperator"]

        def _execute_extraction(self):
            return OperatorLineage()

    task = MagicMock()
    task.task_type = "LegacyOperator"

    extractor_manager = ExtractorManager()
    extractor_manager.add_extractor("LegacyOperator", LegacyExtractor)

    extractor = extractor_manager._get_extractor(task, source_code_enabled=False)
    assert isinstance(extractor, LegacyExtractor)
    assert extractor.operator is task
    assert extractor.source_code_enabled is False


@pytest.mark.skipif(
    AIRFLOW_V_3_0_PLUS,
    reason="Test for hook level lineage in Airflow < 3.0",
)
def test_extractor_manager_gets_data_from_pythonoperator(session, dag_maker, hook_lineage_collector):
    path = None
    with tempfile.NamedTemporaryFile() as f:
        path = f.name
        with dag_maker():

            def use_read():
                storage_path = ObjectStoragePath(path)
                with storage_path.open("w") as out:
                    out.write("test")

            task = PythonOperator(task_id="test_task_extractor_pythonoperator", python_callable=use_read)

    dr = dag_maker.create_dagrun()
    ti = TaskInstance(task=task, run_id=dr.run_id)
    ti.refresh_from_db()
    ti.state = State.QUEUED
    session.merge(ti)
    session.commit()

    ti.run()

    datasets = hook_lineage_collector.collected_assets

    assert len(datasets.outputs) == 1
    assert datasets.outputs[0].asset == Asset(uri=path)


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Task SDK related test")
def test_extractor_manager_gets_data_from_pythonoperator_tasksdk(session, hook_lineage_collector, run_task):
    path = None
    with tempfile.NamedTemporaryFile() as f:
        path = f.name

        def use_read():
            storage_path = ObjectStoragePath(path)
            with storage_path.open("w") as out:
                out.write("test")

    task = PythonOperator(task_id="test_task_extractor_pythonoperator", python_callable=use_read)

    run_task(task, dag_id="test_hookcollector_dag")

    datasets = hook_lineage_collector.collected_assets

    assert len(datasets.outputs) == 1
    assert datasets.outputs[0].asset == Asset(uri=path)


def test_extract_inlets_and_outlets_with_operator():
    inlets = [OpenLineageDataset(namespace="namespace1", name="name1")]
    outlets = [OpenLineageDataset(namespace="namespace2", name="name2")]

    extractor_manager = ExtractorManager()
    task = PythonOperator(task_id="task_id", python_callable=lambda x: x, inlets=inlets, outlets=outlets)
    lineage = OperatorLineage()
    extractor_manager.extract_inlets_and_outlets(lineage, task)
    assert lineage.inputs == inlets
    assert lineage.outputs == outlets


def test_extract_inlets_and_outlets_with_sensor():
    inlets = [OpenLineageDataset(namespace="namespace1", name="name1")]
    outlets = [OpenLineageDataset(namespace="namespace2", name="name2")]

    extractor_manager = ExtractorManager()
    task = DateTimeSensor(
        task_id="task_id", target_time="2025-04-04T08:48:13.713922+00:00", inlets=inlets, outlets=outlets
    )
    lineage = OperatorLineage()
    extractor_manager.extract_inlets_and_outlets(lineage, task)
    assert lineage.inputs == inlets
    assert lineage.outputs == outlets


def test_get_hook_lineage_with_sql_extras_only(hook_lineage_collector):
    """When only sql_job extras are present (no assets), get_hook_lineage returns None
    because get_lineage_from_sql_extras only emits events and returns None."""
    hook = MagicMock()
    hook_lineage_collector.add_extra(
        context=hook,
        key=SqlJobHookLineageExtra.KEY.value,
        value={
            SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT 1",
            SqlJobHookLineageExtra.VALUE__JOB_ID.value: "qid-1",
        },
    )

    mock_ti = MagicMock()
    extractor_manager = ExtractorManager()
    with patch(_SQL_FN_PATH, return_value=None) as mock_sql_fn:
        result = extractor_manager.get_hook_lineage(
            task_instance=mock_ti,
            task_instance_state=TaskInstanceState.SUCCESS,
        )

    assert result is None
    mock_sql_fn.assert_called_once_with(
        task_instance=mock_ti, sql_extras=mock.ANY, is_successful=True, dataset_filter=DatasetFilter()
    )
    sql_extras = mock_sql_fn.call_args.kwargs["sql_extras"]
    assert len(sql_extras) == 1
    assert sql_extras[0].value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value] == "SELECT 1"
    assert sql_extras[0].value[SqlJobHookLineageExtra.VALUE__JOB_ID.value] == "qid-1"


@skip_if_force_lowest_dependencies_marker
def test_get_hook_lineage_with_assets_and_sql_extras(hook_lineage_collector):
    """Asset-based lineage is returned; sql_extras only trigger event emission."""
    hook = MagicMock()
    hook_lineage_collector.add_input_asset(None, uri="s3://bucket/input_key")
    hook_lineage_collector.add_extra(
        context=hook,
        key=SqlJobHookLineageExtra.KEY.value,
        value={
            SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "INSERT INTO tbl SELECT * FROM src",
        },
    )

    mock_ti = MagicMock()
    extractor_manager = ExtractorManager()
    with patch(_SQL_FN_PATH, return_value=None) as mock_sql_fn:
        result = extractor_manager.get_hook_lineage(
            task_instance=mock_ti,
            task_instance_state=TaskInstanceState.SUCCESS,
        )

    mock_sql_fn.assert_called_once_with(
        task_instance=mock_ti, sql_extras=mock.ANY, is_successful=True, dataset_filter=DatasetFilter()
    )
    sql_extras = mock_sql_fn.call_args.kwargs["sql_extras"]
    assert len(sql_extras) == 1
    assert (
        sql_extras[0].value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value]
        == "INSERT INTO tbl SELECT * FROM src"
    )
    assert result == OperatorLineage(
        inputs=[OpenLineageDataset(namespace="s3://bucket", name="input_key")],
    )


@skip_if_force_lowest_dependencies_marker
def test_get_hook_lineage_sql_extras_multiple_queries(hook_lineage_collector):
    hook = MagicMock()
    hook_lineage_collector.add_input_asset(None, uri="s3://bucket/input_key")
    hook_lineage_collector.add_extra(
        context=hook,
        key=SqlJobHookLineageExtra.KEY.value,
        value={SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT a from src1"},
    )
    hook_lineage_collector.add_extra(
        context=hook,
        key=SqlJobHookLineageExtra.KEY.value,
        value={SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT b from src2"},
    )

    mock_ti = MagicMock()
    extractor_manager = ExtractorManager()
    with patch(_SQL_FN_PATH, return_value=None) as mock_sql_fn:
        result = extractor_manager.get_hook_lineage(
            task_instance=mock_ti,
            task_instance_state=TaskInstanceState.SUCCESS,
        )

    mock_sql_fn.assert_called_once_with(
        task_instance=mock_ti, sql_extras=mock.ANY, is_successful=True, dataset_filter=DatasetFilter()
    )
    sql_extras = mock_sql_fn.call_args.kwargs["sql_extras"]
    assert len(sql_extras) == 2
    assert sql_extras[0].value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value] == "SELECT a from src1"
    assert sql_extras[1].value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value] == "SELECT b from src2"
    assert result == OperatorLineage(
        inputs=[OpenLineageDataset(namespace="s3://bucket", name="input_key")],
    )


def test_get_hook_lineage_returns_none_when_nothing_collected(hook_lineage_collector):
    extractor_manager = ExtractorManager()
    with patch(_SQL_FN_PATH) as mock_sql_fn:
        result = extractor_manager.get_hook_lineage(
            task_instance=MagicMock(),
            task_instance_state=TaskInstanceState.SUCCESS,
        )

    assert result is None
    mock_sql_fn.assert_not_called()


@patch("airflow.providers.common.compat.lineage.hook.get_hook_lineage_collector", autospec=True)
@patch(
    "airflow.providers.openlineage.extractors.manager._is_hook_lineage_collector_created",
    autospec=True,
    return_value=False,
)
def test_get_hook_lineage_does_not_create_collector(mock_created, mock_get_collector):
    """Creating the collector only to read it back empty imports every provider's asset URI handlers."""
    result = ExtractorManager().get_hook_lineage(
        task_instance=MagicMock(spec=TaskInstance), task_instance_state=TaskInstanceState.SUCCESS
    )

    assert result is None
    mock_get_collector.assert_not_called()


@pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ caches the collector getter")
class TestIsHookLineageCollectorCreatedAirflow32:
    def test_real_getter_is_cached(self):
        from airflow.sdk import lineage

        assert hasattr(lineage.get_hook_lineage_collector, "cache_info")

    def test_tracks_whether_cached_getter_was_called(self):
        # A test-local cache instead of clearing the real one: clearing it would let the next caller,
        # possibly under ``mock_plugin_manager`` with no readers, cache a NoOpCollector for later tests.
        getter = functools.cache(lambda: object())
        with patch("airflow.sdk.lineage.get_hook_lineage_collector", new=getter):
            assert _is_hook_lineage_collector_created() is False
            getter()
            assert _is_hook_lineage_collector_created() is True

    def test_true_when_getter_is_not_cached(self):
        with patch("airflow.sdk.lineage.get_hook_lineage_collector", new=lambda: None):
            assert _is_hook_lineage_collector_created() is True


@pytest.mark.skipif(AIRFLOW_V_3_2_PLUS, reason="Airflow before 3.2 keeps the collector in a module global")
class TestIsHookLineageCollectorCreatedBeforeAirflow32:
    def test_false_when_collector_never_created(self):
        with patch("airflow.lineage.hook._hook_lineage_collector", None):
            assert _is_hook_lineage_collector_created() is False

    def test_true_when_collector_created(self):
        with patch("airflow.lineage.hook._hook_lineage_collector", object()):
            assert _is_hook_lineage_collector_created() is True

    def test_true_when_getter_is_replaced(self):
        from airflow.lineage import hook

        # On Airflow 3.0 and 3.1 the shared ``hook_lineage_collector`` fixture replaces the getter with a
        # mock. A spec'd mock also passes ``isinstance`` checks against a function, so it is the harder
        # case to treat as created.
        with (
            patch("airflow.lineage.hook._hook_lineage_collector", None),
            patch(
                "airflow.lineage.hook.get_hook_lineage_collector",
                new=MagicMock(spec=hook.get_hook_lineage_collector),
            ),
        ):
            assert _is_hook_lineage_collector_created() is True


def test_get_hook_lineage_passes_failed_state(hook_lineage_collector):
    hook = MagicMock()
    hook_lineage_collector.add_extra(
        context=hook,
        key=SqlJobHookLineageExtra.KEY.value,
        value={SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT 1"},
    )

    mock_ti = MagicMock()
    extractor_manager = ExtractorManager()
    with patch(_SQL_FN_PATH, return_value=None) as mock_sql_fn:
        extractor_manager.get_hook_lineage(
            task_instance=mock_ti,
            task_instance_state=TaskInstanceState.FAILED,
        )

    mock_sql_fn.assert_called_once_with(
        task_instance=mock_ti, sql_extras=mock.ANY, is_successful=False, dataset_filter=DatasetFilter()
    )
    sql_extras = mock_sql_fn.call_args.kwargs["sql_extras"]
    assert len(sql_extras) == 1
    assert sql_extras[0].value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value] == "SELECT 1"


def test_extract_inlets_and_outlets_converts_asset_inlet_outlet():
    """An Airflow ``Asset`` entry goes through ``translate_airflow_asset`` into an OL Dataset."""
    extractor_manager = ExtractorManager()
    task = PythonOperator(
        task_id="task_id",
        python_callable=lambda x: x,
        inlets=[Asset(uri="s3://bucket/in.txt", extra={})],
        outlets=[Asset(uri="s3://bucket/out.txt", extra={})],
    )
    lineage = OperatorLineage()

    translated = [
        OpenLineageDataset(namespace="s3://bucket", name="in.txt"),
        OpenLineageDataset(namespace="s3://bucket", name="out.txt"),
    ]
    with patch(
        "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
        side_effect=translated,
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task)

    assert lineage.inputs == [OpenLineageDataset(namespace="s3://bucket", name="in.txt")]
    assert lineage.outputs == [OpenLineageDataset(namespace="s3://bucket", name="out.txt")]


def test_extract_inlets_and_outlets_appends_runtime_outlets():
    """Runtime outlets (alias resolutions + dynamic events) land on outputs."""
    extractor_manager = ExtractorManager()
    task = PythonOperator(task_id="t", python_callable=lambda: 1, outlets=[])
    lineage = OperatorLineage()

    runtime_assets = [(Asset(uri="s3://bucket/runtime.txt", extra={}), None)]
    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=runtime_assets,
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            return_value=OpenLineageDataset(namespace="s3://bucket", name="runtime.txt"),
        ),
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task, task_instance=MagicMock())

    assert lineage.outputs == [OpenLineageDataset(namespace="s3://bucket", name="runtime.txt")]


@patch("airflow.providers.openlineage.extractors.manager.get_outlet_partition_keys", autospec=True)
@patch("airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets", autospec=True)
def test_extract_inlets_and_outlets_adds_partition_subset_to_outputs(mock_runtime, mock_partition_keys):
    """Outlets get their own partition keys, alias-resolved assets the Dag run's key, inlets none."""
    from openlineage.client.event_v2 import OutputDataset
    from openlineage.client.facet_v2 import base_subset_dataset

    def subset(*keys):
        return {
            "subset": base_subset_dataset.OutputSubsetOutputDatasetFacet(
                outputCondition=base_subset_dataset.PartitionSubsetCondition(
                    partitions=[base_subset_dataset.Partition(identifier=k, dimensions={}) for k in keys]
                )
            )
        }

    task = PythonOperator(
        task_id="t",
        python_callable=lambda: 1,
        inlets=[Asset(uri="file://host/in.txt")],
        outlets=[Asset(name="part", uri="file://host/part.txt"), Asset(uri="file://host/plain.txt")],
    )
    mock_runtime.return_value = [(Asset(uri="file://host/aliased.txt"), AssetAlias("al"))]
    mock_partition_keys.return_value = OutletPartitionKeys(
        dag_run_key="run-key", runtime_keys={("part", "file://host/part.txt"): ["p1", "p2"]}
    )
    ti, dag_run, lineage = MagicMock(spec=TaskInstance), MagicMock(spec=DagRun), OperatorLineage()

    def to_dataset(asset, _):
        return OpenLineageDataset(namespace="file://host", name=asset.uri.rsplit("/", 1)[-1])

    with patch(
        "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
        autospec=True,
        side_effect=to_dataset,
    ):
        ExtractorManager().extract_inlets_and_outlets(lineage, task, task_instance=ti, dag_run=dag_run)

    mock_partition_keys.assert_called_once_with(ti, dag_run)
    assert lineage.inputs == [OpenLineageDataset(namespace="file://host", name="in.txt")]
    assert lineage.outputs == [
        OutputDataset(namespace="file://host", name="part.txt", facets={}, outputFacets=subset("p1", "p2")),
        OutputDataset(namespace="file://host", name="plain.txt", facets={}, outputFacets=subset("run-key")),
        OutputDataset(namespace="file://host", name="aliased.txt", facets={}, outputFacets=subset("run-key")),
    ]


@patch(
    "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
    autospec=True,
    return_value=[],
)
def test_extract_inlets_and_outlets_leaves_outputs_without_partitions_unchanged(_mock_runtime):
    task = PythonOperator(
        task_id="t", python_callable=lambda: 1, outlets=[Asset(uri="file://host/plain.txt")]
    )
    dataset = OpenLineageDataset(namespace="file://host", name="plain.txt")
    lineage = OperatorLineage()

    with patch(
        "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
        autospec=True,
        return_value=dataset,
    ):
        ExtractorManager().extract_inlets_and_outlets(
            lineage,
            task,
            task_instance=MagicMock(spec=TaskInstance),
            dag_run=MagicMock(spec=DagRun, partition_key=None),
        )

    assert lineage.outputs == [dataset]
    assert type(lineage.outputs[0]) is OpenLineageDataset


@patch.object(ExtractorManager, "extract_inlets_and_outlets", autospec=True)
def test_extract_metadata_passes_dag_run_to_inlets_and_outlets(mock_extract):
    """Without an extractor, the Dag run reaches the inlet/outlet fallback for its partition key."""
    task = MagicMock(
        task_type="NoExtractorOperator", spec=["task_type", "dag_id", "task_id", "inlets", "outlets"]
    )
    dagrun, ti = MagicMock(spec=DagRun), MagicMock(spec=TaskInstance)
    controls = EmissionPolicy.defaults()
    controls_no_hook = dataclasses.replace(controls, hook_lineage=False)

    ExtractorManager().extract_metadata(
        dagrun, task, TaskInstanceState.SUCCESS, ti, controls=controls_no_hook
    )

    assert mock_extract.call_args.args[-1] is dagrun


def test_extract_inlets_and_outlets_dedupes_runtime_against_static_outlets():
    """A runtime event on an already-statically-declared Asset must not duplicate the output."""
    extractor_manager = ExtractorManager()
    static = Asset(uri="s3://bucket/shared.txt", extra={})
    task = PythonOperator(task_id="t", python_callable=lambda: 1, outlets=[static])
    lineage = OperatorLineage()

    runtime_assets = [(Asset(uri="s3://bucket/shared.txt", extra={"row_count": 9}), None)]
    ol_dataset = OpenLineageDataset(namespace="s3://bucket", name="shared.txt")
    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=runtime_assets,
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            return_value=ol_dataset,
        ),
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task, task_instance=MagicMock())

    # Exactly one output — the static one; runtime emission deduped on (namespace, name).
    assert lineage.outputs == [ol_dataset]


def test_extract_inlets_and_outlets_dedupes_runtime_outlets_against_each_other():
    """Two runtime events for the same asset should appear only once."""
    extractor_manager = ExtractorManager()
    task = PythonOperator(task_id="t", python_callable=lambda: 1, outlets=[])
    lineage = OperatorLineage()

    asset = Asset(uri="s3://bucket/dupe.txt", extra={})
    runtime_assets = [(asset, None), (asset, None)]
    ol_dataset = OpenLineageDataset(namespace="s3://bucket", name="dupe.txt")
    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=runtime_assets,
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            return_value=ol_dataset,
        ),
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task, task_instance=MagicMock())

    assert lineage.outputs == [ol_dataset]


def test_extract_inlets_and_outlets_mixed_inlets_outlets_and_runtime_outlets():
    """End-to-end: static inlets + static outlets + runtime outlets, with dedup across all."""
    extractor_manager = ExtractorManager()

    static_inlet_asset = Asset(uri="s3://bucket/in.txt", extra={})
    static_outlet_asset = Asset(uri="s3://bucket/out_static.txt", extra={})
    overlapping_asset = Asset(uri="s3://bucket/overlap.txt", extra={})
    dataset_inlet = OpenLineageDataset(namespace="ns_in", name="pre_ol_in")
    dataset_outlet = OpenLineageDataset(namespace="ns_out", name="pre_ol_out")

    task = PythonOperator(
        task_id="t",
        python_callable=lambda: 1,
        inlets=[dataset_inlet, static_inlet_asset],
        outlets=[dataset_outlet, static_outlet_asset, overlapping_asset],
    )
    lineage = OperatorLineage()

    # Runtime emits: a new asset (alias-resolved) + the same overlapping asset (dynamic-event
    # dedup target) + a duplicate of itself (inter-runtime dedup target).
    new_runtime_asset = Asset(uri="s3://bucket/runtime_new.txt", extra={"x": 1})
    runtime_assets = [
        (new_runtime_asset, None),
        (overlapping_asset, None),
        (new_runtime_asset, None),  # duplicate within the runtime list
    ]

    # Map each Airflow Asset URI → its OL Dataset translation.
    ol_map = {
        "s3://bucket/in.txt": OpenLineageDataset(namespace="s3://bucket", name="in.txt"),
        "s3://bucket/out_static.txt": OpenLineageDataset(namespace="s3://bucket", name="out_static.txt"),
        "s3://bucket/overlap.txt": OpenLineageDataset(namespace="s3://bucket", name="overlap.txt"),
        "s3://bucket/runtime_new.txt": OpenLineageDataset(namespace="s3://bucket", name="runtime_new.txt"),
    }

    def _translate(asset, _ctx):
        return ol_map[asset.uri]

    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=runtime_assets,
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            side_effect=_translate,
        ),
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task, task_instance=MagicMock())

    assert lineage.inputs == [
        dataset_inlet,
        ol_map["s3://bucket/in.txt"],
    ]
    # Static outlets come first (in order), then the ONE new runtime asset (deduped against
    # both the static ``overlapping_asset`` and the duplicate runtime entry).
    assert lineage.outputs == [
        dataset_outlet,
        ol_map["s3://bucket/out_static.txt"],
        ol_map["s3://bucket/overlap.txt"],
        ol_map["s3://bucket/runtime_new.txt"],
    ]


def test_extract_inlets_and_outlets_skips_runtime_when_translate_returns_none():
    """If ``translate_airflow_asset`` can't produce a Dataset, the runtime asset is silently dropped."""
    extractor_manager = ExtractorManager()
    task = PythonOperator(task_id="t", python_callable=lambda: 1, outlets=[])
    lineage = OperatorLineage()

    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=[(Asset(uri="no-scheme://x", extra={}), None)],
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            return_value=None,
        ),
    ):
        extractor_manager.extract_inlets_and_outlets(lineage, task, task_instance=MagicMock())

    assert lineage.outputs == []


def test_convert_to_ol_dataset_handles_asset():
    """The new ``Asset`` branch in ``convert_to_ol_dataset`` delegates to ``translate_airflow_asset``."""
    asset = Asset(uri="s3://bucket/key.txt", extra={"k": "v"})
    translated = OpenLineageDataset(namespace="s3://bucket", name="key.txt")
    with patch(
        "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
        return_value=translated,
    ) as mock_translate:
        assert ExtractorManager.convert_to_ol_dataset(asset) == translated
    mock_translate.assert_called_once_with(asset, None)


def test_convert_to_ol_dataset_asset_returns_none_when_translation_fails():
    """If the asset has no registered converter, ``convert_to_ol_dataset`` returns None."""
    asset = Asset(uri="unsupported-scheme://x/y", extra={})
    with patch(
        "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
        return_value=None,
    ):
        assert ExtractorManager.convert_to_ol_dataset(asset) is None


@pytest.mark.parametrize(
    ("resolved", "expected"),
    [
        pytest.param(
            Asset(name="orders", uri="s3://bucket/orders"),
            OpenLineageDataset(namespace="s3://bucket", name="orders"),
            id="resolved",
        ),
        pytest.param(None, None, id="unresolved"),
    ],
)
def test_convert_to_ol_dataset_handles_asset_ref(resolved, expected):
    ref = object()
    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_resolved_asset_ref",
            autospec=True,
            return_value=resolved,
        ) as mock_resolve,
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            autospec=True,
            return_value=expected,
        ) as mock_translate,
    ):
        assert ExtractorManager.convert_to_ol_dataset(ref) == expected
    mock_resolve.assert_called_once_with(ref)
    if resolved is None:
        mock_translate.assert_not_called()
    else:
        mock_translate.assert_called_once_with(resolved, None)


class _FakeStorageHook:
    pass


class _FakeWarehouseHook:
    pass


def _hook_fqcn(hook_cls) -> str:
    return f"{hook_cls.__module__}.{hook_cls.__name__}"


def _controls(dataset_filter: DatasetFilter) -> EmissionPolicy:
    return dataclasses.replace(EmissionPolicy.defaults(), dataset_filter=dataset_filter)


def _hook_exclusion(hook_cls, patterns: list[str]) -> DatasetFilter:
    return DatasetFilter(
        tiers=((Rule(scope={"hook": _hook_fqcn(hook_cls)}, controls={"exclude_datasets": patterns}),),)
    )


# file:// because translating an asset needs the converter of the provider owning the scheme, and
# common.io is a dev dependency of this provider; other providers' converters are tested only when installed.
def _collect_file_parts(collector):
    storage_hook, warehouse_hook = _FakeStorageHook(), _FakeWarehouseHook()
    collector.add_output_asset(context=storage_hook, uri="file://host/staging/part_0")
    collector.add_output_asset(context=storage_hook, uri="file://host/final/summary")
    collector.add_output_asset(context=warehouse_hook, uri="file://host/staging/part_1")


def test_get_hook_lineage_excludes_datasets_per_reporting_hook(hook_lineage_collector):
    _collect_file_parts(hook_lineage_collector)

    result = ExtractorManager().get_hook_lineage(
        controls=_controls(_hook_exclusion(_FakeStorageHook, ["file://host/staging/.*"]))
    )

    assert result == OperatorLineage(
        outputs=[
            OpenLineageDataset(namespace="file://host", name="/final/summary"),
            OpenLineageDataset(namespace="file://host", name="/staging/part_1"),
        ]
    )


@pytest.mark.parametrize(
    "scheme",
    [
        pytest.param("gs", marks=skip_if_not_installed("airflow.providers.google"), id="google"),
        pytest.param("s3", marks=skip_if_not_installed("airflow.providers.amazon"), id="amazon"),
    ],
)
def test_get_hook_lineage_excludes_datasets_translated_by_provider_converter(hook_lineage_collector, scheme):
    storage_hook = _FakeStorageHook()
    hook_lineage_collector.add_output_asset(context=storage_hook, uri=f"{scheme}://bucket/staging/part_0")
    hook_lineage_collector.add_output_asset(context=storage_hook, uri=f"{scheme}://bucket/final/summary")

    result = ExtractorManager().get_hook_lineage(
        controls=_controls(_hook_exclusion(_FakeStorageHook, [f"{scheme}://bucket/staging/.*"]))
    )

    assert result == OperatorLineage(
        outputs=[OpenLineageDataset(namespace=f"{scheme}://bucket", name="final/summary")]
    )


def test_get_hook_lineage_returns_empty_lineage_when_everything_excluded(hook_lineage_collector):
    _collect_file_parts(hook_lineage_collector)

    result = ExtractorManager().get_hook_lineage(
        controls=_controls(DatasetFilter(authoring_patterns=(".*",)))
    )

    assert result == OperatorLineage()


def test_get_hook_lineage_passes_dataset_filter_to_sql_extras(hook_lineage_collector):
    hook_lineage_collector.add_extra(
        context=MagicMock(),
        key=SqlJobHookLineageExtra.KEY.value,
        value={SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT 1"},
    )
    dataset_filter = DatasetFilter(authoring_patterns=("x",))

    with patch(_SQL_FN_PATH, return_value=None) as mock_sql_fn:
        ExtractorManager().get_hook_lineage(
            task_instance=MagicMock(),
            task_instance_state=TaskInstanceState.SUCCESS,
            controls=_controls(dataset_filter),
        )

    assert mock_sql_fn.call_args.kwargs["dataset_filter"] is dataset_filter


def test_extract_metadata_excluded_hook_lineage_does_not_fall_back_to_inlets(hook_lineage_collector):
    class FakeUnsupportedOperator(BaseOperator):
        def execute(self, context: Context) -> Any:
            pass

    _collect_file_parts(hook_lineage_collector)
    task = FakeUnsupportedOperator(
        task_id="unsupported_task", inlets=[OpenLineageDataset(namespace="ns", name="inlet")]
    )

    metadata = ExtractorManager().extract_metadata(
        dagrun=MagicMock(),
        task=task,
        task_instance_state=None,
        task_instance=MagicMock(),
        controls=_controls(DatasetFilter(authoring_patterns=("file://.*",))),
    )

    assert metadata.inputs == []
    assert metadata.outputs == []


def test_extract_metadata_excludes_extractor_datasets():
    class FakeSupportedOperator(BaseOperator):
        def execute(self, context: Context) -> Any:
            pass

        def get_openlineage_facets_on_complete(self, task_instance):
            return OperatorLineage(
                inputs=[OpenLineageDataset(namespace="ns", name="keep")],
                outputs=[OpenLineageDataset(namespace="ns", name="drop")],
            )

    metadata = ExtractorManager().extract_metadata(
        dagrun=MagicMock(),
        task=FakeSupportedOperator(task_id="supported_task"),
        task_instance_state=None,
        task_instance=MagicMock(),
        controls=_controls(DatasetFilter(authoring_patterns=("ns/drop",))),
    )

    assert metadata.inputs == [OpenLineageDataset(namespace="ns", name="keep")]
    assert metadata.outputs == []


def test_extract_inlets_and_outlets_excludes_static_and_runtime_datasets():
    task = PythonOperator(
        task_id="t",
        python_callable=lambda: 1,
        inlets=[
            OpenLineageDataset(namespace="ns", name="drop_in"),
            OpenLineageDataset(namespace="ns", name="in"),
        ],
        outlets=[OpenLineageDataset(namespace="ns", name="out")],
    )
    lineage = OperatorLineage()

    with (
        patch(
            "airflow.providers.openlineage.extractors.manager.get_runtime_outlet_assets",
            return_value=[(Asset(uri="s3://bucket/runtime.txt", extra={}), None)],
        ),
        patch(
            "airflow.providers.openlineage.extractors.manager.translate_airflow_asset",
            return_value=OpenLineageDataset(namespace="ns", name="drop_runtime"),
        ),
    ):
        ExtractorManager().extract_inlets_and_outlets(
            lineage, task, MagicMock(), _controls(DatasetFilter(authoring_patterns=("ns/drop_.*",)))
        )

    assert lineage.inputs == [OpenLineageDataset(namespace="ns", name="in")]
    assert lineage.outputs == [OpenLineageDataset(namespace="ns", name="out")]
