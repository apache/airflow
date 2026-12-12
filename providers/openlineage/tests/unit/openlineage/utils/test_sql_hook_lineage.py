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
import logging
import os
from copy import deepcopy
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

import pytest
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Dataset as OpenLineageDataset
from openlineage.client.facet_v2 import external_query_run, sql_job, tags_run
from openlineage.client.transport.file import FileConfig, FileTransport

from airflow.providers.common.sql.hooks.lineage import SqlJobHookLineageExtra
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.openlineage.extractors.base import OperatorLineage
from airflow.providers.openlineage.plugins.adapter import OpenLineageAdapter, SecretsMasker
from airflow.providers.openlineage.sqlparser import SQLParser
from airflow.providers.openlineage.utils.emission_policy import DatasetFilter, Rule
from airflow.providers.openlineage.utils.sql_hook_lineage import (
    _create_ol_event_pair,
    _get_hook_conn_id,
    emit_lineage_from_sql_extras,
)

_MODULE = "airflow.providers.openlineage.utils.sql_hook_lineage"


def _make_extra(sql="", job_id=None, hook=None, default_db=None):
    """Helper to create a mock ExtraLineageInfo with the expected structure."""
    value = {}
    if sql:
        value[SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value] = sql
    if job_id is not None:
        value[SqlJobHookLineageExtra.VALUE__JOB_ID.value] = job_id
    if default_db is not None:
        value[SqlJobHookLineageExtra.VALUE__DEFAULT_DB.value] = default_db
    extra = mock.MagicMock()
    extra.value = value
    extra.context = hook or mock.MagicMock()
    return extra


class TestGetHookConnId:
    def test_get_conn_id_from_method(self):
        hook = mock.MagicMock()
        hook.get_conn_id.return_value = "my_conn"
        assert _get_hook_conn_id(hook) == "my_conn"

    def test_get_conn_id_from_attribute(self):
        hook = mock.MagicMock(spec=[])
        hook.conn_name_attr = "my_conn_attr"
        hook.my_conn_attr = "fallback_conn"
        assert _get_hook_conn_id(hook) == "fallback_conn"

    def test_returns_none_when_nothing_available(self):
        hook = mock.MagicMock(spec=[])
        assert _get_hook_conn_id(hook) is None


class TestEmitLineageFromSqlExtras:
    @pytest.fixture(autouse=True)
    def _patch_deps(self):
        with (
            mock.patch(f"{_MODULE}._get_hook_conn_id", return_value="my_conn") as mock_conn_id,
            mock.patch(f"{_MODULE}.SQLParser.create_namespace") as mock_ns,
            mock.patch(f"{_MODULE}.get_openlineage_facets_with_sql") as mock_facets_fn,
            mock.patch(f"{_MODULE}.get_sql_parser_for_hook") as mock_get_parser,
            mock.patch(f"{_MODULE}._create_ol_event_pair") as mock_build,
            mock.patch(f"{_MODULE}.get_openlineage_listener") as mock_listener,
        ):
            self.mock_conn_id = mock_conn_id
            self.mock_ns = mock_ns
            self.mock_facets_fn = mock_facets_fn
            self.mock_get_parser = mock_get_parser
            self.mock_build = mock_build
            self.mock_listener = mock_listener
            mock_build.return_value = (mock.sentinel.start_event, mock.sentinel.end_event)
            yield

    @pytest.mark.parametrize(
        "sql_extras",
        [
            pytest.param([], id="empty_list"),
            pytest.param([_make_extra(sql="", job_id=None)], id="single_empty_extra"),
            pytest.param(
                [_make_extra(sql=None, job_id=None), _make_extra(sql="", job_id=None), _make_extra(sql="")],
                id="multiple_empty_extras",
            ),
        ],
    )
    def test_no_processable_extras(self, sql_extras):
        result = emit_lineage_from_sql_extras(
            task_instance=mock.MagicMock(),
            sql_extras=sql_extras,
        )
        assert result is None
        self.mock_build.assert_not_called()
        self.mock_facets_fn.assert_not_called()
        self.mock_listener.assert_not_called()

    def test_single_query_delegates_to_create_ol_event_pair(self):
        self.mock_ns.return_value = "postgres://host/db"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        parsed_sql_facet = sql_job.SQLJobFacet(query="SELECT 1")
        parsed_inputs = [OpenLineageDataset(namespace="ns", name="in_table")]
        parsed_outputs = [OpenLineageDataset(namespace="ns", name="out_table")]
        self.mock_facets_fn.return_value = OperatorLineage(
            inputs=parsed_inputs,
            outputs=parsed_outputs,
            job_facets={"sql": parsed_sql_facet},
        )

        result = emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1")],
            is_successful=True,
        )

        assert result is None
        self.mock_build.assert_called_once()
        call = self.mock_build.call_args
        assert call.kwargs["task_instance"] is mock_ti
        assert call.kwargs["job_name"] == "dag_id.task_id.hll_query.1"
        assert call.kwargs["is_successful"] is True
        assert call.kwargs["inputs"] == parsed_inputs
        assert call.kwargs["outputs"] == parsed_outputs
        assert call.kwargs["run_facets"]["externalQuery"].externalQueryId == "qid-1"
        assert call.kwargs["run_facets"]["externalQuery"].source == "postgres://host/db"
        assert call.kwargs["job_facets"]["sql"] is parsed_sql_facet

        adapter = self.mock_listener.return_value.adapter
        assert adapter.emit.call_args_list == [
            mock.call(mock.sentinel.start_event),
            mock.call(mock.sentinel.end_event),
        ]

    def test_datasets_excluded_for_reporting_hook_only(self):
        class FakeHook:
            def get_connection(self, conn_id):
                return mock.MagicMock()

            def get_openlineage_database_info(self, connection):
                return mock.MagicMock()

        self.mock_ns.return_value = "postgres://host/db"
        in_table = OpenLineageDataset(namespace="ns", name="in_table")
        out_table = OpenLineageDataset(namespace="ns", name="out_table")
        self.mock_facets_fn.side_effect = lambda **_: OperatorLineage(inputs=[in_table], outputs=[out_table])
        rule = Rule(
            scope={"hook": f"{FakeHook.__module__}.{FakeHook.__name__}"},
            controls={"exclude_datasets": ["ns/in_table"]},
        )

        emit_lineage_from_sql_extras(
            task_instance=mock.MagicMock(dag_id="dag_id", task_id="task_id"),
            sql_extras=[_make_extra(sql="SELECT 1", hook=FakeHook()), _make_extra(sql="SELECT 2")],
            dataset_filter=DatasetFilter(tiers=((rule,),)),
        )

        first, second = self.mock_build.call_args_list
        assert (first.kwargs["inputs"], first.kwargs["outputs"]) == ([], [out_table])
        assert (second.kwargs["inputs"], second.kwargs["outputs"]) == ([in_table], [out_table])

    def test_multiple_queries_increment_counter(self):
        self.mock_ns.return_value = "postgres://host/db"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")
        self.mock_facets_fn.side_effect = lambda **kw: OperatorLineage(
            job_facets={"sql": sql_job.SQLJobFacet(query=kw.get("sql", ""))},
        )
        pair1 = (mock.MagicMock(), mock.MagicMock())
        pair2 = (mock.MagicMock(), mock.MagicMock())
        self.mock_build.side_effect = [pair1, pair2]

        extras = [
            _make_extra(sql="SELECT 1", job_id="qid-1"),
            _make_extra(sql="SELECT 2", job_id="qid-2"),
        ]
        emit_lineage_from_sql_extras(task_instance=mock_ti, sql_extras=extras)

        assert self.mock_build.call_count == 2
        first, second = self.mock_build.call_args_list
        assert first.kwargs["job_name"] == "dag_id.task_id.hll_query.1"
        assert second.kwargs["job_name"] == "dag_id.task_id.hll_query.2"

        adapter = self.mock_listener.return_value.adapter
        assert adapter.emit.call_args_list == [
            mock.call(pair1[0]),
            mock.call(pair1[1]),
            mock.call(pair2[0]),
            mock.call(pair2[1]),
        ]

    def test_sql_parsing_failure_falls_back_to_normalized_sql_facet(self):
        self.mock_ns.return_value = "ns"
        self.mock_facets_fn.side_effect = Exception("parse error")
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        result = emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT broken(", job_id="qid-1")],
        )

        assert result is None
        # When SQL parsing fails, a bare OperatorLineage with just the normalized SQL facet is
        # constructed; externalQuery is added from (job_id, namespace).
        self.mock_build.assert_called_once()
        call = self.mock_build.call_args
        assert call.kwargs["inputs"] == []
        assert call.kwargs["outputs"] == []
        assert call.kwargs["job_facets"]["sql"].query == SQLParser.normalize_sql("SELECT broken(")
        assert call.kwargs["run_facets"]["externalQuery"].externalQueryId == "qid-1"

    @mock.patch(f"{_MODULE}.log", autospec=True)
    def test_sql_parsing_failure_is_logged_as_warning(self, mock_log):
        self.mock_ns.return_value = "ns"
        self.mock_facets_fn.side_effect = Exception("parse error")
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT broken(", job_id="qid-1")],
        )

        mock_log.warning.assert_called_once()
        assert mock_log.warning.call_args.args[1:] == (1, "my_conn", self.mock_facets_fn.side_effect)

    @mock.patch(f"{_MODULE}.log", autospec=True)
    def test_database_info_failure_is_logged_as_warning_and_event_still_emitted(self, mock_log):
        hook = mock.MagicMock(spec=DbApiHook)
        hook.get_openlineage_database_info.side_effect = AttributeError("broken import")
        self.mock_ns.return_value = "ns"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1", hook=hook)],
        )

        mock_log.warning.assert_called_once()
        assert mock_log.warning.call_args.args[1] == "my_conn"
        assert str(mock_log.warning.call_args.args[2]) == "broken import"
        # Without database info SQL is not parsed, but the query event is still built and emitted
        # with just the SQL facet (and no externalQuery facet, as namespace is unknown).
        self.mock_facets_fn.assert_not_called()
        self.mock_build.assert_called_once()
        call = self.mock_build.call_args
        assert call.kwargs["inputs"] == []
        assert call.kwargs["outputs"] == []
        assert call.kwargs["job_facets"]["sql"].query == SQLParser.normalize_sql("SELECT 1")
        assert "externalQuery" not in call.kwargs["run_facets"]

    def test_sql_parser_is_built_once_per_hook(self):
        hook = mock.MagicMock(spec=DbApiHook)
        self.mock_ns.return_value = "ns"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql=f"SELECT {i}", hook=hook) for i in range(3)],
        )

        self.mock_get_parser.assert_called_once()
        assert self.mock_facets_fn.call_count == 3
        for call in self.mock_facets_fn.call_args_list:
            assert call.kwargs["sql_parser"] is self.mock_get_parser.return_value

    def test_sql_parsing_is_skipped_when_sql_parser_is_unavailable(self):
        self.mock_get_parser.return_value = None
        self.mock_ns.return_value = "ns"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1"), _make_extra(sql="SELECT 2")],
        )

        self.mock_facets_fn.assert_not_called()
        assert self.mock_build.call_count == 2

    @mock.patch(f"{_MODULE}.log", autospec=True)
    def test_hook_without_database_info_method_is_not_a_failure(self, mock_log):
        hook = mock.MagicMock(spec=["get_connection"])
        self.mock_ns.return_value = None
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1", hook=hook)],
        )

        mock_log.warning.assert_not_called()
        self.mock_build.assert_called_once()

    def test_no_namespace_skips_external_query_facet(self):
        """When namespace cannot be resolved, no externalQuery facet is added."""
        self.mock_ns.return_value = None
        self.mock_facets_fn.return_value = None
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1")],
        )

        self.mock_build.assert_called_once()
        assert "externalQuery" not in self.mock_build.call_args.kwargs["run_facets"]

    def test_failed_state_forwarded(self):
        self.mock_ns.return_value = "postgres://host/db"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")
        self.mock_facets_fn.return_value = OperatorLineage(
            job_facets={"sql": sql_job.SQLJobFacet(query="SELECT 1")},
        )

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1")],
            is_successful=False,
        )

        self.mock_build.assert_called_once()
        assert self.mock_build.call_args.kwargs["is_successful"] is False

    def test_emission_failure_does_not_raise(self, caplog):
        self.mock_ns.return_value = None
        self.mock_facets_fn.return_value = OperatorLineage()
        self.mock_listener.side_effect = Exception("listener unavailable")
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        with caplog.at_level(logging.WARNING, logger=_MODULE):
            result = emit_lineage_from_sql_extras(
                task_instance=mock_ti,
                sql_extras=[_make_extra(sql="SELECT 1")],
            )

        assert result is None
        assert "Failed to emit OpenLineage events for SQL hook lineage" in caplog.text

    def test_job_id_only_extra_is_processed(self):
        """An extra with only job_id (no SQL text) still builds and emits an event pair."""
        self.mock_conn_id.return_value = None
        self.mock_facets_fn.return_value = None
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="", job_id="external-123")],
        )

        # conn_id is None → namespace cannot be resolved → no externalQuery facet
        self.mock_build.assert_called_once()
        call = self.mock_build.call_args
        assert "externalQuery" not in call.kwargs["run_facets"]
        assert "sql" not in call.kwargs["job_facets"]

    def test_parser_run_facets_preserved_over_external_query(self):
        """Parser-produced externalQuery run facet is preserved (setdefault is a no-op)."""
        self.mock_ns.return_value = "ns"
        self.mock_conn_id.return_value = "conn"
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        parser_ext_query = external_query_run.ExternalQueryRunFacet(
            externalQueryId="parser-produced-id", source="parser-source"
        )
        self.mock_facets_fn.return_value = OperatorLineage(
            run_facets={"externalQuery": parser_ext_query},
        )

        emit_lineage_from_sql_extras(
            task_instance=mock_ti,
            sql_extras=[_make_extra(sql="SELECT 1", job_id="qid-1")],
        )

        call = self.mock_build.call_args
        assert call.kwargs["run_facets"]["externalQuery"] is parser_ext_query

    def test_different_hooks_same_conn_id_get_separate_db_info(self):
        """Two hooks sharing a conn_id but returning different database info are cached separately."""
        mock_ti = mock.MagicMock(dag_id="dag_id", task_id="task_id")

        hook_a = mock.MagicMock()
        hook_b = mock.MagicMock()

        db_info_a = mock.MagicMock()
        db_info_b = mock.MagicMock()
        hook_a.get_openlineage_database_info.return_value = db_info_a
        hook_b.get_openlineage_database_info.return_value = db_info_b

        self.mock_conn_id.return_value = "same_conn"
        self.mock_ns.side_effect = lambda db_info: f"ns_{id(db_info)}"
        self.mock_facets_fn.return_value = OperatorLineage()

        extras = [
            _make_extra(sql="SELECT 1", hook=hook_a),
            _make_extra(sql="SELECT 2", hook=hook_b),
        ]
        emit_lineage_from_sql_extras(task_instance=mock_ti, sql_extras=extras)

        # Both hooks should have had get_openlineage_database_info called
        hook_a.get_openlineage_database_info.assert_called_once()
        hook_b.get_openlineage_database_info.assert_called_once()


class TestCreateOlEventPair:
    @pytest.mark.parametrize(
        "root_job_type",
        [
            pytest.param(
                {"processingType": "BATCH", "integration": "AIRFLOW", "jobType": "DAG"}, id="root-type"
            ),
            pytest.param(None, id="unknown-root-type"),
        ],
    )
    @mock.patch(f"{_MODULE}._get_logical_date", autospec=True)
    @mock.patch(f"{_MODULE}.lineage_root_job_type", autospec=True)
    @mock.patch(f"{_MODULE}.lineage_root_job_namespace", autospec=True, return_value="root_ns")
    @mock.patch(f"{_MODULE}.lineage_root_job_name", autospec=True, return_value="root_job")
    @mock.patch(f"{_MODULE}.lineage_root_run_id", autospec=True, return_value=str(uuid4()))
    @mock.patch(f"{_MODULE}.lineage_job_name", autospec=True, return_value="dag_id.task_id")
    @mock.patch(f"{_MODULE}.lineage_run_id", autospec=True, return_value=str(uuid4()))
    def test_parent_run_facet_has_task_and_root_job_types(
        self,
        _mock_run_id,
        _mock_job_name,
        _mock_root_run_id,
        _mock_root_job_name,
        _mock_root_job_namespace,
        mock_root_job_type,
        _mock_logical_date,
        root_job_type,
    ):
        mock_root_job_type.return_value = root_job_type
        start, end = _create_ol_event_pair(
            task_instance=mock.MagicMock(), job_name="dag_id.task_id.hll_query.1", is_successful=True
        )

        for event in (start, end):
            parent_facet = event.run.facets["parent"]
            assert parent_facet.job.facets["jobType"].jobType == "TASK"
            assert parent_facet.job.facets["jobType"].integration == "AIRFLOW"
            assert parent_facet.job.facets["jobType"].processingType == "BATCH"
            if root_job_type is None:
                assert not parent_facet.root.job.facets
            else:
                assert parent_facet.root.job.facets["jobType"].jobType == "DAG"


@pytest.mark.enable_redact
@pytest.mark.parametrize("is_successful", [True, False], ids=["complete", "fail"])
@mock.patch.dict(os.environ, {}, clear=True)
@mock.patch(f"{_MODULE}.SQLParser.create_namespace", autospec=True, return_value="postgres://host/db")
@mock.patch(f"{_MODULE}.get_sql_parser_for_hook", autospec=True)
@mock.patch(f"{_MODULE}.get_openlineage_facets_with_sql", autospec=True)
@mock.patch(f"{_MODULE}.get_openlineage_listener", autospec=True)
def test_sql_event_pair_preserves_source_tags(
    mock_listener, mock_facets, _mock_parser, _mock_namespace, tmp_path, is_successful
):
    config_path = tmp_path / "openlineage.json"
    config_path.write_text("{}")
    os.environ["OPENLINEAGE_CONFIG"] = str(config_path)
    events_path = tmp_path / "events.jsonl"
    client = OpenLineageClient(
        transport=FileTransport(FileConfig(log_file_path=str(events_path), append=True)),
        config={"tags": {"run": {"configured": "present"}}},
    )
    masker = SecretsMasker()
    masker.add_mask("isolated-query-secret")
    mock_listener.return_value = SimpleNamespace(adapter=OpenLineageAdapter(client, secrets_masker=masker))
    facet = tags_run.TagsRunFacet(
        tags=[tags_run.TagsRunFacetFields("custom", "isolated-query-secret", "CUSTOM")]
    )
    facets = {"tags": facet}
    before = deepcopy(facets)
    mock_facets.return_value = OperatorLineage(run_facets=facets)
    logical_date = datetime(2024, 1, 1, tzinfo=UTC)
    dag_run = SimpleNamespace(logical_date=logical_date, clear_number=0, conf={})
    ti = SimpleNamespace(
        dag_id="dag",
        task_id="task",
        try_number=1,
        map_index=-1,
        logical_date=logical_date,
        dag_run=dag_run,
        get_template_context=lambda: {"dag_run": dag_run},
    )
    hook = SimpleNamespace(
        get_conn_id=lambda: "my_conn",
        get_connection=lambda _: mock.sentinel.connection,
        get_openlineage_database_info=lambda _: mock.sentinel.database_info,
    )
    extra = SimpleNamespace(
        context=hook, value={SqlJobHookLineageExtra.VALUE__SQL_STATEMENT.value: "SELECT 1"}
    )
    try:
        emit_lineage_from_sql_extras(task_instance=ti, sql_extras=[extra], is_successful=is_successful)
    finally:
        client.close()

    events = [json.loads(line) for line in events_path.read_text().splitlines()]
    assert [event["eventType"] for event in events] == ["START", "COMPLETE" if is_successful else "FAIL"]
    assert events[0]["run"]["runId"] == events[1]["run"]["runId"]
    for event in events:
        tags = event["run"]["facets"]["tags"]["tags"]
        assert {"key": "custom", "value": "***", "source": "CUSTOM"} in tags
        assert tags.count({"key": "configured", "value": "present", "source": "USER"}) == 1
        assert sum(tag["key"] == "openlineage_client_version" for tag in tags) == 1
    assert facets == before
    assert facets["tags"] is facet
