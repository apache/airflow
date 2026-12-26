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
from datetime import timedelta
from unittest import mock

import pytest

from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.io.transfer_stats import (
    COUNT_FIELDS,
    SCHEMA_VERSION,
    XCOM_KEY,
    TransferStats,
    build_lineage,
    build_transfer_stats,
    dump_streams,
    load_streams,
    publish_metrics,
    publish_transfer_stats,
    publish_xcom,
    strip_credentials,
)

TRANSFER_STATS_MODULE = "airflow.providers.common.io.transfer_stats"
STATS_PATH = f"{TRANSFER_STATS_MODULE}.Stats"
# Airflow 2 resolves Stats methods through a metaclass, which autospec cannot see.
STATS_METHODS = ["incr", "timing"]


def make_ti():
    return mock.Mock(spec_set=["xcom_push", "dag_id", "task_id"], dag_id="my_dag", task_id="copy")


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("postgres://user:secret@db:5432/app", "postgres://db:5432/app"),
        ("s3://key:secret@bucket/prefix/file.csv", "s3://bucket/prefix/file.csv"),
        ("s3://bucket/prefix/file.csv", "s3://bucket/prefix/file.csv"),
        ("file:///tmp/data.csv", "file:///tmp/data.csv"),
    ],
)
def test_strip_credentials(uri, expected):
    assert strip_credentials(uri) == expected


def test_uris_are_stripped_on_construction():
    stats = TransferStats(source_uri="sftp://u:p@host/in.csv", destination_uri="s3://a:b@bucket/out.csv")

    assert stats.source_uri == "sftp://host/in.csv"
    assert stats.destination_uri == "s3://bucket/out.csv"


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"rows_read": -1}, "rows_read must be a non-negative int"),
        ({"bytes_written": 1.5}, "bytes_written must be a non-negative int"),
        ({"files_read": True}, "files_read must be a non-negative int"),
        ({"duration_s": -0.1}, "duration_s must be non-negative"),
        ({"status": "running"}, "status must be"),
        ({"requeried_fields": ("rows_read", "row_count")}, "unknown names"),
    ],
)
def test_invalid_values_are_rejected(kwargs, match):
    with pytest.raises(ValueError, match=match):
        TransferStats(**kwargs)


def test_to_dict_keeps_known_fields_only():
    stats = TransferStats(stream="orders", rows_read=0, rows_written=10, requeried_fields=["rows_written"])

    assert stats.to_dict() == {
        "stream": "orders",
        "rows_read": 0,
        "rows_written": 10,
        "requeried_fields": ["rows_written"],
    }


def test_from_dict_ignores_fields_it_does_not_know():
    stats = TransferStats.from_dict({"stream": "orders", "rows_read": 3, "added_in_v2": "x"})

    assert stats == TransferStats(stream="orders", rows_read=3)


def test_build_transfer_stats_adds_what_the_operator_knows():
    stats = build_transfer_stats(
        {"rows_read": 1200, "rows_written": 1200},
        status="success",
        source_uri="s3://key:secret@bucket/orders.csv",
        destination_uri="postgres://db:5432/app",
        started_at="2026-12-22T10:00:00+00:00",
        ended_at="2026-12-22T10:00:02+00:00",
        duration_s=2.0,
        stream="orders",
        cursor_field="updated_at",
        cursor_value="2026-12-21",
    )

    assert stats == TransferStats(
        stream="orders",
        source_uri="s3://bucket/orders.csv",
        destination_uri="postgres://db:5432/app",
        rows_read=1200,
        rows_written=1200,
        started_at="2026-12-22T10:00:00+00:00",
        ended_at="2026-12-22T10:00:02+00:00",
        duration_s=2.0,
        cursor_field="updated_at",
        cursor_value="2026-12-21",
        status="success",
    )


@pytest.mark.parametrize(
    ("counts", "expected"),
    [
        pytest.param(None, {}, id="none"),
        pytest.param({}, {}, id="empty"),
        pytest.param({"rows_written": 0}, {"rows_written": 0}, id="zero-is-kept"),
        pytest.param(
            {"rows_read": 10, "bytes_written": 512}, {"rows_read": 10, "bytes_written": 512}, id="partial"
        ),
    ],
)
def test_build_transfer_stats_keeps_missing_counts_unknown(counts, expected):
    stats = build_transfer_stats(counts, status="success")

    assert {name: getattr(stats, name) for name in COUNT_FIELDS} == {
        name: expected.get(name) for name in COUNT_FIELDS
    }


@pytest.mark.parametrize("counts", [None, {"rows_written": 5}, {"row_count": 5}, {"rows_written": -1}])
def test_build_transfer_stats_drops_the_counts_of_a_failed_transfer(counts):
    stats = build_transfer_stats(counts, status="failed", duration_s=1.5)

    assert stats == TransferStats(status="failed", duration_s=1.5)


@pytest.mark.parametrize(
    "invalid",
    [
        {"row_count": 1},
        {"status": "success"},
        {"row_count": None},
        {"rows_read": -1},
        {"rows_read": True},
        {"bytes_read": 1.5},
        {"files_read": "3"},
    ],
)
@mock.patch(f"{TRANSFER_STATS_MODULE}.log", autospec=True)
def test_build_transfer_stats_logs_and_drops_invalid_counts(mock_log, invalid):
    stats = build_transfer_stats({"rows_written": 5, **invalid}, status="success")

    assert stats == TransferStats(rows_written=5, status="success")
    mock_log.warning.assert_called_once_with("Dropping transfer counts that are not valid: %r", invalid)


@mock.patch(f"{TRANSFER_STATS_MODULE}.log", autospec=True)
def test_build_transfer_stats_reads_a_count_of_none_as_unknown(mock_log):
    stats = build_transfer_stats({"rows_read": None, "rows_written": 5}, status="success")

    assert stats == TransferStats(rows_written=5, status="success")
    mock_log.warning.assert_not_called()


@pytest.mark.parametrize("counts", [5, -1, [("rows_written", 5)], "rows_written=5"])
@mock.patch(f"{TRANSFER_STATS_MODULE}.log", autospec=True)
def test_build_transfer_stats_reads_counts_that_are_not_a_mapping_as_unknown(mock_log, counts):
    stats = build_transfer_stats(counts, status="success", duration_s=1.5)

    assert stats == TransferStats(status="success", duration_s=1.5)
    mock_log.warning.assert_called_once_with("Dropping transfer counts that are not a mapping: %r", counts)


def test_streams_round_trip_through_json():
    streams = [
        TransferStats(
            stream="orders",
            rows_read=10,
            rows_written=10,
            duration_s=1.5,
            status="success",
            requeried_fields=("rows_written",),
        ),
        TransferStats(stream="customers", bytes_written=2048, status="failed"),
    ]

    payload = json.loads(json.dumps(dump_streams(streams)))

    assert payload["schema_version"] == SCHEMA_VERSION
    assert load_streams(payload) == streams


@pytest.mark.parametrize("payload", [{"streams": []}, {"schema_version": 99, "streams": []}])
def test_load_streams_rejects_unknown_schema_version(payload):
    with pytest.raises(ValueError, match="Unsupported transfer stats schema_version"):
        load_streams(payload)


def test_publish_xcom():
    ti = make_ti()
    stats = TransferStats(stream="orders", rows_written=5)

    publish_xcom(ti, [stats])

    ti.xcom_push.assert_called_once_with(
        key=XCOM_KEY,
        value={"schema_version": SCHEMA_VERSION, "streams": [{"stream": "orders", "rows_written": 5}]},
    )


@mock.patch(STATS_PATH, spec=STATS_METHODS)
def test_publish_metrics_emits_known_counts_only(mock_stats):
    stats = TransferStats(stream="orders", rows_written=5, bytes_written=0, duration_s=2.0, status="success")

    publish_metrics([stats], dag_id="my_dag", task_id="copy")

    tags = {"dag_id": "my_dag", "task_id": "copy", "stream": "orders", "status": "success"}
    assert mock_stats.incr.call_args_list == [
        mock.call("transfer.rows_written", 5, tags=tags),
        mock.call("transfer.bytes_written", 0, tags=tags),
    ]
    mock_stats.timing.assert_called_once_with("transfer.duration", timedelta(seconds=2), tags=tags)


@mock.patch(STATS_PATH, spec=STATS_METHODS)
def test_publish_metrics_without_stream_or_status(mock_stats):
    publish_metrics([TransferStats(rows_read=1)], dag_id="my_dag", task_id="copy")

    mock_stats.incr.assert_called_once_with(
        "transfer.rows_read", 1, tags={"dag_id": "my_dag", "task_id": "copy"}
    )
    mock_stats.timing.assert_not_called()


@mock.patch(STATS_PATH, spec=STATS_METHODS)
def test_publish_transfer_stats_publishes_to_xcom_and_metrics(mock_stats):
    ti = make_ti()
    stats = TransferStats(rows_written=5)

    publish_transfer_stats({"ti": ti}, [stats])

    ti.xcom_push.assert_called_once_with(key=XCOM_KEY, value=dump_streams([stats]))
    mock_stats.incr.assert_called_once_with(
        "transfer.rows_written", 5, tags={"dag_id": "my_dag", "task_id": "copy"}
    )


@mock.patch(STATS_PATH, spec=STATS_METHODS)
def test_publish_transfer_stats_never_fails_the_transfer(mock_stats):
    ti = make_ti()
    ti.xcom_push.side_effect = RuntimeError("XCom backend down")
    mock_stats.incr.side_effect = OSError("StatsD unreachable")

    publish_transfer_stats({"ti": ti}, [TransferStats(rows_written=5)])

    ti.xcom_push.assert_called_once()
    mock_stats.incr.assert_called_once()


@mock.patch(STATS_PATH, spec=STATS_METHODS)
def test_publish_transfer_stats_without_task_instance_publishes_nothing(mock_stats):
    publish_transfer_stats({}, [TransferStats(rows_written=5)])

    mock_stats.incr.assert_not_called()


class TestBuildLineage:
    src = Dataset(namespace="s3://in-bucket", name="orders.csv")
    dst = Dataset(namespace="postgres://db:5432", name="app.public.orders")

    def test_attaches_statistics_to_single_datasets(self):
        stats = TransferStats(rows_read=10, bytes_read=512, files_read=1, rows_written=10)

        lineage = build_lineage(stats, [self.src], [self.dst])

        (input_dataset,) = lineage.inputs
        (output_dataset,) = lineage.outputs
        assert (input_dataset.namespace, input_dataset.name) == ("s3://in-bucket", "orders.csv")
        in_facet = input_dataset.inputFacets["inputStatistics"]
        assert (in_facet.rowCount, in_facet.size, in_facet.fileCount) == (10, 512, 1)
        out_facet = output_dataset.outputFacets["outputStatistics"]
        assert (out_facet.rowCount, out_facet.size, out_facet.fileCount) == (10, None, None)

    def test_skips_a_side_with_several_datasets(self):
        other = Dataset(namespace="s3://in-bucket", name="customers.csv")
        stats = TransferStats(rows_read=10, rows_written=10)

        lineage = build_lineage(stats, [self.src, other], [self.dst])

        assert [d.inputFacets for d in lineage.inputs] == [{}, {}]
        assert "outputStatistics" in lineage.outputs[0].outputFacets

    @pytest.mark.parametrize("stats", [None, TransferStats(stream="orders")])
    def test_skips_unknown_counts(self, stats):
        lineage = build_lineage(stats, [self.src], [self.dst])

        assert lineage.inputs[0].inputFacets == {}
        assert lineage.outputs[0].outputFacets == {}
