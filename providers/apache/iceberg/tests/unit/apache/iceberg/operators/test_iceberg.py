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
import subprocess
import sys
import uuid
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from airflow.providers.apache.iceberg.operators.iceberg import (
    IcebergWriteOperator,
    _lineage_uri,
    _path_conn_id,
)
from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, ObjectStoragePath

from unit.apache.iceberg.conftest import (
    NESTED_TABLE_NAME,
    SQL_CONN_ID,
    TABLE_NAME,
    TYPED_TABLE_NAME,
    make_rows,
    read_rows,
)

DAY = "booking_date = '2026-11-30'"


@pytest.fixture
def context():
    ti = mock.MagicMock(spec=["dag_id", "run_id", "task_id", "map_index", "try_number"])
    ti.configure_mock(
        dag_id="transactions", run_id="manual__2026-11-30", task_id="iceberg_land", map_index=-1, try_number=2
    )
    return {"ti": ti}


@pytest.fixture
def staging(tmp_path):
    path = tmp_path / "staging"
    path.mkdir()
    return path


def write_parquet(path, table: pa.Table) -> str:
    pq.write_table(table, path)
    return f"file://{path}"


def make_operator(**kwargs) -> IcebergWriteOperator:
    kwargs.setdefault("table_name", TABLE_NAME)
    return IcebergWriteOperator(task_id="iceberg_land", iceberg_conn_id=SQL_CONN_ID, **kwargs)


class TestIcebergWriteOperatorInit:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            pytest.param({"mode": "merge"}, "Unsupported mode", id="unknown-mode"),
            pytest.param({"source_format": "avro"}, "Unsupported source_format", id="unknown-format"),
            pytest.param({"on_empty_source": "ignore"}, "Unsupported on_empty_source", id="unknown-on-empty"),
            pytest.param({"mode": "overwrite"}, "requires overwrite_filter", id="overwrite-without-filter"),
            pytest.param(
                {"overwrite_filter": DAY}, "overwrite_filter is only supported", id="filter-without-overwrite"
            ),
            pytest.param({"upsert_keys": ["id"]}, "upsert_keys is only supported", id="keys-without-upsert"),
        ],
    )
    def test_invalid_arguments(self, kwargs, match):
        with pytest.raises(ValueError, match=match):
            make_operator(source="file:///data.parquet", **kwargs)

    def test_hook_uses_connection_ids(self):
        operator = make_operator(source="file:///data.parquet", aws_conn_id="aws_test")

        assert operator.hook.conn_id == SQL_CONN_ID
        assert operator.hook.aws_conn_id == "aws_test"


class FakeFileSystem:
    """Stands in for an object store filesystem; only ``glob`` is used to resolve sources."""

    def __init__(self, matches: list[str]):
        self.matches = matches

    def glob(self, pattern: str) -> list[str]:
        return self.matches


class TestIcebergWriteOperatorSourcePaths:
    """Source resolution needs no catalog, so these tests also run on older Airflow versions."""

    @pytest.fixture
    def fake_fs(self):
        fs = FakeFileSystem(["bucket/staging/part-1.parquet", "bucket/staging/part-2.parquet"])
        with mock.patch.object(ObjectStoragePath, "fs", new=property(lambda self: fs)):
            yield fs

    @pytest.mark.parametrize(
        ("source", "source_conn_id", "expected_conn_id"),
        [
            pytest.param("s3://uri_conn@bucket/staging/part-*.parquet", None, "uri_conn", id="glob-uri-conn"),
            pytest.param("s3://uri_conn@bucket/staging/part-1.parquet", None, "uri_conn", id="file-uri-conn"),
            pytest.param("s3://bucket/staging/part-*.parquet", "src_conn", "src_conn", id="glob-source-conn"),
        ],
    )
    def test_connection_is_kept(self, fake_fs, source, source_conn_id, expected_conn_id):
        operator = make_operator(source=source, source_conn_id=source_conn_id)

        paths = operator._resolve_source_paths()

        assert paths
        assert {_path_conn_id(path) for path in paths} == {expected_conn_id}
        assert {_lineage_uri(path) for path in paths} <= {
            "s3://bucket/staging/part-1.parquet",
            "s3://bucket/staging/part-2.parquet",
        }

    def test_unmatched_glob_fails_by_default(self, fake_fs):
        fake_fs.matches = []

        with pytest.raises(FileNotFoundError, match="allow_unmatched_globs"):
            make_operator(source="s3://bucket/late/*.parquet")._resolve_source_paths()

    def test_empty_source_list_fails_by_default(self):
        with pytest.raises(FileNotFoundError, match="empty list.*allow_unmatched_globs"):
            make_operator(source=[])._resolve_source_paths()

    def test_empty_source_list_allowed(self, caplog):
        assert make_operator(source=[], allow_unmatched_globs=True)._resolve_source_paths() == []
        assert "source is an empty list" in caplog.text

    def test_unmatched_glob_allowed(self, fake_fs, caplog):
        fake_fs.matches = []

        paths = make_operator(
            source="s3://bucket/late/*.parquet", allow_unmatched_globs=True
        )._resolve_source_paths()

        assert paths == []
        assert "No files match s3://bucket/late/*.parquet" in caplog.text

    def test_local_glob_without_scheme(self, staging):
        (staging / "part-1.parquet").touch()

        paths = make_operator(source=f"{staging}/part-*.parquet")._resolve_source_paths()

        assert [_lineage_uri(path) for path in paths] == [f"file://{staging}/part-1.parquet"]
        assert paths[0].exists()


class TestIcebergWriteOperatorExecute:
    def test_overwrite_day_with_extra_columns(self, iceberg_table, staging, context):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [2]))
        source = write_parquet(staging / "run.parquet", make_rows("2026-11-30", [3, 4]))

        result = make_operator(
            source=source,
            mode="overwrite",
            overwrite_filter=DAY,
            extra_columns={"_batch_id": "run-1", "amount": 9.5},
        ).execute(context)

        table = iceberg_table.load_table(TABLE_NAME)
        assert result == {
            "rows_written": 2,
            "snapshot_id": table.current_snapshot().snapshot_id,
            "table": TABLE_NAME,
        }
        assert [
            (r["booking_date"], r["id"], r["amount"], r["_batch_id"]) for r in read_rows(iceberg_table)
        ] == [
            ("2026-11-29", 1, 1.0, None),
            ("2026-11-30", 3, 9.5, "run-1"),
            ("2026-11-30", 4, 9.5, "run-1"),
        ]
        summary = table.current_snapshot().summary
        assert {
            key: summary[key]
            for key in summary.additional_properties
            if key.startswith("airflow.") and key != "airflow.write_id"
        } == {
            "airflow.dag_id": "transactions",
            "airflow.run_id": "manual__2026-11-30",
            "airflow.task_id": "iceberg_land",
            "airflow.map_index": "-1",
            "airflow.try_number": "2",
        }
        assert len(summary["airflow.write_id"]) == 32

    def test_glob_and_list_sources_are_combined(self, iceberg_table, staging, context):
        write_parquet(staging / "part-1.parquet", make_rows("2026-11-30", [1]))
        write_parquet(staging / "part-2.parquet", make_rows("2026-11-30", [2]))
        single = write_parquet(staging / "other.parquet", make_rows("2026-11-30", [3]))

        result = make_operator(source=[f"file://{staging}/part-*.parquet", single]).execute(context)

        assert result["rows_written"] == 3
        assert [row["id"] for row in read_rows(iceberg_table)] == [1, 2, 3]

    @pytest.mark.parametrize(
        ("source_format", "filename", "content"),
        [
            pytest.param("csv", "data.csv", "booking_date,id,amount\n2026-11-30,1,1.5\n", id="csv"),
            pytest.param(
                "json",
                "data.json",
                json.dumps({"booking_date": "2026-11-30", "id": 1, "amount": 1.5}) + "\n",
                id="json",
            ),
        ],
    )
    def test_text_formats(self, iceberg_table, staging, context, source_format, filename, content):
        (staging / filename).write_text(content)

        make_operator(source=f"file://{staging / filename}", source_format=source_format).execute(context)

        assert read_rows(iceberg_table) == [
            {"booking_date": "2026-11-30", "id": 1, "amount": 1.5, "_batch_id": None}
        ]

    def test_upsert(self, iceberg_table, staging, context):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [1]))
        source = write_parquet(
            staging / "changes.parquet",
            pa.table({"booking_date": ["2026-11-30"] * 2, "id": [1, 2], "amount": [10.0, 2.0]}),
        )

        result = make_operator(
            source=source, mode="upsert", upsert_keys=["id"], extra_columns={"_batch_id": "b1"}
        ).execute(context)

        assert result["rows_written"] == 2
        assert [(row["id"], row["amount"]) for row in read_rows(iceberg_table)] == [(1, 10.0), (2, 2.0)]

    @pytest.mark.parametrize(
        ("source_format", "files"),
        [
            pytest.param(
                "json",
                {"data.json": '{"booking_date": "2026-11-30", "id": 1}\n'},
                id="json-file-without-key",
            ),
            pytest.param(
                "csv",
                {
                    "part-1.csv": "booking_date,id,amount\n2026-11-30,1,5.0\n",
                    "part-2.csv": "booking_date,id\n2026-11-30,2\n",
                },
                id="csv-glob-with-differing-columns",
            ),
        ],
    )
    def test_upsert_refuses_a_file_missing_a_column(
        self, iceberg_table, staging, context, source_format, files
    ):
        iceberg_table.write_table(
            TABLE_NAME, make_rows("2026-11-30", [1]).append_column("_batch_id", pa.array(["b0"]))
        )
        for name, content in files.items():
            (staging / name).write_text(content)

        with pytest.raises(
            ValueError, match=r"\.(json|csv) is missing column\(s\) of landing.transactions: amount"
        ):
            make_operator(
                source=f"file://{staging}/*.{source_format}",
                source_format=source_format,
                mode="upsert",
                extra_columns={"_batch_id": "b1"},
            ).execute(context)
        assert read_rows(iceberg_table)[0]["amount"] == 1.0

    def test_upsert_from_json(self, iceberg_table, staging, context):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [1]))
        (staging / "data.json").write_text('{"booking_date": "2026-11-30", "id": 1, "amount": 7.5}\n')

        make_operator(
            source=f"file://{staging}/data.json",
            source_format="json",
            mode="upsert",
            extra_columns={"_batch_id": "b1"},
        ).execute(context)

        assert [(row["id"], row["amount"], row["_batch_id"]) for row in read_rows(iceberg_table)] == [
            (1, 7.5, "b1")
        ]

    def test_parquet_files_with_different_integer_widths(self, iceberg_table, staging, context):
        write_parquet(staging / "part-1.parquet", make_rows("2026-11-30", [1]))
        write_parquet(
            staging / "part-2.parquet",
            make_rows("2026-11-30", [2]).set_column(1, "id", pa.array([2], type=pa.int64())),
        )

        result = make_operator(source=f"file://{staging}/part-*.parquet").execute(context)

        assert result["rows_written"] == 2

    def test_csv_empty_field_is_null_and_quoted_empty_is_empty_string(self, iceberg_table, staging, context):
        (staging / "data.csv").write_text(
            'booking_date,id,amount,_batch_id\n2026-11-30,1,,\n2026-11-30,2,,""\n'
        )

        make_operator(source=f"file://{staging}/data.csv", source_format="csv").execute(context)

        assert [(row["amount"], row["_batch_id"]) for row in read_rows(iceberg_table)] == [
            (None, None),
            (None, ""),
        ]

    @pytest.mark.parametrize(
        ("source_format", "content"),
        [
            pytest.param(
                "csv",
                "id,day,at,ts,local_ts,key,code\n"
                "1,2026-11-30,10:15:30,2026-11-30 10:00:00,2026-11-30 10:00:00,{key},abcd\n"
                "2,,,2026-11-30T10:00:00+02:00,,,\n",
                id="csv",
            ),
            pytest.param(
                "json",
                '{{"id": 1, "day": "2026-11-30", "at": "10:15:30", "ts": "2026-11-30 10:00:00", '
                '"local_ts": "2026-11-30 10:00:00", "key": "{key}", "code": "abcd"}}\n'
                '{{"id": 2, "ts": "2026-11-30T10:00:00+02:00"}}\n',
                id="json",
            ),
        ],
    )
    def test_text_formats_into_types_the_readers_cannot_parse(
        self, typed_table, staging, context, source_format, content
    ):
        key = uuid.uuid4()
        (staging / f"data.{source_format}").write_text(content.format(key=key))

        make_operator(
            source=f"file://{staging}/data.{source_format}",
            source_format=source_format,
            table_name=TYPED_TABLE_NAME,
        ).execute(context)

        rows = sorted(
            typed_table.load_table(TYPED_TABLE_NAME).scan().to_arrow().to_pylist(), key=lambda r: r["id"]
        )
        utc = datetime.UTC
        assert rows == [
            {
                "id": 1,
                "day": datetime.date(2026, 11, 30),
                "at": datetime.time(10, 15, 30),
                "ts": datetime.datetime(2026, 11, 30, 10, tzinfo=utc),
                "local_ts": datetime.datetime(2026, 11, 30, 10),
                "key": key,
                "code": b"abcd",
            },
            {
                "id": 2,
                "day": None,
                "at": None,
                "ts": datetime.datetime(2026, 11, 30, 8, tzinfo=utc),
                "local_ts": None,
                "key": None,
                "code": None,
            },
        ]

    def test_csv_keeps_na_and_null_strings(self, iceberg_table, staging, context):
        (staging / "data.csv").write_text(
            "booking_date,id,amount,_batch_id\n2026-11-30,1,,NA\n2026-11-30,2,,null\n2026-11-30,3,,N/A\n"
        )

        make_operator(source=f"file://{staging}/data.csv", source_format="csv").execute(context)

        assert [row["_batch_id"] for row in read_rows(iceberg_table)] == ["NA", "null", "N/A"]

    def test_csv_na_in_numeric_column_fails(self, iceberg_table, staging, context):
        (staging / "data.csv").write_text("booking_date,id,amount\n2026-11-30,1,NA\n")

        with pytest.raises(pa.ArrowInvalid, match="invalid value 'NA'"):
            make_operator(source=f"file://{staging}/data.csv", source_format="csv").execute(context)

    def test_csv_quoted_line_breaks_across_blocks(self, iceberg_table, staging, context):
        rows = 60_000
        lines = ["booking_date,id,amount,_batch_id"] + [
            f'2026-11-30,{i},1.0,"street {i}\n5,b"' for i in range(rows)
        ]
        (staging / "data.csv").write_text("\n".join(lines) + "\n")
        assert (staging / "data.csv").stat().st_size > 1_000_000

        result = make_operator(source=f"file://{staging}/data.csv", source_format="csv").execute(context)

        assert result["rows_written"] == rows
        assert read_rows(iceberg_table)[1]["_batch_id"] == "street 1\n5,b"

    @pytest.mark.parametrize(
        "content",
        [
            pytest.param('{"id": 1}\n', id="nested-columns-absent"),
            pytest.param(
                '{"id": 1, "info": {"a": 1, "b": 2, "day": "2026-11-30"}, "tags": ["x", "y"]}\n',
                id="nested-columns-present",
            ),
        ],
    )
    def test_json_into_table_with_nested_columns(self, nested_table, staging, context, content):
        (staging / "data.json").write_text(content)

        make_operator(
            source=f"file://{staging}/data.json", source_format="json", table_name=NESTED_TABLE_NAME
        ).execute(context)

        row = nested_table.load_table(NESTED_TABLE_NAME).scan().to_arrow().to_pylist()[0]
        assert row["id"] == 1
        if "info" in content:
            assert row["info"] == {"a": 1, "b": 2, "day": datetime.date(2026, 11, 30)}
            assert row["tags"] == ["x", "y"]

    @pytest.mark.parametrize("source_format", ["json", "parquet"])
    def test_upsert_refuses_a_file_missing_a_struct_field(
        self, nested_table, staging, context, source_format
    ):
        nested_table.write_table(NESTED_TABLE_NAME, pa.table({"id": [1], "info": [{"a": 1, "b": 2}]}))
        if source_format == "json":
            (staging / "data.json").write_text('{"id": 1, "info": {"a": 9}, "tags": [], "attrs": null}\n')
        else:
            write_parquet(
                staging / "data.parquet",
                pa.table(
                    {
                        "id": [1],
                        "info": [{"a": 9}],
                        "tags": pa.array([[]], type=pa.list_(pa.string())),
                        "attrs": pa.array([None], type=pa.map_(pa.string(), pa.int64())),
                    }
                ),
            )

        with pytest.raises(ValueError, match=r"data\.\w+ is missing column\(s\) of landing.nested: info.b"):
            make_operator(
                source=f"file://{staging}/data.{source_format}",
                source_format=source_format,
                table_name=NESTED_TABLE_NAME,
                mode="upsert",
            ).execute(context)
        assert nested_table.load_table(NESTED_TABLE_NAME).scan().to_arrow().to_pylist()[0]["info"]["b"] == 2

    def test_old_pyiceberg_points_to_write_extra(self, iceberg_table, staging, context):
        source = write_parquet(staging / "data.parquet", make_rows("2026-11-30", [1]))

        with mock.patch("pyiceberg.__version__", "0.11.1"):
            with pytest.raises(AirflowOptionalProviderFeatureException, match=r"\[write\]"):
                make_operator(source=source).execute(context)
        assert read_rows(iceberg_table) == []

    def test_overwrite_with_rows_outside_filter_fails(self, iceberg_table, staging, context):
        source = write_parquet(
            staging / "two-days.parquet",
            pa.concat_tables([make_rows("2026-11-29", [1]), make_rows("2026-11-30", [2])]),
        )

        with pytest.raises(ValueError, match="do not match overwrite_filter"):
            make_operator(source=source, mode="overwrite", overwrite_filter=DAY).execute(context)
        assert read_rows(iceberg_table) == []

    def test_missing_source_file_fails(self, iceberg_table, staging, context):
        with pytest.raises(FileNotFoundError):
            make_operator(source=f"file://{staging}/missing.parquet").execute(context)


class TestIcebergWriteOperatorEmptySource:
    @pytest.fixture
    def existing_rows(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [2]))
        return iceberg_table

    @pytest.fixture
    def empty_file(self, staging):
        return write_parquet(staging / "empty.parquet", make_rows("2026-11-30", []))

    def test_delete_filtered_removes_the_day(self, existing_rows, empty_file, context):
        result = make_operator(source=empty_file, mode="overwrite", overwrite_filter=DAY).execute(context)

        table = existing_rows.load_table(TABLE_NAME)
        assert result == {
            "rows_written": 0,
            "snapshot_id": table.current_snapshot().snapshot_id,
            "table": TABLE_NAME,
        }
        assert table.current_snapshot().summary["airflow.task_id"] == "iceberg_land"
        assert [row["id"] for row in read_rows(existing_rows)] == [1]

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param(
                {"mode": "overwrite", "overwrite_filter": DAY, "on_empty_source": "skip"}, id="skip"
            ),
            pytest.param({}, id="delete-filtered-without-filter"),
        ],
    )
    def test_table_is_left_untouched(self, existing_rows, staging, context, kwargs):
        snapshot_before = existing_rows.load_table(TABLE_NAME).current_snapshot().snapshot_id

        result = make_operator(
            source=f"file://{staging}/nothing-*.parquet", allow_unmatched_globs=True, **kwargs
        ).execute(context)

        assert result == {"rows_written": 0, "snapshot_id": None, "table": TABLE_NAME}
        assert existing_rows.load_table(TABLE_NAME).current_snapshot().snapshot_id == snapshot_before

    def test_delete_filtered_matching_nothing_reports_no_snapshot(self, existing_rows, staging, context):
        source = write_parquet(staging / "empty.parquet", make_rows("2026-12-01", []))

        result = make_operator(
            source=source, mode="overwrite", overwrite_filter="booking_date = '2026-12-01'"
        ).execute(context)

        assert result == {"rows_written": 0, "snapshot_id": None, "table": TABLE_NAME}

    @pytest.mark.parametrize("overwrite_filter", ["", "  "])
    def test_blank_filter_fails_even_when_source_is_empty(
        self, existing_rows, empty_file, context, overwrite_filter
    ):
        with pytest.raises(ValueError, match="refusing to overwrite the whole table"):
            make_operator(source=empty_file, mode="overwrite", overwrite_filter=overwrite_filter).execute(
                context
            )
        assert [row["id"] for row in read_rows(existing_rows)] == [1, 2]

    def test_fail(self, existing_rows, empty_file, context):
        with pytest.raises(ValueError, match="has no rows"):
            make_operator(source=empty_file, on_empty_source="fail").execute(context)


class TestIcebergWriteOperatorOpenLineage:
    def test_inputs_and_output(self, iceberg_table, staging, context):
        source = write_parquet(staging / "run.parquet", make_rows("2026-11-30", [1]))
        operator = make_operator(source=source)
        operator.execute(context)

        lineage = operator.get_openlineage_facets_on_complete(mock.sentinel.task_instance)

        location = iceberg_table.load_table(TABLE_NAME).location()
        assert lineage.inputs == [Dataset(namespace="file", name=str(staging / "run.parquet"))]
        assert lineage.outputs == [Dataset(namespace="file", name=location.removeprefix("file://"))]


def test_operator_import_without_pyarrow_points_to_write_extra():
    code = (
        "import sys; sys.modules['pyarrow'] = None\n"
        "try:\n"
        "    import airflow.providers.apache.iceberg.operators.iceberg\n"
        "except Exception as e:\n"
        "    print(type(e).__name__, e)\n"
    )

    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert "AirflowOptionalProviderFeatureException" in result.stdout, result.stderr
    assert "apache-airflow-providers-apache-iceberg[write]" in result.stdout
