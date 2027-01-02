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

from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
import requests_mock
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    DateType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestamptzType,
)

from airflow.models import Connection
from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook

LOAD_CATALOG = "airflow.providers.apache.iceberg.hooks.iceberg.load_catalog"


@pytest.fixture
def iceberg_connection(create_connection_without_db):
    """Create a standard Iceberg connection for tests."""
    create_connection_without_db(
        Connection(
            conn_id="iceberg_default",
            conn_type="iceberg",
            host="https://api.iceberg.io/ws/v1",
            login="my_client_id",
            password="my_client_secret",
            extra='{"warehouse": "s3://my-warehouse/"}',
        )
    )


@pytest.fixture
def iceberg_connection_no_creds(create_connection_without_db):
    """Create an Iceberg connection without OAuth2 credentials."""
    create_connection_without_db(
        Connection(
            conn_id="iceberg_default",
            conn_type="iceberg",
            host="https://local-catalog.example.com",
        )
    )


def _make_mock_catalog():
    """Create a mock catalog with spec matching the real Catalog interface."""
    from pyiceberg.catalog.rest import RestCatalog

    return MagicMock(spec=RestCatalog)


def _make_mock_table():
    """Create a mock table with spec matching the real Table interface."""
    from pyiceberg.table import Table

    return MagicMock(spec=Table)


def _make_mock_schema(arrow_schema):
    """Create a mock Iceberg schema with spec matching the real Schema interface."""
    from pyiceberg.schema import Schema

    mock_schema = MagicMock(spec=Schema)
    mock_schema.as_arrow.return_value = arrow_schema
    return mock_schema


def _make_hook_with_mock_catalog(mock_catalog):
    """Create a hook with a pre-populated cached_property for catalog."""
    hook = IcebergHook()
    # Bypass cached_property by writing directly to instance __dict__
    hook.__dict__["catalog"] = mock_catalog
    return hook


class TestIcebergHookCatalogConfig:
    """Test catalog configuration from Airflow connection."""

    def test_catalog_from_connection_fields(self, iceberg_connection):
        """Catalog is configured from host, login, password."""
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            catalog = hook.get_conn()

            mock_load.assert_called_once_with(
                "iceberg_default",
                warehouse="s3://my-warehouse/",
                uri="https://api.iceberg.io/ws/v1",
                type="rest",
                credential="my_client_id:my_client_secret",
            )
            assert catalog is mock_load.return_value

    def test_catalog_merges_extra_properties(self, create_connection_without_db):
        """Extra JSON properties (warehouse, S3 config) are merged into catalog config."""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="https://api.iceberg.io/ws/v1",
                login="client",
                password="secret",
                extra='{"warehouse": "s3://bucket/", "s3.region": "us-east-1"}',
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert call_kwargs["warehouse"] == "s3://bucket/"
            assert call_kwargs["s3.region"] == "us-east-1"

    def test_catalog_without_credentials(self, iceberg_connection_no_creds):
        """Catalog works without OAuth2 credentials (e.g., local/unsigned catalogs)."""
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert "credential" not in call_kwargs
            assert call_kwargs["uri"] == "https://local-catalog.example.com"

    def test_extra_cannot_override_uri(self, create_connection_without_db):
        """Connection host always wins over uri in extra."""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="https://correct-host.example.com",
                extra='{"uri": "https://wrong-host.example.com"}',
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert call_kwargs["uri"] == "https://correct-host.example.com"

    def test_extra_cannot_override_uri_when_empty(self, create_connection_without_db):
        """Connection host should not override if it's empty"""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="",
                extra='{"uri": "https://wrong-host.example.com"}',
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert call_kwargs["uri"] == "https://wrong-host.example.com"

    def test_extra_can_override_catalog_type(self, create_connection_without_db):
        """Extra can set catalog type to non-REST (e.g., glue)."""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="https://glue.example.com",
                extra='{"type": "glue"}',
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert call_kwargs["type"] == "glue"

    def test_non_rest_catalog_skips_credential(self, create_connection_without_db):
        """Non-REST catalogs (glue, bigquery) don't get the credential field."""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="https://glue.example.com",
                login="some_user",
                password="some_pass",
                extra='{"type": "glue"}',
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert "credential" not in call_kwargs

    def test_partial_credentials_warns(self, create_connection_without_db, caplog):
        """Only login or only password logs a warning."""
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                host="https://api.iceberg.io/ws/v1",
                login="client_id_only",
            )
        )
        hook = IcebergHook()
        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert "credential" not in call_kwargs
        assert "Both are required" in caplog.text


class TestIcebergHookCatalog:
    """Test catalog introspection methods."""

    def test_list_namespaces(self):
        """list_namespaces returns dotted namespace strings."""
        mock_cat = _make_mock_catalog()
        mock_cat.list_namespaces.return_value = [("default",), ("analytics", "raw")]
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.list_namespaces()

        assert result == ["default", "analytics.raw"]

    def test_list_tables(self):
        """list_tables returns fully-qualified table names."""
        mock_cat = _make_mock_catalog()
        mock_cat.list_tables.return_value = [
            ("analytics", "events"),
            ("analytics", "users"),
        ]
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.list_tables("analytics")

        assert result == ["analytics.events", "analytics.users"]
        mock_cat.list_tables.assert_called_once_with("analytics")

    def test_table_exists_true(self):
        """table_exists returns True for existing table."""
        mock_cat = _make_mock_catalog()
        mock_cat.table_exists.return_value = True
        hook = _make_hook_with_mock_catalog(mock_cat)

        assert hook.table_exists("analytics.events") is True

    def test_table_exists_false(self):
        """table_exists returns False for missing table."""
        mock_cat = _make_mock_catalog()
        mock_cat.table_exists.return_value = False
        hook = _make_hook_with_mock_catalog(mock_cat)

        assert hook.table_exists("analytics.missing") is False

    def test_load_table(self):
        """load_table delegates to catalog.load_table."""
        mock_cat = _make_mock_catalog()
        mock_table = _make_mock_table()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.load_table("db.my_table")

        assert result is mock_table
        mock_cat.load_table.assert_called_once_with("db.my_table")

    def test_load_table_rejects_unqualified_name(self):
        """load_table raises ValueError for names without a namespace."""
        hook = _make_hook_with_mock_catalog(_make_mock_catalog())

        with pytest.raises(ValueError, match="namespace.table"):
            hook.load_table("bare_table")

    def test_get_table_schema(self):
        """get_table_schema returns list of {name, type} dicts matching DbApiHook contract."""
        mock_table = _make_mock_table()
        mock_table.schema.return_value = Schema(
            NestedField(1, "id", LongType()),
            NestedField(2, "name", StringType()),
            NestedField(3, "created_at", TimestamptzType()),
        )

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_table_schema("db.my_table")

        assert result == [
            {"name": "id", "type": "long"},
            {"name": "name", "type": "string"},
            {"name": "created_at", "type": "timestamptz"},
        ]

    def test_get_table_schema_nested_types(self):
        """Nested types (struct, list, map) are stringified correctly."""
        address_type = StructType(NestedField(6, "city", StringType()), NestedField(7, "zip", StringType()))
        mock_table = _make_mock_table()
        mock_table.schema.return_value = Schema(
            NestedField(1, "tags", ListType(4, StringType())),
            NestedField(2, "metadata", MapType(5, StringType(), 8, StringType())),
            NestedField(3, "address", address_type),
        )

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_table_schema("db.nested_table")

        assert result == [
            {"name": "tags", "type": "list<string>"},
            {"name": "metadata", "type": "map<string, string>"},
            {"name": "address", "type": str(address_type)},
        ]

    def test_get_partition_spec(self):
        """get_partition_spec returns field names and transforms."""
        mock_table = _make_mock_table()
        mock_table.spec.return_value = PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=DayTransform(), name="event_day"),
            PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="region_part"),
        )
        mock_table.schema.return_value = Schema(
            NestedField(1, "event_date", DateType()), NestedField(2, "region", StringType())
        )

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_partition_spec("db.partitioned_table")

        assert result == [
            {"field": "event_date", "transform": "day"},
            {"field": "region", "transform": "identity"},
        ]

    def test_get_partition_spec_no_partitions(self):
        """Unpartitioned table returns empty list."""
        mock_table = _make_mock_table()
        mock_table.spec.return_value = PartitionSpec()
        mock_table.schema.return_value = Schema()

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_partition_spec("db.unpartitioned_table")

        assert result == []

    def test_get_table_properties(self):
        """get_table_properties returns dict of string key-value pairs."""
        mock_table = _make_mock_table()
        mock_table.properties = {
            "format-version": "2",
            "write.format.default": "parquet",
        }

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_table_properties("db.my_table")

        assert result == {
            "format-version": "2",
            "write.format.default": "parquet",
        }

    def test_get_snapshots_returns_most_recent_first(self):
        """get_snapshots returns snapshots in reverse chronological order."""
        mock_arrow = MagicMock(spec=["__len__", "slice", "to_pylist"])
        mock_arrow.__len__ = lambda s: 3
        mock_arrow.to_pylist.return_value = [
            {"snapshot_id": 1, "committed_at": "2024-01-01"},
            {"snapshot_id": 2, "committed_at": "2024-06-01"},
            {"snapshot_id": 3, "committed_at": "2024-12-01"},
        ]

        mock_table = _make_mock_table()
        mock_table.inspect.snapshots.return_value = mock_arrow

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_snapshots("db.my_table")

        assert len(result) == 3
        # Most recent first
        assert result[0]["snapshot_id"] == 3
        assert result[2]["snapshot_id"] == 1

    def test_get_snapshots_respects_limit(self):
        """Limit parameter caps the number of returned snapshots, taking the most recent."""
        mock_arrow = MagicMock(spec=["__len__", "slice", "to_pylist"])
        mock_arrow.__len__ = lambda s: 20
        # When sliced to last 5 items (offset=15, length=5), return those
        mock_arrow.slice.return_value.to_pylist.return_value = [{"snapshot_id": i} for i in range(15, 20)]

        mock_table = _make_mock_table()
        mock_table.inspect.snapshots.return_value = mock_arrow

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_snapshots("db.my_table", limit=5)

        assert len(result) == 5
        # Most recent first (reversed from chronological)
        assert result[0]["snapshot_id"] == 19
        assert result[4]["snapshot_id"] == 15
        mock_arrow.slice.assert_called_once_with(offset=15, length=5)


class TestIcebergHookAppend:
    """Unit tests for IcebergHook.append (mocked catalog)."""

    ARROW_SCHEMA = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string(), nullable=True)]
    )

    NESTED_SCHEMA = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field(
                "addr",
                pa.struct([pa.field("city", pa.string()), pa.field("zip", pa.int64(), nullable=False)]),
            ),
        ]
    )

    def _hook(self, arrow_schema=None):
        mock_table = _make_mock_table()
        mock_table.schema.return_value = _make_mock_schema(arrow_schema or self.ARROW_SCHEMA)
        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        return _make_hook_with_mock_catalog(mock_cat), mock_cat, mock_table

    def test_append_dicts_writes_aligned_table(self):
        """list[dict] rows are written as a pyarrow Table in schema order."""
        hook, mock_cat, mock_table = self._hook()

        hook.append("demo.events", [{"name": "alpha", "id": 1}])

        mock_cat.load_table.assert_called_once_with("demo.events")
        written = mock_table.append.call_args[0][0]
        assert isinstance(written, pa.Table)
        assert written.schema.equals(self.ARROW_SCHEMA)
        assert written.to_pylist() == [{"id": 1, "name": "alpha"}]

    def test_append_pa_table_reordered_columns(self):
        """pa.Table columns are matched by name, not position."""
        hook, _, mock_table = self._hook()

        hook.append("demo.events", pa.table({"name": ["a"], "id": [1]}))

        written = mock_table.append.call_args[0][0]
        assert written.schema.equals(self.ARROW_SCHEMA)
        assert written.to_pylist() == [{"id": 1, "name": "a"}]

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1}], id="list-of-dicts"),
            pytest.param(pa.table({"id": [1]}), id="pa-table"),
        ],
    )
    def test_append_missing_optional_column_is_null(self, records):
        """An optional column that is left out is written as null for both input types."""
        hook, _, mock_table = self._hook()

        hook.append("demo.events", records)

        written = mock_table.append.call_args[0][0]
        assert written.schema.equals(self.ARROW_SCHEMA)
        assert written.to_pylist() == [{"id": 1, "name": None}]

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1, "nme": "typo"}], id="list-of-dicts"),
            pytest.param(pa.table({"id": [1], "nme": ["typo"]}), id="pa-table"),
        ],
    )
    def test_append_unknown_columns_raise_by_default(self, records):
        """Unknown keys or columns raise instead of being silently dropped."""
        hook, _, mock_table = self._hook()

        with pytest.raises(ValueError, match=r"not in the schema of demo\.events: \['nme'\]"):
            hook.append("demo.events", records)

        mock_table.append.assert_not_called()

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1, "name": "a", "note": "x"}, {"id": 2, "other": 1}], id="list-of-dicts"),
            pytest.param(
                pa.table({"id": [1, 2], "name": ["a", "b"], "note": ["x", "y"], "other": [1, 2]}),
                id="pa-table",
            ),
        ],
    )
    def test_append_drop_unknown_columns_logs_and_writes(self, records, caplog):
        """drop_unknown_columns=True drops unknown keys and logs their names."""
        hook, _, mock_table = self._hook()

        with caplog.at_level("WARNING"):
            hook.append("demo.events", records, drop_unknown_columns=True)

        written = mock_table.append.call_args[0][0]
        assert written.column_names == ["id", "name"]
        assert "['note', 'other']" in caplog.text

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"name": "c"}], id="dict-key-absent"),
            pytest.param([{"id": None, "name": "c"}], id="dict-none"),
            pytest.param(pa.table({"name": ["c"]}), id="pa-table-column-absent"),
            pytest.param(pa.table({"id": [1, None], "name": ["a", "b"]}), id="pa-table-nulls"),
        ],
    )
    def test_append_missing_required_value_raises(self, records):
        """A required column that is missing or null raises before anything is written."""
        hook, _, mock_table = self._hook()

        with pytest.raises(ValueError, match=r"Required columns of demo\.events .*\['id'\]"):
            hook.append("demo.events", records)

        mock_table.append.assert_not_called()

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1, "addr": {"ctiy": "a", "zip": 1}}], id="list-of-dicts"),
            pytest.param(
                pa.Table.from_pylist(
                    [{"id": 1, "addr": {"ctiy": "a", "zip": 1}}],
                    schema=pa.schema(
                        [
                            ("id", pa.int64()),
                            ("addr", pa.struct([("ctiy", pa.string()), ("zip", pa.int64())])),
                        ]
                    ),
                ),
                id="pa-table",
            ),
        ],
    )
    def test_append_unknown_nested_key_raises_by_default(self, records):
        """A typo inside a struct raises and names the nested field."""
        hook, _, mock_table = self._hook(self.NESTED_SCHEMA)

        with pytest.raises(ValueError, match=r"not in the schema of demo\.events: \['addr\.ctiy'\]"):
            hook.append("demo.events", records)

        mock_table.append.assert_not_called()

    def test_append_missing_optional_struct_with_required_child(self):
        """An omitted optional struct column is written as null even if the struct has required fields."""
        hook, _, mock_table = self._hook(self.NESTED_SCHEMA)

        hook.append("demo.events", pa.table({"id": [1]}))

        written = mock_table.append.call_args[0][0]
        assert written.schema.equals(self.NESTED_SCHEMA)
        assert written.to_pylist() == [{"id": 1, "addr": None}]

    def test_append_casts_compatible_types(self):
        """Columns are cast to the table's Arrow types."""
        hook, _, mock_table = self._hook()

        hook.append("demo.events", pa.table({"id": pa.array([1], pa.int32()), "name": ["a"]}))

        assert mock_table.append.call_args[0][0].schema.equals(self.ARROW_SCHEMA)

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param(({"id": i, "name": "x"} for i in range(3)), id="generator"),
            pytest.param(({"id": 1, "name": "x"},), id="tuple"),
            pytest.param(pa.table({"id": [1], "name": ["x"]}).to_reader(), id="record-batch-reader"),
        ],
    )
    def test_append_rejects_non_list_input(self, records):
        """Generators, tuples and RecordBatchReader raise TypeError instead of writing nothing."""
        hook, mock_cat, mock_table = self._hook()

        with pytest.raises(TypeError, match=f"got {type(records).__name__}$"):
            hook.append("demo.events", records)

        mock_cat.load_table.assert_not_called()
        mock_table.append.assert_not_called()

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([], id="empty-list"),
            pytest.param(pa.table({"id": pa.array([], pa.int64())}), id="empty-pa-table"),
        ],
    )
    def test_append_empty_input_does_not_commit(self, records, caplog):
        """Empty input returns without writing or committing."""
        hook, _, mock_table = self._hook()

        with caplog.at_level("INFO"):
            hook.append("demo.events", records)

        mock_table.append.assert_not_called()
        assert "No rows to append to demo.events" in caplog.text

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1.5, "name": "a"}], id="list-of-dicts"),
            pytest.param(pa.table({"id": [1.5], "name": ["a"]}), id="pa-table"),
        ],
    )
    def test_append_fractional_float_for_integer_column_raises(self, records):
        """A fractional float for an integer column is rejected for both input types."""
        hook, _, mock_table = self._hook()

        with pytest.raises((ValueError, pa.ArrowInvalid), match="1.5|fractional|Fractional|truncated"):
            hook.append("demo.events", records)

        mock_table.append.assert_not_called()

    def test_append_integral_float_for_integer_column_is_written(self):
        """A float without a fractional part is accepted for an integer column."""
        hook, _, mock_table = self._hook()

        hook.append("demo.events", [{"id": 2.0, "name": "a"}])

        assert mock_table.append.call_args[0][0].to_pylist() == [{"id": 2, "name": "a"}]

    def test_append_rejects_unqualified_name(self):
        """append raises ValueError for names without a namespace."""
        hook = _make_hook_with_mock_catalog(_make_mock_catalog())
        with pytest.raises(ValueError, match="namespace.table"):
            hook.append("bare", [{"id": 1}])

    def test_append_commit_failed_is_not_wrapped_or_retried(self):
        """CommitFailedException propagates as is; the hook does not reload or retry."""
        hook, mock_cat, mock_table = self._hook()
        mock_table.append.side_effect = CommitFailedException("conflict")

        with pytest.raises(CommitFailedException, match="conflict"):
            hook.append("demo.events", [{"id": 1}])

        mock_cat.load_table.assert_called_once_with("demo.events")
        mock_table.append.assert_called_once()


class TestIcebergHookAppendRealCatalog:
    """Run append against a SQLite-backed SqlCatalog with a local warehouse."""

    @pytest.fixture
    def hook_and_catalog(self, tmp_path):
        sql = pytest.importorskip(
            "pyiceberg.catalog.sql", exc_type=ImportError, reason="SqlCatalog needs SQLAlchemy 2"
        )
        SqlCatalog = sql.SqlCatalog
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField, StringType

        catalog = SqlCatalog(
            "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/warehouse"
        )
        catalog.create_namespace("demo")
        catalog.create_table(
            "demo.events",
            Schema(
                NestedField(1, "id", LongType(), required=True),
                NestedField(2, "name", StringType(), required=False),
            ),
        )
        return _make_hook_with_mock_catalog(catalog), catalog

    def _rows(self, catalog):
        return sorted(catalog.load_table("demo.events").scan().to_arrow().to_pylist(), key=lambda r: r["id"])

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"name": "a", "id": 1}], id="dict-reordered"),
            pytest.param(pa.table({"name": ["a"], "id": [1]}), id="pa-table-reordered"),
        ],
    )
    def test_reordered_columns(self, hook_and_catalog, records):
        hook, catalog = hook_and_catalog
        hook.append("demo.events", records)
        assert self._rows(catalog) == [{"id": 1, "name": "a"}]

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1}], id="dict"),
            pytest.param(pa.table({"id": [1]}), id="pa-table"),
        ],
    )
    def test_missing_optional_column(self, hook_and_catalog, records):
        hook, catalog = hook_and_catalog
        hook.append("demo.events", records)
        assert self._rows(catalog) == [{"id": 1, "name": None}]

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"name": "c"}], id="dict"),
            pytest.param(pa.table({"name": ["c"]}), id="pa-table"),
        ],
    )
    def test_missing_required_column_writes_nothing(self, hook_and_catalog, records):
        hook, catalog = hook_and_catalog
        with pytest.raises(ValueError, match="Required columns"):
            hook.append("demo.events", records)
        assert self._rows(catalog) == []

    def test_unknown_key_raises_and_can_be_dropped(self, hook_and_catalog):
        hook, catalog = hook_and_catalog
        with pytest.raises(ValueError, match="nme"):
            hook.append("demo.events", [{"id": 2, "nme": "b"}])
        assert self._rows(catalog) == []

        hook.append("demo.events", [{"id": 2, "nme": "b"}], drop_unknown_columns=True)
        assert self._rows(catalog) == [{"id": 2, "name": None}]

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([], id="empty-list"),
            pytest.param(pa.table({"id": pa.array([], pa.int64())}), id="empty-pa-table"),
        ],
    )
    def test_empty_input_commits_no_snapshot(self, hook_and_catalog, records):
        hook, catalog = hook_and_catalog
        hook.append("demo.events", records)
        assert catalog.load_table("demo.events").metadata.snapshots == []

    def test_generator_input_raises(self, hook_and_catalog):
        hook, catalog = hook_and_catalog
        with pytest.raises(TypeError, match="got generator"):
            hook.append("demo.events", ({"id": i, "name": "x"} for i in range(3)))
        assert catalog.load_table("demo.events").metadata.snapshots == []

    @pytest.mark.parametrize(
        "records",
        [
            pytest.param([{"id": 1.5}], id="list-of-dicts"),
            pytest.param(pa.table({"id": [1.5]}), id="pa-table"),
        ],
    )
    def test_fractional_float_for_integer_column_writes_nothing(self, hook_and_catalog, records):
        hook, catalog = hook_and_catalog
        with pytest.raises((ValueError, pa.ArrowInvalid)):
            hook.append("demo.events", records)
        assert self._rows(catalog) == []

    def test_commit_conflict_raises_commit_failed_exception(self, hook_and_catalog):
        from pyiceberg.table import Table

        hook, _ = hook_and_catalog
        with patch.object(Table, "_do_commit", autospec=True, side_effect=CommitFailedException("conflict")):
            with pytest.raises(CommitFailedException):
                hook.append("demo.events", [{"id": 1, "name": "a"}])


class TestIcebergHookAppendRealCatalogNested:
    """Run append against a SQLite-backed SqlCatalog with struct, list and map columns."""

    ADDR_ARROW = pa.struct([("city", pa.string()), ("zip", pa.int64())])
    TYPO_ARROW = pa.struct([("ctiy", pa.string()), ("zip", pa.int64())])

    @pytest.fixture
    def hook_and_catalog(self, tmp_path):
        sql = pytest.importorskip(
            "pyiceberg.catalog.sql", exc_type=ImportError, reason="SqlCatalog needs SQLAlchemy 2"
        )
        from pyiceberg.schema import Schema
        from pyiceberg.types import ListType, LongType, MapType, NestedField, StringType, StructType

        def addr(first_id):
            return StructType(
                NestedField(first_id, "city", StringType(), required=False),
                NestedField(first_id + 1, "zip", LongType(), required=True),
            )

        catalog = sql.SqlCatalog(
            "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/warehouse"
        )
        catalog.create_namespace("demo")
        catalog.create_table(
            "demo.places",
            Schema(
                NestedField(1, "id", LongType(), required=True),
                NestedField(2, "addr", addr(3), required=False),
                NestedField(10, "stops", ListType(11, addr(12), element_required=False), required=False),
                NestedField(
                    20,
                    "by_name",
                    MapType(21, StringType(), 22, addr(23), value_required=False),
                    required=False,
                ),
            ),
        )
        return _make_hook_with_mock_catalog(catalog), catalog

    def _table(self, catalog):
        return catalog.load_table("demo.places")

    @staticmethod
    def _pa_table(rows, addr_type, column="addr"):
        types = {"addr": addr_type, "stops": pa.list_(addr_type), "by_name": pa.map_(pa.string(), addr_type)}
        return pa.Table.from_pylist(rows, schema=pa.schema([("id", pa.int64()), (column, types[column])]))

    def test_missing_optional_struct_with_required_child(self, hook_and_catalog):
        hook, catalog = hook_and_catalog
        hook.append("demo.places", pa.table({"id": [1]}))
        hook.append("demo.places", [{"id": 2}])
        rows = sorted(self._table(catalog).scan().to_arrow().to_pylist(), key=lambda r: r["id"])
        assert [r["addr"] for r in rows] == [None, None]

    @pytest.mark.parametrize(
        ("column", "as_pa_table"),
        [
            pytest.param("addr", False, id="struct-list-of-dicts"),
            pytest.param("addr", True, id="struct-pa-table"),
            pytest.param("stops", False, id="list-list-of-dicts"),
            pytest.param("stops", True, id="list-pa-table"),
            pytest.param("by_name", False, id="map-list-of-dicts"),
            pytest.param("by_name", True, id="map-pa-table"),
        ],
    )
    def test_typo_inside_nested_column_raises(self, hook_and_catalog, column, as_pa_table):
        hook, catalog = hook_and_catalog
        typo = {"ctiy": "a", "zip": 1}
        value = {
            "addr": typo,
            "stops": [typo],
            "by_name": {"home": typo} if not as_pa_table else [("home", typo)],
        }
        rows = [{"id": 1, column: value[column]}]
        records = self._pa_table(rows, self.TYPO_ARROW, column) if as_pa_table else rows

        with pytest.raises(ValueError, match=rf"{column}\.ctiy"):
            hook.append("demo.places", records)

        assert self._table(catalog).scan().to_arrow().num_rows == 0

    def test_typo_inside_struct_dropped_when_allowed(self, hook_and_catalog, caplog):
        hook, catalog = hook_and_catalog
        records = self._pa_table(
            [{"id": 1, "addr": {"ctiy": "x", "city": "a", "zip": 1}}],
            pa.struct([("ctiy", pa.string()), ("city", pa.string()), ("zip", pa.int64())]),
        )
        with caplog.at_level("WARNING"):
            hook.append("demo.places", records, drop_unknown_columns=True)
            hook.append(
                "demo.places",
                [{"id": 2, "addr": {"ctiy": "x", "city": "b", "zip": 2}}],
                drop_unknown_columns=True,
            )

        rows = sorted(self._table(catalog).scan().to_arrow().to_pylist(), key=lambda r: r["id"])
        assert [r["addr"] for r in rows] == [{"city": "a", "zip": 1}, {"city": "b", "zip": 2}]
        assert "addr.ctiy" in caplog.text

    @pytest.mark.parametrize("as_pa_table", [False, True], ids=["list-of-dicts", "pa-table"])
    def test_missing_required_struct_child_writes_nothing(self, hook_and_catalog, as_pa_table):
        hook, catalog = hook_and_catalog
        rows = [{"id": 1, "addr": {"city": "a"}}]
        records = self._pa_table(rows, pa.struct([("city", pa.string())])) if as_pa_table else rows

        with pytest.raises(pa.ArrowInvalid):
            hook.append("demo.places", records)

        assert self._table(catalog).scan().to_arrow().num_rows == 0

    def test_struct_children_matched_by_name(self, hook_and_catalog):
        hook, catalog = hook_and_catalog
        records = self._pa_table(
            [{"id": 1, "addr": {"zip": 1}}, {"id": 2, "addr": None}], pa.struct([("zip", pa.int64())])
        )
        hook.append("demo.places", records)
        rows = sorted(self._table(catalog).scan().to_arrow().to_pylist(), key=lambda r: r["id"])
        assert rows[0]["addr"] == {"city": None, "zip": 1}
        assert rows[1]["addr"] is None

    @pytest.mark.parametrize("sliced", [False, True], ids=["whole", "sliced"])
    def test_fixed_size_list_column(self, hook_and_catalog, sliced):
        from pyiceberg.schema import Schema
        from pyiceberg.types import ListType, LongType, NestedField

        hook, catalog = hook_and_catalog
        catalog.create_table(
            "demo.points",
            Schema(
                NestedField(1, "id", LongType(), required=True),
                NestedField(2, "xy", ListType(3, LongType(), element_required=False), required=False),
            ),
        )
        rows = [{"id": 1, "xy": [1, 2]}, {"id": 2, "xy": None}, {"id": 3, "xy": [3, None]}]
        records = pa.Table.from_pylist(
            rows, schema=pa.schema([("id", pa.int64()), ("xy", pa.list_(pa.int64(), 2))])
        )
        if sliced:
            rows, records = rows[1:], records.slice(1)

        hook.append("demo.points", records)

        written = catalog.load_table("demo.points").scan().to_arrow().to_pylist()
        assert sorted(written, key=lambda r: r["id"]) == rows

    def test_fixed_size_list_of_structs_matched_by_name(self, hook_and_catalog):
        hook, catalog = hook_and_catalog
        stops = pa.list_(pa.struct([("zip", pa.int64()), ("city", pa.string())]), 1)
        records = pa.Table.from_pylist(
            [{"id": 1, "stops": [{"zip": 1, "city": "a"}]}],
            schema=pa.schema([("id", pa.int64()), ("stops", stops)]),
        )
        hook.append("demo.places", records)
        rows = self._table(catalog).scan().to_arrow().to_pylist()
        assert rows[0]["stops"] == [{"city": "a", "zip": 1}]


class TestPyicebergAPICompatibility:
    """Verify the pyiceberg APIs that IcebergHook depends on still exist.

    These tests use real pyiceberg classes (no mocks) so they fail if
    pyiceberg removes or renames an API we rely on. This catches breaking
    changes from upstream that mocked unit tests would miss.
    """

    def test_catalog_has_required_methods(self):
        """Catalog ABC exposes the methods IcebergHook calls."""
        from pyiceberg.catalog import Catalog

        for method in ("list_namespaces", "list_tables", "load_table", "table_exists"):
            assert hasattr(Catalog, method), f"pyiceberg Catalog missing {method}"

    def test_load_catalog_importable(self):
        """load_catalog is importable from pyiceberg.catalog."""
        from pyiceberg.catalog import load_catalog

        assert callable(load_catalog)

    def test_table_has_required_attributes(self):
        """Table exposes schema, spec, properties, inspect, and append."""
        from pyiceberg.table import Table

        for attr in ("schema", "spec", "properties", "inspect", "append"):
            assert hasattr(Table, attr), f"pyiceberg Table missing {attr}"

    def test_inspect_table_has_snapshots(self):
        """InspectTable has a snapshots method."""
        from pyiceberg.table.inspect import InspectTable

        assert hasattr(InspectTable, "snapshots")

    def test_schema_has_fields_and_find_field(self):
        """Schema instance exposes fields, find_field, and as_arrow."""
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField

        schema = Schema(NestedField(1, "id", LongType(), required=True))
        assert hasattr(schema, "fields")
        assert hasattr(schema, "find_field")
        assert hasattr(schema, "as_arrow")

    def test_partition_spec_has_fields(self):
        """PartitionSpec instance exposes fields."""
        from pyiceberg.partitioning import PartitionSpec

        spec = PartitionSpec()
        assert hasattr(spec, "fields")


class TestIcebergHookToken:
    """Test backward-compatible token methods."""

    def test_get_token(self, iceberg_connection):
        """get_token fetches OAuth2 access token."""
        access_token = "eyJ0eXAiOiJKV1QiLCJhbGciOiJSU"
        hook = IcebergHook()
        with requests_mock.Mocker() as m:
            m.post(
                "https://api.iceberg.io/ws/v1/oauth/tokens",
                json={
                    "access_token": access_token,
                    "token_type": "Bearer",
                    "expires_in": 86400,
                },
            )
            result = hook.get_token()

        assert result == access_token

    def test_get_token_macro(self):
        """get_token_macro returns correct Jinja2 template string."""
        hook = IcebergHook()
        result = hook.get_token_macro()
        assert result == "{{ conn.iceberg_default.get_hook().get_token() }}"

    def test_test_connection_success(self):
        """test_connection returns True when catalog is reachable."""
        mock_cat = _make_mock_catalog()
        mock_cat.list_namespaces.return_value = [("default",), ("analytics",)]
        hook = _make_hook_with_mock_catalog(mock_cat)

        success, message = hook.test_connection()

        assert success is True
        assert "2 namespace(s)" in message

    def test_test_connection_failure(self):
        """test_connection returns False with error message on failure."""
        mock_cat = _make_mock_catalog()
        mock_cat.list_namespaces.side_effect = ConnectionError("Connection refused")
        hook = _make_hook_with_mock_catalog(mock_cat)

        success, message = hook.test_connection()

        assert success is False
        assert "Connection refused" in message
