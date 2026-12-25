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
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
import requests_mock
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.expressions.parser import parse as parse_expression
from pyiceberg.table import Table

from airflow.models import Connection
from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

from unit.apache.iceberg.conftest import (
    NESTED_TABLE_NAME,
    TABLE_NAME,
    TYPED_TABLE_NAME,
    make_rows,
    read_rows,
)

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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
            hook.get_conn()

            call_kwargs = mock_load.call_args[1]
            assert call_kwargs["warehouse"] == "s3://bucket/"
            assert call_kwargs["s3.region"] == "us-east-1"

    def test_catalog_without_credentials(self, iceberg_connection_no_creds):
        """Catalog works without OAuth2 credentials (e.g., local/unsigned catalogs)."""
        hook = IcebergHook()
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        with patch(LOAD_CATALOG) as mock_load:
            mock_load.return_value = MagicMock()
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
        mock_field1 = MagicMock()
        mock_field1.name = "id"
        mock_field1.field_type = MagicMock(__str__=lambda s: "long")

        mock_field2 = MagicMock()
        mock_field2.name = "name"
        mock_field2.field_type = MagicMock(__str__=lambda s: "string")

        mock_field3 = MagicMock()
        mock_field3.name = "created_at"
        mock_field3.field_type = MagicMock(__str__=lambda s: "timestamptz")

        mock_schema = MagicMock()
        mock_schema.fields = [mock_field1, mock_field2, mock_field3]

        mock_table = _make_mock_table()
        mock_table.schema.return_value = mock_schema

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
        mock_field1 = MagicMock()
        mock_field1.name = "tags"
        mock_field1.field_type = MagicMock(__str__=lambda s: "list<string>")

        mock_field2 = MagicMock()
        mock_field2.name = "metadata"
        mock_field2.field_type = MagicMock(__str__=lambda s: "map<string, string>")

        mock_field3 = MagicMock()
        mock_field3.name = "address"
        mock_field3.field_type = MagicMock(__str__=lambda s: "struct<city: string, zip: string>")

        mock_schema = MagicMock()
        mock_schema.fields = [mock_field1, mock_field2, mock_field3]

        mock_table = _make_mock_table()
        mock_table.schema.return_value = mock_schema

        mock_cat = _make_mock_catalog()
        mock_cat.load_table.return_value = mock_table
        hook = _make_hook_with_mock_catalog(mock_cat)

        result = hook.get_table_schema("db.nested_table")

        assert result == [
            {"name": "tags", "type": "list<string>"},
            {"name": "metadata", "type": "map<string, string>"},
            {"name": "address", "type": "struct<city: string, zip: string>"},
        ]

    def test_get_partition_spec(self):
        """get_partition_spec returns field names and transforms."""
        mock_source_field1 = MagicMock()
        mock_source_field1.name = "event_date"
        mock_source_field2 = MagicMock()
        mock_source_field2.name = "region"

        mock_partition_field1 = MagicMock()
        mock_partition_field1.source_id = 1
        mock_partition_field1.transform = MagicMock(__str__=lambda s: "day")
        mock_partition_field2 = MagicMock()
        mock_partition_field2.source_id = 2
        mock_partition_field2.transform = MagicMock(__str__=lambda s: "identity")

        mock_spec = MagicMock()
        mock_spec.fields = [mock_partition_field1, mock_partition_field2]

        mock_schema = MagicMock()
        mock_schema.find_field.side_effect = lambda sid: {
            1: mock_source_field1,
            2: mock_source_field2,
        }[sid]

        mock_table = _make_mock_table()
        mock_table.spec.return_value = mock_spec
        mock_table.schema.return_value = mock_schema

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
        mock_spec = MagicMock()
        mock_spec.fields = []

        mock_table = _make_mock_table()
        mock_table.spec.return_value = mock_spec
        mock_table.schema.return_value = MagicMock()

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
        mock_arrow = MagicMock()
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
        mock_arrow = MagicMock()
        mock_arrow.__len__ = lambda s: 20
        # When sliced to last 5 items (offset=15, length=5), return those
        mock_arrow.slice.return_value = MagicMock()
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
        """Table exposes schema, spec, properties, and inspect."""
        from pyiceberg.table import Table

        for attr in ("schema", "spec", "properties", "inspect"):
            assert hasattr(Table, attr), f"pyiceberg Table missing {attr}"

    def test_inspect_table_has_snapshots(self):
        """InspectTable has a snapshots method."""
        from pyiceberg.table.inspect import InspectTable

        assert hasattr(InspectTable, "snapshots")

    def test_schema_has_fields_and_find_field(self):
        """Schema instance exposes fields and find_field."""
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField

        schema = Schema(NestedField(1, "id", LongType(), required=True))
        assert hasattr(schema, "fields")
        assert hasattr(schema, "find_field")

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


class TestIcebergHookAwsCredentials:
    """Test passing credentials from an AWS connection to the catalog."""

    @pytest.mark.parametrize(
        ("token", "region", "expected_extra"),
        [
            pytest.param(
                "session-token",
                "eu-west-1",
                {"client.session-token": "session-token", "client.region": "eu-west-1"},
                id="temporary-credentials",
            ),
            pytest.param(None, None, {}, id="static-credentials-default-region"),
        ],
    )
    @patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook", autospec=True)
    def test_aws_conn_id_sets_client_properties(
        self, mock_aws_hook, create_connection_without_db, token, region, expected_extra
    ):
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                extra='{"type": "glue", "client.access-key-id": "from-extra"}',
            )
        )
        mock_aws_hook.return_value.region_name = region
        credentials = mock_aws_hook.return_value.get_credentials.return_value
        credentials.access_key = "AKIA_TEST"
        credentials.secret_key = "secret"
        credentials.token = token

        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            IcebergHook(aws_conn_id="aws_test").get_conn()

        mock_aws_hook.assert_called_once_with(aws_conn_id="aws_test", client_type="sts")
        mock_aws_hook.return_value.get_credentials.assert_called_once_with(region_name=region)
        mock_load.assert_called_once_with(
            "iceberg_default",
            type="glue",
            **{"client.access-key-id": "AKIA_TEST", "client.secret-access-key": "secret"},
            **expected_extra,
        )

    def test_aws_conn_id_without_amazon_provider(self, create_connection_without_db):
        create_connection_without_db(
            Connection(conn_id="iceberg_default", conn_type="iceberg", extra='{"type": "glue"}')
        )
        with (
            patch.dict(sys.modules, {"airflow.providers.amazon.aws.hooks.base_aws": None}),
            patch(LOAD_CATALOG, autospec=True) as mock_load,
            pytest.raises(AirflowOptionalProviderFeatureException, match=r"apache-iceberg\[amazon\]"),
        ):
            IcebergHook(aws_conn_id="aws_test").get_conn()
        mock_load.assert_not_called()

    @patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook", autospec=True)
    def test_aws_conn_id_replaces_credential_keys_from_extra(
        self, mock_aws_hook, create_connection_without_db, caplog
    ):
        create_connection_without_db(
            Connection(
                conn_id="iceberg_default",
                conn_type="iceberg",
                extra=json.dumps(
                    {
                        "type": "glue",
                        "s3.region": "us-east-1",
                        "s3.access-key-id": "extra-key",
                        "s3.secret-access-key": "extra-secret",
                        "client.session-token": "stale-token",
                        "glue.profile-name": "extra-profile",
                    }
                ),
            )
        )
        mock_aws_hook.return_value.region_name = None
        credentials = mock_aws_hook.return_value.get_credentials.return_value
        credentials.access_key = "AKIA_TEST"
        credentials.secret_key = "secret"
        credentials.token = None

        with patch(LOAD_CATALOG, autospec=True) as mock_load:
            IcebergHook(aws_conn_id="aws_test").get_conn()

        mock_load.assert_called_once_with(
            "iceberg_default",
            type="glue",
            **{
                "s3.region": "us-east-1",
                "client.access-key-id": "AKIA_TEST",
                "client.secret-access-key": "secret",
            },
        )
        assert (
            "credential keys from the connection extra are ignored: client.session-token, "
            "glue.profile-name, s3.access-key-id, s3.secret-access-key" in caplog.text
        )


class TestIcebergHookWriteTable:
    """Test write_table and delete_rows against a real SQL catalog."""

    def test_append(self, iceberg_table):
        result = iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [1, 2]))

        assert result == {
            "rows_written": 2,
            "snapshot_id": iceberg_table.load_table(TABLE_NAME).current_snapshot().snapshot_id,
            "table": TABLE_NAME,
        }
        assert [row["id"] for row in read_rows(iceberg_table)] == [1, 2]

    @pytest.mark.parametrize(
        "overwrite_filter",
        [
            pytest.param("booking_date = '2026-11-30'", id="string"),
            pytest.param(parse_expression("booking_date = '2026-11-30'"), id="expression"),
        ],
    )
    def test_overwrite_replaces_only_filtered_slice(self, iceberg_table, overwrite_filter):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [2, 3]))

        result = iceberg_table.write_table(
            TABLE_NAME,
            make_rows("2026-11-30", [4]),
            "overwrite",
            overwrite_filter=overwrite_filter,
            snapshot_properties={"airflow.run_id": "rerun"},
        )

        assert result["rows_written"] == 1
        assert [(row["booking_date"], row["id"]) for row in read_rows(iceberg_table)] == [
            ("2026-11-29", 1),
            ("2026-11-30", 4),
        ]
        summary = iceberg_table.load_table(TABLE_NAME).current_snapshot().summary
        assert summary["airflow.run_id"] == "rerun"

    @pytest.mark.parametrize("overwrite_filter", [None, "", "  ", AlwaysTrue()])
    def test_overwrite_without_filter_is_refused(self, iceberg_table, overwrite_filter):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))

        with pytest.raises(ValueError, match="refusing to overwrite the whole table"):
            iceberg_table.write_table(
                TABLE_NAME, make_rows("2026-11-30", [2]), "overwrite", overwrite_filter=overwrite_filter
            )
        assert [row["id"] for row in read_rows(iceberg_table)] == [1]

    def test_overwrite_rejects_rows_outside_filter(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        snapshot_before = iceberg_table.load_table(TABLE_NAME).current_snapshot().snapshot_id
        data = pa.concat_tables([make_rows("2026-11-29", [2]), make_rows("2026-11-30", [3])])

        with pytest.raises(ValueError, match="1 of 2 row.* do not match overwrite_filter"):
            iceberg_table.write_table(
                TABLE_NAME, data, "overwrite", overwrite_filter="booking_date = '2026-11-30'"
            )
        assert iceberg_table.load_table(TABLE_NAME).current_snapshot().snapshot_id == snapshot_before

    def test_dynamic_partition_overwrite(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [2, 3]))

        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [4]), "dynamic_partition_overwrite")

        assert [row["id"] for row in read_rows(iceberg_table)] == [1, 4]

    def test_upsert(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [1, 2]))
        changed = pa.table(
            {
                "booking_date": ["2026-11-30", "2026-11-30"],
                "id": [2, 3],
                "amount": [20.0, 3.0],
                "_batch_id": ["b2", "b2"],
            }
        )

        result = iceberg_table.write_table(TABLE_NAME, changed, "upsert", upsert_keys=["id"])

        assert result["rows_written"] == 2
        assert [(row["id"], row["amount"]) for row in read_rows(iceberg_table)] == [
            (1, 1.0),
            (2, 20.0),
            (3, 3.0),
        ]

    def test_upsert_with_missing_column_is_refused(self, iceberg_table):
        iceberg_table.write_table(
            TABLE_NAME, make_rows("2026-11-30", [1]).append_column("_batch_id", pa.array(["keep"]))
        )

        with pytest.raises(ValueError, match="missing column.*: _batch_id"):
            iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [1]), "upsert", upsert_keys=["id"])
        assert read_rows(iceberg_table)[0]["_batch_id"] == "keep"

    def test_upsert_without_changes_reports_no_snapshot(self, iceberg_table):
        rows = make_rows("2026-11-30", [1]).append_column("_batch_id", pa.array(["b1"]))
        iceberg_table.write_table(TABLE_NAME, rows)

        result = iceberg_table.write_table(TABLE_NAME, rows, "upsert", upsert_keys=["id"])

        assert result == {"rows_written": 0, "snapshot_id": None, "table": TABLE_NAME}

    def test_snapshot_id_is_the_one_this_write_created(self, iceberg_table):
        original_append = Table.append

        def append_then_concurrent_writer(table, data, snapshot_properties):
            original_append(table, data, snapshot_properties=snapshot_properties)
            other = iceberg_table.load_table(TABLE_NAME)
            rows = IcebergHook.cast_to_schema(make_rows("2026-11-29", [9]), other)
            # A sibling writer, such as another mapped task instance, with the same properties.
            original_append(other, rows, snapshot_properties={"airflow.run_id": "mine"})

        with patch.object(Table, "append", autospec=True, side_effect=append_then_concurrent_writer):
            result = iceberg_table.write_table(
                TABLE_NAME, make_rows("2026-11-30", [1]), snapshot_properties={"airflow.run_id": "mine"}
            )

        snapshots = {
            snapshot.snapshot_id: snapshot.summary
            for snapshot in iceberg_table.load_table(TABLE_NAME).snapshots()
        }
        assert len(snapshots) == 2
        assert snapshots[result["snapshot_id"]]["added-records"] == "1"
        assert "airflow.write_id" in snapshots[result["snapshot_id"]]
        current = iceberg_table.load_table(TABLE_NAME).current_snapshot()
        assert current.snapshot_id != result["snapshot_id"]

    def test_upsert_into_table_with_nested_column(self, nested_table):
        rows = pa.table(
            {
                "id": [1],
                "info": [{"a": 1, "b": 2, "day": datetime.date(2026, 11, 30)}],
                "tags": [["x"]],
                "attrs": pa.array([[("k", 1)]], type=pa.map_(pa.string(), pa.int64())),
            }
        )

        result = nested_table.write_table(NESTED_TABLE_NAME, rows, "upsert")

        assert result["rows_written"] == 1

    def test_upsert_with_missing_struct_field_is_refused(self, nested_table):
        nested_table.write_table(NESTED_TABLE_NAME, pa.table({"id": [1], "info": [{"a": 1, "b": 2}]}))
        rows = pa.table({"id": [1], "info": [{"a": 9}], "tags": [["x"]], "attrs": [None]})

        with pytest.raises(ValueError, match=r"missing column\(s\) of landing.nested: info.b, info.day"):
            nested_table.write_table(NESTED_TABLE_NAME, rows, "upsert")
        assert nested_table.load_table(NESTED_TABLE_NAME).scan().to_arrow().to_pylist()[0]["info"]["b"] == 2

    def test_cast_fills_missing_struct_fields_and_converts_nested_values(self, nested_table):
        rows = pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "info": [{"a": 1, "day": "2026-11-30"}, None],
                "tags": pa.array([["x", "y"], None], type=pa.list_(pa.string())),
            }
        )

        nested_table.write_table(NESTED_TABLE_NAME, rows)

        written = sorted(
            nested_table.load_table(NESTED_TABLE_NAME).scan().to_arrow().to_pylist(), key=lambda r: r["id"]
        )
        assert written == [
            {
                "id": 1,
                "info": {"a": 1, "b": None, "day": datetime.date(2026, 11, 30)},
                "tags": ["x", "y"],
                "attrs": None,
            },
            {"id": 2, "info": None, "tags": None, "attrs": None},
        ]

    def test_required_column_with_nulls_is_refused(self, iceberg_table):
        data = pa.table({"booking_date": ["2026-11-30", "2026-11-30"], "id": pa.array([1, None])})

        with pytest.raises(ValueError, match="Required column id of landing.transactions has 1 null"):
            iceberg_table.write_table(TABLE_NAME, data)
        assert iceberg_table.load_table(TABLE_NAME).current_snapshot() is None

    def test_cast_parses_strings_into_types_readers_cannot(self, typed_table):
        key = uuid.uuid4()
        data = pa.table(
            {
                "id": [1, 2],
                "day": ["2026-11-30", None],
                "at": ["10:15:30.5", None],
                "ts": ["2026-11-30 10:00:00", "2026-11-30T10:00:00+02:00"],
                "key": [str(key), None],
                "code": ["abcd", None],
            }
        )

        typed_table.write_table(TYPED_TABLE_NAME, data)

        rows = read_rows_by_id(typed_table)
        utc = datetime.UTC
        assert rows[0]["day"] == datetime.date(2026, 11, 30)
        assert rows[0]["at"] == datetime.time(10, 15, 30, 500000)
        assert rows[0]["ts"] == datetime.datetime(2026, 11, 30, 10, tzinfo=utc)
        assert rows[1]["ts"] == datetime.datetime(2026, 11, 30, 8, tzinfo=utc)
        assert rows[0]["key"] == key
        assert rows[0]["code"] == b"abcd"
        assert rows[1]["day"] is None

    @pytest.mark.parametrize("downcast", [False, True])
    def test_nanosecond_timestamps_follow_pyiceberg_downcast_setting(
        self, typed_table, monkeypatch, downcast
    ):
        if downcast:
            monkeypatch.setenv("PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE", "true")
        data = pa.table({"id": [1], "local_ts": pa.array([1_500], type=pa.timestamp("ns"))})

        if not downcast:
            with pytest.raises(pa.ArrowInvalid, match="would lose data"):
                typed_table.write_table(TYPED_TABLE_NAME, data)
            return
        typed_table.write_table(TYPED_TABLE_NAME, data)
        assert read_rows_by_id(typed_table)[0]["local_ts"] == datetime.datetime(1970, 1, 1, 0, 0, 0, 1)

    @pytest.mark.parametrize("method", ["write_table", "delete_rows"])
    def test_old_pyiceberg_points_to_write_extra(self, iceberg_table, method):
        args = (make_rows("2026-11-30", [1]),) if method == "write_table" else ("id = 1",)

        with patch("pyiceberg.__version__", "0.11.1"):
            with pytest.raises(
                AirflowOptionalProviderFeatureException, match=r"0.11.1 is installed.*\[write\]"
            ):
                getattr(iceberg_table, method)(TABLE_NAME, *args)

    def test_missing_pyarrow_points_to_write_extra(self):
        from airflow.providers.apache.iceberg.hooks.iceberg import require_write_dependencies

        with patch.dict(sys.modules, {"pyarrow": None}):
            with pytest.raises(AirflowOptionalProviderFeatureException, match=r"needs pyarrow.*\[write\]"):
                require_write_dependencies()

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            pytest.param({"mode": "truncate"}, "Unsupported write mode", id="unknown-mode"),
            pytest.param(
                {"mode": "append", "overwrite_filter": "id = 1"},
                "overwrite_filter is only supported",
                id="filter-without-overwrite",
            ),
            pytest.param(
                {"mode": "append", "upsert_keys": ["id"]},
                "upsert_keys is only supported",
                id="keys-without-upsert",
            ),
        ],
    )
    def test_invalid_arguments(self, kwargs, match):
        hook = _make_hook_with_mock_catalog(_make_mock_catalog())

        with pytest.raises(ValueError, match=match):
            hook.write_table(TABLE_NAME, make_rows("2026-11-30", [1]), **kwargs)
        hook.catalog.load_table.assert_not_called()

    def test_cast_drops_unknown_columns_and_fills_optional_ones(self, iceberg_table, caplog):
        data = pa.table({"id": pa.array([1], type=pa.int16()), "booking_date": ["2026-11-30"], "amnt": [1.0]})

        iceberg_table.write_table(TABLE_NAME, data)

        assert read_rows(iceberg_table) == [
            {"booking_date": "2026-11-30", "id": 1, "amount": None, "_batch_id": None}
        ]
        assert "Dropping column(s) that are not in landing.transactions: amnt" in caplog.text

    def test_missing_required_column_fails_before_commit(self, iceberg_table):
        with pytest.raises(ValueError, match="missing required column.*: id"):
            iceberg_table.write_table(TABLE_NAME, pa.table({"booking_date": ["2026-11-30"]}))
        assert iceberg_table.load_table(TABLE_NAME).current_snapshot() is None

    def test_delete_rows(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-30", [2]))

        snapshot_id = iceberg_table.delete_rows(
            TABLE_NAME, "booking_date = '2026-11-30'", snapshot_properties={"airflow.task_id": "t"}
        )

        table = iceberg_table.load_table(TABLE_NAME)
        assert snapshot_id == table.current_snapshot().snapshot_id
        assert table.current_snapshot().summary["airflow.task_id"] == "t"
        assert [row["id"] for row in read_rows(iceberg_table)] == [1]

    def test_delete_rows_matching_nothing_reports_no_snapshot(self, iceberg_table):
        iceberg_table.write_table(TABLE_NAME, make_rows("2026-11-29", [1]))

        assert iceberg_table.delete_rows(TABLE_NAME, "booking_date = '2026-11-30'") is None
        assert [row["id"] for row in read_rows(iceberg_table)] == [1]

    @pytest.mark.parametrize("delete_filter", ["", AlwaysTrue()])
    def test_delete_rows_without_filter_is_refused(self, iceberg_table, delete_filter):
        with pytest.raises(ValueError, match="refusing to delete the whole table"):
            iceberg_table.delete_rows(TABLE_NAME, delete_filter)


def read_rows_by_id(hook: IcebergHook) -> list[dict]:
    rows = hook.load_table(TYPED_TABLE_NAME).scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: row["id"])


def test_hook_imports_without_pyarrow():
    """Catalog-only users do not install the write extra, so the hook must not need pyarrow."""
    code = (
        "import sys; sys.modules['pyarrow'] = None; "
        "from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook; print('ok')"
    )

    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.stdout.strip() == "ok", result.stderr
