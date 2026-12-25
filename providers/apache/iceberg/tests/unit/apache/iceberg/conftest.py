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

import pyarrow as pa
import pytest
import sqlalchemy
from packaging.version import Version
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    DoubleType,
    FixedType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
    TimestamptzType,
    TimeType,
    UUIDType,
)

from airflow.models import Connection
from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook

# pyiceberg's SqlCatalog needs SQLAlchemy 2, while the compatibility tests for older Airflow
# versions run with SQLAlchemy 1.4.
SQLALCHEMY_V_2 = Version(sqlalchemy.__version__) >= Version("2.0")

TABLE_NAME = "landing.transactions"
SQL_CONN_ID = "iceberg_sql"

TABLE_SCHEMA = Schema(
    NestedField(1, "booking_date", StringType(), required=True),
    NestedField(2, "id", LongType(), required=True),
    NestedField(3, "amount", DoubleType(), required=False),
    NestedField(4, "_batch_id", StringType(), required=False),
    identifier_field_ids=[2],
)
TYPED_TABLE_NAME = "landing.typed"
# Column types that pyarrow's CSV or JSON readers cannot parse from a string on their own.
TYPED_TABLE_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "day", DateType(), required=False),
    NestedField(3, "at", TimeType(), required=False),
    NestedField(4, "ts", TimestamptzType(), required=False),
    NestedField(5, "local_ts", TimestampType(), required=False),
    NestedField(6, "key", UUIDType(), required=False),
    NestedField(7, "code", FixedType(4), required=False),
)
NESTED_TABLE_NAME = "landing.nested"
NESTED_TABLE_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(
        2,
        "info",
        StructType(
            NestedField(3, "a", LongType(), required=False),
            NestedField(4, "b", LongType(), required=False),
            NestedField(5, "day", DateType(), required=False),
        ),
        required=False,
    ),
    NestedField(6, "tags", ListType(7, StringType(), element_required=False), required=False),
    NestedField(8, "attrs", MapType(9, StringType(), 10, LongType(), value_required=False), required=False),
    identifier_field_ids=[1],
)
PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="booking_date")
)


@pytest.fixture
def sql_catalog_connection(create_connection_without_db, tmp_path):
    """An Iceberg connection to a real pyiceberg SQL catalog backed by SQLite and a local warehouse."""
    if not SQLALCHEMY_V_2:
        pytest.skip("pyiceberg's SQL catalog requires SQLAlchemy 2")
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    create_connection_without_db(
        Connection(
            conn_id=SQL_CONN_ID,
            conn_type="iceberg",
            extra=json.dumps(
                {
                    "type": "sql",
                    "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
                    "warehouse": f"file://{warehouse}",
                }
            ),
        )
    )
    return SQL_CONN_ID


@pytest.fixture
def iceberg_table(sql_catalog_connection):
    """Create the empty, partitioned test table and return a hook connected to its catalog."""
    hook = IcebergHook(iceberg_conn_id=sql_catalog_connection)
    hook.catalog.create_namespace("landing")
    hook.catalog.create_table(TABLE_NAME, schema=TABLE_SCHEMA, partition_spec=PARTITION_SPEC)
    return hook


@pytest.fixture
def typed_table(iceberg_table):
    """Create an empty table with the column types that need converting from strings."""
    iceberg_table.catalog.create_table(TYPED_TABLE_NAME, schema=TYPED_TABLE_SCHEMA)
    return iceberg_table


@pytest.fixture
def nested_table(iceberg_table):
    """Create an empty table with struct, list and map columns."""
    iceberg_table.catalog.create_table(NESTED_TABLE_NAME, schema=NESTED_TABLE_SCHEMA)
    return iceberg_table


def read_rows(hook: IcebergHook, table_name: str = TABLE_NAME) -> list[dict]:
    """Return all rows of the table, sorted by booking_date and id."""
    rows = hook.load_table(table_name).scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: (row["booking_date"], row["id"]))


def make_rows(booking_date: str, ids: list[int]) -> pa.Table:
    return pa.table(
        {
            "booking_date": [booking_date] * len(ids),
            "id": pa.array(ids, type=pa.int32()),
            "amount": [float(i) for i in ids],
        }
    )
