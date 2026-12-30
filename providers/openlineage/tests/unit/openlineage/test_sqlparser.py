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

from unittest import mock
from unittest.mock import MagicMock

import pytest
from openlineage.client.event_v2 import Dataset
from openlineage.client.facet_v2 import column_lineage_dataset, schema_dataset
from openlineage.common.sql import DbTableMeta

from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.openlineage.sqlparser import (
    DatabaseInfo,
    GetTableSchemasParams,
    SQLParser,
    get_openlineage_facets_with_sql,
)

DB_NAME = "FOOD_DELIVERY"
DB_SCHEMA_NAME = "PUBLIC"
DB_TABLE_NAME = DbTableMeta("DISCOUNTS")

NAMESPACE = "test_namespace"


def test_get_table_schemas_params():
    def _inner(x: str) -> str:
        return x

    result = GetTableSchemasParams(
        normalize_name=_inner,
        is_cross_db=False,
        information_schema_columns=["col1", "col2"],
        information_schema_table="table",
        use_flat_cross_db_query=True,
        is_uppercase_names=False,
        database="db",
    )

    assert result["normalize_name"] == _inner
    assert result["is_cross_db"] is False
    assert result["information_schema_columns"] == ["col1", "col2"]
    assert result["information_schema_table"] == "table"
    assert result["use_flat_cross_db_query"] is True
    assert result["is_uppercase_names"] is False
    assert result["database"] == "db"


def test_database_info():
    def _inner(x: str) -> str:
        return x

    result = DatabaseInfo(
        scheme="scheme",
        authority="authority",
        database="database",
        information_schema_columns=["col1", "col2"],
        information_schema_table_name="table",
        use_flat_cross_db_query=True,
        is_information_schema_cross_db=True,
        is_uppercase_names=False,
        normalize_name_method=_inner,
    )

    assert result.scheme == "scheme"
    assert result.authority == "authority"
    assert result.database == "database"
    assert result.information_schema_columns == ["col1", "col2"]
    assert result.information_schema_table_name == "table"
    assert result.use_flat_cross_db_query is True
    assert result.is_information_schema_cross_db is True
    assert result.is_uppercase_names is False
    assert result.is_uppercase_names is False
    assert result.normalize_name_method == _inner


def normalize_name_lower(name: str) -> str:
    return name.lower()


class TestSQLParser:
    def test_get_tables_hierarchy(self):
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Table1"), DbTableMeta("Table2")], normalize_name_lower
        ) == {None: {None: ["table1", "table2"]}}

        # base check with db, no cross db
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Db.Schema1.Table1"), DbTableMeta("Db.Schema2.Table2")],
            normalize_name_lower,
        ) == {None: {"schema1": ["table1"], "schema2": ["table2"]}}

        # same, with cross db
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Db.Schema1.Table1"), DbTableMeta("Db.Schema2.Table2")],
            normalize_name_lower,
            is_cross_db=True,
        ) == {"db": {"schema1": ["table1"], "schema2": ["table2"]}}

        # explicit db, no cross db
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Schema1.Table1"), DbTableMeta("Schema1.Table2")],
            normalize_name_lower,
            database="Db",
        ) == {None: {"schema1": ["table1", "table2"]}}

        # explicit db, with cross db
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Schema1.Table1"), DbTableMeta("Schema1.Table2")],
            normalize_name_lower,
            database="Db",
            is_cross_db=True,
        ) == {"db": {"schema1": ["table1", "table2"]}}

        # mixed db, with cross db
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Db2.Schema1.Table1"), DbTableMeta("Schema1.Table2")],
            normalize_name_lower,
            database="Db",
            is_cross_db=True,
        ) == {"db": {"schema1": ["table2"]}, "db2": {"schema1": ["table1"]}}

        # cross db, no db & schema parsed
        assert SQLParser._get_tables_hierarchy(
            [DbTableMeta("Table1"), DbTableMeta("Table2")],
            normalize_name_lower,
            database="Db",
            is_cross_db=True,
        ) == {"db": {None: ["table1", "table2"]}}

    def test_normalize_sql(self):
        assert SQLParser.normalize_sql("select * from asdf") == "select * from asdf"

        assert (
            SQLParser.normalize_sql(["select * from asdf", "insert into asdf values (1,2,3)"])
            == "select * from asdf;\ninsert into asdf values (1,2,3)"
        )

        assert (
            SQLParser.normalize_sql("select * from asdf;insert into asdf values (1,2,3)")
            == "select * from asdf;\ninsert into asdf values (1,2,3)"
        )

        assert (
            SQLParser.normalize_sql(
                """CREATE FUNCTION somefunc() RETURNS integer AS $$
                BEGIN
                    ...
                END;
                $$ LANGUAGE plpgsql```"""
            )
            == """CREATE FUNCTION somefunc() RETURNS integer AS $$
                BEGIN
                    ...
                END;
                $$ LANGUAGE plpgsql```"""
        )

    def test_normalize_sql_with_no_common_sql_provider(self):
        with mock.patch.dict("sys.modules", {"airflow.providers.common.sql.hooks.sql": None}):
            assert (
                SQLParser.normalize_sql("select * from asdf;insert into asdf values (1,2,3)")
                == "select * from asdf;\ninsert into asdf values (1,2,3)"
            )

    def test_parse_table_schemas(self):
        parser = SQLParser()
        db_info = DatabaseInfo(scheme="myscheme")

        hook = MagicMock()

        def rows(name):
            return [
                (DB_SCHEMA_NAME, name, "ID", 1, "int4"),
                (DB_SCHEMA_NAME, name, "AMOUNT_OFF", 2, "int4"),
                (DB_SCHEMA_NAME, name, "CUSTOMER_EMAIL", 3, "varchar"),
                (DB_SCHEMA_NAME, name, "STARTS_ON", 4, "timestamp"),
                (DB_SCHEMA_NAME, name, "ENDS_ON", 5, "timestamp"),
            ]

        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = [
            rows("top_delivery_times"),
            rows("popular_orders_day_of_week"),
        ]

        expected_schema_facet = schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(name="ID", type="int4"),
                schema_dataset.SchemaDatasetFacetFields(name="AMOUNT_OFF", type="int4"),
                schema_dataset.SchemaDatasetFacetFields(name="CUSTOMER_EMAIL", type="varchar"),
                schema_dataset.SchemaDatasetFacetFields(name="STARTS_ON", type="timestamp"),
                schema_dataset.SchemaDatasetFacetFields(name="ENDS_ON", type="timestamp"),
            ]
        )

        expected = (
            [
                Dataset(
                    namespace=NAMESPACE,
                    name="PUBLIC.top_delivery_times",
                    facets={"schema": expected_schema_facet},
                )
            ],
            [
                Dataset(
                    namespace=NAMESPACE,
                    name="PUBLIC.popular_orders_day_of_week",
                    facets={"schema": expected_schema_facet},
                )
            ],
        )

        assert expected == parser.parse_table_schemas(
            hook=hook,
            namespace=NAMESPACE,
            inputs=[DbTableMeta("top_delivery_times")],
            outputs=[DbTableMeta("popular_orders_day_of_week")],
            database_info=db_info,
        )

    @pytest.mark.parametrize("parser_returns_schema", [True, False])
    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.parse")
    def test_generate_openlineage_metadata_from_sql(self, mock_parse, parser_returns_schema):
        parser = SQLParser(default_schema="ANOTHER_SCHEMA")
        db_info = DatabaseInfo(scheme="myscheme", authority="host:port")

        hook = MagicMock()

        returned_schema = DB_SCHEMA_NAME if parser_returns_schema else None
        returned_rows = [
            [
                (returned_schema, "top_delivery_times", "order_id", 1, "int4"),
                (
                    returned_schema,
                    "top_delivery_times",
                    "order_placed_on",
                    2,
                    "timestamp",
                ),
                (returned_schema, "top_delivery_times", "customer_email", 3, "varchar"),
            ],
            [
                (
                    returned_schema,
                    "popular_orders_day_of_week",
                    "order_day_of_week",
                    1,
                    "varchar",
                ),
                (
                    returned_schema,
                    "popular_orders_day_of_week",
                    "order_placed_on",
                    2,
                    "timestamp",
                ),
                (
                    returned_schema,
                    "popular_orders_day_of_week",
                    "orders_placed",
                    3,
                    "int4",
                ),
            ],
        ]

        sql = """INSERT INTO popular_orders_day_of_week (order_day_of_week)
        SELECT EXTRACT(ISODOW FROM order_placed_on) AS order_day_of_week
        FROM top_delivery_times --irrelevant comment
        );"""

        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = returned_rows

        mock_sql_meta = MagicMock()
        if parser_returns_schema:
            mock_sql_meta.in_tables = [DbTableMeta("PUBLIC.top_delivery_times")]
            mock_sql_meta.out_tables = [DbTableMeta("PUBLIC.popular_orders_day_of_week")]
        else:
            mock_sql_meta.in_tables = [DbTableMeta("top_delivery_times")]
            mock_sql_meta.out_tables = [DbTableMeta("popular_orders_day_of_week")]
        mock_column_lineage = MagicMock()
        mock_column_lineage.descendant.name = "order_day_of_week"
        mock_lineage = MagicMock()
        mock_lineage.name = "order_placed_on"
        mock_lineage.origin.name = "top_delivery_times"
        mock_lineage.origin.database = None
        mock_lineage.origin.schema = "PUBLIC" if parser_returns_schema else None
        mock_column_lineage.lineage = [mock_lineage]

        mock_sql_meta.column_lineage = [mock_column_lineage]
        mock_sql_meta.errors = []

        mock_parse.return_value = mock_sql_meta

        formatted_sql = """INSERT INTO popular_orders_day_of_week (order_day_of_week)
        SELECT EXTRACT(ISODOW FROM order_placed_on) AS order_day_of_week
        FROM top_delivery_times
        )"""
        expected_schema = "PUBLIC" if parser_returns_schema else "ANOTHER_SCHEMA"
        metadata = parser.generate_openlineage_metadata_from_sql(
            sql=sql,
            hook=hook,
            database_info=db_info,
        )

        assert metadata.inputs == [
            Dataset(
                namespace="myscheme://host:port",
                name=f"{expected_schema}.top_delivery_times",
                facets={
                    "schema": schema_dataset.SchemaDatasetFacet(
                        fields=[
                            schema_dataset.SchemaDatasetFacetFields(name="order_id", type="int4"),
                            schema_dataset.SchemaDatasetFacetFields(name="order_placed_on", type="timestamp"),
                            schema_dataset.SchemaDatasetFacetFields(name="customer_email", type="varchar"),
                        ]
                    )
                },
            )
        ]
        assert len(metadata.outputs) == 1
        assert metadata.outputs[0].namespace == "myscheme://host:port"
        assert metadata.outputs[0].name == f"{expected_schema}.popular_orders_day_of_week"
        assert metadata.outputs[0].facets["schema"] == schema_dataset.SchemaDatasetFacet(
            fields=[
                schema_dataset.SchemaDatasetFacetFields(name="order_day_of_week", type="varchar"),
                schema_dataset.SchemaDatasetFacetFields(name="order_placed_on", type="timestamp"),
                schema_dataset.SchemaDatasetFacetFields(name="orders_placed", type="int4"),
            ]
        )
        assert metadata.outputs[0].facets[
            "columnLineage"
        ] == column_lineage_dataset.ColumnLineageDatasetFacet(
            fields={
                "order_day_of_week": column_lineage_dataset.Fields(
                    inputFields=[
                        column_lineage_dataset.InputField(
                            namespace="myscheme://host:port",
                            name=f"{expected_schema}.top_delivery_times",
                            field="order_placed_on",
                        )
                    ],
                    transformationDescription="",
                    transformationType="",
                )
            }
        )
        assert metadata.job_facets["sql"].query.replace(" ", "") == formatted_sql.replace(" ", "")

    def test_generate_openlineage_metadata_from_sql_with_db_error(self):
        parser = SQLParser(default_schema="ANOTHER_SCHEMA")
        db_info = DatabaseInfo(scheme="myscheme", authority="host:port")

        hook = MagicMock()

        sql = """INSERT INTO popular_orders_day_of_week (order_day_of_week)
        SELECT EXTRACT(ISODOW FROM order_placed_on) AS order_day_of_week
        FROM top_delivery_times -- irrelevant comment"""

        hook.get_conn.side_effect = RuntimeError("Simulated DB error")

        formatted_sql = """INSERT INTO popular_orders_day_of_week (order_day_of_week)
        SELECT EXTRACT(ISODOW FROM order_placed_on) AS order_day_of_week
        FROM top_delivery_times"""
        expected_schema = "ANOTHER_SCHEMA"
        metadata = parser.generate_openlineage_metadata_from_sql(
            sql=sql, hook=hook, database_info=db_info, use_connection=True
        )

        assert metadata.inputs == [
            Dataset(
                namespace="myscheme://host:port",
                name=f"{expected_schema}.top_delivery_times",
                facets={},
            )
        ]
        assert len(metadata.outputs) == 1
        assert metadata.outputs[0].namespace == "myscheme://host:port"
        assert metadata.outputs[0].name == f"{expected_schema}.popular_orders_day_of_week"
        assert len(metadata.outputs[0].facets) == 1
        assert metadata.outputs[0].facets[
            "columnLineage"
        ] == column_lineage_dataset.ColumnLineageDatasetFacet(
            fields={
                "order_day_of_week": column_lineage_dataset.Fields(
                    inputFields=[
                        column_lineage_dataset.InputField(
                            namespace="myscheme://host:port",
                            name=f"{expected_schema}.top_delivery_times",
                            field="order_placed_on",
                        )
                    ],
                    transformationDescription="",
                    transformationType="",
                )
            }
        )
        assert metadata.job_facets["sql"].query.replace(" ", "") == formatted_sql.replace(" ", "")

    def test_get_tables_hierarchy_quoted_parts_keep_case(self):
        # Quoted identifiers are stored exactly as written in Postgres, while
        # unquoted ones fold to lowercase, so only the unquoted parts normalize.
        parser = SQLParser(dialect="postgres", default_schema="public")
        quoted = parser.parse('INSERT INTO "Sales"."Orders" SELECT * FROM landing.orders').out_tables
        assert SQLParser._get_tables_hierarchy(quoted, normalize_name_lower) == {None: {"Sales": ["Orders"]}}

        unquoted = parser.parse("INSERT INTO Raw.Orders_Unquoted SELECT * FROM landing.orders").out_tables
        assert SQLParser._get_tables_hierarchy(unquoted, normalize_name_lower) == {
            None: {"raw": ["orders_unquoted"]}
        }

        mixed = parser.parse('INSERT INTO raw."Orders" SELECT * FROM landing.orders').out_tables
        assert SQLParser._get_tables_hierarchy(mixed, normalize_name_lower) == {None: {"raw": ["Orders"]}}

    def test_generate_metadata_reports_table_missing_from_information_schema(self):
        parser = SQLParser(dialect="postgres", default_schema="public")
        db_info = DatabaseInfo(scheme="postgres", authority="host:5432", database="shop")
        hook = MagicMock(spec=["get_conn"])
        # The input is found in the information schema; the quoted mixed-case
        # output is not returned, so it is reported with its parsed name
        # instead of being dropped.
        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = [
            [("landing", "orders", "id", 1, "int4")],
            [],
        ]

        metadata = parser.generate_openlineage_metadata_from_sql(
            sql='INSERT INTO "Sales"."Orders" SELECT * FROM landing.orders',
            hook=hook,
            database_info=db_info,
        )

        assert [dataset.name for dataset in metadata.inputs] == ["shop.landing.orders"]
        assert metadata.outputs == [
            Dataset(namespace="postgres://host:5432", name="shop.Sales.Orders", facets={})
        ]

    def test_generate_metadata_does_not_duplicate_case_folded_table(self):
        parser = SQLParser(dialect="postgres", default_schema="public")
        db_info = DatabaseInfo(scheme="postgres", authority="host:5432", database="shop")
        hook = MagicMock(spec=["get_conn"])
        # Postgres folds the unquoted Raw.Orders_Unquoted to
        # raw.orders_unquoted, which the lookup asks for and finds.
        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = [
            [("landing", "orders", "id", 1, "int4")],
            [("raw", "orders_unquoted", "id", 1, "int4")],
        ]

        metadata = parser.generate_openlineage_metadata_from_sql(
            sql="INSERT INTO Raw.Orders_Unquoted SELECT * FROM landing.orders",
            hook=hook,
            database_info=db_info,
        )

        assert [dataset.name for dataset in metadata.inputs] == ["shop.landing.orders"]
        assert [dataset.name for dataset in metadata.outputs] == ["shop.raw.orders_unquoted"]
        assert "schema" in metadata.outputs[0].facets

    def test_generate_metadata_quoted_table_is_not_the_lowercase_table(self):
        parser = SQLParser(dialect="postgres", default_schema="public")
        db_info = DatabaseInfo(scheme="postgres", authority="host:5432", database="shop")
        hook = MagicMock(spec=["get_conn"])
        # raw."Orders" and raw.orders are different tables in Postgres. When
        # the lookup returns only the lowercase one, the quoted target must
        # still be reported under its own name, not conflated with it.
        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = [
            [("landing", "orders", "id", 1, "int4")],
            [("raw", "orders", "id", 1, "int4")],
        ]

        metadata = parser.generate_openlineage_metadata_from_sql(
            sql='INSERT INTO raw."Orders" SELECT * FROM landing.orders',
            hook=hook,
            database_info=db_info,
        )

        assert [dataset.name for dataset in metadata.outputs] == ["shop.raw.orders", "shop.raw.Orders"]
        assert "schema" in metadata.outputs[0].facets
        assert metadata.outputs[1].facets == {}

    def test_get_metadata_from_parser_skips_missing_schema_part(self):
        # A table parsed without a schema (e.g. MySQL) must not gain a
        # literal "None" part when the database is prepended.
        db_info = DatabaseInfo(scheme="mysql", authority="host:3306", database="shop")

        inputs, outputs = SQLParser.get_metadata_from_parser(
            inputs=[DbTableMeta("orders")],
            outputs=[DbTableMeta("orders_archive")],
            database_info=db_info,
            namespace="mysql://host:3306",
        )

        assert [dataset.name for dataset in inputs] == ["shop.orders"]
        assert [dataset.name for dataset in outputs] == ["shop.orders_archive"]

    def test_generate_metadata_leaves_out_script_local_table(self):
        parser = SQLParser(dialect="postgres", default_schema="public")
        db_info = DatabaseInfo(scheme="postgres", authority="host:5432", database="shop")
        hook = MagicMock(spec=["get_conn"])
        # tmp only exists inside this script: the lookup returns the real
        # input and output, but neither side returns tmp.
        hook.get_conn.return_value.cursor.return_value.fetchall.side_effect = [
            [("landing", "orders", "id", 1, "int4")],
            [("public", "final", "id", 1, "int4")],
        ]

        metadata = parser.generate_openlineage_metadata_from_sql(
            sql=[
                "CREATE TEMP TABLE tmp AS SELECT * FROM landing.orders",
                "INSERT INTO final SELECT * FROM tmp",
            ],
            hook=hook,
            database_info=db_info,
        )

        assert [dataset.name for dataset in metadata.inputs] == ["shop.landing.orders"]
        assert [dataset.name for dataset in metadata.outputs] == ["shop.public.final"]


class TestGetOpenlineageFacetsWithSql:
    def test_returns_none_when_hook_has_no_database_info_method(self):
        hook = MagicMock(spec=["get_connection"])

        result = get_openlineage_facets_with_sql(hook=hook, sql="SELECT 1", conn_id="conn", database=None)
        assert result is None

    @mock.patch("airflow.providers.openlineage.sqlparser.log", autospec=True)
    def test_error_from_database_info_is_logged_as_warning(self, mock_log):
        hook = MagicMock(spec=DbApiHook)
        hook.get_openlineage_database_info.side_effect = AttributeError("broken import")

        result = get_openlineage_facets_with_sql(hook=hook, sql="SELECT 1", conn_id="conn", database=None)

        assert result is None
        mock_log.warning.assert_called_once()
        assert mock_log.warning.call_args.args[1] == "conn"
        assert str(mock_log.warning.call_args.args[2]) == "broken import"

    @mock.patch("airflow.providers.openlineage.sqlparser.log", autospec=True)
    def test_error_from_dialect_is_logged_as_warning(self, mock_log):
        hook = MagicMock(spec=DbApiHook)
        hook.get_openlineage_database_info.return_value = DatabaseInfo(scheme="myscheme")
        hook.get_openlineage_database_dialect.side_effect = AttributeError("broken import")

        result = get_openlineage_facets_with_sql(hook=hook, sql="SELECT 1", conn_id="conn", database=None)

        assert result is None
        mock_log.warning.assert_called_once()
        assert mock_log.warning.call_args.args[1] == "conn"
        assert str(mock_log.warning.call_args.args[2]) == "broken import"

    def test_prefetched_sql_parser_skips_dialect_lookup(self):
        hook = MagicMock(spec=DbApiHook)
        sql_parser = MagicMock(spec=SQLParser)

        result = get_openlineage_facets_with_sql(
            hook=hook,
            sql="SELECT 1",
            conn_id="conn",
            database=None,
            use_connection=False,
            connection=MagicMock(),
            database_info=DatabaseInfo(scheme="myscheme"),
            sql_parser=sql_parser,
        )

        hook.get_openlineage_database_dialect.assert_not_called()
        sql_parser.generate_openlineage_metadata_from_sql.assert_called_once()
        assert result is sql_parser.generate_openlineage_metadata_from_sql.return_value

    def test_returns_none_when_no_dialect(self):
        hook = MagicMock(spec=["get_connection", "get_openlineage_database_info"])
        hook.get_openlineage_database_info.return_value = DatabaseInfo(scheme="myscheme")

        result = get_openlineage_facets_with_sql(hook=hook, sql="SELECT 1", conn_id="conn", database=None)
        assert result is None

    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql")
    def test_use_connection_false_skips_sqlalchemy_engine(self, mock_generate):
        hook = MagicMock()
        db_info = DatabaseInfo(scheme="myscheme", authority="host:port")
        hook.get_openlineage_database_info.return_value = db_info
        hook.get_openlineage_database_dialect.return_value = "generic"
        hook.get_openlineage_default_schema.return_value = "public"
        mock_generate.return_value = MagicMock()

        get_openlineage_facets_with_sql(
            hook=hook, sql="SELECT 1", conn_id="conn", database=None, use_connection=False
        )

        hook.get_sqlalchemy_engine.assert_not_called()
        mock_generate.assert_called_once()
        assert mock_generate.call_args.kwargs["sqlalchemy_engine"] is None

    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql")
    def test_use_connection_true_attempts_sqlalchemy_engine(self, mock_generate):
        hook = MagicMock()
        db_info = DatabaseInfo(scheme="myscheme", authority="host:port")
        hook.get_openlineage_database_info.return_value = db_info
        hook.get_openlineage_database_dialect.return_value = "generic"
        hook.get_openlineage_default_schema.return_value = "public"
        mock_generate.return_value = MagicMock()

        get_openlineage_facets_with_sql(
            hook=hook, sql="SELECT 1", conn_id="conn", database=None, use_connection=True
        )

        hook.get_sqlalchemy_engine.assert_called_once()

    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql")
    def test_connection_provided_skips_get_connection(self, mock_generate):
        """When a pre-fetched connection is passed, hook.get_connection is not called."""
        hook = MagicMock()
        db_info = DatabaseInfo(scheme="myscheme", authority="host:port")
        hook.get_openlineage_database_info.return_value = db_info
        hook.get_openlineage_database_dialect.return_value = "generic"
        hook.get_openlineage_default_schema.return_value = "public"
        mock_generate.return_value = MagicMock()

        prefetched_connection = MagicMock()
        get_openlineage_facets_with_sql(
            hook=hook,
            sql="SELECT 1",
            conn_id="conn",
            database=None,
            use_connection=False,
            connection=prefetched_connection,
        )

        hook.get_connection.assert_not_called()
        hook.get_openlineage_database_info.assert_called_once_with(prefetched_connection)

    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql")
    def test_database_info_provided_skips_get_openlineage_database_info(self, mock_generate):
        """When pre-fetched database_info is passed, hook.get_openlineage_database_info is not called."""
        hook = MagicMock()
        prefetched_db_info = DatabaseInfo(scheme="myscheme", authority="host:port")
        hook.get_openlineage_database_dialect.return_value = "generic"
        hook.get_openlineage_default_schema.return_value = "public"
        mock_generate.return_value = MagicMock()

        get_openlineage_facets_with_sql(
            hook=hook,
            sql="SELECT 1",
            conn_id="conn",
            database=None,
            use_connection=False,
            database_info=prefetched_db_info,
        )

        hook.get_connection.assert_called_once_with("conn")
        hook.get_openlineage_database_info.assert_not_called()

    @mock.patch("airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql")
    def test_both_connection_and_database_info_provided_skips_hook_lookups(self, mock_generate):
        """When both are passed, neither hook.get_connection nor get_openlineage_database_info is called."""
        hook = MagicMock()
        hook.get_openlineage_database_dialect.return_value = "generic"
        hook.get_openlineage_default_schema.return_value = "public"
        mock_generate.return_value = MagicMock()

        prefetched_connection = MagicMock()
        prefetched_db_info = DatabaseInfo(scheme="myscheme", authority="host:port")
        get_openlineage_facets_with_sql(
            hook=hook,
            sql="SELECT 1",
            conn_id="conn",
            database=None,
            use_connection=False,
            connection=prefetched_connection,
            database_info=prefetched_db_info,
        )

        hook.get_connection.assert_not_called()
        hook.get_openlineage_database_info.assert_not_called()
