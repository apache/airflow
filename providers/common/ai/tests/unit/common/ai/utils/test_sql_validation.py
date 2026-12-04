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

import re
import sqlite3
from contextlib import closing
from unittest import mock

import pytest
import sqlglot
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.optimizer.qualify import qualify as real_qualify

from airflow.providers.common.ai.utils import sql_validation
from airflow.providers.common.ai.utils.sql_validation import (
    _COLUMN_CHECKED_SYNTAX,
    _DATA_MODIFYING_NODES,
    _NAME_SLOTS,
    _UNCHECKABLE_QUERY,
    _WRITTEN_OUTPUT_NAMES,
    DATAFUSION_DIALECT_READINGS,
    DEFAULT_ALLOWED_TYPES,
    SQLSafetyError,
    _ColumnReadFinder,
    _find_unchecked_syntax,
    _reject_comments_and_unicode_escapes,
    collect_table_references,
    find_column_violations,
    narrow_restricted_tables,
    parse_sql,
    resolve_sqlglot_dialect,
    validate_sql,
)


class TestValidateSQLAllowed:
    """Statements that should pass validation with default settings."""

    def test_simple_select(self):
        result = validate_sql("SELECT 1")
        assert len(result) == 1
        assert isinstance(result[0], exp.Select)

    def test_select_from_table(self):
        result = validate_sql("SELECT id, name FROM users WHERE active = true")
        assert len(result) == 1
        assert isinstance(result[0], exp.Select)

    def test_select_with_join(self):
        result = validate_sql("SELECT u.name, o.total FROM users u JOIN orders o ON u.id = o.user_id")
        assert len(result) == 1

    def test_select_with_cte(self):
        result = validate_sql("WITH top_users AS (SELECT id FROM users LIMIT 10) SELECT * FROM top_users")
        assert len(result) == 1
        assert isinstance(result[0], exp.Select)

    def test_select_with_subquery(self):
        result = validate_sql("SELECT * FROM users WHERE id IN (SELECT user_id FROM orders)")
        assert len(result) == 1

    def test_union(self):
        result = validate_sql("SELECT 1 UNION SELECT 2")
        assert len(result) == 1
        assert isinstance(result[0], exp.Union)

    def test_union_all(self):
        result = validate_sql("SELECT 1 UNION ALL SELECT 2")
        assert len(result) == 1
        assert isinstance(result[0], exp.Union)

    def test_intersect(self):
        result = validate_sql("SELECT 1 INTERSECT SELECT 1")
        assert len(result) == 1
        assert isinstance(result[0], exp.Intersect)

    def test_except(self):
        result = validate_sql("SELECT 1 EXCEPT SELECT 2")
        assert len(result) == 1
        assert isinstance(result[0], exp.Except)


class TestValidateSQLBlocked:
    """Statements that should be blocked with default settings."""

    def test_insert_blocked(self):
        with pytest.raises(SQLSafetyError, match="Insert.*not allowed"):
            validate_sql("INSERT INTO users (name) VALUES ('test')")

    def test_update_blocked(self):
        with pytest.raises(SQLSafetyError, match="Update.*not allowed"):
            validate_sql("UPDATE users SET name = 'test' WHERE id = 1")

    def test_delete_blocked(self):
        with pytest.raises(SQLSafetyError, match="Delete.*not allowed"):
            validate_sql("DELETE FROM users WHERE id = 1")

    def test_drop_blocked(self):
        with pytest.raises(SQLSafetyError, match="Drop.*not allowed"):
            validate_sql("DROP TABLE users")

    def test_create_blocked(self):
        with pytest.raises(SQLSafetyError, match="Create.*not allowed"):
            validate_sql("CREATE TABLE test (id INT)")

    def test_alter_blocked(self):
        with pytest.raises(SQLSafetyError, match="Alter.*not allowed"):
            validate_sql("ALTER TABLE users ADD COLUMN email TEXT")

    def test_truncate_blocked(self):
        with pytest.raises(SQLSafetyError, match="not allowed"):
            validate_sql("TRUNCATE TABLE users")


class TestValidateSQLMultiStatement:
    """Multi-statement SQL should be blocked by default."""

    def test_multiple_statements_blocked_by_default(self):
        with pytest.raises(SQLSafetyError, match="Multiple statements detected"):
            validate_sql("SELECT 1; SELECT 2")

    def test_multiple_statements_allowed_when_opted_in(self):
        result = validate_sql("SELECT 1; SELECT 2", allow_multiple_statements=True)
        assert len(result) == 2

    def test_dangerous_hidden_after_select(self):
        """Multi-statement blocks even if first statement is safe."""
        with pytest.raises(SQLSafetyError, match="Multiple statements"):
            validate_sql("SELECT 1; DROP TABLE users")

    def test_multi_statement_still_validates_types(self):
        """Even when multi-statement is allowed, types are still checked."""
        with pytest.raises(SQLSafetyError, match="Drop.*not allowed"):
            validate_sql("SELECT 1; DROP TABLE users", allow_multiple_statements=True)


class TestValidateSQLEdgeCases:
    """Edge cases and error handling."""

    def test_empty_string_raises(self):
        with pytest.raises(SQLSafetyError, match="Empty SQL"):
            validate_sql("")

    def test_whitespace_only_raises(self):
        with pytest.raises(SQLSafetyError, match="Empty SQL"):
            validate_sql("   \n\t  ")

    def test_malformed_sql_raises(self):
        with pytest.raises(SQLSafetyError, match="SQL parse error"):
            validate_sql("NOT VALID SQL AT ALL }{][")

    def test_dialect_parameter(self):
        result = validate_sql("SELECT 1", dialect="postgres")
        assert len(result) == 1

    def test_custom_allowed_types(self):
        """Allow INSERT when explicitly opted in."""
        result = validate_sql(
            "INSERT INTO users (name) VALUES ('test')",
            allowed_types=(exp.Insert,),
        )
        assert len(result) == 1

    def test_custom_allowed_types_still_blocks_others(self):
        """Custom types don't allow everything."""
        with pytest.raises(SQLSafetyError, match="Select.*not allowed"):
            validate_sql("SELECT 1", allowed_types=(exp.Insert,))

    def test_select_with_trailing_semicolon(self):
        """Trailing semicolon should not cause multi-statement error."""
        result = validate_sql("SELECT 1;")
        assert len(result) == 1


class TestDataModifyingNodeDetection:
    """Data-modifying operations hidden inside allowed statement types should be blocked."""

    def test_cte_with_delete_blocked(self):
        """DELETE inside a CTE bypasses top-level type check."""
        with pytest.raises(SQLSafetyError, match="Data-modifying operation 'Delete'"):
            validate_sql(
                "WITH del AS (DELETE FROM users RETURNING *) SELECT * FROM del",
                dialect="postgres",
            )

    def test_cte_with_insert_blocked(self):
        """INSERT inside a CTE bypasses top-level type check."""
        with pytest.raises(SQLSafetyError, match="Data-modifying operation 'Insert'"):
            validate_sql(
                "WITH ins AS (INSERT INTO users(name) VALUES ('x') RETURNING *) SELECT * FROM ins",
                dialect="postgres",
            )

    def test_cte_with_update_blocked(self):
        """UPDATE inside a CTE bypasses top-level type check."""
        with pytest.raises(SQLSafetyError, match="Data-modifying operation 'Update'"):
            validate_sql(
                "WITH upd AS (UPDATE users SET name = 'x' RETURNING *) SELECT * FROM upd",
                dialect="postgres",
            )

    def test_select_into_blocked(self):
        """SELECT INTO creates a new table — should be blocked."""
        with pytest.raises(SQLSafetyError, match="Data-modifying operation 'Into'"):
            validate_sql("SELECT * INTO new_table FROM users")

    def test_plain_cte_select_still_allowed(self):
        """Normal read-only CTEs should not be affected."""
        result = validate_sql("WITH t AS (SELECT id FROM users) SELECT * FROM t")
        assert len(result) == 1

    def test_nested_subquery_select_still_allowed(self):
        """Subqueries that are pure reads should not be affected."""
        result = validate_sql("SELECT * FROM users WHERE id IN (SELECT user_id FROM orders)")
        assert len(result) == 1

    @pytest.mark.parametrize(
        "allowed_types",
        [
            pytest.param(DEFAULT_ALLOWED_TYPES, id="explicit-default"),
            pytest.param((exp.Select,), id="narrower"),
            pytest.param(tuple(reversed(DEFAULT_ALLOWED_TYPES)), id="reordered"),
            pytest.param((*DEFAULT_ALLOWED_TYPES, exp.Describe), id="widened-read-only"),
        ],
    )
    @pytest.mark.parametrize(
        ("sql", "node"),
        [
            ("WITH del AS (DELETE FROM users RETURNING *) SELECT * FROM del", "Delete"),
            ("SELECT * INTO new_table FROM users", "Into"),
        ],
    )
    def test_deep_scan_runs_with_custom_read_only_types(self, allowed_types, sql, node):
        """A custom allow-list with no write type keeps the deep scan on."""
        with pytest.raises(SQLSafetyError, match=f"Data-modifying operation '{node}'"):
            validate_sql(sql, allowed_types=allowed_types, dialect="postgres")

    @pytest.mark.parametrize(
        ("allowed_types", "sql", "expected_type"),
        [
            pytest.param((exp.Select, exp.Insert), "INSERT INTO t SELECT * FROM s", exp.Insert, id="leaf"),
            pytest.param((exp.Select, exp.DML), "INSERT INTO t SELECT * FROM s", exp.Insert, id="base-class"),
            pytest.param(
                (exp.Select, exp.Merge),
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                exp.Merge,
                id="merge-nests-insert-and-update",
            ),
            pytest.param(
                (exp.Select, exp.Alter), "ALTER TABLE t DROP COLUMN c", exp.Alter, id="alter-nests-drop"
            ),
        ],
    )
    def test_deep_scan_skipped_when_custom_types_admit_writes(self, allowed_types, sql, expected_type):
        """An allow-list that admits a write, directly or through a base class, turns the deep scan off."""
        (stmt,) = validate_sql(sql, allowed_types=allowed_types, dialect="postgres")
        assert isinstance(stmt, expected_type)


class TestValidateSQLComments:
    """The engine runs the SQL text, so a comment the parser treats as inert must not reach it."""

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            # A carriage return ends a ``--`` comment for sqlglot but not for every engine.
            ("-- \r/*\nCOPY (VALUES ('x')) TO '/tmp/x.py' STORED AS CSV -- */ SELECT 1", None),
            # MySQL and MariaDB run the body of executable comments.
            ("SELECT * FROM t /*!INTO OUTFILE '/tmp/x.txt' */", "mysql"),
            ("SELECT * FROM t /*M!INTO OUTFILE '/tmp/x.txt' */", "mysql"),
            ("SELECT 1 -- note", None),
            ("/* note */ SELECT 1", None),
            # Comments and hints that sqlglot does not keep as comments on the AST.
            (
                "SELECT CAST(id AS /*! SIGNED) FROM s UNION SELECT CAST(id AS */ SIGNED) FROM orders",
                "mysql",
            ),
            ("SELECT /*+ MAX_EXECUTION_TIME(1) */ id FROM orders", "mysql"),
            ("SELECT id FROM orders # note", "mysql"),
        ],
        ids=[
            "carriage_return",
            "mysql_executable",
            "mariadb_executable",
            "trailing",
            "leading",
            "dropped_by_parser",
            "hint",
            "mysql_hash",
        ],
    )
    def test_comment_blocked(self, sql, dialect):
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            validate_sql(sql, dialect=dialect)

    def test_comment_blocked_with_custom_allowed_types(self):
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            validate_sql(
                "-- \r/*\nDROP TABLE users -- */ INSERT INTO t VALUES (1)",
                allowed_types=(exp.Select, exp.Insert),
            )

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT '-- not a comment' AS a",
            "SELECT '/* not a comment */' AS a",
            'SELECT "a--b" FROM t',
            "SELECT a - -1 FROM t",
        ],
    )
    def test_comment_markers_inside_literals_allowed(self, sql):
        assert len(validate_sql(sql)) == 1

    @pytest.mark.parametrize("dialect", [None, "postgres", "snowflake", "duckdb"])
    @pytest.mark.parametrize(
        "sql",
        ["EXPLAIN SELECT /* note */ 1", "EXPLAIN SELECT 1 -- note", "SELECT 1; EXPLAIN SELECT 1 -- note"],
        ids=["block", "line", "second_statement"],
    )
    def test_comment_in_command_body_blocked(self, sql, dialect):
        # sqlglot keeps the body of these statements as raw text in an exp.Command.
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            validate_sql(
                sql, allowed_types=(exp.Select, exp.Command), dialect=dialect, allow_multiple_statements=True
            )

    @pytest.mark.parametrize("dialect", [None, "postgres", "snowflake", "duckdb"])
    def test_comment_markers_inside_literal_in_command_body_allowed(self, dialect):
        parsed = validate_sql(
            "EXPLAIN SELECT '/* x */ -- y' AS a", allowed_types=(exp.Command,), dialect=dialect
        )
        assert isinstance(parsed[0], exp.Command)

    def test_comment_check_does_not_apply_type_checks(self):
        _reject_comments_and_unicode_escapes("DROP TABLE users")
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            _reject_comments_and_unicode_escapes("DROP TABLE users -- note")

    def test_comment_hidden_by_backslash_escape_blocked_without_dialect(self):
        """The default tokenizer reads ``'\\''`` as a string ending at the second quote; MySQL does not."""
        sql = "SELECT '\\'' AS a -- x\n, password FROM users -- '\nAS b"
        assert len(validate_sql(sql, dialect="postgres")) == 1
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            validate_sql(sql)

    def test_string_ending_in_backslash_names_the_reading_that_failed(self):
        with pytest.raises(SQLSafetyError, match="also read as mysql would read it"):
            validate_sql("SELECT 'C:\\' AS p")

    def test_datafusion_readings_accept_string_ending_in_backslash(self):
        assert len(validate_sql("SELECT 'C:\\' AS p", dialect_readings=DATAFUSION_DIALECT_READINGS)) == 1

    def test_datafusion_readings_still_read_dollar_quotes(self):
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            validate_sql("SELECT $$x$$ AS a -- c", dialect_readings=DATAFUSION_DIALECT_READINGS)

    @pytest.mark.parametrize("sql", ["EXPLAIN EXECUTE p", "EXPLAIN EXPLAIN SELECT 1"])
    def test_command_nested_two_levels_is_read(self, sql):
        _reject_comments_and_unicode_escapes(sql)

    @pytest.mark.parametrize(
        "sql",
        ["EXPLAIN EXPLAIN EXPLAIN SELECT 1", "EXPLAIN " * 1000 + "SELECT 1"],
        ids=["three-levels", "a-thousand-levels"],
    )
    def test_command_nested_deeper_is_rejected(self, sql):
        with pytest.raises(SQLSafetyError, match="nested more than 2 levels"):
            _reject_comments_and_unicode_escapes(sql)


class TestValidateSQLUnicodeEscapes:
    """PostgreSQL decodes U&"..." names, so sqlglot and the engine would see different names."""

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT U&\"n\\0065xtval\"('s')", "postgres"),
            ("SELECT u&\"n\\0065xtval\"('s')", "postgres"),
            ("SELECT U&\"n\\0065xtval\"('s')", None),
            ('SELECT U&"c\\006Fl" FROM t', "postgres"),
            ("SELECT U&'\\0041' AS a", "postgres"),
            ("SELECT u&'\\0041' AS a", None),
        ],
        ids=[
            "identifier",
            "identifier_lowercase_prefix",
            "identifier_no_dialect",
            "column",
            "string",
            "string_no_dialect",
        ],
    )
    def test_unicode_escape_blocked(self, sql, dialect):
        with pytest.raises(SQLSafetyError, match="Unicode-escaped"):
            validate_sql(sql, dialect=dialect)

    def test_unicode_escape_blocked_with_custom_allowed_types(self):
        with pytest.raises(SQLSafetyError, match="Unicode-escaped"):
            validate_sql(
                "INSERT INTO t VALUES (U&\"n\\0065xtval\"('s'))",
                allowed_types=(exp.Select, exp.Insert),
                dialect="postgres",
            )

    @pytest.mark.parametrize("dialect", [None, "postgres", "snowflake"])
    def test_unicode_escape_in_command_body_blocked(self, dialect):
        with pytest.raises(SQLSafetyError, match="Unicode-escaped"):
            validate_sql(
                "EXPLAIN SELECT U&\"n\\0065xtval\"('s')", allowed_types=(exp.Command,), dialect=dialect
            )

    def test_unicode_prefix_inside_literal_in_command_body_allowed(self):
        parsed = validate_sql("EXPLAIN SELECT 'U&\"x' AS a", allowed_types=(exp.Command,), dialect="postgres")
        assert isinstance(parsed[0], exp.Command)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 'U&\"x' AS a",
            "SELECT 'U&''x' AS a",
            'SELECT "U&" FROM t',
            "SELECT u & 1 FROM t",
            'SELECT u & "x" FROM t',
        ],
        ids=[
            "in_string_literal",
            "in_string_literal_single_quote",
            "quoted_identifier",
            "bitwise_and",
            "spaced",
        ],
    )
    def test_unicode_prefix_text_allowed(self, sql):
        assert len(validate_sql(sql, dialect="postgres")) == 1

    def test_bitwise_and_with_backtick_identifier_allowed_in_mysql(self):
        assert len(validate_sql("SELECT u&`mask` FROM t", dialect="mysql")) == 1


class TestReadOnlyMetadata:
    """Read-only metadata statements (DESCRIBE/SHOW) with ``allow_read_only_metadata``."""

    @pytest.mark.parametrize(
        ("sql", "kwargs"),
        [
            ("DESCRIBE TABLE users", {}),
            ("SHOW TABLES", {"dialect": "snowflake"}),
        ],
        ids=["describe", "show"],
    )
    def test_metadata_blocked_without_flag(self, sql, kwargs):
        with pytest.raises(SQLSafetyError, match="not allowed"):
            validate_sql(sql, **kwargs)

    @pytest.mark.parametrize(
        ("sql", "dialect", "expected_type"),
        [
            # DESCRIBE/DESC parse to exp.Describe in every dialect (dialect-agnostic).
            ("DESCRIBE TABLE users", None, exp.Describe),
            ("DESC users", None, exp.Describe),
            # SHOW only parses to exp.Show when a supporting dialect is passed.
            ("SHOW TABLES", "snowflake", exp.Show),
            ("SHOW COLUMNS IN users", "snowflake", exp.Show),
        ],
    )
    def test_metadata_allowed_with_flag(self, sql, dialect, expected_type):
        result = validate_sql(sql, dialect=dialect, allow_read_only_metadata=True)
        assert len(result) == 1
        assert isinstance(result[0], expected_type)

    def test_show_blocked_without_supporting_dialect(self):
        """Without a dialect that supports SHOW, sqlglot falls back to exp.Command, still blocked."""
        with pytest.raises(SQLSafetyError, match="Command.*not allowed"):
            validate_sql("SHOW TABLES", allow_read_only_metadata=True)

    @pytest.mark.parametrize(
        ("sql", "node"),
        [
            ("DESCRIBE CREATE TABLE t (a int)", "Create"),
            ("DESCRIBE DROP TABLE users", "Drop"),
            ("DESCRIBE TRUNCATE TABLE users", "TruncateTable"),
            ("DESCRIBE DELETE FROM users", "Delete"),
        ],
    )
    def test_describe_wrapped_ddl_or_dml_blocked(self, sql, node):
        """DESCRIBE <DDL/DML> parses to exp.Describe; the deep scan rejects the inner write."""
        with pytest.raises(SQLSafetyError, match=f"Data-modifying operation '{node}'"):
            validate_sql(sql, allow_read_only_metadata=True)

    def test_metadata_flag_ignored_when_custom_types_supplied(self):
        """When the caller supplies allowed_types it controls the allow-list; the flag is ignored."""
        with pytest.raises(SQLSafetyError, match="Describe.*not allowed"):
            validate_sql(
                "DESCRIBE TABLE users",
                allowed_types=(exp.Select,),
                allow_read_only_metadata=True,
            )

    def test_select_still_allowed_with_flag(self):
        result = validate_sql("SELECT 1", allow_read_only_metadata=True)
        assert isinstance(result[0], exp.Select)

    def test_writes_still_blocked_with_flag(self):
        with pytest.raises(SQLSafetyError, match="Delete.*not allowed"):
            validate_sql("DELETE FROM users WHERE id = 1", allow_read_only_metadata=True)


class TestResolveSqlglotDialect:
    """``resolve_sqlglot_dialect`` normalizes/validates SQLAlchemy dialect names."""

    @pytest.mark.parametrize(
        ("dialect_name", "expected"),
        [
            ("postgresql", "postgres"),
            ("mssql", "tsql"),
            ("mysql", "mysql"),
            ("snowflake", "snowflake"),
            ("sqlite", "sqlite"),
            (None, None),
            ("", None),
            ("default", None),
            ("not_a_real_dialect", None),
            (123, None),
        ],
    )
    def test_resolution(self, dialect_name, expected):
        assert resolve_sqlglot_dialect(dialect_name) == expected


class TestParseSQL:
    """``parse_sql`` enforces only the empty- and multi-statement guards."""

    def test_returns_statements(self):
        parsed = parse_sql("SELECT 1")
        assert len(parsed) == 1
        assert isinstance(parsed[0], exp.Select)

    def test_does_not_apply_type_checks(self):
        """Unlike validate_sql, parse_sql accepts writes -- callers add their own policy."""
        parsed = parse_sql("DELETE FROM users WHERE id = 1")
        assert isinstance(parsed[0], exp.Delete)

    @pytest.mark.parametrize("sql", ["", "   ", "\n\t"])
    def test_rejects_empty(self, sql):
        with pytest.raises(SQLSafetyError, match="Empty SQL"):
            parse_sql(sql)

    def test_rejects_multiple_statements_by_default(self):
        with pytest.raises(SQLSafetyError, match="Multiple statements"):
            parse_sql("SELECT 1; SELECT 2")

    def test_allows_multiple_statements_when_opted_in(self):
        assert len(parse_sql("SELECT 1; SELECT 2", allow_multiple_statements=True)) == 2

    def test_rejects_unparsable(self):
        with pytest.raises(SQLSafetyError, match="parse error"):
            parse_sql("SELECT FROM WHERE )(")


class TestCollectTableReferences:
    """``collect_table_references`` reports the real tables a query reaches."""

    @pytest.mark.parametrize(
        ("sql", "dialect", "expected"),
        [
            ("SELECT * FROM secret", None, [("", "", "secret")]),
            ("SELECT * FROM model_crm.orders", None, [("", "model_crm", "orders")]),
            ("SELECT * FROM a JOIN b ON a.id = b.id", None, [("", "", "a"), ("", "", "b")]),
            ("SELECT * FROM (SELECT * FROM inner_t) x", None, [("", "", "inner_t")]),
            ("SELECT * FROM a UNION SELECT * FROM b", None, [("", "", "a"), ("", "", "b")]),
            (
                "SELECT table_name FROM information_schema.tables",
                "postgres",
                [("", "information_schema", "tables")],
            ),
            ("DESCRIBE secret", "mysql", [("", "", "secret")]),
            # Cross-database reference carries its catalog so the caller can reject it.
            ("SELECT * FROM otherdb.public.orders", "snowflake", [("otherdb", "public", "orders")]),
        ],
        ids=["table", "qualified", "join", "subquery", "union", "catalog", "describe", "cross_db"],
    )
    def test_collects_real_tables(self, sql, dialect, expected):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert sorted(scan.tables) == sorted(expected)
        assert scan.unverifiable_sources == []

    def test_excludes_cte_reference_but_keeps_its_body(self):
        scan = collect_table_references(parse_sql("WITH s AS (SELECT * FROM base) SELECT * FROM s"))
        assert scan.tables == [("", "", "base")]  # 's' is the CTE, not a table

    def test_cte_that_shadows_a_table_name_yields_no_table(self):
        scan = collect_table_references(parse_sql("WITH secret AS (SELECT 1 AS x) SELECT * FROM secret"))
        assert scan.tables == []

    def test_schema_qualified_name_is_never_treated_as_a_cte(self):
        scan = collect_table_references(parse_sql("WITH s AS (SELECT 1 AS x) SELECT * FROM myschema.s"))
        assert scan.tables == [("", "myschema", "s")]

    def test_inner_cte_does_not_shadow_outer_real_table(self):
        """A same-named CTE in an inner subquery must not hide the real top-level table."""
        sql = "SELECT * FROM secret WHERE id IN (WITH secret AS (SELECT 1 id) SELECT id FROM secret)"
        scan = collect_table_references(parse_sql(sql))
        assert ("", "", "secret") in scan.tables  # the top-level real table is reported

    def test_cte_self_body_references_real_table(self):
        """A non-recursive CTE is not in scope within its own body, so the real table shows."""
        scan = collect_table_references(
            parse_sql("WITH secret AS (SELECT * FROM secret) SELECT * FROM secret")
        )
        assert ("", "", "secret") in scan.tables

    def test_cte_forward_reference_is_real_table(self):
        """A CTE may only reference earlier siblings; a later-defined name is the real table."""
        sql = "WITH a AS (SELECT * FROM secret), secret AS (SELECT 1 id) SELECT * FROM a"
        scan = collect_table_references(parse_sql(sql))
        assert ("", "", "secret") in scan.tables

    def test_legit_cte_reference_is_excluded(self):
        """A genuine CTE reference is not reported as a base table (no false reject)."""
        scan = collect_table_references(
            parse_sql("WITH ranked AS (SELECT * FROM orders) SELECT * FROM ranked")
        )
        assert scan.tables == [("", "", "orders")]

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM orders/*!UNION SELECT * FROM secret*/", "mysql"),
            ("SELECT * FROM orders /*!50000 UNION SELECT * FROM secret */", "mysql"),
            ("SELECT * FROM orders WHERE 0--+1 OR id IN (SELECT id FROM secret)", "mysql"),
        ],
        ids=["exec_comment", "versioned_comment", "dashdash"],
    )
    def test_flags_inline_comment_as_unverifiable(self, sql, dialect):
        """Comments hide parser-vs-engine differentials (MySQL executable comments), so reject them."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        # Newer sqlglot tokenizes MySQL's `--+1` as arithmetic, as MySQL does (a comment needs
        # whitespace after `--`); with no differential left, `secret` is then a scanned table.
        assert scan.unverifiable_sources or ("", "", "secret") in scan.tables

    @pytest.mark.parametrize(
        "sql",
        ["SELECT * FROM TABLE('secret')", "SELECT * FROM TABLE($$secret$$)"],
        ids=["string", "dollar"],
    )
    def test_flags_table_row_source_as_unverifiable(self, sql):
        """Snowflake TABLE('name') names a table through a string the parser can't resolve."""
        scan = collect_table_references(parse_sql(sql, dialect="snowflake"))
        assert scan.unverifiable_sources

    def test_table_shorthand_is_flagged_or_reported_as_a_table(self):
        """The TABLE <name> shorthand never hides the table it reads.

        Older sqlglot (e.g. 30.29) mis-parses it, so it must be flagged as unverifiable; newer
        sqlglot (e.g. 30.36) parses it as ``SELECT * FROM <name>``, so the table must be reported
        for the allow-list to check.
        """
        scan = collect_table_references(
            parse_sql("TABLE secret UNION SELECT * FROM orders", dialect="postgres")
        )
        assert scan.unverifiable_sources or ("", "", "secret") in scan.tables

    @pytest.mark.parametrize(
        "sql",
        ['SELECT * FROM public."Orders"', 'SELECT * FROM "Orders"', 'SELECT * FROM "PUBLIC".orders'],
        ids=["quoted_table", "quoted_bare", "quoted_schema"],
    )
    def test_flags_quoted_identifier_as_unverifiable(self, sql):
        """A quoted identifier is case-sensitive; case-insensitive matching can't verify it."""
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert scan.unverifiable_sources

    def test_dml_target_is_real_but_cte_source_is_excluded(self):
        """A CTE used as a DML source is not a base table; the target and CTE body are."""
        sql = "WITH src AS (SELECT * FROM orders) INSERT INTO orders SELECT * FROM src"
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        # Only the real table `orders` is reported (target + CTE body); `src` is the CTE.
        assert {t for _, _, t in scan.tables} == {"orders"}
        assert scan.unverifiable_sources == []

    def test_dml_target_shadowed_by_cte_is_still_reported(self):
        """A DML target is a real table even when a same-named CTE exists (can't write a CTE)."""
        sql = "WITH secret AS (SELECT 1) DELETE FROM secret"
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert ("", "", "secret") in scan.tables

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM dblink('h', 'SELECT 1') AS t(x int)", "postgres"),
            ("SELECT * FROM generate_series(1, 10)", "postgres"),
        ],
        ids=["dblink", "generate_series"],
    )
    def test_flags_table_valued_functions_as_unverifiable(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == []
        assert scan.unverifiable_sources

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [("SHOW TABLES", "snowflake"), ("SHOW COLUMNS FROM secret", "mysql")],
        ids=["show_tables", "show_columns"],
    )
    def test_flags_show_as_unverifiable(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.unverifiable_sources

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            # File / large-object I/O.
            ("SELECT pg_read_file('/etc/passwd')", "postgres"),
            ("SELECT pg_read_binary_file('/etc/passwd')", "postgres"),
            ("SELECT lo_export(0, '/tmp/x')", "postgres"),
            ("SELECT lo_import('/etc/passwd')", "postgres"),
            # Query-carrying function: the string argument reaches another table.
            ("SELECT query_to_xml('SELECT * FROM secrets', true, false, '')", "postgres"),
            # table_to_xml names an off-list table directly (only a read role needed).
            ("SELECT table_to_xml('secrets', true, false, '')", "postgres"),
            # MySQL server-side file read.
            ("SELECT load_file('/etc/passwd')", "mysql"),
            # Scalar dblink: reaches a remote database through a string.
            ("SELECT dblink_exec('c', 'SELECT 1')", "postgres"),
            # pg_ls_dir sibling that lists another server directory.
            ("SELECT pg_ls_logdir()", "postgres"),
            # Nested inside a projection over an allowed table -- still caught.
            ("SELECT id, pg_read_file('/etc/passwd') FROM orders", "postgres"),
            # Case-insensitive: uppercased name is folded before the comparison.
            ("SELECT PG_READ_FILE('/etc/passwd')", "postgres"),
            # Schema-qualified call: the bare name sits on the nested Anonymous, still reached.
            ("SELECT pg_catalog.pg_read_file('/etc/passwd')", "postgres"),
        ],
        ids=[
            "pg_read_file",
            "pg_read_binary_file",
            "lo_export",
            "lo_import",
            "query_to_xml",
            "table_to_xml",
            "load_file_mysql",
            "dblink_exec",
            "pg_ls_logdir",
            "in_projection",
            "uppercase",
            "schema_qualified",
        ],
    )
    def test_flags_data_reaching_function_as_unverifiable(self, sql, dialect):
        """A function reaching a file/other table/program carries no table node and is
        not a sqlglot-typed builtin, so the fail-closed scan reports it unverifiable."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.unverifiable_sources

    def test_typed_builtins_are_not_flagged(self):
        """Built-in scalar functions parse to typed nodes, not Anonymous, so they pass."""
        scan = collect_table_references(
            parse_sql("SELECT count(*), lower(name), coalesce(x, 0) FROM orders", dialect="postgres")
        )
        assert scan.tables == [("", "", "orders")]
        assert scan.unverifiable_sources == []

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT my_udf(name) FROM orders",  # a bespoke UDF sqlglot cannot type
            "SELECT json_build_object('id', id) FROM orders",  # a legit builtin sqlglot leaves Anonymous
        ],
        ids=["udf", "json_build_object"],
    )
    def test_unrecognized_function_flagged_by_default(self, sql):
        """Fail-closed: any function sqlglot cannot type is rejected unless allow-listed."""
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert scan.unverifiable_sources

    def test_allowed_functions_permits_named_function(self):
        """A function named in allowed_functions passes, and its table is still checked."""
        scan = collect_table_references(
            parse_sql("SELECT json_build_object('id', id) FROM orders", dialect="postgres"),
            allowed_functions=frozenset({"json_build_object"}),
        )
        assert scan.tables == [("", "", "orders")]
        assert scan.unverifiable_sources == []

    def test_allowed_functions_matched_case_insensitively(self):
        """allowed_functions entries are compared case-folded, like the query's names."""
        scan = collect_table_references(
            parse_sql("SELECT JSON_BUILD_OBJECT('id', id) FROM orders", dialect="postgres"),
            allowed_functions=frozenset({"json_build_object"}),
        )
        assert scan.unverifiable_sources == []

    def test_allowed_functions_does_not_permit_a_different_function(self):
        """Allow-listing one function does not let a second, unlisted one through."""
        scan = collect_table_references(
            parse_sql(
                "SELECT json_build_object('x', pg_read_file('/etc/passwd')) FROM orders", dialect="postgres"
            ),
            allowed_functions=frozenset({"json_build_object"}),
        )
        assert scan.unverifiable_sources

    @pytest.mark.parametrize(
        "sql",
        [
            "COPY orders FROM PROGRAM 'id > /tmp/x'",
            "COPY orders FROM '/tmp/data.csv'",
            "COPY orders TO '/tmp/orders.csv'",
            "COPY orders TO PROGRAM 'cat > /tmp/x'",
        ],
        ids=["from_program", "from_file", "to_file", "to_program"],
    )
    def test_flags_copy_as_unverifiable(self, sql):
        """COPY moves data through a file/program channel the allow-list cannot describe."""
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert scan.unverifiable_sources

    @pytest.mark.parametrize("sql", ["LIST @mystage", "LS @mystage"], ids=["list", "ls"])
    def test_flags_snowflake_stage_listing_as_unverifiable(self, sql):
        """Snowflake LIST/LS @stage mis-parse to a bare aliased expression (Column AS
        Parameter); reject it so it cannot list stage files past the allow-list."""
        scan = collect_table_references(parse_sql(sql, dialect="snowflake"))
        assert scan.unverifiable_sources

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [("EXEC sp_who", "tsql"), ("EXECUTE my_proc", "tsql")],
        ids=["exec", "execute"],
    )
    def test_flags_dynamic_sql_as_unverifiable(self, sql, dialect):
        """EXEC/EXECUTE hide their table access in text the parser can't read."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == []
        assert scan.unverifiable_sources


_COLUMNS = {
    "customers": ["id", "name", "email", "region"],
    "orders": ["id", "customer_id", "amount", "email"],
    "products": ["id", "sku"],
}
_ALLOWED_CUSTOMER_COLUMNS = frozenset({"id", "name", "region"})
# The same table set with ``customers.email`` added after the column list was read.
_STALE_COLUMNS = {
    (None, None, "customers"): ["id", "name", "region"],
    (None, None, "orders"): _COLUMNS["orders"],
    (None, None, "products"): _COLUMNS["products"],
}
_MATRIX_DIALECTS = [
    "postgres",
    None,
    "mysql",
    "sqlite",
    "duckdb",
    "snowflake",
    "bigquery",
    "trino",
    "oracle",
    "tsql",
    "redshift",
    "databricks",
]


def _find_violations(sql: str, *, dialect: str | None = "postgres", schema: str | None = None, **overrides):
    """Check ``sql`` against ``customers`` allowing everything but ``email``; ``orders`` is unrestricted."""
    kwargs = {
        "column_policy": {(None, schema, "customers"): _ALLOWED_CUSTOMER_COLUMNS},
        "table_columns": {(None, schema, table): columns for table, columns in _COLUMNS.items()},
        "default_schema": schema,
        "dialect": dialect,
    }
    return find_column_violations(parse_sql(sql, dialect=dialect)[0], sql=sql, **{**kwargs, **overrides})


# ``created_at`` and ``score`` are allowed columns of customers, for the date functions.
_DATE_COLUMN_POLICY = {(None, None, "customers"): _ALLOWED_CUSTOMER_COLUMNS | {"created_at", "score"}}
_DATE_TABLE_COLUMNS = {
    **{(None, None, table): columns for table, columns in _COLUMNS.items()},
    (None, None, "customers"): [*_COLUMNS["customers"], "created_at", "score"],
}
_WITH_DATE_COLUMNS = {"column_policy": _DATE_COLUMN_POLICY, "table_columns": _DATE_TABLE_COLUMNS}
_DATE_FUNCTION_REFUSAL = "a date function with a date part, other than EXTRACT(<unit> FROM ...)"
# Kept before any test patches it, to stand in for a sqlglot that parses EXTRACT differently.
real_parse_one = sqlglot.parse_one

# A call that takes a string where a date part may go, but that sqlglot gives no date part. Each
# must not vouch for a bare ``day`` elsewhere in the query.
_DATE_PART_DECOYS = [
    "datediff('2024-01-01', created_at)",
    "date_diff('2024-01-01', created_at)",
    "date_add('2024-01-01', 1)",
    "date_sub('2024-01-01', 1)",
    "date_add('2024-01-01', INTERVAL 1 DAY)",
    "dateadd('2024-01-01', 1)",
    "datediff('day', created_at, created_at)",
    "trunc(score, '2')",
    "trunc('1.5', 'x')",
    "trunc(1.5, '1')",
    "date_part('day', created_at)",
    "datepart('day', created_at)",
    "timestampdiff('day', created_at, created_at)",
    "timestampadd('day', 1, created_at)",
    "datetrunc('day', created_at)",
    "date_sub('day', 1, created_at)",
    "datesub('2024-01-01', 1)",
    "date_add('day', 1, created_at)",
]
_DECOY_DIALECTS = [
    *("duckdb", "postgres", "spark", "databricks", "trino", "redshift", None, "oracle"),
    *("presto", "hive", "sqlite", "clickhouse", "starrocks", "doris", "athena"),
]


def _is_accepted_alone(decoy: str, dialect: str | None) -> bool:
    """Report whether the decoy alone passes the check, so pairing it tests the date-part rule."""
    try:
        found = _find_violations(
            f"SELECT {decoy} FROM customers",
            dialect=dialect,
            column_policy=_DATE_COLUMN_POLICY,
            table_columns=_DATE_TABLE_COLUMNS,
        )
    except SQLSafetyError:
        return False
    return found == ([], [], [], [])


class TestFindColumnViolations:
    @pytest.mark.parametrize(
        ("sql", "bucket", "entry"),
        [
            ("SELECT email FROM customers", "denied", "customers.email"),
            ("SELECT c.email FROM customers c", "denied", "customers.email"),
            ("SELECT id FROM customers WHERE email IS NOT NULL", "denied", "customers.email"),
            (
                "SELECT region FROM customers GROUP BY region HAVING max(email) > ''",
                "denied",
                "customers.email",
            ),
            (
                "SELECT o.id FROM orders o JOIN customers c ON c.email = o.email",
                "denied",
                "customers.email",
            ),
            ("SELECT count(*) FROM customers GROUP BY email", "denied", "customers.email"),
            ("SELECT id FROM customers ORDER BY email", "denied", "customers.email"),
            ("SELECT DISTINCT ON (email) id FROM customers", "denied", "customers.email"),
            ("SELECT count(DISTINCT email) FROM customers", "denied", "customers.email"),
            (
                "SELECT customers.id FROM customers JOIN orders USING (email)",
                "denied",
                "customers.email",
            ),
            (
                "SELECT orders.id FROM orders JOIN customers USING (email)",
                "denied",
                "customers.email",
            ),
            (
                "SELECT id, row_number() OVER (PARTITION BY email) FROM customers",
                "denied",
                "customers.email",
            ),
            (
                "SELECT id, row_number() OVER (ORDER BY email) FROM customers",
                "denied",
                "customers.email",
            ),
            (
                "SELECT CASE WHEN email LIKE '%x' THEN 1 ELSE 0 END FROM customers",
                "denied",
                "customers.email",
            ),
            ("SELECT length(email) FROM customers", "denied", "customers.email"),
            ("SELECT x FROM (SELECT email AS x FROM customers) s", "denied", "customers.email"),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.email = o.email)",
                "denied",
                "customers.email",
            ),
            ("SELECT (SELECT max(email) FROM customers) FROM orders", "denied", "customers.email"),
            (
                "WITH c AS (SELECT email FROM customers) SELECT count(*) FROM c",
                "denied",
                "customers.email",
            ),
            (
                "WITH c AS (SELECT email AS e FROM customers) SELECT 1 FROM c WHERE e IS NOT NULL",
                "denied",
                "customers.email",
            ),
            (
                "SELECT email FROM customers UNION SELECT email FROM orders",
                "denied",
                "customers.email",
            ),
            (
                "SELECT email FROM orders UNION SELECT email FROM customers",
                "denied",
                "customers.email",
            ),
            (
                "SELECT email FROM customers UNION SELECT email FROM orders ORDER BY email",
                "denied",
                "customers.email",
            ),
            # An output alias that is also a denied column name must not hide the column.
            (
                "SELECT id AS email FROM customers GROUP BY id HAVING email IS NOT NULL",
                "denied",
                "customers.email",
            ),
            ("SELECT id AS email FROM customers ORDER BY lower(email)", "denied", "customers.email"),
            ("SELECT id AS email FROM customers WHERE email IS NOT NULL", "denied", "customers.email"),
            ("SELECT ssn FROM customers", "denied", "customers.ssn"),
            ("SELECT * FROM customers", "unverifiable", "SELECT * on customers"),
            ("SELECT c.* FROM customers c", "unverifiable", "SELECT * on customers"),
            (
                "SELECT * FROM orders o JOIN customers c ON c.id = o.customer_id",
                "unverifiable",
                "SELECT * on customers",
            ),
            ("SELECT count(c.*) FROM customers c", "unverifiable", "SELECT * on customers"),
            (
                "WITH c AS (SELECT * FROM customers) SELECT id FROM c",
                "unverifiable",
                "SELECT * on customers",
            ),
            ("SELECT count(DISTINCT *) FROM customers", "unverifiable", "SELECT * on customers"),
            ("SELECT c FROM customers c", "unverifiable", "whole-row reference to customers"),
            ("SELECT row_to_json(c) FROM customers c", "unverifiable", "whole-row reference"),
            (
                "SELECT customers.id FROM customers NATURAL JOIN orders",
                "unverifiable",
                "NATURAL JOIN",
            ),
            ('SELECT "email" FROM customers', "unverifiable", "quoted column identifier"),
            (
                'SELECT customers.id FROM customers JOIN orders USING ("id")',
                "unverifiable",
                "quoted column identifier",
            ),
            ("DESCRIBE customers", "unverifiable", "Describe statement on customers"),
            ("UPDATE customers SET name = email", "unverifiable", "an Update statement on customers"),
            (
                "DELETE FROM customers WHERE email LIKE 'a%'",
                "unverifiable",
                "a Delete statement on customers",
            ),
            ("ALTER TABLE customers DROP COLUMN name", "unverifiable", "an Alter statement on customers"),
            (
                "INSERT INTO orders (email) SELECT email FROM customers",
                "unverifiable",
                "an Insert statement on customers",
            ),
            (
                "WITH d AS (DELETE FROM customers RETURNING id) SELECT id FROM d",
                "unverifiable",
                "a Delete statement on customers",
            ),
            (
                "WITH u AS (UPDATE customers SET name = 'x' RETURNING email) SELECT email FROM u",
                "unverifiable",
                "an Update statement on customers",
            ),
            (
                "SELECT id FROM customers JOIN orders ON customers.id = orders.customer_id",
                "ambiguous",
                "id",
            ),
            (
                "SELECT name FROM customers a JOIN customers b ON a.id = b.id",
                "ambiguous",
                "name",
            ),
            # Unqualified columns under HAVING are missing from sqlglot's Scope.columns.
            (
                "SELECT count(*) FROM customers a JOIN customers b ON a.id = b.id HAVING max(name) > ''",
                "ambiguous",
                "name",
            ),
            # A denied name is reported as denied even when another table has it too, and a name no
            # table has is reported the same way, so the report does not say which columns exist.
            (
                "SELECT email FROM customers JOIN orders ON customers.id = orders.customer_id",
                "denied",
                "customers.email",
            ),
            (
                "SELECT count(*) FROM customers a JOIN customers b ON a.id = b.id HAVING max(email) > ''",
                "denied",
                "customers.email",
            ),
            (
                "SELECT ssn FROM customers JOIN orders ON customers.id = orders.customer_id",
                "denied",
                "customers.ssn",
            ),
            ("SELECT c.ssn FROM customers c", "denied", "customers.ssn"),
            (
                "SELECT o.id FROM orders o JOIN customers c ON true WHERE c.ssn IS NULL",
                "denied",
                "customers.ssn",
            ),
            (
                "WITH c AS (SELECT id FROM customers) SELECT ssn FROM c",
                "denied",
                "ssn",
            ),
        ],
        ids=[
            "select_list",
            "select_alias_qualified",
            "where",
            "having",
            "join_on",
            "group_by",
            "order_by",
            "distinct_on",
            "count_distinct",
            "using_restricted_left",
            "using_restricted_right",
            "window_partition",
            "window_order",
            "case_expr",
            "function_arg",
            "derived_table",
            "correlated_exists",
            "scalar_subquery",
            "cte_body",
            "cte_alias",
            "union_left",
            "union_right",
            "union_order_by",
            "alias_hides_denied_in_having",
            "alias_hides_denied_in_order_by_expression",
            "alias_hides_denied_in_where",
            "nonexistent",
            "star",
            "table_star",
            "star_over_join",
            "count_table_star",
            "star_in_cte",
            "count_distinct_star",
            "whole_row",
            "whole_row_function",
            "natural_join",
            "quoted_column",
            "quoted_using",
            "describe",
            "update",
            "delete",
            "alter",
            "insert_select",
            "nested_delete_in_cte",
            "nested_update_in_cte",
            "ambiguous_join_on_visible_column",
            "ambiguous_self_join_allowed_col",
            "having_ambiguous_bare",
            "denied_name_also_in_unrestricted_table",
            "having_denied_bare_in_self_join",
            "nonexistent_in_join",
            "nonexistent_qualified",
            "nonexistent_qualified_in_where",
            "nonexistent_over_cte",
        ],
    )
    def test_rejects(self, sql, bucket, entry):
        found = _find_violations(sql)

        assert any(entry in item for item in getattr(found, bucket)), found

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT count(*) FROM customers",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM customers)",
            "SELECT id, name FROM customers",
            "SELECT id FROM customers WHERE name = 'a'",
            "SELECT region FROM customers GROUP BY region HAVING max(name) > ''",
            "SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id",
            "SELECT customers.name FROM customers JOIN orders USING (id)",
            "SELECT id FROM customers c JOIN orders o USING (id)",
            "SELECT DISTINCT region FROM customers GROUP BY region ORDER BY region",
            "SELECT id, row_number() OVER (PARTITION BY region ORDER BY name) FROM customers",
            "SELECT CASE WHEN lower(name) = 'a' THEN 1 END FROM customers",
            "WITH c AS (SELECT id AS k FROM customers) SELECT k FROM c UNION SELECT id FROM orders",
            "WITH c AS (SELECT id FROM customers) SELECT * FROM c",
            "SELECT * FROM orders",
            "SELECT email FROM orders",
            "SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.email IS NOT NULL",
            "SELECT name AS n FROM customers ORDER BY n",
            "SELECT id FROM customers UNION SELECT id FROM orders ORDER BY id",
            'SELECT name AS "Customer Name" FROM customers',
            "SELECT ID, Name FROM customers",
            "SELECT id AS email FROM customers",
            "SELECT id AS email FROM customers ORDER BY email",
            "SELECT count(*) FROM customers WHERE id IN (SELECT customer_id FROM orders)",
            "SELECT id FROM customers c WHERE EXISTS (SELECT * FROM orders o WHERE o.customer_id = c.id)",
            "SELECT id FROM customers WHERE id IN (SELECT * FROM (SELECT customer_id FROM orders) x)",
            "SELECT count(*) AS n, region FROM customers GROUP BY region HAVING count(*) > 1",
            "SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM products GROUP BY id HAVING max(sku) > '')",
            "SELECT (SELECT count(*) FROM products HAVING max(sku) > '') FROM customers",
            "SELECT C.*, x.id FROM orders c JOIN customers x ON x.id = c.customer_id",
            "SELECT K.* FROM (SELECT id FROM customers) k",
        ],
        ids=[
            "count_star",
            "exists_only",
            "select_allowed",
            "where_allowed",
            "having_allowed",
            "join_on_allowed",
            "using_allowed",
            "using_column_read_bare",
            "group_order_distinct_allowed",
            "window_allowed",
            "case_function_allowed",
            "subquery_cte_union_allowed",
            "star_over_allowed_cte",
            "star_on_unrestricted",
            "unrestricted_email",
            "unrestricted_email_beside_restricted",
            "order_by_projection_alias",
            "union_order_by_output_column",
            "quoted_alias",
            "case_insensitive",
            "alias_named_like_denied_column",
            "order_by_alias_named_like_denied_column",
            "count_star_beside_unrestricted_subquery",
            "star_in_subquery_over_unrestricted",
            "star_over_derived_table_of_unrestricted",
            "having_count_star",
            "correlated_having_on_inner_column",
            "scalar_having_on_inner_column",
            "upper_case_qualifier_of_unrestricted_table",
            "upper_case_qualifier_of_derived_table",
        ],
    )
    def test_accepts(self, sql):
        assert _find_violations(sql) == ([], [], [], [])

    # ``{c}`` is an output alias that a database may read as a column instead.
    _ALIAS_POSITIONS = {
        "having": "SELECT count(*) AS {c} FROM customers GROUP BY id HAVING {c} > 1",
        "having_aggregate": "SELECT count(*) AS {c} FROM customers HAVING max({c}) > 1",
        "group_by": "SELECT region AS {c}, count(*) FROM customers GROUP BY {c}",
        "order_by_expression": "SELECT count(*) AS {c} FROM customers GROUP BY id ORDER BY lower({c})",
        "where": "SELECT id AS {c} FROM customers WHERE {c} > 0",
        "window_order": "SELECT row_number() OVER (ORDER BY {c}) FROM (SELECT 1) d, customers",
        "subquery_having": "SELECT (SELECT count(*) AS {c} FROM products HAVING {c} > 0) FROM customers",
        "subquery_group_by": (
            "SELECT id FROM customers WHERE EXISTS (SELECT count(*) AS {c} FROM products GROUP BY {c})"
        ),
    }

    @pytest.mark.parametrize("dialect", _MATRIX_DIALECTS, ids=str)
    @pytest.mark.parametrize("sql", list(_ALIAS_POSITIONS.values()), ids=list(_ALIAS_POSITIONS))
    def test_an_alias_is_refused_alike_whether_or_not_the_column_exists(self, sql, dialect):
        """``email`` is a hidden column and ``ssn`` is no column: the report differs only by the name."""
        for name in ("email", "ssn"):
            found = _find_violations(sql.format(c=name), dialect=dialect)

            # The window query has no alias, so it carries no alias hint either way.
            expected_aliases = [] if "OVER" in sql else [name]
            assert found == ([f"customers.{name}"], [], [], expected_aliases)

    @pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "duckdb", "databricks"])
    @pytest.mark.parametrize("name", ["email", "ssn"])
    def test_an_alias_in_qualify_is_refused_alike(self, name, dialect):
        found = _find_violations(
            f"SELECT count(*) AS {name} FROM customers GROUP BY id QUALIFY {name} > 1", dialect=dialect
        )

        assert found == ([f"customers.{name}"], [], [], [name])

    @pytest.mark.parametrize("dialect", ["postgres", "mysql", "sqlite", "duckdb"])
    @pytest.mark.parametrize("name", ["n", "email"])
    def test_accepts_a_bare_order_by_alias_where_it_names_the_output_column(self, name, dialect):
        sql = f"SELECT count(*) AS {name} FROM customers GROUP BY id ORDER BY {name} DESC"

        assert _find_violations(sql, dialect=dialect) == ([], [], [], [])

    @pytest.mark.parametrize(
        "dialect", [None, "snowflake", "bigquery", "trino", "oracle", "tsql", "redshift"]
    )
    @pytest.mark.parametrize("name", ["email", "ssn"])
    def test_rejects_a_bare_order_by_alias_where_the_dialect_is_unverified(self, name, dialect):
        sql = f"SELECT count(*) AS {name} FROM customers GROUP BY id ORDER BY {name} DESC"

        assert _find_violations(sql, dialect=dialect) == ([f"customers.{name}"], [], [], [name])

    @pytest.mark.parametrize("dialect", _MATRIX_DIALECTS, ids=str)
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT id FROM customers WHERE EXISTS "
            "(SELECT count(*) AS email FROM products HAVING email LIKE 'a%')",
            "SELECT (SELECT count(*) AS email FROM products HAVING email LIKE 'a%') FROM customers",
            "SELECT id FROM customers WHERE id IN (SELECT id AS email FROM products WHERE email > 'a')",
        ],
        ids=["exists_having_alias", "scalar_having_alias", "in_where_alias"],
    )
    def test_rejects_an_alias_named_like_a_column_the_cache_does_not_know(self, sql, dialect):
        """``email`` was added after the column list was read; the database may still read ``customers.email``."""
        found = _find_violations(sql, dialect=dialect, table_columns=_STALE_COLUMNS)

        assert found.denied == ["customers.email"]

    @pytest.mark.parametrize("name", ["email", "region"])
    def test_a_column_missing_from_the_cached_list_is_refused_even_if_allowed(self, name):
        stale = {
            (None, None, "customers"): ["id", "name"],
            (None, None, "orders"): _COLUMNS["orders"],
        }

        found = _find_violations(f"SELECT {name} FROM customers", table_columns=stale)

        assert found.denied == [f"customers.{name}"]

    @pytest.mark.parametrize("dialect", ["postgres", "mysql", "snowflake"])
    def test_an_alias_over_allowed_columns_and_no_restricted_table_in_scope_passes(self, dialect):
        sql = "SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders GROUP BY customer_id HAVING count(*) > 1)"

        assert _find_violations(sql, dialect=dialect) == ([], [], [], [])

    # ``region`` exists only in ``customers``, so a read of it can come only from there.
    _DENY_REGION = {"column_policy": {(None, None, "customers"): frozenset({"id", "name", "email"})}}

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            (
                "SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM orders GROUP BY id HAVING region = 'x')",
                "postgres",
            ),
            (
                "SELECT (SELECT count(*) FROM orders o HAVING region = 'x') FROM customers",
                "postgres",
            ),
            (
                "SELECT (SELECT count(*) FROM orders o HAVING max(region) = 'x') FROM customers",
                "postgres",
            ),
            (
                "SELECT id FROM customers WHERE id IN "
                "(SELECT customer_id FROM orders GROUP BY customer_id HAVING region LIKE 'a%')",
                "postgres",
            ),
            (
                "SELECT id FROM customers WHERE id IN "
                "(SELECT id FROM orders GROUP BY id HAVING substr(region, 1, 1) = 'a')",
                "postgres",
            ),
            (
                "SELECT c.id FROM customers c, LATERAL (SELECT count(*) FROM orders HAVING region = 'x') l",
                "postgres",
            ),
            # The inner output alias is not what the database reads: HAVING cannot see aliases.
            (
                "SELECT (SELECT max(o.amount) AS region FROM orders o HAVING region = 'x') FROM customers",
                "postgres",
            ),
            (
                "SELECT (SELECT count(*) FROM (SELECT 1 AS x) t HAVING region = 'x') FROM customers",
                "postgres",
            ),
            ("SELECT (SELECT count(*) HAVING region = 'x') FROM customers", "postgres"),
            (
                "SELECT (SELECT o.amount FROM orders o QUALIFY region = 'x' LIMIT 1) FROM customers",
                "snowflake",
            ),
            (
                "SELECT id FROM customers QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 1",
                "snowflake",
            ),
            ("SELECT id FROM customers QUALIFY region = 'x'", "snowflake"),
        ],
        ids=[
            "exists_having",
            "scalar_having",
            "scalar_having_aggregate",
            "in_having",
            "in_having_function",
            "lateral_having",
            "inner_alias_named_like_outer_column",
            "derived_table_source_having",
            "no_source_having",
            "correlated_qualify",
            "qualify_window_partition",
            "qualify_bare",
        ],
    )
    def test_rejects_an_outer_column_read_in_a_subquery_clause(self, sql, dialect):
        found = _find_violations(sql, dialect=dialect, **self._DENY_REGION)

        assert any("customers.region" in item for item in found.denied), found

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT id FROM customers QUALIFY row_number() OVER (ORDER BY name) = 1", "snowflake"),
            ("SELECT id FROM customers GROUP BY id ORDER BY id", "postgres"),
        ],
        ids=["qualify_allowed", "order_by_group_by_allowed"],
    )
    def test_accepts_a_clause_over_allowed_columns(self, sql, dialect):
        assert _find_violations(sql, dialect=dialect, **self._DENY_REGION) == ([], [], [], [])

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT OBJECT_CONSTRUCT(*) FROM customers", "snowflake"),
            ("SELECT ARRAY_CONSTRUCT(*) FROM customers", "snowflake"),
            ("SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) FROM customers", "snowflake"),
            ("SELECT TO_JSON(OBJECT_CONSTRUCT(*)) FROM customers", "snowflake"),
            (
                "SELECT count(*) FROM customers WHERE OBJECT_CONSTRUCT(*):email::string LIKE 'a%'",
                "snowflake",
            ),
            ("SELECT struct_pack(*) FROM customers", "duckdb"),
            ("SELECT count(DISTINCT *) FROM customers", "snowflake"),
            ("SELECT COLUMNS('.*') FROM customers", "duckdb"),
            ("SELECT COLUMNS('e.*') FROM customers", "duckdb"),
            ("SELECT COLUMNS(*) FROM customers", "duckdb"),
            ("SELECT max(COLUMNS('.*')) FROM customers", "duckdb"),
            ("SELECT id FROM customers WHERE COLUMNS('em.*') LIKE 'a%'", "duckdb"),
            ("SELECT COLUMNS(c -> c LIKE 'e%') FROM customers", "duckdb"),
            ("SELECT COLUMNS('.*') FROM customers", "postgres"),
            ("SELECT array_agg(C.*) FROM customers c", "postgres"),
            ("SELECT coalesce(C.*) FROM customers c", "postgres"),
            ('SELECT array_agg(C.*) FROM customers c JOIN orders "C" ON true', "postgres"),
            ("SELECT array_agg(CUSTOMERS.*) FROM customers", "postgres"),
            ("SELECT C.*::text FROM customers c", "postgres"),
            ("SELECT list(C.*) FROM customers c", "duckdb"),
            ("SELECT count(C.*) FROM customers c", "mysql"),
            ('SELECT ARRAY_AGG(C.*) FROM customers "C" JOIN orders "c" ON TRUE', "snowflake"),
            ('SELECT ARRAY_AGG(C.*) FROM customers "C" JOIN orders "c" ON TRUE', "oracle"),
        ],
        ids=[
            "object_construct_star",
            "array_construct_star",
            "object_construct_keep_null_star",
            "to_json_of_object_construct_star",
            "object_construct_star_in_where",
            "struct_pack_star",
            "count_distinct_star",
            "columns_regex",
            "columns_prefix_regex",
            "columns_star",
            "aggregate_over_columns",
            "columns_in_where",
            "columns_lambda",
            "columns_regex_in_postgres",
            "upper_case_qualifier_in_function",
            "upper_case_qualifier_in_coalesce",
            "qualifier_matching_a_quoted_alias_as_written",
            "upper_case_table_name_qualifier",
            "upper_case_qualifier_cast",
            "upper_case_qualifier_duckdb",
            "qualifier_in_another_case_on_a_case_sensitive_dialect",
            "qualifier_folded_upper_case_snowflake",
            "qualifier_folded_upper_case_oracle",
        ],
    )
    def test_rejects_a_wildcard_inside_an_expression(self, sql, dialect):
        found = _find_violations(sql, dialect=dialect)

        assert found.unverifiable, found

    def test_ignores_a_statement_that_reaches_no_restricted_table(self):
        assert _find_violations("SELECT * FROM orders") == ([], [], [], [])
        assert _find_violations("DELETE FROM orders") == ([], [], [], [])

    def test_snowflake_folds_identifiers_to_uppercase(self):
        assert _find_violations("SELECT EMAIL FROM CUSTOMERS", dialect="snowflake").denied == [
            "customers.email"
        ]
        assert _find_violations("SELECT ID FROM CUSTOMERS", dialect="snowflake") == ([], [], [], [])

    def test_unqualified_and_default_schema_references_are_one_table(self):
        sql = "SELECT a.email, b.id FROM customers a JOIN public.customers b ON a.id = b.id"

        found = _find_violations(sql, schema="public")

        assert found.denied == ["customers.email"]

    def test_column_names_that_are_not_plain_identifiers(self):
        columns = {
            (None, None, "customers"): ["id", "first name", "e-mail"],
            (None, None, "orders"): ["id"],
        }
        found = _find_violations(
            "SELECT id FROM customers WHERE id > 1",
            table_columns=columns,
            column_policy={(None, None, "customers"): frozenset({"id"})},
        )

        assert found == ([], [], [], [])

    @pytest.mark.parametrize(
        "template",
        [
            # Each makes a different part of sqlglot raise, with the name in its message.
            "SELECT 1 FROM customers {c} JOIN orders {c} ON true",
            "SELECT 1 FROM orders o JOIN (SELECT 1 AS y) s USING ({c}) WHERE EXISTS (SELECT 1 FROM customers)",
            "SELECT id FROM customers WHERE {c} IN (SELECT 1 FROM customers c1 JOIN customers c1 ON true)",
        ],
        ids=["duplicate_alias", "using_side_without_the_name", "duplicate_alias_in_subquery"],
    )
    def test_sqlglot_errors_are_not_passed_on(self, template):
        messages = []
        for name in ("email", "ssn"):
            with pytest.raises(SQLSafetyError) as exc_info:
                _find_violations(template.format(c=name))
            messages.append(str(exc_info.value))

        assert messages == [_UNCHECKABLE_QUERY, _UNCHECKABLE_QUERY]

    @mock.patch(
        "airflow.providers.common.ai.utils.sql_validation.traverse_scope",
        autospec=True,
        side_effect=RuntimeError("customers has a column named email"),
    )
    def test_an_unexpected_error_is_not_passed_on(self, mock_traverse_scope):
        with pytest.raises(SQLSafetyError) as exc_info:
            _find_violations("SELECT id FROM customers")

        assert str(exc_info.value) == _UNCHECKABLE_QUERY

    @pytest.mark.parametrize("dialect", ["postgres", None, "snowflake"], ids=str)
    @pytest.mark.parametrize(
        "template",
        [
            "SELECT count(*) FROM (SELECT count(*) AS {c} FROM customers GROUP BY id HAVING {c} > 1) d",
            "WITH k AS (SELECT id AS {c} FROM customers GROUP BY {c}) SELECT 1 FROM k",
            "SELECT l.x FROM customers c, LATERAL (SELECT count(*) AS {c} FROM products GROUP BY {c}) l",
            "SELECT d.n FROM (SELECT id AS n, 1 AS {c} FROM customers WHERE {c} > 0) d",
        ],
        ids=["derived_having", "cte_group_by", "lateral_group_by", "derived_where"],
    )
    def test_an_alias_inside_a_nested_query_is_refused_alike(self, template, dialect):
        """An output alias of a derived table, CTE or LATERAL subquery resolves nothing, at any depth."""
        found = {
            name: _find_violations(template.format(c=name), dialect=dialect) for name in ("email", "ssn")
        }

        assert found["email"] == (["customers.email"], [], [], ["email"])
        assert found["ssn"] == (["customers.ssn"], [], [], ["ssn"])

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT count(*) FROM (SELECT count(*) AS email FROM customers GROUP BY id HAVING email LIKE 'a%') d",
            "WITH k AS (SELECT count(*) AS email FROM customers GROUP BY id HAVING email LIKE 'a%') "
            "SELECT count(*) FROM k",
            "WITH k AS (SELECT count(*) AS email FROM customers GROUP BY email) SELECT count(*) FROM k",
            "SELECT d.n FROM (SELECT id AS n, 1 AS email FROM customers WHERE email LIKE 'a%') d",
        ],
        ids=["derived_having", "cte_having", "cte_group_by", "derived_where"],
    )
    def test_rejects_a_nested_alias_named_like_a_column_the_cache_does_not_know(self, sql):
        """PostgreSQL reads ``customers.email`` here: WHERE, GROUP BY and HAVING do not see output aliases."""
        found = _find_violations(sql, table_columns=_STALE_COLUMNS)

        assert found.denied == ["customers.email"]

    @pytest.mark.parametrize("table_columns", [None, _STALE_COLUMNS], ids=["fresh", "stale"])
    @pytest.mark.parametrize("name", ["email", "ssn"])
    def test_a_derived_table_does_not_see_the_sources_beside_it(self, name, table_columns):
        """``a`` cannot see ``b``, so the database looks the name up in the outer ``customers``."""
        sql = (
            f"SELECT (SELECT 1 FROM (SELECT 1 FROM products HAVING {name} LIKE 'a%') a, "
            f"(SELECT 1 AS {name}) b) FROM customers"
        )
        overrides = {"table_columns": table_columns} if table_columns else {}

        assert _find_violations(sql, **overrides).denied == [f"customers.{name}"]

    @pytest.mark.parametrize("table_columns", [None, _STALE_COLUMNS], ids=["fresh", "stale"])
    @pytest.mark.parametrize("name", ["email", "ssn"])
    def test_a_lateral_subquery_is_not_its_own_source(self, name, table_columns):
        """HAVING does not see the alias, so the database reads the outer ``customers`` column."""
        sql = (
            "SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM products p, "
            f"LATERAL (SELECT count(*) AS {name} FROM products HAVING {name} > 0) l)"
        )
        overrides = {"table_columns": table_columns} if table_columns else {}

        assert _find_violations(sql, **overrides).denied == [f"customers.{name}"]

    @pytest.mark.parametrize("sql", ["SELECT $1 FROM customers", "SELECT c.$2 FROM customers c"])
    def test_rejects_a_positional_column(self, sql):
        found = _find_violations(sql, dialect="snowflake")

        assert found.unverifiable == ["a $ parameter such as $1 or $name"]

    @pytest.mark.parametrize("dialect", ["postgres", "duckdb", None], ids=str)
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT id FROM customers AS t(x, y, id)",
            "SELECT t.id FROM customers AS t(x, y, id)",
            "SELECT 1 FROM customers AS t(x, y, id) WHERE id LIKE 'ann@%'",
            "SELECT id FROM customers t(a, b, c)",
            "SELECT id FROM customers WHERE id IN (SELECT id FROM customers AS t(x, y, id))",
        ],
        ids=["bare", "qualified", "where", "without_as", "in_subquery"],
    )
    def test_rejects_a_column_alias_list_on_a_restricted_table(self, sql, dialect):
        """The list renames by position, so ``id`` here is the third column, ``email``."""
        assert _find_violations(sql, dialect=dialect) == ([], [], ["a column alias list on customers"], [])

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT a FROM orders AS t(a, b, c, d)",
            "SELECT c.id, t.b FROM customers c JOIN orders AS t(a, b, x, y) ON t.b = c.id",
            "WITH k(n) AS (SELECT id FROM customers) SELECT n FROM k",
            "SELECT d.n FROM (SELECT id FROM customers) AS d(n)",
        ],
        ids=[
            "unrestricted_table_alone",
            "unrestricted_table_beside",
            "cte_column_list",
            "derived_column_list",
        ],
    )
    def test_accepts_a_column_alias_list_that_renames_no_restricted_table(self, sql):
        assert _find_violations(sql) == ([], [], [], [])

    @pytest.mark.parametrize(
        ("sql", "dialect", "label"),
        [
            ("SELECT #3 FROM customers", "duckdb", "a positional column reference such as #1"),
            ("SELECT #3 FROM customers c", "duckdb", "a positional column reference such as #1"),
            (
                "SELECT id FROM customers WHERE #3 = 'ann@x.com'",
                "duckdb",
                "a positional column reference such as #1",
            ),
            ("SELECT id FROM customers ORDER BY #3", "duckdb", "a positional column reference such as #1"),
            (
                "SELECT 'c'.'email' FROM customers c",
                "sqlite",
                "a dotted name that is not a plain column reference, such as 't'.'col'",
            ),
            ("SELECT COUNT(* EXCLUDE (id, name)) FROM customers", "snowflake", "SELECT * on customers"),
            ("SELECT COUNT(* ILIKE 'e%') FROM customers", "snowflake", "SELECT * on customers"),
            ("SELECT COUNT(* EXCLUDE (id, name)) FROM customers", "duckdb", "SELECT * on customers"),
            ("SELECT t.'email' FROM customers t", "bigquery", "a column name that is not a plain identifier"),
            ("SELECT CAST(id AS my_domain) FROM customers", "postgres", "a name in the DataType syntax"),
            ("SELECT 1 FROM customers LATERAL VIEW my_udtf(name) t AS x", "databricks", "a LATERAL VIEW"),
        ],
        ids=[
            "positional_select",
            "positional_select_with_alias",
            "positional_where",
            "positional_order_by",
            "string_as_identifier",
            "count_star_exclude_snowflake",
            "count_star_ilike_snowflake",
            "count_star_exclude_duckdb",
            "string_as_column_part",
            "name_outside_a_known_slot",
            "lateral_view_of_an_untyped_function",
        ],
    )
    def test_rejects_syntax_the_column_check_does_not_know(self, sql, dialect, label):
        assert _find_violations(sql, dialect=dialect) == ([], [], [label], [])

    def test_syntax_outside_the_allowlist_passes_without_a_restricted_table(self):
        assert _find_violations("SELECT #3 FROM orders", dialect="duckdb") == ([], [], [], [])

    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "mysql"])
    @pytest.mark.parametrize(
        "expression", ["'email'", "CAST('email' AS TEXT)", "('email')"], ids=["literal", "cast", "paren"]
    )
    def test_rejects_an_unaliased_expression_named_in_order_by(self, expression, dialect):
        """Only the SQL names an output column; ``ORDER BY email`` here sorts by ``customers.email``."""
        sql = f"SELECT id, {expression} FROM customers ORDER BY email LIMIT 1"

        assert _find_violations(sql, dialect=dialect) == (["customers.email"], [], [], [])

    @pytest.mark.parametrize(
        ("sql", "dialect", "denied"),
        [
            ("SELECT id, 'email' AS k FROM customers ORDER BY email", "postgres", ["customers.email"]),
            ("SELECT id AS email FROM customers ORDER BY email", "postgres", []),
            # The derived table has no column named email, so the database reads the outer one.
            ("SELECT (SELECT email FROM (SELECT 'email') d) FROM customers", "postgres", ["customers.email"]),
            (
                "WITH d AS (SELECT 'email') SELECT (SELECT email FROM d) FROM customers",
                "postgres",
                ["customers.email"],
            ),
            ("SELECT (SELECT email FROM (SELECT 'x') AS d(email)) FROM customers", "postgres", []),
            # A column written in the select list names its output column.
            (
                "SELECT c.id FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY id",
                "postgres",
                [],
            ),
            # A quoted name is case-sensitive on the database, so "EMAIL" does not name email there.
            ('SELECT id AS "EMAIL" FROM customers ORDER BY email', "postgres", ["customers.email"]),
            (
                'SELECT (SELECT email FROM (SELECT o.id AS "EMAIL" FROM orders o) d) FROM customers',
                "postgres",
                ["customers.email"],
            ),
            (
                'SELECT (SELECT email FROM (SELECT o.id FROM orders o) d("EMAIL")) FROM customers',
                "postgres",
                ["customers.email"],
            ),
            (
                'WITH d("EMAIL") AS (SELECT o.id FROM orders o) SELECT (SELECT email FROM d) FROM customers',
                "postgres",
                ["customers.email"],
            ),
            (
                'SELECT (SELECT email FROM (SELECT o.id AS "email" FROM orders o) d) FROM customers',
                "snowflake",
                ["customers.email"],
            ),
            # A column list names the columns for the query outside the CTE or derived table only.
            (
                "WITH d(email) AS (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 1) SELECT * FROM d",
                "postgres",
                ["customers.email"],
            ),
            (
                "WITH d(email) AS (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 1) SELECT * FROM d",
                "sqlite",
                ["customers.email"],
            ),
            (
                "WITH d(email) AS (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 1) SELECT * FROM d",
                "duckdb",
                ["customers.email"],
            ),
            (
                "SELECT * FROM (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 1) AS d(email)",
                "duckdb",
                ["customers.email"],
            ),
            (
                "WITH d(n) AS (SELECT id AS n FROM customers ORDER BY n) SELECT n FROM d",
                "postgres",
                [],
            ),
            (
                "WITH d(email) AS (SELECT id FROM customers UNION SELECT id FROM customers ORDER BY email) "
                "SELECT * FROM d",
                "postgres",
                ["email"],
            ),
            # SQLite reads a bare ORDER BY name as an input column unless it is an AS alias.
            (
                "SELECT (SELECT id FROM (SELECT o.email, customers.id FROM customers ORDER BY email LIMIT 1 OFFSET 1)) FROM orders o",
                "sqlite",
                ["customers.email"],
            ),
            (
                "SELECT o.email FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY email",
                "sqlite",
                ["customers.email"],
            ),
            (
                "SELECT (SELECT id FROM (SELECT o.email, customers.id FROM customers ORDER BY email LIMIT 1 OFFSET 1)) FROM orders o",
                "duckdb",
                [],
            ),
            (
                "SELECT o.email AS email FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY email",
                "sqlite",
                [],
            ),
            (
                "SELECT (SELECT email FROM (SELECT 'email' UNION SELECT 'x') d LIMIT 1) FROM customers",
                "sqlite",
                ["customers.email"],
            ),
        ],
        ids=[
            "other_alias",
            "explicit_alias",
            "derived_literal",
            "cte_literal",
            "derived_column_list",
            "qualified_column_in_join",
            "quoted_alias",
            "quoted_derived_alias",
            "quoted_derived_column_list",
            "quoted_cte_column_list",
            "quoted_alias_snowflake",
            "cte_column_list_in_own_order_by",
            "cte_column_list_in_own_order_by_sqlite",
            "cte_column_list_in_own_order_by_duckdb",
            "derived_column_list_in_own_order_by",
            "alias_in_body_of_cte_with_column_list",
            "cte_column_list_in_own_set_operation_order_by",
            "qualified_outer_column_in_order_by_sqlite",
            "qualified_column_in_join_sqlite",
            "qualified_outer_column_in_order_by_duckdb",
            "alias_in_order_by_sqlite",
            "set_operation_in_derived_table",
        ],
    )
    def test_only_names_written_in_the_sql_are_output_columns(self, sql, dialect, denied):
        assert _find_violations(sql, dialect=dialect) == (denied, [], [], [])

    @pytest.mark.parametrize(
        ("sql", "dialect", "label"),
        [
            (
                "SELECT date_trunc(email, created_at) FROM customers",
                "duckdb",
                "a date part that is not a known unit",
            ),
            (
                "SELECT date_diff(email, created_at, created_at) FROM customers",
                "duckdb",
                "a date part that is not a known unit",
            ),
            (
                "SELECT datediff(email, created_at, created_at) FROM customers",
                "duckdb",
                "a date part that is not a known unit",
            ),
            (
                "SELECT id FROM customers ORDER BY date_diff(email, created_at, created_at)",
                "duckdb",
                "a date part that is not a known unit",
            ),
            (
                "SELECT date_trunc(email, created_at) FROM customers",
                "postgres",
                "a date part that is not a known unit",
            ),
            (
                "SELECT date_part(email, created_at) FROM customers",
                "postgres",
                "a date part that is not a known unit",
            ),
            (
                "SELECT DATEADD(email, 1, created_at) FROM customers",
                "snowflake",
                "a date part that is not a known unit",
            ),
            (
                "SELECT date_trunc(email, created_at) FROM customers",
                None,
                "a date part that is not a known unit",
            ),
            (
                "SELECT date_trunc(email, created_at) FROM customers",
                "mysql",
                "a date part that is not a known unit",
            ),
            # DuckDB reads an unquoted date part as a column: it would read a column named day.
            (
                "SELECT date_trunc(day, created_at) FROM customers",
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT date_part(day, created_at) FROM customers",
                "postgres",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT date_trunc(day, created_at) FROM customers",
                None,
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT trunc(created_at, day) FROM customers",
                "spark",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT id, trunc(score, '1') AS t, date_trunc(day, created_at) FROM customers",
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT id, date_trunc(day, created_at), date_add('2024-01-01', INTERVAL 1 DAY) FROM customers",
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT datediff('2024-01-01', created_at), date_trunc(day, created_at) FROM customers",
                "postgres",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT trunc(score, '1'), date_trunc(day, created_at) FROM customers",
                "trino",
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                "SELECT trunc(score, '1'), date_trunc(day, created_at) FROM customers",
                None,
                _DATE_FUNCTION_REFUSAL,
            ),
            (
                'SELECT date_trunc("day", created_at) FROM customers',
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            # A date function not on the list, so no call of its own can vouch for its date part.
            (
                "SELECT timestamp_trunc(created_at, day) FROM customers",
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            # sqlglot takes the date part from the bare day, not from the string before it.
            (
                "SELECT date_trunc('2024-01-01', day) FROM customers",
                "doris",
                _DATE_FUNCTION_REFUSAL,
            ),
            # sqlglot takes the date part from an argument other than the first.
            (
                "SELECT id, date_add('epoch', INTERVAL '1 day', timezone) FROM customers",
                "postgres",
                _DATE_FUNCTION_REFUSAL,
            ),
            ("SELECT date_diff('day', created_at, day) FROM customers", "postgres", _DATE_FUNCTION_REFUSAL),
            ("SELECT trunc(created_at, day, 'MM') FROM customers", "hive", _DATE_FUNCTION_REFUSAL),
            # The comma form makes the same node as EXTRACT(day FROM ...), but day may be a column.
            ("SELECT extract(day, created_at) FROM customers", "postgres", _DATE_FUNCTION_REFUSAL),
            ("SELECT extract(day, created_at) FROM customers", None, _DATE_FUNCTION_REFUSAL),
            ('SELECT EXTRACT("day" FROM created_at) FROM customers', "postgres", _DATE_FUNCTION_REFUSAL),
            ('SELECT "extract"(day FROM created_at) FROM customers', "postgres", _DATE_FUNCTION_REFUSAL),
            ('SELECT "extract"(day FROM created_at) FROM customers', "duckdb", _DATE_FUNCTION_REFUSAL),
            (
                "SELECT EXTRACT(year FROM created_at), date_part(day, created_at) FROM customers",
                "postgres",
                _DATE_FUNCTION_REFUSAL,
            ),
            # A date part written as a string is refused too: the argument it comes from is not fixed.
            ("SELECT date_trunc('day', created_at) FROM customers", "duckdb", _DATE_FUNCTION_REFUSAL),
            ("SELECT date_trunc('day', created_at) FROM customers", "postgres", _DATE_FUNCTION_REFUSAL),
            ("SELECT date_trunc('day', created_at) FROM customers", None, _DATE_FUNCTION_REFUSAL),
            (
                "SELECT date_diff('day', created_at, created_at) FROM customers",
                "duckdb",
                _DATE_FUNCTION_REFUSAL,
            ),
            ("SELECT trunc(created_at, 'MM') FROM customers", "oracle", _DATE_FUNCTION_REFUSAL),
        ],
        ids=[
            "duckdb_date_trunc",
            "duckdb_date_diff",
            "duckdb_datediff",
            "duckdb_date_diff_in_order_by",
            "postgres_date_trunc",
            "postgres_date_part",
            "snowflake_dateadd",
            "unknown_dialect_date_trunc",
            "mysql_date_trunc",
            "duckdb_unquoted_unit",
            "postgres_unquoted_unit",
            "unknown_dialect_unquoted_unit",
            "spark_trunc_unquoted_unit",
            "duckdb_trunc_decoy",
            "duckdb_date_add_decoy",
            "postgres_datediff_decoy",
            "trino_trunc_decoy",
            "unknown_dialect_trunc_decoy",
            "duckdb_quoted_unit",
            "duckdb_unlisted_function",
            "doris_string_is_not_the_date_part",
            "postgres_date_add_third_argument",
            "postgres_date_diff_third_argument",
            "hive_trunc_middle_argument",
            "postgres_extract_comma_form",
            "unknown_dialect_extract_comma_form",
            "postgres_extract_quoted_unit",
            "postgres_extract_quoted_function_name",
            "duckdb_extract_quoted_function_name",
            "postgres_extract_beside_date_part",
            "duckdb_string_unit",
            "postgres_string_unit",
            "unknown_dialect_string_unit",
            "duckdb_date_diff_string_unit",
            "oracle_trunc_string_unit",
        ],
    )
    def test_rejects_a_date_part_the_database_may_read_as_a_column(self, sql, dialect, label):
        assert _find_violations(sql, dialect=dialect, **_WITH_DATE_COLUMNS) == ([], [], [label], [])

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT DATEADD(day, 1, created_at) FROM customers", "snowflake"),
            ("SELECT EXTRACT(dow FROM created_at) FROM customers", "postgres"),
            ("SELECT EXTRACT(day FROM created_at) FROM customers", "duckdb"),
            ("SELECT EXTRACT(year FROM created_at), count(*) FROM customers GROUP BY 1", None),
            ("SELECT created_at + INTERVAL 1 day FROM customers", "duckdb"),
            ("SELECT id FROM customers WHERE created_at >= TIMESTAMP '2024-01-01'", "postgres"),
            ("SELECT date_add(created_at, INTERVAL 1 day) FROM customers", "duckdb"),
        ],
        ids=[
            "snowflake_keyword_unit",
            "postgres_extract",
            "duckdb_extract",
            "unknown_dialect_extract",
            "duckdb_interval",
            "postgres_timestamp_literal",
            "duckdb_date_add_interval",
        ],
    )
    def test_accepts_extract_from_and_date_arithmetic(self, sql, dialect):
        assert _find_violations(sql, dialect=dialect, **_WITH_DATE_COLUMNS) == ([], [], [], [])

    def test_extract_from_is_refused_without_the_sql_text(self):
        sql = "SELECT EXTRACT(day FROM created_at) FROM customers"
        found = find_column_violations(
            parse_sql(sql, dialect="duckdb")[0],
            default_schema=None,
            dialect="duckdb",
            **_WITH_DATE_COLUMNS,
        )

        assert found == ([], [], [_DATE_FUNCTION_REFUSAL], [])

    def test_extract_from_is_refused_in_text_with_more_than_one_statement(self):
        sql = "SELECT EXTRACT(day FROM created_at) FROM customers"
        found = find_column_violations(
            parse_sql(sql, dialect="postgres")[0],
            default_schema=None,
            dialect="postgres",
            sql=f"{sql}; SELECT 1",
            **_WITH_DATE_COLUMNS,
        )

        assert found == ([], [], [_DATE_FUNCTION_REFUSAL], [])

    @mock.patch(
        "airflow.providers.common.ai.utils.sql_validation.sqlglot.parse_one",
        autospec=True,
        side_effect=lambda *args, **kwargs: real_parse_one("SELECT 1"),
    )
    def test_an_extract_not_parsed_as_extract_on_its_own_vouches_for_nothing(self, mock_parse_one):
        sql = "SELECT EXTRACT(day FROM created_at) FROM customers"

        found = _find_violations(sql, **_WITH_DATE_COLUMNS)

        assert found == ([], [], [_DATE_FUNCTION_REFUSAL], [])
        mock_parse_one.assert_called_once()

    @pytest.mark.parametrize(
        ("decoy", "dialect"),
        [
            pytest.param(decoy, dialect, id=f"{dialect}-{decoy}")
            for dialect in _DECOY_DIALECTS
            for decoy in _DATE_PART_DECOYS
            if _is_accepted_alone(decoy, dialect)
        ],
    )
    def test_a_string_in_another_call_does_not_vouch_for_a_bare_date_part(self, decoy, dialect):
        sql = f"SELECT {decoy}, date_trunc(day, created_at) FROM customers"

        assert _find_violations(sql, dialect=dialect, **_WITH_DATE_COLUMNS) != ([], [], [], [])

    def test_a_query_cannot_qualify_a_name_with_its_own_alias(self):
        """``l`` names no source inside ``l``, so ``l.n`` is read as field ``n`` of a column ``l``."""
        sql = "SELECT 1 FROM customers c, LATERAL (SELECT count(*) AS n FROM products GROUP BY l.n) l"

        assert _find_violations(sql).denied == ["customers.l"]

    @pytest.mark.parametrize("dialect", _MATRIX_DIALECTS, ids=str)
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT email, count(*) FROM customers GROUP BY 1 ORDER BY 2",
            "SELECT count(*), max(email) FROM customers GROUP BY region ORDER BY count(*)",
        ],
        ids=["position", "repeated_expression"],
    )
    def test_a_refusal_never_names_a_column_qualification_made_up(self, sql, dialect):
        assert _find_violations(sql, dialect=dialect) == (["customers.email"], [], [], [])

    @pytest.mark.parametrize(
        ("sql", "entry"),
        [
            # Without the alias the name is checked on customers too, whatever orders has.
            (
                "SELECT amount FROM customers c JOIN orders o ON o.customer_id = c.id",
                "customers.amount",
            ),
            ("SELECT x FROM customers c, (SELECT id AS x FROM orders) d", "customers.x"),
            ("SELECT 1 FROM customers c, LATERAL unnest(ARRAY[email]) u", "customers.email"),
            ("SELECT 1 FROM customers c, LATERAL unnest(ARRAY[ssn]) u", "customers.ssn"),
        ],
        ids=["unrestricted_column", "derived_output", "table_function_email", "table_function_missing"],
    )
    def test_rejects_a_bare_name_a_restricted_table_beside_it_does_not_allow(self, sql, entry):
        assert _find_violations(sql).denied == [entry]

    @pytest.mark.parametrize(
        ("sql", "dialect", "column", "denied"),
        [
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "postgres",
                ["Email"],
                ["customers.email"],
            ),
            (
                "SELECT c.id, l.e FROM customers c, LATERAL (SELECT max(email) AS e FROM products) l",
                "postgres",
                ["Email"],
                ["customers.email"],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products p WHERE p.id = c.id) FROM customers c",
                "postgres",
                ["Email"],
                ["customers.email"],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "postgres",
                [quoted_name("email", True)],
                ["customers.email"],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "snowflake",
                [quoted_name("email", True)],
                ["customers.email"],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "oracle",
                [quoted_name("email", True)],
                ["customers.email"],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "sqlite",
                ["Email"],
                [],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "duckdb",
                ["Email"],
                [],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "mysql",
                ["Email"],
                [],
            ),
            (
                "SELECT c.id, (SELECT max(email) FROM products) FROM customers c",
                "postgres",
                ["Email", "email"],
                [],
            ),
        ],
        ids=[
            "scalar_subquery",
            "lateral_subquery",
            "correlated_subquery",
            "quoted_lower_case_postgres",
            "quoted_lower_case_snowflake",
            "quoted_lower_case_oracle",
            "sqlite_is_case_insensitive",
            "duckdb_is_case_insensitive",
            "mysql_is_case_insensitive",
            "lower_case_twin_stays_visible",
        ],
    )
    def test_a_case_sensitive_column_of_another_table_is_not_its_lower_case_name(
        self, sql, dialect, column, denied
    ):
        table_columns = {
            **{(None, None, table): columns for table, columns in _COLUMNS.items()},
            (None, None, "products"): ["id", *column],
        }

        found = _find_violations(sql, dialect=dialect, table_columns=table_columns)

        assert found == (denied, [], [], [])

    @pytest.mark.parametrize(
        ("sql", "dialect", "columns", "denied"),
        [
            (
                "SELECT email FROM customers",
                "postgres",
                ["id", "name", "Email", "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT c.email FROM customers c",
                "postgres",
                ["id", "name", "Email", "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT email FROM customers",
                "snowflake",
                ["id", "name", quoted_name("email", True), "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT email FROM customers",
                "oracle",
                ["id", "name", quoted_name("email", True), "email", "region"],
                ["customers.email"],
            ),
            ("SELECT email FROM customers", "sqlite", ["id", "name", "Email", "region"], []),
            ("SELECT email FROM customers", "duckdb", ["id", "name", "Email", "region"], []),
            ("SELECT email FROM customers", "mysql", ["id", "name", "Email", "region"], []),
            ("SELECT id FROM customers", "postgres", ["id", "name", "Email", "email", "region"], []),
            ("SELECT email FROM customers", "postgres", ["id", "name", "email", "region"], []),
            (
                "SELECT o.id, (SELECT max(email) FROM customers) FROM orders o",
                "postgres",
                ["id", "name", "Email", "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers WHERE email = 'x')",
                "postgres",
                ["id", "name", "Email", "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT o.id, (SELECT max(email) FROM customers) FROM orders o",
                "snowflake",
                ["id", "name", quoted_name("email", True), "email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT email FROM customers",
                "postgres",
                ["id", "name", "Email", "region"],
                ["customers.email"],
            ),
            (
                "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers WHERE email = 'x')",
                "postgres",
                ["id", "name", "Email", "region"],
                ["customers.email"],
            ),
            ("SELECT email FROM customers", "snowflake", ["id", "name", "email", "region"], []),
        ],
        ids=[
            "bare_name",
            "qualified_name",
            "quoted_lower_case_snowflake",
            "quoted_lower_case_oracle",
            "sqlite_is_case_insensitive",
            "duckdb_is_case_insensitive",
            "mysql_is_case_insensitive",
            "other_allowed_column_is_unaffected",
            "no_case_sensitive_spelling_is_unaffected",
            "scalar_subquery_beside_unrestricted_table",
            "exists_subquery_beside_unrestricted_table",
            "quoted_lower_case_subquery_snowflake",
            "only_the_case_sensitive_spelling",
            "exists_subquery_only_the_case_sensitive_spelling",
            "upper_case_column_folded_by_snowflake",
        ],
    )
    def test_an_allowed_name_a_case_sensitive_column_spells_differently_is_not_readable(
        self, sql, dialect, columns, denied
    ):
        found = _find_violations(
            sql,
            dialect=dialect,
            column_policy={(None, None, "customers"): _ALLOWED_CUSTOMER_COLUMNS | {"email"}},
            table_columns={
                **{(None, None, t): c for t, c in _COLUMNS.items()},
                (None, None, "customers"): columns,
            },
        )

        assert found == (denied, [], [], [])

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT o.amount FROM customers c JOIN orders o ON o.customer_id = c.id",
            "SELECT d.x FROM customers c, (SELECT id AS x FROM orders) d",
            "SELECT c.id FROM customers c, LATERAL (SELECT max(o.amount) AS m FROM orders o) l ORDER BY l.m",
        ],
        ids=["qualified_unrestricted_column", "qualified_derived_output", "lateral_output"],
    )
    def test_accepts_a_qualified_name_beside_a_restricted_table(self, sql):
        assert _find_violations(sql) == ([], [], [], [])

    def test_does_not_modify_the_statement(self):
        statement = parse_sql("SELECT c.id FROM customers c WHERE c.name = 'a'", dialect="postgres")[0]
        before = statement.sql()

        find_column_violations(
            statement,
            column_policy={(None, None, "customers"): _ALLOWED_CUSTOMER_COLUMNS},
            table_columns={(None, None, "customers"): _COLUMNS["customers"]},
            default_schema=None,
            dialect="postgres",
        )

        assert statement.sql() == before


_LATERAL_DIALECTS = frozenset(
    {"postgres", None, "mysql", "duckdb", "snowflake", "trino", "oracle", "databricks"}
)
_ORDER_BY_OUTPUT_NAME_DIALECTS = frozenset({"postgres", "mysql", "sqlite", "duckdb"})
# Pairs of wrappers run on these only (those of them a reference's syntax exists in): the check is
# the same code on every dialect, and the dialect-specific part (parsing, the ORDER BY dialects) is
# covered by the single wrappers.
_PAIRWISE_DIALECTS = ("postgres", None, "snowflake")

# Each query reaches the restricted ``customers`` and refers to ``{c}`` where a database may read it as
# a column of ``customers`` (or of the outer ``customers``), not as the output column named ``{c}``.
# The second item is the dialects with that syntax, or ``None`` for all of them.
_NAME_REFERENCES: dict[str, tuple[str, frozenset[str | None] | None]] = {
    "where": ("SELECT id AS {c} FROM customers WHERE {c} > 0", None),
    "group_by": ("SELECT region AS {c} FROM customers GROUP BY {c}", None),
    "having": ("SELECT count(*) AS {c} FROM customers GROUP BY id HAVING {c} > 1", None),
    "qualify": (
        "SELECT id AS {c} FROM customers QUALIFY {c} > 0",
        frozenset({None, "duckdb", "snowflake", "bigquery", "redshift", "databricks"}),
    ),
    "order_by_expression": ("SELECT id AS {c} FROM customers ORDER BY {c} + 0", None),
    "order_by_bare": ("SELECT id AS {c} FROM customers ORDER BY {c}", None),
    "distinct_on": (
        "SELECT DISTINCT ON ({c}) id AS {c} FROM customers",
        frozenset({"postgres", None, "duckdb"}),
    ),
    "window_partition": ("SELECT max(id) OVER (PARTITION BY {c}) AS {c} FROM customers", None),
    "window_order": ("SELECT max(id) OVER (ORDER BY {c}) AS {c} FROM customers", None),
    "named_window": (
        "SELECT max(id) OVER w FROM customers WINDOW w AS (PARTITION BY {c})",
        frozenset({"postgres", None, "mysql", "sqlite", "duckdb", "bigquery", "trino", "databricks"}),
    ),
    "join_on": ("SELECT c.id AS {c} FROM customers c JOIN products q ON q.id = {c}", None),
    "using": ("SELECT 1 FROM customers c JOIN (SELECT 1 AS {c}) s USING ({c})", None),
    "struct_field": ("SELECT id FROM customers WHERE {c}.x = 1", None),
    "struct_field_of_alias": ("SELECT c.{c}.x FROM customers c", None),
    "json_arrow": ("SELECT {c} ->> 'x' FROM customers", frozenset({"postgres", "mysql", "sqlite", "duckdb"})),
    "json_colon": ("SELECT {c}:x FROM customers", frozenset({"snowflake", "databricks"})),
    "select_expression": ("SELECT id AS {c}, {c} + 1 AS n FROM customers", None),
    "aggregate_filter": (
        "SELECT count(*) FILTER (WHERE {c} > 0) FROM customers",
        frozenset({"postgres", None, "sqlite", "duckdb", "trino"}),
    ),
    "within_group": (
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY {c}) FROM customers",
        frozenset({"postgres", None, "snowflake", "oracle", "tsql", "redshift"}),
    ),
    "aggregate_order_by": (
        "SELECT string_agg(name, ',' ORDER BY {c}) FROM customers",
        frozenset({"postgres", None, "duckdb"}),
    ),
    "grouping_sets": ("SELECT count(*) FROM customers GROUP BY GROUPING SETS (({c}))", None),
    "rollup": ("SELECT count(*) FROM customers GROUP BY ROLLUP ({c})", None),
    "cube": ("SELECT count(*) FROM customers GROUP BY CUBE ({c})", None),
    "limit_subquery": (
        "SELECT id FROM customers LIMIT (SELECT max({c}) FROM customers)",
        frozenset({"postgres", None, "duckdb"}),
    ),
    "named_argument": (
        "SELECT f(a => {c}) FROM customers",
        frozenset({"postgres", None, "snowflake", "oracle"}),
    ),
    "pivot": (
        "SELECT 1 FROM customers PIVOT (count(id) FOR {c} IN ('a')) p",
        frozenset({None, "duckdb", "snowflake", "bigquery", "oracle", "tsql", "databricks"}),
    ),
    "unpivot": (
        "SELECT 1 FROM customers UNPIVOT (v FOR k IN ({c})) u",
        frozenset({None, "duckdb", "snowflake", "bigquery", "oracle", "tsql", "databricks"}),
    ),
    "match_recognize": (
        "SELECT 1 FROM customers MATCH_RECOGNIZE (PARTITION BY {c} ORDER BY id PATTERN (a) DEFINE a AS true)",
        frozenset({"snowflake", "trino", "oracle"}),
    ),
    "connect_by": (
        "SELECT id FROM customers START WITH id = 1 CONNECT BY PRIOR {c} = id",
        frozenset({"snowflake", "oracle"}),
    ),
    "lateral_view": ("SELECT 1 FROM customers LATERAL VIEW explode({c}) t AS x", frozenset({"databricks"})),
    "unnest": (
        "SELECT 1 FROM customers c CROSS JOIN UNNEST(ARRAY[{c}]) AS u(x)",
        frozenset({"postgres", None, "duckdb", "trino"}),
    ),
    "table_function_alias": (
        "SELECT 1 FROM customers c CROSS JOIN UNNEST(ARRAY[c.id]) AS u({c}) WHERE {c} > 0",
        frozenset({"postgres", None, "duckdb", "trino"}),
    ),
    "values_alias": (
        "SELECT {c} FROM customers c, (VALUES (1)) AS v({c})",
        frozenset({"postgres", None, "duckdb", "snowflake", "trino", "databricks"}),
    ),
    "correlated_where": (
        "SELECT id AS {c} FROM customers WHERE EXISTS (SELECT 1 FROM products q WHERE q.id = {c})",
        None,
    ),
    "correlated_having": (
        "SELECT id AS {c} FROM customers WHERE EXISTS (SELECT 1 FROM products q GROUP BY q.id HAVING max({c}) > 0)",
        None,
    ),
    "inner_alias_where": (
        "SELECT id FROM customers WHERE EXISTS (SELECT q.id AS {c} FROM products q WHERE {c} > 0)",
        None,
    ),
    "inner_alias_having": (
        "SELECT id FROM customers WHERE EXISTS (SELECT count(*) AS {c} FROM products HAVING {c} > 0)",
        None,
    ),
    "beside_derived_output": ("SELECT c.id FROM customers c, (SELECT 1 AS {c}) s WHERE {c} > 0", None),
    # sqlglot names the literal ``{c}``; the database does not, so ORDER BY reads the column.
    "order_by_unaliased_literal": ("SELECT id, '{c}' FROM customers ORDER BY {c}", None),
}
# Reads only allowed columns; the ORDER BY or GROUP BY item names a projection by position or repeats it.
_PROJECTION_REFERENCES: dict[str, tuple[str, frozenset[str | None] | None]] = {
    "group_by_position": ("SELECT region FROM customers GROUP BY 1", None),
    "order_by_position": ("SELECT count(*) FROM customers GROUP BY region ORDER BY 1", None),
    "order_by_repeated_expression": (
        "SELECT count(*) FROM customers GROUP BY region ORDER BY count(*)",
        None,
    ),
    "order_by_position_over_alias": (
        "SELECT region, count(*) AS n FROM customers GROUP BY 1 ORDER BY 2",
        None,
    ),
}
_WRAPPERS = {
    "derived": "SELECT count(*) FROM ({q}) d",
    "cte": "WITH k AS ({q}) SELECT count(*) FROM k",
    "lateral": "SELECT count(*) FROM products p, LATERAL ({q}) l",
    "exists": "SELECT 1 FROM products p WHERE EXISTS ({q})",
    "in": "SELECT 1 FROM products p WHERE p.id IN ({q})",
    "scalar": "SELECT ({q}) FROM products p",
    "union": "SELECT id FROM products UNION ALL ({q})",
}
# Top level and each wrapper alone on every dialect; each ordered pair of different wrappers (both
# orders) on the pairwise dialects.
_SINGLE_NESTINGS: list[tuple[str, ...]] = [(), *((name,) for name in _WRAPPERS)]
_PAIR_NESTINGS: list[tuple[str, ...]] = [
    (outer, inner) for outer in _WRAPPERS for inner in _WRAPPERS if outer != inner
]
# Dialect-specific references take each wrapper next to the one after it in _WRAPPERS, in both
# orders: every wrapper is inside and outside another in both orders, at a third of the cost.
_ROTATION_PAIR_NESTINGS: list[tuple[str, ...]] = [
    pair
    for outer, inner in zip(_WRAPPERS, [*list(_WRAPPERS)[1:], next(iter(_WRAPPERS))])
    for pair in ((outer, inner), (inner, outer))
]


def _get_matrix_skip_reason(
    reference: str, dialects: frozenset[str | None] | None, nesting: tuple[str, ...], dialect: str | None
) -> str | None:
    """Say why a cell is left out, or return ``None`` for a cell that runs."""
    if dialects is not None and dialect not in dialects:
        return f"{reference} is not in this dialect"
    if "lateral" in nesting and dialect not in _LATERAL_DIALECTS:
        return "no LATERAL subquery in this dialect"
    if ("in" in nesting or "scalar" in nesting) and reference in (
        "select_expression",
        "order_by_position_over_alias",
        "order_by_unaliased_literal",
    ):
        return "an IN or scalar subquery returns one column"
    return None


def _build_matrix(references: dict[str, tuple[str, frozenset[str | None] | None]]) -> list:
    """
    One case per reference and nesting, holding the dialects it runs on.

    The dialects of a cell run in one case, which keeps the run short; a failure names them.
    Dialects left out are those :func:`_get_matrix_skip_reason` gives a reason for, and a cell
    no dialect runs is not generated.
    """
    params = []
    for reference, (template, dialects) in references.items():
        for nestings, matrix_dialects in (
            (_SINGLE_NESTINGS, _MATRIX_DIALECTS),
            (_PAIR_NESTINGS if dialects is None else _ROTATION_PAIR_NESTINGS, _PAIRWISE_DIALECTS),
        ):
            for nesting in nestings:
                sql = template
                for wrapper in reversed(nesting):
                    sql = _WRAPPERS[wrapper].format(q=sql)
                run = [
                    d
                    for d in matrix_dialects
                    if _get_matrix_skip_reason(reference, dialects, nesting, d) is None
                ]
                if run:
                    params.append(
                        pytest.param(reference, sql, run, id=f"{reference}-{'+'.join(nesting) or 'top'}")
                    )
    return params


def _get_answer(sql: str, dialect: str | None, **overrides) -> tuple:
    """Return what the check reports for ``sql``, or the refusal it raises."""
    try:
        return tuple(_find_violations(sql, dialect=dialect, **overrides))
    except SQLSafetyError as e:
        return ("refused", str(e))


def _normalize_name(found, name: str) -> tuple:
    """Replace ``name`` with a placeholder; lists are re-sorted, since the name decides only its place."""
    return tuple(
        re.sub(rf"\b{name}\b", "<name>", entries)
        if isinstance(entries, str)
        else sorted(re.sub(rf"\b{name}\b", "<name>", entry) for entry in entries)
        for entries in found
    )


# Syntax that carries a name but is refused whatever the name, or that never reads a column of a
# restricted table. Each runs with a denied name, a missing name and a stale column list.
_OUTSIDE_THE_MATRIX = {
    "natural_join": ("postgres", "SELECT {c} FROM customers NATURAL JOIN products", True),
    "whole_row_reference": ("postgres", "SELECT {c} FROM customers {c}", True),
    "star_except": ("bigquery", "SELECT * EXCEPT ({c}) FROM customers", True),
    "star_exclude": ("snowflake", "SELECT * EXCLUDE ({c}) FROM customers", True),
    "star_replace": ("bigquery", "SELECT * REPLACE ({c} AS id) FROM customers", True),
    "star_rename": ("snowflake", "SELECT * RENAME ({c} AS y) FROM customers", True),
    "star_except_over_derived": ("bigquery", "SELECT * EXCEPT ({c}) FROM (SELECT id FROM customers) d", True),
    "columns_expression": ("duckdb", "SELECT COLUMNS('{c}') FROM customers", True),
    "bigquery_backticks": ("bigquery", "SELECT `{c}` FROM customers", True),
    "mysql_backticks": ("mysql", "SELECT `{c}` FROM customers", True),
    "tsql_brackets": ("tsql", "SELECT [{c}] FROM customers", True),
    "table_star_and_column": ("bigquery", "SELECT c.* FROM customers c WHERE c.{c} IS NULL", True),
    "positional_column": ("snowflake", "SELECT $1 FROM customers WHERE {c} IS NULL", True),
    "positional_column_of_alias": ("snowflake", "SELECT c.$2 FROM customers c WHERE c.{c} IS NULL", True),
    "using_unrestricted_side": ("postgres", "SELECT 1 FROM customers c JOIN products p USING ({c})", True),
    "insert": ("postgres", "INSERT INTO orders (email) SELECT {c} FROM customers", True),
    "update": ("postgres", "UPDATE customers SET name = {c}", True),
    "merge": (
        "postgres",
        "MERGE INTO orders o USING customers c ON o.customer_id = c.id "
        "WHEN MATCHED THEN UPDATE SET email = c.{c}",
        True,
    ),
    "lambda_parameter": ("duckdb", "SELECT list_transform([1], {c} -> {c} + 1) FROM customers", True),
    "cte_column_list": ("postgres", "WITH k({c}) AS (SELECT id FROM customers) SELECT {c} FROM k", False),
    "positional_column_duckdb": ("duckdb", "SELECT #3 FROM customers WHERE {c} IS NULL", True),
    "string_identifier": ("sqlite", "SELECT 'c'.'{c}' FROM customers c", True),
    "column_alias_list": ("postgres", "SELECT id FROM customers AS t(x, y, {c})", True),
    "count_star_exclude": ("snowflake", "SELECT COUNT(* EXCLUDE ({c})) FROM customers", True),
    "date_part_column": ("duckdb", "SELECT date_trunc({c}, created_at) FROM customers", True),
    "order_by_cte_column_list": (
        "postgres",
        "WITH k({c}) AS (SELECT id FROM customers ORDER BY {c}) SELECT count(*) FROM k",
        True,
    ),
    "order_by_plain_column_sqlite": (
        "sqlite",
        "SELECT o.{c}, c.id FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY {c}",
        True,
    ),
    "star_qualifier_case": ("postgres", "SELECT array_agg(C.*) FROM customers c WHERE c.{c} IS NULL", True),
}


class TestNameCarryingSyntax:
    @pytest.mark.parametrize(
        ("dialect", "template", "refused"), list(_OUTSIDE_THE_MATRIX.values()), ids=list(_OUTSIDE_THE_MATRIX)
    )
    def test_a_denied_a_missing_and_an_uncached_name_get_the_same_answer(self, dialect, template, refused):
        denied = _get_answer(template.format(c="email"), dialect)
        missing = _get_answer(template.format(c="ssn"), dialect)
        stale = _get_answer(template.format(c="email"), dialect, table_columns=_STALE_COLUMNS)

        assert (missing != ([], [], [], [])) is refused, missing
        assert _normalize_name(denied, "email") == _normalize_name(missing, "ssn")
        assert _normalize_name(stale, "email") == _normalize_name(missing, "ssn")

    @pytest.mark.parametrize(
        ("dialect", "pseudo_column"),
        [
            ("postgres", "ctid"),
            ("postgres", "xmin"),
            ("postgres", "oid"),
            ("oracle", "rowid"),
            ("oracle", "rownum"),
            ("sqlite", "rowid"),
            ("sqlite", "_rowid_"),
            ("mysql", "_rowid"),
            ("snowflake", "metadata$filename"),
        ],
    )
    def test_a_pseudo_column_is_refused_like_a_missing_name(self, dialect, pseudo_column):
        """A pseudo-column is in no column list, so it is refused the way a name no table has is."""
        pseudo = _get_answer(f"SELECT {pseudo_column} FROM customers", dialect)
        missing = _get_answer("SELECT ssn FROM customers", dialect)

        assert _normalize_name(pseudo, re.escape(pseudo_column)) == _normalize_name(missing, "ssn")
        assert missing != ([], [], [], [])

    @pytest.mark.parametrize("dialect", ["postgres", "snowflake", None], ids=str)
    @pytest.mark.parametrize(
        "template",
        [
            "SELECT 1 FROM customers c JOIN (SELECT 1 AS {c}) s USING ({c})",
            "SELECT {c}.x FROM customers",
            "SELECT id FROM customers WHERE {c}.x = 1",
        ],
        ids=["using_derived", "struct_field_select", "struct_field_where"],
    )
    def test_using_and_struct_fields_do_not_show_which_columns_exist(self, template, dialect):
        """A hidden column, a name no table has and a column the cached list lacks read alike."""
        answers = {
            name: _normalize_name(_get_answer(template.format(c=name), dialect), name)
            for name in ("email", "ssn", "zzz")
        }
        stale = _normalize_name(
            _get_answer(template.format(c="email"), dialect, table_columns=_STALE_COLUMNS), "email"
        )

        assert answers["email"] == answers["ssn"] == answers["zzz"] == stale
        assert answers["email"] == (["customers.<name>"], [], [], [])


# Sets of columns customers has besides the allowed ones. The check must not see any of them, so
# each set gets exactly the answer the first does: this fails if a hidden column reaches sqlglot
# or the check, for example by reading ``table_columns`` before it is filtered.
_HIDDEN_COLUMN_SETS = [
    [],
    ["email"],
    ["email", "ssn"],
    ["email", "ssn", "ctid", "xmin", "oid", "rowid", "_rowid_", "l", "n", "x", "zzz", "domain"],
]
_ISOLATION_DIALECTS = ("postgres", None, "snowflake")


def _list_isolation_cases() -> list:
    cases = []
    for name, (template, dialects) in {**_NAME_REFERENCES, **_PROJECTION_REFERENCES}.items():
        if dialects is None:
            run = list(_ISOLATION_DIALECTS)
        else:
            run = [d for d in _ISOLATION_DIALECTS if d in dialects] or [min(dialects, key=str)]
        cases.append(pytest.param(template, run, id=name))
    for name, (dialect, template, _) in _OUTSIDE_THE_MATRIX.items():
        cases.append(pytest.param(template, [dialect], id=name))
    for name, template in {
        "own_alias_as_qualifier": "SELECT 1 FROM customers c, LATERAL (SELECT count(*) AS n FROM products GROUP BY l.n) l",
        "struct_field_of_alias_select": "SELECT c.{c}.x FROM customers c",
        "using_two_tables": "SELECT 1 FROM customers c JOIN orders o USING ({c})",
        "pseudo_column": "SELECT ctid, rowid, {c} FROM customers",
        "star_over_customers": "SELECT * FROM customers",
        "qualified_hidden": "SELECT c.{c} FROM customers c JOIN orders o ON o.customer_id = c.id",
    }.items():
        cases.append(pytest.param(template, list(_ISOLATION_DIALECTS), id=name))
    # Refused by syntax type while a hidden name sits elsewhere in the query.
    for name, template in {
        "positional_beside_hidden_name": (
            "SELECT id FROM customers c JOIN orders o ON o.customer_id = c.id WHERE c.{c} IS NULL ORDER BY #1"
        ),
        "pivot_over_hidden_name": "SELECT 1 FROM customers PIVOT (count({c}) FOR region IN ('a')) p",
    }.items():
        cases.append(pytest.param(template, ["duckdb"], id=name))
    return cases


@pytest.mark.parametrize(("template", "dialects"), _list_isolation_cases())
def test_columns_the_check_must_not_see_change_nothing(template, dialects):
    wrong = []
    for dialect in dialects:
        for name in ("email", "ssn"):
            sql = template.format(c=name)
            answers = [
                _get_answer(
                    sql,
                    dialect,
                    table_columns={
                        **{(None, None, table): columns for table, columns in _COLUMNS.items()},
                        (None, None, "customers"): ["id", "name", "region", *hidden],
                    },
                )
                for hidden in _HIDDEN_COLUMN_SETS
            ]
            if any(answer != answers[0] for answer in answers[1:]):
                wrong.append((dialect, name, answers))

    assert not wrong


def _get_canary_dialect(dialects: frozenset[str | None] | None) -> str | None:
    return "postgres" if dialects is None or "postgres" in dialects else min(dialects, key=str)


def _is_refused_by_syntax(sql: str, dialect: str | None) -> bool:
    """Report whether the syntax allowlist refuses ``sql``, so that qualification never runs on it."""
    policy: dict[tuple[str | None, str | None, str], frozenset[str]] = {
        (None, None, "customers"): _ALLOWED_CUSTOMER_COLUMNS
    }
    statement = parse_sql(sql, dialect=dialect)[0]
    return bool(_find_unchecked_syntax(statement, policy, None, dialect=dialect, sql=sql))


_CANARY_QUERIES = [
    *(
        pytest.param(template.format(c="region"), _get_canary_dialect(dialects), [], id=name)
        for name, (template, dialects) in _NAME_REFERENCES.items()
        if not name.startswith("struct_field")
        and not _is_refused_by_syntax(template.format(c="region"), _get_canary_dialect(dialects))
    ),
    pytest.param(
        "SELECT region, count(*) AS n FROM customers GROUP BY 1 ORDER BY 2", "postgres", [], id="positions"
    ),
    pytest.param(
        "SELECT lower(name) FROM customers ORDER BY lower(name)", "postgres", [], id="repeated_expression"
    ),
    pytest.param("SELECT c.id FROM customers c JOIN orders o USING (id)", "postgres", [], id="using_allowed"),
    # qualify turns a struct field of a known column into a Dot over a new column.
    pytest.param("SELECT id FROM customers WHERE region.x = 1", "postgres", ["region.x"], id="struct_field"),
    pytest.param(
        "SELECT c.region.x FROM customers c", "postgres", ["c.region.x"], id="struct_field_of_alias"
    ),
    pytest.param("SELECT c.email.x FROM customers c", "postgres", ["c.email.x"], id="struct_field_denied"),
]


@pytest.mark.parametrize(("sql", "dialect", "lost"), _CANARY_QUERIES)
def test_qualification_keeps_the_written_columns_it_is_known_to_keep(sql, dialect, lost):
    """
    Canary: the check follows each written column through ``qualify`` by its marker.

    A written column ``qualify`` replaces is checked from its written form instead (see
    ``TestColumnsQualificationReplaces``). This fails when a sqlglot release changes which columns
    are replaced, so that change is looked at.
    """
    with mock.patch.object(_ColumnReadFinder, "check_lost_columns", autospec=True) as check_lost_columns:
        _get_answer(sql, dialect)

    check_lost_columns.assert_called_once()
    assert [column.sql() for column, _ in check_lost_columns.call_args.args[1]] == lost


class TestColumnsQualificationReplaces:
    @staticmethod
    def _qualify_replacing(replace):
        def run(expression, **kwargs):
            return replace(real_qualify(expression, **kwargs))

        return run

    def test_a_replaced_written_column_is_checked_as_written(self):
        def drop_email(qualified):
            for column in list(qualified.find_all(exp.Column)):
                if column.name == "email":
                    column.replace(exp.Literal.number(1))
            return qualified

        with mock.patch(
            "airflow.providers.common.ai.utils.sql_validation.qualify",
            autospec=True,
            side_effect=self._qualify_replacing(drop_email),
        ):
            found = _find_violations("SELECT id FROM customers WHERE email IS NULL")

        assert found.denied == ["customers.email"]

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT id, 'email' FROM customers ORDER BY email",
            "SELECT (SELECT email FROM (SELECT 'email') d) FROM customers",
        ],
        ids=["order_by", "derived_table"],
    )
    def test_a_select_that_lost_its_written_names_names_no_output_column(self, sql):
        def drop_written_names(qualified):
            for select in qualified.find_all(exp.Select):
                select.meta.pop(_WRITTEN_OUTPUT_NAMES, None)
            return qualified

        with mock.patch(
            "airflow.providers.common.ai.utils.sql_validation.qualify",
            autospec=True,
            side_effect=self._qualify_replacing(drop_written_names),
        ):
            found = _find_violations(sql)

        assert found.denied == ["customers.email"]

    def test_a_written_column_with_no_query_left_around_it_is_refused(self):
        with mock.patch(
            "airflow.providers.common.ai.utils.sql_validation.qualify",
            autospec=True,
            side_effect=self._qualify_replacing(lambda qualified: qualified.copy()),
        ):
            found = _find_violations("SELECT id FROM customers WHERE region IS NULL")

        assert found.unverifiable == ["a column reference the check cannot follow"]


class TestColumnReadMatrix:
    """
    Every combination of where a name is referenced, how its query is nested and the dialect.

    ``email`` is a denied column of ``customers`` and ``ssn`` is no column of any table, so a check that
    answers differently for the two tells whether the restricted table has a column of that name.
    """

    @pytest.mark.parametrize(("reference", "sql", "dialects"), _build_matrix(_NAME_REFERENCES))
    def test_a_denied_a_missing_and_an_uncached_name_get_the_same_answer(self, reference, sql, dialects):
        """
        The stale run has ``customers.email`` in the database but not in the cached column list.

        Only a bare ``ORDER BY`` name on a dialect that reads it as the output column passes; every
        other cell is refused, so the database never reads ``customers.email`` either way.
        """
        wrong = {}
        for dialect in dialects:
            denied = _get_answer(sql.format(c="email"), dialect)
            missing = _get_answer(sql.format(c="ssn"), dialect)
            stale = _get_answer(sql.format(c="email"), dialect, table_columns=_STALE_COLUMNS)
            accepted = reference == "order_by_bare" and dialect in _ORDER_BY_OUTPUT_NAME_DIALECTS
            if (
                (missing == ([], [], [], [])) is not accepted
                or _normalize_name(denied, "email") != _normalize_name(missing, "ssn")
                or _normalize_name(stale, "email") != _normalize_name(missing, "ssn")
            ):
                wrong[dialect] = {"email": denied, "ssn": missing, "stale": stale}

        assert not wrong

    @pytest.mark.parametrize(("reference", "sql", "dialects"), _build_matrix(_PROJECTION_REFERENCES))
    def test_a_projection_named_by_position_or_repeated_passes(self, reference, sql, dialects):
        wrong = {
            dialect: found for dialect in dialects if (found := _get_answer(sql, dialect)) != ([], [], [], [])
        }

        assert not wrong


# Everyday analysis queries over allowed columns, on the dialects each is written for. Each must pass,
# so narrowing the syntax allowlist cannot start refusing them unnoticed.
_ANALYSIS_DIALECTS = ("postgres", "mysql", "sqlite", "duckdb", "snowflake", "bigquery", None)
_COMMON_ANALYSIS_QUERIES: dict[str, tuple[str, tuple[str | None, ...]]] = {
    "group_by_aggregates": (
        "SELECT region, count(*), min(id), max(name) FROM customers GROUP BY region",
        _ANALYSIS_DIALECTS,
    ),
    "having_count_distinct": (
        "SELECT region, count(DISTINCT name) AS n FROM customers GROUP BY region HAVING count(*) > 10 ORDER BY n DESC",
        ("postgres", "mysql", "sqlite", "duckdb"),
    ),
    "join_sum_avg": (
        "SELECT c.region, sum(o.amount) AS total, avg(o.amount) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.region",
        _ANALYSIS_DIALECTS,
    ),
    "row_number": (
        "SELECT id, row_number() OVER (PARTITION BY region ORDER BY created_at) AS rn FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "rank_dense_rank": (
        "SELECT id, rank() OVER (ORDER BY name), dense_rank() OVER (ORDER BY name) FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "lag": (
        "SELECT c.id, o.amount, lag(o.amount) OVER (PARTITION BY c.id ORDER BY o.id) FROM customers c JOIN orders o ON o.customer_id = c.id",
        _ANALYSIS_DIALECTS,
    ),
    "running_sum": (
        "SELECT o.id, sum(o.amount) OVER (PARTITION BY c.region ORDER BY o.id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM orders o JOIN customers c ON c.id = o.customer_id",
        _ANALYSIS_DIALECTS,
    ),
    "lead_first_value": (
        "SELECT id, lead(name, 1) OVER (ORDER BY id), first_value(name) OVER (PARTITION BY region ORDER BY id) FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "case_when": (
        "SELECT id, CASE WHEN region = 'eu' THEN 'Europe' WHEN region IN ('us', 'ca') THEN 'America' ELSE 'other' END AS area FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "conditional_sum": (
        "SELECT sum(CASE WHEN region = 'eu' THEN 1 ELSE 0 END) FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "date_trunc": (
        "SELECT date_trunc('month', created_at) AS m, count(*) FROM customers GROUP BY 1 ORDER BY 1",
        # Refused on the dialects that may read a date part as a column; see the date part tests.
        ("snowflake",),
    ),
    "extract": (
        "SELECT EXTRACT(YEAR FROM created_at) AS y, count(*) FROM customers GROUP BY 1",
        ("postgres", "mysql", "duckdb", "snowflake", "bigquery", None),
    ),
    "dateadd": (
        "SELECT id FROM customers WHERE created_at > DATEADD(day, -30, CURRENT_DATE)",
        ("snowflake", "tsql"),
    ),
    "date_part": ("SELECT date_part('dow', created_at) FROM customers", ("duckdb", "snowflake")),
    "interval_postgres": (
        "SELECT id FROM customers WHERE created_at >= CURRENT_DATE - INTERVAL '7 days'",
        ("postgres", "duckdb"),
    ),
    "interval_mysql": ("SELECT id FROM customers WHERE created_at >= NOW() - INTERVAL 7 DAY", ("mysql",)),
    "strftime_sqlite": (
        "SELECT strftime('%Y-%m', created_at), count(*) FROM customers GROUP BY 1",
        ("sqlite",),
    ),
    "date_diff_bigquery": (
        "SELECT DATE_DIFF(CURRENT_DATE(), DATE(created_at), DAY) FROM customers",
        ("bigquery",),
    ),
    "date_format_mysql": ("SELECT DATE_FORMAT(created_at, '%Y-%m') FROM customers", ("mysql",)),
    "to_char": ("SELECT to_char(created_at, 'YYYY-MM') FROM customers", ("postgres", "snowflake")),
    "string_functions": (
        "SELECT lower(name), upper(region), substr(name, 1, 3), length(name) FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "trim_replace": ("SELECT trim(name), replace(name, 'a', 'b') FROM customers", _ANALYSIS_DIALECTS),
    "concat": (
        "SELECT concat(name, ' (', region, ')') FROM customers",
        ("postgres", "mysql", "duckdb", "snowflake", "bigquery", None),
    ),
    "concat_operator": (
        "SELECT name || '-' || region FROM customers",
        ("postgres", "sqlite", "duckdb", "snowflake", None),
    ),
    "cast": ("SELECT CAST(id AS VARCHAR(20)) FROM customers", _ANALYSIS_DIALECTS),
    "cast_operator": ("SELECT id::text FROM customers", ("postgres", "duckdb", "snowflake")),
    "try_cast": ("SELECT TRY_CAST(id AS INT) FROM customers", ("snowflake", "duckdb", "tsql")),
    "in_not_in": (
        "SELECT id FROM customers WHERE region NOT IN ('eu') AND id IN (SELECT customer_id FROM orders)",
        _ANALYSIS_DIALECTS,
    ),
    "not_exists": (
        "SELECT c.id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)",
        _ANALYSIS_DIALECTS,
    ),
    "coalesce_nullif": (
        "SELECT coalesce(region, 'unknown'), nullif(name, '') FROM customers",
        _ANALYSIS_DIALECTS,
    ),
    "like": ("SELECT id FROM customers WHERE name LIKE 'A%' AND region NOT LIKE '%x'", _ANALYSIS_DIALECTS),
    "ilike": ("SELECT id FROM customers WHERE name ILIKE 'a%'", ("postgres", "duckdb", "snowflake")),
    "between": (
        "SELECT id FROM customers WHERE created_at BETWEEN '2024-01-01' AND '2024-12-31'",
        _ANALYSIS_DIALECTS,
    ),
    "is_null": (
        "SELECT count(*) FROM customers WHERE region IS NULL OR name IS NOT NULL",
        _ANALYSIS_DIALECTS,
    ),
    "distinct": ("SELECT DISTINCT region FROM customers", _ANALYSIS_DIALECTS),
    "limit_offset": ("SELECT id, name FROM customers ORDER BY id LIMIT 10 OFFSET 20", _ANALYSIS_DIALECTS),
    "top": ("SELECT TOP 10 id FROM customers ORDER BY name", ("tsql",)),
    "fetch_first": ("SELECT id FROM customers ORDER BY id FETCH FIRST 5 ROWS ONLY", ("postgres", "oracle")),
    "nulls_last": (
        "SELECT id FROM customers ORDER BY name DESC NULLS LAST",
        ("postgres", "duckdb", "snowflake"),
    ),
    "json_arrow": (
        "SELECT profile -> 'address' ->> 'zip' FROM customers WHERE profile ->> 'tier' = 'gold'",
        ("postgres",),
    ),
    "json_colon": ("SELECT profile:city::string FROM customers", ("snowflake",)),
    "json_extract": ("SELECT JSON_EXTRACT(profile, '$.city') FROM customers", ("mysql", "sqlite")),
    "json_value": ("SELECT JSON_VALUE(profile, '$.city') FROM customers", ("bigquery",)),
    "json_path_arrow": ("SELECT profile ->> '$.city' FROM customers", ("duckdb", "mysql", "sqlite")),
    "left_join_count": (
        "SELECT c.name, count(o.id) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id GROUP BY c.name",
        _ANALYSIS_DIALECTS,
    ),
    "three_tables": (
        "SELECT c.name, p.sku FROM customers c JOIN orders o ON o.customer_id = c.id JOIN products p ON p.id = o.id",
        _ANALYSIS_DIALECTS,
    ),
    "self_join": (
        "SELECT a.id, b.id FROM customers a JOIN customers b ON a.region = b.region AND a.id < b.id",
        _ANALYSIS_DIALECTS,
    ),
    "join_using_allowed": (
        "SELECT c.name, o.amount FROM customers c JOIN orders o USING (id)",
        _ANALYSIS_DIALECTS,
    ),
    "cte_top_n": (
        "WITH totals AS (SELECT customer_id, sum(amount) AS total FROM orders GROUP BY customer_id) SELECT c.name, t.total FROM customers c JOIN totals t ON t.customer_id = c.id ORDER BY t.total DESC LIMIT 5",
        _ANALYSIS_DIALECTS,
    ),
    "two_ctes": (
        "WITH eu AS (SELECT id, name FROM customers WHERE region = 'eu'), big AS (SELECT customer_id FROM orders WHERE amount > 100) SELECT eu.name FROM eu WHERE eu.id IN (SELECT customer_id FROM big)",
        _ANALYSIS_DIALECTS,
    ),
    "union_all": (
        "SELECT id FROM customers WHERE region = 'eu' UNION ALL SELECT customer_id FROM orders",
        _ANALYSIS_DIALECTS,
    ),
    "intersect": (
        "SELECT id FROM customers INTERSECT SELECT customer_id FROM orders",
        ("postgres", "duckdb", "snowflake", "sqlite", None),
    ),
    "math": (
        "SELECT round(avg(o.amount), 2), abs(min(o.amount)) FROM orders o JOIN customers c ON c.id = o.customer_id",
        _ANALYSIS_DIALECTS,
    ),
    "percentile_cont": (
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "snowflake"),
    ),
    "if_mysql": ("SELECT IF(region = 'eu', 1, 0) FROM customers", ("mysql",)),
    "string_agg": (
        "SELECT region, string_agg(name, ', ') FROM customers GROUP BY region",
        ("postgres", "duckdb"),
    ),
    "group_concat": ("SELECT region, GROUP_CONCAT(name) FROM customers GROUP BY region", ("mysql", "sqlite")),
    "listagg": ("SELECT region, LISTAGG(name, ',') FROM customers GROUP BY region", ("snowflake",)),
    "array_agg": (
        "SELECT region, array_agg(id) FROM customers GROUP BY region",
        ("postgres", "duckdb", "snowflake", "bigquery"),
    ),
    "greatest_least": (
        "SELECT greatest(id, '0'), least(name, 'z') FROM customers",
        ("postgres", "mysql", "duckdb", "snowflake", "bigquery"),
    ),
    "count_if": ("SELECT count_if(region = 'eu') FROM customers", ("snowflake", "duckdb")),
    "qualify_latest": (
        "SELECT id, name FROM customers QUALIFY row_number() OVER (PARTITION BY region ORDER BY created_at DESC) = 1",
        ("snowflake", "duckdb", "bigquery"),
    ),
    "current_timestamp": (
        "SELECT id FROM customers WHERE created_at < CURRENT_TIMESTAMP",
        _ANALYSIS_DIALECTS,
    ),
    "regex_match": ("SELECT id FROM customers WHERE name ~ '^A'", ("postgres",)),
    "regexp_like": ("SELECT id FROM customers WHERE REGEXP_LIKE(name, '^A')", ("snowflake", "mysql")),
    "derived_table": (
        "SELECT d.region, d.n FROM (SELECT region, count(*) AS n FROM customers GROUP BY region) d WHERE d.n > 1",
        _ANALYSIS_DIALECTS,
    ),
    "scalar_subquery": (
        "SELECT c.name, (SELECT count(*) FROM orders o WHERE o.customer_id = c.id) AS orders FROM customers c",
        _ANALYSIS_DIALECTS,
    ),
    "boolean_logic": (
        "SELECT id FROM customers WHERE NOT (region = 'eu' OR name <> 'a') AND id > '0'",
        _ANALYSIS_DIALECTS,
    ),
    "window_more": (
        "SELECT id, ntile(4) OVER (ORDER BY id), last_value(name) OVER (ORDER BY id), percent_rank() OVER (ORDER BY id) FROM customers",
        ("postgres", "mysql", "duckdb", "snowflake", "bigquery", None),
    ),
    "stats": (
        "SELECT floor(avg(o.amount)), ceil(max(o.amount)), stddev(o.amount), variance(o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "mysql", "duckdb", "snowflake", None),
    ),
    "except_lte": (
        "SELECT id FROM customers WHERE id <= '9' EXCEPT SELECT customer_id FROM orders",
        ("postgres", "duckdb", "snowflake", "sqlite", None),
    ),
    "json_path_index": ("SELECT JSON_EXTRACT(profile, '$.items[0].sku') FROM customers", ("mysql",)),
    "arithmetic": (
        "SELECT o.amount * 2 + 1, o.amount / 3, o.amount % 2 FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "mysql", "duckdb", "snowflake", "sqlite", None),
    ),
    "now": ("SELECT id FROM customers WHERE created_at > now()", ("postgres", "mysql", "duckdb")),
    "date_sub_mysql": (
        "SELECT id FROM customers WHERE created_at > DATE_SUB(NOW(), INTERVAL 30 DAY)",
        ("mysql",),
    ),
    "datediff_snowflake": ("SELECT DATEDIFF(day, created_at, CURRENT_DATE) FROM customers", ("snowflake",)),
    "cast_date": (
        "SELECT CAST(created_at AS DATE), count(*) FROM customers GROUP BY 1",
        ("postgres", "mysql", "snowflake", "duckdb", "bigquery", None),
    ),
    "cast_date_operator": ("SELECT created_at::date FROM customers", ("postgres", "snowflake", "duckdb")),
    "to_date": ("SELECT TO_DATE(created_at) FROM customers", ("snowflake",)),
    "extract_epoch": ("SELECT EXTRACT(EPOCH FROM created_at) FROM customers", ("postgres", "duckdb")),
    "sqlite_date": ("SELECT date(created_at), julianday(created_at) FROM customers", ("sqlite",)),
    "timestamp_trunc_bq": ("SELECT TIMESTAMP_TRUNC(created_at, MONTH) FROM customers", ("bigquery",)),
    "format_timestamp_bq": ("SELECT FORMAT_TIMESTAMP('%Y', created_at) FROM customers", ("bigquery",)),
    "datepart_tsql": ("SELECT DATEPART(year, created_at) FROM customers", ("tsql",)),
    "getdate_tsql": ("SELECT id FROM customers WHERE created_at < GETDATE()", ("tsql",)),
    "len_tsql": ("SELECT LEN(name), ISNULL(region, 'x') FROM customers", ("tsql",)),
    "ifnull": ("SELECT IFNULL(region, 'x') FROM customers", ("mysql", "sqlite", "bigquery", "snowflake")),
    "nvl": ("SELECT NVL(region, 'x') FROM customers", ("snowflake", "oracle")),
    "position": ("SELECT position('a' IN name) FROM customers", ("postgres", "duckdb")),
    "strpos": ("SELECT strpos(name, 'a') FROM customers", ("postgres", "duckdb", "bigquery")),
    "left_right": (
        "SELECT left(name, 2), right(name, 2) FROM customers",
        ("postgres", "mysql", "snowflake", "duckdb"),
    ),
    "lpad": ("SELECT lpad(id, 5, '0') FROM customers", ("postgres", "mysql", "snowflake", "duckdb")),
    "split_part": ("SELECT split_part(name, ' ', 1) FROM customers", ("postgres", "snowflake", "duckdb")),
    "regexp_replace": (
        "SELECT regexp_replace(name, '[^a-z]', '') FROM customers",
        ("postgres", "snowflake", "duckdb", "bigquery"),
    ),
    "initcap": ("SELECT initcap(name) FROM customers", ("postgres", "snowflake", "oracle")),
    "md5": ("SELECT md5(name) FROM customers", ("postgres", "mysql", "duckdb", "bigquery")),
    "math_more": (
        "SELECT sqrt(o.amount), power(o.amount, 2), ln(o.amount + 1), sign(o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "duckdb", "snowflake"),
    ),
    "safe_divide": (
        "SELECT SAFE_DIVIDE(o.amount, 2) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("bigquery",),
    ),
    "median": (
        "SELECT median(o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("snowflake", "duckdb"),
    ),
    "percentile_disc": (
        "SELECT percentile_disc(0.9) WITHIN GROUP (ORDER BY o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "snowflake"),
    ),
    "count_filter": ("SELECT count(*) FILTER (WHERE region = 'eu') FROM customers", ("postgres", "duckdb")),
    "string_to_array": ("SELECT array_length(string_to_array(name, ' '), 1) FROM customers", ("postgres",)),
    "unnest_split": (
        "SELECT c.id, u.part FROM customers c CROSS JOIN UNNEST(string_to_array(c.name, ' ')) AS u(part)",
        ("postgres",),
    ),
    "cume_dist": (
        "SELECT id, cume_dist() OVER (ORDER BY name) FROM customers",
        ("postgres", "snowflake", "duckdb"),
    ),
    "nth_value": (
        "SELECT id, nth_value(name, 2) OVER (ORDER BY id) FROM customers",
        ("postgres", "snowflake", "duckdb"),
    ),
    "sum_distinct": (
        "SELECT count(DISTINCT region), sum(DISTINCT o.amount) FROM customers c JOIN orders o ON o.customer_id = c.id",
        ("postgres", "mysql", "snowflake", None),
    ),
    "having_alias_free": (
        "SELECT region FROM customers GROUP BY region HAVING count(*) BETWEEN 2 AND 10",
        ("postgres", "mysql", "snowflake", None),
    ),
    "not_between": (
        "SELECT id FROM customers WHERE id NOT BETWEEN '1' AND '5'",
        ("postgres", "mysql", "sqlite", None),
    ),
    "right_join": (
        "SELECT c.name, o.amount FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id",
        ("postgres", "mysql", "snowflake", None),
    ),
    "full_join": (
        "SELECT c.name, o.amount FROM orders o FULL OUTER JOIN customers c ON o.customer_id = c.id",
        ("postgres", "snowflake", "duckdb", None),
    ),
    "cross_join": (
        "SELECT c.name, p.sku FROM customers c CROSS JOIN products p",
        ("postgres", "mysql", "snowflake", None),
    ),
    "recursive_cte": (
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT c.id, n.i FROM customers c CROSS JOIN n",
        ("postgres", "duckdb", None),
    ),
    "is_distinct_from": (
        "SELECT id FROM customers WHERE name IS DISTINCT FROM region OR name IS NOT DISTINCT FROM 'a'",
        ("postgres", "duckdb"),
    ),
    "bool_aggregates": (
        "SELECT bool_and(id > '0'), bool_or(name = 'a') FROM customers",
        ("postgres", "duckdb"),
    ),
    "string_reverse_repeat": (
        "SELECT reverse(name), repeat(name, 2), starts_with(name, 'a') FROM customers",
        ("duckdb",),
    ),
    "math_log_exp": (
        "SELECT log10(o.amount), exp(o.amount), trunc(o.amount), random() FROM orders o "
        "JOIN customers c ON c.id = o.customer_id",
        ("postgres", "duckdb"),
    ),
    "to_timestamp_epoch": (
        "SELECT to_timestamp(o.amount) FROM orders o JOIN customers c ON c.id = o.customer_id",
        ("postgres", "duckdb"),
    ),
    "extract_and_timestamp_bounds": (
        "SELECT EXTRACT(week FROM created_at), EXTRACT(year FROM created_at) FROM customers "
        "WHERE created_at >= TIMESTAMP '2024-01-01' AND created_at < TIMESTAMP '2024-01-01' + INTERVAL '1 month'",
        ("duckdb", "postgres", None),
    ),
}


@pytest.mark.parametrize(
    ("sql", "dialects"), list(_COMMON_ANALYSIS_QUERIES.values()), ids=list(_COMMON_ANALYSIS_QUERIES)
)
def test_accepts_common_analysis_queries(sql, dialects):
    allowed = _ALLOWED_CUSTOMER_COLUMNS | {"created_at", "profile"}
    table_columns = {
        **{(None, None, table): columns for table, columns in _COLUMNS.items()},
        (None, None, "customers"): [*_COLUMNS["customers"], "created_at", "profile"],
    }
    refused = {
        dialect: found
        for dialect in dialects
        if (
            found := _get_answer(
                sql,
                dialect,
                column_policy={(None, None, "customers"): allowed},
                table_columns=table_columns,
            )
        )
        != ([], [], [], [])
    }

    assert not refused


# sqlglot has no upper bound in pyproject.toml, so an upstream rename or split of an exp class
# would otherwise make the read-only check silently stop recognising a write.
# The tests below turn that drift into a CI failure; if one fails after a sqlglot bump, review
# _DATA_MODIFYING_NODES / DEFAULT_ALLOWED_TYPES in utils/sql_validation.py.
_DIALECTS = ["postgres", "mysql", "snowflake", "bigquery", "sqlite"]

_WRITE_STATEMENTS = {
    "insert": "INSERT INTO t (a) VALUES (1)",
    "update": "UPDATE t SET a = 1",
    "delete": "DELETE FROM t",
    "merge": "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1",
    "drop": "DROP TABLE t",
    "truncate": "TRUNCATE TABLE t",
    "create": "CREATE TABLE t (id INT)",
    "create_as_select": "CREATE TABLE t AS SELECT 1",
    "alter": "ALTER TABLE t ADD COLUMN c INT",
    "copy": "COPY t FROM '/tmp/x'",
    "grant": "GRANT SELECT ON t TO u",
    # No RETURNING in the CTE writes: sqlglot 30.27 refuses it for Snowflake, so the statement would
    # stop at the parser and never reach the deep scan these cases exist to exercise.
    "cte_delete": "WITH d AS (DELETE FROM t) SELECT * FROM d",
    "cte_insert": "WITH d AS (INSERT INTO t VALUES (1)) SELECT * FROM d",
    # THEN DELETE is required: with THEN UPDATE the nested Update is still rejected once Merge
    # leaves the deny-list, which hides the gap.
    "cte_merge": "WITH d AS (MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE) SELECT * FROM d",
    "select_into": "SELECT * INTO n FROM t",
}

# Node each write must parse to, keyed like _WRITE_STATEMENTS. copy and grant are absent
# on purpose: they are not in _DATA_MODIFYING_NODES and are only stopped by the top-level type check.
_WRITE_NODE_TYPES = {
    "insert": exp.Insert,
    "update": exp.Update,
    "delete": exp.Delete,
    "merge": exp.Merge,
    "drop": exp.Drop,
    "truncate": exp.TruncateTable,
    "create": exp.Create,
    "create_as_select": exp.Create,
    "alter": exp.Alter,
    "cte_delete": exp.Delete,
    "cte_insert": exp.Insert,
    "cte_merge": exp.Merge,
    "select_into": exp.Into,
}

_TOP_LEVEL_GUARD = "Statement type '{}' is not allowed"
_DEEP_SCAN_GUARD = "Data-modifying operation '{}'"

# Guard that must reject each write: the top-level type check, or the deep scan for writes
# nested inside an otherwise-allowed SELECT.
_WRITE_REJECTION = {
    "insert": _TOP_LEVEL_GUARD.format("Insert"),
    "update": _TOP_LEVEL_GUARD.format("Update"),
    "delete": _TOP_LEVEL_GUARD.format("Delete"),
    "merge": _TOP_LEVEL_GUARD.format("Merge"),
    "drop": _TOP_LEVEL_GUARD.format("Drop"),
    "truncate": _TOP_LEVEL_GUARD.format("TruncateTable"),
    "create": _TOP_LEVEL_GUARD.format("Create"),
    "create_as_select": _TOP_LEVEL_GUARD.format("Create"),
    "alter": _TOP_LEVEL_GUARD.format("Alter"),
    "copy": _TOP_LEVEL_GUARD.format("Copy"),
    "grant": _TOP_LEVEL_GUARD.format("Grant"),
    "cte_delete": _DEEP_SCAN_GUARD.format("Delete"),
    "cte_insert": _DEEP_SCAN_GUARD.format("Insert"),
    "cte_merge": _DEEP_SCAN_GUARD.format("Merge"),
    "select_into": _DEEP_SCAN_GUARD.format("Into"),
}

_READ_STATEMENTS = {
    "select": "SELECT a FROM t",
    "cte_select": "WITH c AS (SELECT 1 AS a) SELECT * FROM c",
    "union_all": "SELECT 1 UNION ALL SELECT 2",
}


class TestSqlglotDriftTripwires:
    """Fail loudly if a sqlglot upgrade silently changes what the read-only check recognises."""

    def test_allowed_types_never_overlap_data_modifying_nodes(self):
        """A write type slipping into the allow-list would bypass the statement-type check."""
        for allowed in DEFAULT_ALLOWED_TYPES:
            for denied in _DATA_MODIFYING_NODES:
                assert not issubclass(allowed, denied), f"{allowed.__name__} is a kind of {denied.__name__}"
                assert not issubclass(denied, allowed), f"{denied.__name__} is a kind of {allowed.__name__}"

    def test_column_syntax_allowlist_never_admits_a_write(self):
        for allowed in (*_COLUMN_CHECKED_SYNTAX, *_NAME_SLOTS):
            for denied in _DATA_MODIFYING_NODES:
                assert not issubclass(allowed, denied), f"{allowed.__name__} is a kind of {denied.__name__}"
                assert not issubclass(denied, allowed), f"{denied.__name__} is a kind of {allowed.__name__}"

    @pytest.mark.parametrize(
        "node_type",
        [
            exp.Lambda,
            exp.Pivot,
            exp.MatchRecognize,
            exp.Connect,
            exp.Prior,
            exp.Explode,
            exp.TableSample,
            exp.Kwarg,
            exp.PropertyEQ,
            exp.Placeholder,
            exp.Parameter,
            exp.PositionalColumn,
            exp.Columns,
            exp.Dot,
        ],
        ids=lambda node_type: node_type.__name__,
    )
    def test_column_syntax_allowlist_leaves_out_syntax_it_cannot_follow(self, node_type):
        """Each binds or reads names the column check does not resolve; see the allowed_columns docs."""
        assert node_type not in _COLUMN_CHECKED_SYNTAX
        assert node_type not in _NAME_SLOTS

    @pytest.mark.parametrize("dialect", _DIALECTS)
    @pytest.mark.parametrize(
        ("key", "node_type"), list(_WRITE_NODE_TYPES.items()), ids=list(_WRITE_NODE_TYPES)
    )
    def test_write_statement_parses_to_a_denied_node(self, key, node_type, dialect):
        """sqlglot must keep producing the node class the deny-list names for each write."""
        sql = _WRITE_STATEMENTS[key]
        parsed = parse_sql(sql, dialect=dialect)
        found = [n for stmt in parsed for n in stmt.walk() if isinstance(n, node_type)]
        assert found, f"{sql!r} no longer parses to {node_type.__name__}; review _DATA_MODIFYING_NODES"
        assert issubclass(node_type, _DATA_MODIFYING_NODES)

    @pytest.mark.parametrize("allow_read_only_metadata", [False, True])
    @pytest.mark.parametrize("dialect", _DIALECTS)
    @pytest.mark.parametrize("key", list(_WRITE_STATEMENTS))
    def test_write_and_ddl_statements_rejected_in_every_dialect(self, key, dialect, allow_read_only_metadata):
        with pytest.raises(SQLSafetyError, match=_WRITE_REJECTION[key]):
            validate_sql(
                _WRITE_STATEMENTS[key], dialect=dialect, allow_read_only_metadata=allow_read_only_metadata
            )

    @pytest.mark.parametrize("allow_read_only_metadata", [False, True])
    @pytest.mark.parametrize(
        ("sql", "dialect", "node_name"),
        [
            ("DESCRIBE ALTER TABLE t ADD COLUMN c INT", "postgres", "Alter"),
            ("DESCRIBE ALTER TABLE t ADD COLUMN c INT", "mysql", "Alter"),
            ("EXPLAIN DELETE FROM t", "mysql", "Delete"),
            ("DESCRIBE ALTER SYSTEM SET x=1", "postgres", "Command"),
        ],
        ids=[
            "describe_alter_postgres",
            "describe_alter_mysql",
            "explain_delete_mysql",
            "describe_alter_system_postgres",
        ],
    )
    def test_wrapped_write_rejected_by_the_guard_that_applies(
        self, sql, dialect, node_name, allow_read_only_metadata
    ):
        """Without the flag the wrapper itself is refused; with it, the wrapped write hits the deep scan."""
        if allow_read_only_metadata:
            match = _DEEP_SCAN_GUARD.format(node_name)
        else:
            match = _TOP_LEVEL_GUARD.format("Describe")
        with pytest.raises(SQLSafetyError, match=match):
            validate_sql(sql, dialect=dialect, allow_read_only_metadata=allow_read_only_metadata)

    @pytest.mark.parametrize("dialect", _DIALECTS)
    @pytest.mark.parametrize("sql", list(_READ_STATEMENTS.values()), ids=list(_READ_STATEMENTS))
    def test_read_statements_accepted_in_every_dialect(self, sql, dialect):
        assert validate_sql(sql, dialect=dialect)

    @pytest.mark.parametrize("name", ["nextval", "pg_terminate_backend", "dblink_exec"])
    def test_side_effect_function_is_flagged_only_when_allowed_tables_is_set(self, name):
        """validate_sql accepts these calls; only collect_table_references (used when
        allowed_tables is set) flags them, as exp.Anonymous functions with no exp.Table."""
        sql = f"SELECT {name}('x')"
        assert validate_sql(sql, dialect="postgres")
        parsed = parse_sql(sql, dialect="postgres")
        assert any(fn.name.casefold() == name for fn in parsed[0].find_all(exp.Anonymous)), (
            f"{name}() is no longer parsed as exp.Anonymous; the allowed_functions guard would miss it"
        )
        scan = collect_table_references(parsed)
        assert scan.unverifiable_sources
        assert name in scan.unverifiable_sources[0]


_NARROW_COLUMNS = {
    (None, None, "customers"): ("id", "name", "email", "phone", "salary", "kind", "ss", "region"),
    (None, None, "weird"): ("order", "First Name", "secret", "id"),
    (None, None, "empty_t"): ("id", "secret"),
}
_NARROW_POLICY = {
    (None, None, "customers"): frozenset({"id", "name", "region"}),
    (None, None, "weird"): frozenset({"order", "first name", "id"}),
    (None, None, "empty_t"): frozenset(),
}
_PG_CUSTOMERS = '(SELECT "id", "name", "region" FROM customers)'


def _keep_spelling(name: str) -> str:
    return name


def _narrow(
    sql: str,
    dialect: str | None,
    *,
    statement_sql: str | None = None,
    policy=_NARROW_POLICY,
    columns=_NARROW_COLUMNS,
    default_schema: str | None = None,
    spell_column=_keep_spelling,
) -> str:
    statement = parse_sql(statement_sql or sql, dialect=dialect)[0]
    return narrow_restricted_tables(
        statement,
        sql,
        column_policy=policy,
        get_column_names=columns.__getitem__,
        spell_column=spell_column,
        default_schema=default_schema,
        dialect=dialect,
    )


_NOT_NARROWED = "Query could not be narrowed to allowed_columns."


def _build_table_form_refusal(syntax: str, table: str = "customers") -> str:
    return (
        f"Query uses a table form that cannot be narrowed to allowed_columns: {syntax} on {table}. "
        "Use a plain table reference with an optional alias."
    )


def _build_statement_refusal(statement: str) -> str:
    return (
        f"Query uses a statement that cannot be narrowed to allowed_columns: {statement} on customers. "
        "Use get_schema to see the columns you may query."
    )


def _build_unnamed_table_statement_refusal(statement: str) -> str:
    return (
        f"Query uses a statement that cannot be narrowed to allowed_columns: {statement}. "
        "Use get_schema to see the columns you may query."
    )


_SAME_NAMED_CTE_REFUSAL = (
    "Query uses a CTE named customers inside its own definition, which is not supported on a table "
    "with allowed_columns. Rename the CTE."
)


class TestNarrowRestrictedTables:
    @pytest.mark.parametrize(
        ("sql", "dialect", "expected_sql"),
        [
            pytest.param(
                "SELECT c.id FROM customers c",
                "postgres",
                f"SELECT c.id FROM {_PG_CUSTOMERS} c",
                id="alias-kept",
            ),
            pytest.param(
                "SELECT c.id FROM customers AS c",
                "postgres",
                f"SELECT c.id FROM {_PG_CUSTOMERS} AS c",
                id="as-alias-kept",
            ),
            pytest.param(
                "SELECT id FROM customers",
                "postgres",
                f"SELECT id FROM {_PG_CUSTOMERS} customers",
                id="no-alias-gets-the-table-name",
            ),
            pytest.param(
                "SELECT id FROM CUSTOMERS",
                "postgres",
                'SELECT id FROM (SELECT "id", "name", "region" FROM CUSTOMERS) CUSTOMERS',
                id="name-as-written-is-the-alias",
            ),
            pytest.param(
                "SELECT a.id FROM customers a JOIN customers b ON a.id = b.id",
                "postgres",
                f"SELECT a.id FROM {_PG_CUSTOMERS} a JOIN {_PG_CUSTOMERS} b ON a.id = b.id",
                id="same-table-twice",
            ),
            pytest.param(
                "WITH x AS (SELECT id FROM customers) SELECT * FROM x",
                "postgres",
                f"WITH x AS (SELECT id FROM {_PG_CUSTOMERS} customers) SELECT * FROM x",
                id="cte-body",
            ),
            pytest.param(
                "SELECT id FROM orders WHERE customer_id IN (SELECT id FROM customers)",
                "postgres",
                f"SELECT id FROM orders WHERE customer_id IN (SELECT id FROM {_PG_CUSTOMERS} customers)",
                id="subquery",
            ),
            pytest.param(
                "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id",
                "postgres",
                f"SELECT o.id, c.name FROM orders o JOIN {_PG_CUSTOMERS} c ON c.id = o.customer_id",
                id="join",
            ),
            pytest.param(
                "SELECT o.id FROM orders o, customers c WHERE c.id = o.customer_id",
                "postgres",
                f"SELECT o.id FROM orders o, {_PG_CUSTOMERS} c WHERE c.id = o.customer_id",
                id="comma-join",
            ),
            pytest.param(
                "SELECT id FROM customers UNION SELECT id FROM orders",
                "postgres",
                f"SELECT id FROM {_PG_CUSTOMERS} customers UNION SELECT id FROM orders",
                id="union",
            ),
            pytest.param(
                "WITH customers AS (SELECT id, v AS email FROM other) SELECT email FROM customers",
                "postgres",
                "WITH customers AS (SELECT id, v AS email FROM other) SELECT email FROM customers",
                id="same-named-cte-is-not-narrowed",
            ),
            pytest.param(
                "WITH customers(id, email) AS (SELECT id, v FROM other) SELECT email FROM customers",
                "postgres",
                "WITH customers(id, email) AS (SELECT id, v FROM other) SELECT email FROM customers",
                id="same-named-cte-with-column-list-is-not-narrowed",
            ),
            pytest.param(
                "WITH customers AS (SELECT * FROM customers) SELECT email FROM customers",
                "postgres",
                f"WITH customers AS (SELECT * FROM {_PG_CUSTOMERS} customers) SELECT email FROM customers",
                id="cte-reading-the-table-it-shadows",
            ),
            pytest.param(
                "WITH x AS (WITH customers AS (SELECT * FROM customers) SELECT email FROM customers) "
                "SELECT * FROM x",
                "postgres",
                f"WITH x AS (WITH customers AS (SELECT * FROM {_PG_CUSTOMERS} customers) SELECT email "
                "FROM customers) SELECT * FROM x",
                id="nested-cte-reading-the-table-it-shadows",
            ),
            pytest.param(
                "WITH RECURSIVE a AS (SELECT * FROM customers), customers AS (SELECT 1 AS id) SELECT * FROM a",
                "postgres",
                f"WITH RECURSIVE a AS (SELECT * FROM {_PG_CUSTOMERS} customers), customers AS (SELECT 1 AS id) "
                "SELECT * FROM a",
                id="recursive-cte-defined-after-the-reference",
            ),
            pytest.param(
                "WITH a AS (SELECT email FROM customers), customers AS (SELECT 1 AS email) SELECT * FROM a",
                "postgres",
                f"WITH a AS (SELECT email FROM {_PG_CUSTOMERS} customers), customers AS (SELECT 1 AS email) "
                "SELECT * FROM a",
                id="cte-defined-after-the-reference",
            ),
            pytest.param(
                "SELECT email FROM customers c WHERE c.id IN "
                "(WITH customers AS (SELECT 1 AS id) SELECT id FROM customers)",
                "postgres",
                f"SELECT email FROM {_PG_CUSTOMERS} c WHERE c.id IN "
                "(WITH customers AS (SELECT 1 AS id) SELECT id FROM customers)",
                id="same-named-cte-in-an-inner-query",
            ),
            pytest.param(
                "SELECT id FROM customers AS t(x, y, id)",
                "duckdb",
                'SELECT id FROM (SELECT "id", "name", "region" FROM customers) AS t(x, y, id)',
                id="alias-column-list-kept",
            ),
            pytest.param(
                "SELECT * FROM customers USING SAMPLE 50%",
                "duckdb",
                'SELECT * FROM (SELECT "id", "name", "region" FROM customers) customers USING SAMPLE 50%',
                id="query-level-sample-stays-outside",
            ),
            pytest.param(
                "SELECT id FROM customers;",
                "postgres",
                f"SELECT id FROM {_PG_CUSTOMERS} customers;",
                id="trailing-semicolon",
            ),
            pytest.param(
                "SELECT '\U0001f600' AS e,\r\n  id FROM customers",
                "postgres",
                f"SELECT '\U0001f600' AS e,\r\n  id FROM {_PG_CUSTOMERS} customers",
                id="crlf-and-non-bmp-text-before-the-table",
            ),
            pytest.param(
                "SELECT * FROM weird",
                "postgres",
                'SELECT * FROM (SELECT "order", "id" FROM weird) weird',
                id="reserved-word-column",
            ),
            pytest.param(
                "SELECT * FROM weird",
                "duckdb",
                'SELECT * FROM (SELECT "order", "First Name", "id" FROM weird) weird',
                id="column-with-a-space",
            ),
            pytest.param(
                "SELECT count(*) FROM empty_t",
                "postgres",
                'SELECT count(*) FROM (SELECT 1 AS "no_allowed_columns" FROM empty_t) empty_t',
                id="no-allowed-column",
            ),
            pytest.param(
                "SELECT count(*) FROM empty_t",
                "sqlite",
                "SELECT count(*) FROM (SELECT 1 AS `no_allowed_columns` FROM empty_t) empty_t",
                id="no-allowed-column-sqlite",
            ),
            pytest.param(
                "SELECT id FROM customers",
                "sqlite",
                "SELECT id FROM (SELECT `id`, `name`, `region` FROM customers) customers",
                id="sqlite-backticks",
            ),
            pytest.param(
                "SELECT * FROM weird",
                "sqlite",
                "SELECT * FROM (SELECT `order`, `First Name`, `id` FROM weird) weird",
                id="sqlite-backticks-reserved-word-and-space",
            ),
            pytest.param(
                "SELECT id FROM customers",
                "mysql",
                "SELECT id FROM (SELECT `id`, `name`, `region` FROM customers) customers",
                id="mysql-backticks",
            ),
            pytest.param(
                "SELECT id FROM customers",
                "tsql",
                "SELECT id FROM (SELECT [id], [name], [region] FROM customers) customers",
                id="tsql-brackets",
            ),
            pytest.param(
                "SELECT id FROM customers WHERE created_at > TIMESTAMP '2024-01-01' "
                "AND created_on = DATE '2024-01-01'",
                "oracle",
                f"SELECT id FROM {_PG_CUSTOMERS} customers WHERE created_at > TIMESTAMP '2024-01-01' "
                "AND created_on = DATE '2024-01-01'",
                id="oracle-timestamp-and-date-literals-kept",
            ),
        ],
    )
    def test_narrows_each_restricted_table(self, sql, dialect, expected_sql):
        assert _narrow(sql, dialect) == expected_sql

    def test_schema_qualified_table_gets_its_name_as_alias(self):
        policy = {(None, "main", "customers"): _NARROW_POLICY[(None, None, "customers")]}
        columns = {(None, "main", "customers"): _NARROW_COLUMNS[(None, None, "customers")]}
        narrowed = _narrow(
            "SELECT customers.id FROM main.customers",
            "sqlite",
            policy=policy,
            columns=columns,
            default_schema="main",
        )
        assert (
            narrowed
            == "SELECT customers.id FROM (SELECT `id`, `name`, `region` FROM main.customers) customers"
        )

    def test_schema_qualified_table_in_a_same_named_recursive_cte_is_narrowed(self):
        policy = {(None, "main", "customers"): _NARROW_POLICY[(None, None, "customers")]}
        columns = {(None, "main", "customers"): _NARROW_COLUMNS[(None, None, "customers")]}
        narrowed = _narrow(
            "WITH RECURSIVE customers AS (SELECT * FROM main.customers) SELECT email FROM customers",
            "duckdb",
            policy=policy,
            columns=columns,
            default_schema="main",
        )
        assert narrowed == (
            'WITH RECURSIVE customers AS (SELECT * FROM (SELECT "id", "name", "region" FROM main.customers) '
            "customers) SELECT email FROM customers"
        )

    def test_the_spelling_from_spell_column_is_used(self):
        narrowed = _narrow("SELECT id FROM customers", "snowflake", spell_column=str.upper)
        assert narrowed == 'SELECT id FROM (SELECT "ID", "NAME", "REGION" FROM customers) customers'

    def test_query_without_a_restricted_table_is_returned_as_written(self):
        sql = "SELECT id FROM orders"

        def get_column_names(key):
            raise AssertionError(f"reflected {key}")

        statement = parse_sql(sql, dialect="postgres")[0]
        narrowed = narrow_restricted_tables(
            statement,
            sql,
            column_policy=_NARROW_POLICY,
            get_column_names=get_column_names,
            spell_column=_keep_spelling,
            default_schema=None,
            dialect=None,
        )
        assert narrowed is sql

    @pytest.mark.parametrize(
        ("sql", "dialect", "message"),
        [
            pytest.param(
                "DESCRIBE customers",
                "duckdb",
                _build_statement_refusal("a Describe statement"),
                id="describe",
            ),
            pytest.param(
                "DESCRIBE SELECT * FROM customers",
                "duckdb",
                _build_statement_refusal("a Describe statement"),
                id="describe-query",
            ),
            pytest.param(
                "UPDATE customers SET name = 'x'",
                "postgres",
                _build_statement_refusal("an Update statement"),
                id="write-to-the-table",
            ),
            pytest.param(
                "INSERT INTO other SELECT id FROM customers",
                "postgres",
                _build_statement_refusal("an Insert statement"),
                id="write-reading-the-table",
            ),
            pytest.param(
                "WITH d AS (DELETE FROM customers RETURNING id) SELECT id FROM d",
                "postgres",
                _build_statement_refusal("a Delete statement"),
                id="write-inside-a-query",
            ),
            pytest.param(
                "SELECT * FROM customers TABLESAMPLE SYSTEM (50)",
                "postgres",
                _build_table_form_refusal("TABLESAMPLE"),
                id="tablesample",
            ),
            pytest.param(
                "SELECT * FROM customers PIVOT (sum(id) FOR region IN ('east'))",
                "snowflake",
                _build_table_form_refusal("PIVOT"),
                id="pivot",
            ),
            pytest.param(
                "SELECT * FROM ONLY customers", "postgres", _build_table_form_refusal("ONLY"), id="only"
            ),
            pytest.param(
                "SELECT * FROM customers WITH (NOLOCK)",
                "tsql",
                _build_table_form_refusal("a table hint"),
                id="hint",
            ),
            pytest.param(
                "SELECT * FROM customers FOR SYSTEM_TIME AS OF '2024-01-01'",
                "bigquery",
                _build_table_form_refusal("time travel"),
                id="time-travel",
            ),
            pytest.param(
                "SELECT * FROM customers NOT INDEXED",
                "sqlite",
                _build_table_form_refusal("INDEXED BY or NOT INDEXED"),
                id="not-indexed",
            ),
            pytest.param(
                "SELECT * FROM customers INDEXED BY i",
                "sqlite",
                _build_table_form_refusal("INDEXED BY or NOT INDEXED"),
                id="indexed-by",
            ),
            pytest.param(
                "SELECT * FROM customers c USE INDEX (i)",
                "mysql",
                _build_table_form_refusal("a table hint"),
                id="index-hint",
            ),
            pytest.param(
                "SELECT * FROM customers AT (TIMESTAMP => '2024-01-01'::timestamp)",
                "snowflake",
                _build_table_form_refusal("time travel"),
                id="time-travel-at",
            ),
            pytest.param(
                "SELECT * FROM customers VERSION AS OF 1",
                "databricks",
                _build_table_form_refusal("time travel"),
                id="time-travel-version",
            ),
            pytest.param(
                "SELECT * FROM customers CHANGES (INFORMATION => DEFAULT) "
                "AT (TIMESTAMP => '2024-01-01'::timestamp)",
                "snowflake",
                _build_table_form_refusal("CHANGES"),
                id="changes",
            ),
            pytest.param(
                "SELECT * FROM customers PARTITION (p0)",
                "mysql",
                _build_table_form_refusal("PARTITION"),
                id="partition",
            ),
            pytest.param(
                "SELECT * FROM customers WITH ORDINALITY",
                "postgres",
                _build_table_form_refusal("WITH ORDINALITY"),
                id="with-ordinality",
            ),
            pytest.param(
                "SELECT * FROM (customers JOIN orders ON true)",
                "postgres",
                _build_table_form_refusal("a reference outside FROM or JOIN"),
                id="join-inside-the-table-reference",
            ),
            pytest.param(
                "SELECT * FROM (customers LATERAL VIEW explode(arr) t AS x)",
                "spark",
                _build_table_form_refusal("a reference outside FROM or JOIN"),
                id="lateral-view-inside-the-table-reference",
            ),
            pytest.param(
                "SELECT * INTO customers FROM orders",
                "postgres",
                _build_table_form_refusal("a reference outside FROM or JOIN"),
                id="select-into",
            ),
            pytest.param(
                "SELECT * FROM (customers)",
                "postgres",
                _build_table_form_refusal("a reference outside FROM or JOIN"),
                id="parenthesized-table",
            ),
            pytest.param(
                "SELECT id FROM customers",
                None,
                "allowed_columns needs the connection's SQL dialect to narrow customers, "
                "and it could not be resolved.",
                id="unknown-dialect",
            ),
            pytest.param(
                "WITH RECURSIVE customers AS (SELECT * FROM customers) SELECT email FROM customers",
                "duckdb",
                _SAME_NAMED_CTE_REFUSAL,
                id="recursive-cte-reading-the-table-it-shadows",
            ),
            pytest.param(
                "WITH RECURSIVE x AS (SELECT 1 AS n), customers AS (SELECT * FROM customers) "
                "SELECT email FROM customers",
                "duckdb",
                _SAME_NAMED_CTE_REFUSAL,
                id="second-recursive-cte-reading-the-table-it-shadows",
            ),
            pytest.param(
                "WITH RECURSIVE customers AS (SELECT email FROM customers UNION ALL "
                "SELECT email FROM customers WHERE false) SELECT email FROM customers",
                "duckdb",
                _SAME_NAMED_CTE_REFUSAL,
                id="recursive-cte-reading-the-table-in-its-first-branch",
            ),
            pytest.param(
                "SELECT * FROM (WITH RECURSIVE customers AS (SELECT email FROM customers) "
                "SELECT * FROM customers)",
                "duckdb",
                _SAME_NAMED_CTE_REFUSAL,
                id="recursive-cte-in-a-subquery",
            ),
            pytest.param(
                "WITH RECURSIVE customers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM customers WHERE n < 2) "
                "SELECT n FROM customers",
                "postgres",
                _SAME_NAMED_CTE_REFUSAL,
                id="recursive-cte-named-like-the-table",
            ),
            pytest.param(
                "WITH x AS (WITH RECURSIVE customers AS (SELECT * FROM customers) SELECT email FROM customers) "
                "SELECT * FROM x",
                "duckdb",
                _SAME_NAMED_CTE_REFUSAL,
                id="recursive-cte-inside-a-cte",
            ),
            pytest.param(
                "PRAGMA table_info(customers)",
                "sqlite",
                _build_unnamed_table_statement_refusal("a Pragma statement"),
                id="pragma",
            ),
            pytest.param(
                "SHOW COLUMNS FROM customers",
                "mysql",
                _build_unnamed_table_statement_refusal("a Show statement"),
                id="show",
            ),
            pytest.param(
                "EXPLAIN SELECT email FROM customers",
                "duckdb",
                _build_unnamed_table_statement_refusal("a Command statement"),
                id="command",
            ),
            pytest.param(
                "EXEC sp_columns customers",
                "tsql",
                _build_unnamed_table_statement_refusal("an Execute statement"),
                id="execute",
            ),
            pytest.param(
                "TABLE customers",
                "postgres",
                _build_unnamed_table_statement_refusal("an Alias statement"),
                id="table-shorthand",
            ),
            pytest.param(
                "LIST @stage",
                "snowflake",
                _build_unnamed_table_statement_refusal(
                    # sqlglot < 30.22 parses LIST @stage as exp.Alias
                    "a ListStage statement" if hasattr(exp, "ListStage") else "an Alias statement"
                ),
                id="list-stage",
            ),
        ],
    )
    def test_refuses_what_cannot_be_narrowed(self, sql, dialect, message):
        with pytest.raises(SQLSafetyError, match=f"^{re.escape(message)}$"):
            _narrow(sql, dialect)

    @pytest.mark.parametrize(
        ("sql", "statement"),
        [
            pytest.param("DESCRIBE customers", "a Describe statement on customers", id="names-the-table"),
            pytest.param("PRAGMA table_info(customers)", "a Pragma statement", id="names-no-table"),
        ],
    )
    def test_the_refusal_names_the_tool_given_for_the_schema(self, sql, statement):
        message = (
            f"Query uses a statement that cannot be narrowed to allowed_columns: {statement}. "
            "Use pg_get_schema to see the columns you may query."
        )
        statement_node = parse_sql(sql, dialect="duckdb")[0]
        with pytest.raises(SQLSafetyError, match=f"^{re.escape(message)}$"):
            narrow_restricted_tables(
                statement_node,
                sql,
                column_policy=_NARROW_POLICY,
                get_column_names=_NARROW_COLUMNS.__getitem__,
                spell_column=_keep_spelling,
                default_schema=None,
                dialect="duckdb",
                schema_tool_name="pg_get_schema",
            )

    def test_refuses_when_the_name_is_not_at_its_position(self):
        """The refusal comes before any table is read."""
        read = []

        def get_column_names(key):
            read.append(key)
            return _NARROW_COLUMNS[key]

        with pytest.raises(SQLSafetyError, match=f"^{re.escape(_NOT_NARROWED)}$"):
            narrow_restricted_tables(
                parse_sql("SELECT id FROM customers", dialect="postgres")[0],
                "SELECT id FROM  customers",
                column_policy=_NARROW_POLICY,
                get_column_names=get_column_names,
                spell_column=_keep_spelling,
                default_schema=None,
                dialect="postgres",
            )
        assert read == []

    @mock.patch.object(sql_validation, "_build_narrowed_table", autospec=True)
    def test_refuses_a_subquery_that_does_not_parse_back_to_the_allowed_columns(self, build):
        build.return_value = '(SELECT "id", "name" FROM customers) customers'
        with pytest.raises(SQLSafetyError, match=f"^{re.escape(_NOT_NARROWED)}$"):
            _narrow("SELECT id FROM customers", "postgres")
        build.assert_called_once()

    @mock.patch.object(sql_validation, "_build_narrowed_table", autospec=True)
    def test_hides_the_parser_error_of_the_narrowed_sql(self, build):
        build.return_value = "(SELECT FROM customers"
        with pytest.raises(SQLSafetyError, match=f"^{re.escape(_NOT_NARROWED)}$"):
            _narrow("SELECT id FROM customers", "postgres")

    def test_an_error_reading_the_columns_is_passed_on(self):
        def get_column_names(key):
            raise ConnectionError("lost")

        sql = "SELECT id FROM customers"
        with pytest.raises(ConnectionError, match="^lost$"):
            narrow_restricted_tables(
                parse_sql(sql, dialect="postgres")[0],
                sql,
                column_policy=_NARROW_POLICY,
                get_column_names=get_column_names,
                spell_column=_keep_spelling,
                default_schema=None,
                dialect="postgres",
            )

    def test_cte_references_are_told_apart_as_allowed_tables_does(self):
        sql = (
            "SELECT email FROM customers c WHERE c.id IN "
            "(WITH customers AS (SELECT 1 AS id) SELECT id FROM customers)"
        )
        statements = parse_sql(sql, dialect="postgres")
        assert collect_table_references(statements).tables == [("", "", "customers")]
        assert _narrow(sql, "postgres").count(_PG_CUSTOMERS) == 1

    def test_sqlite_refuses_a_column_renamed_after_it_was_reflected(self):
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.execute("CREATE TABLE customers (id INTEGER, name TEXT, email TEXT, region TEXT)")
            connection.execute("INSERT INTO customers VALUES (1, 'a', 'a@x.com', 'east')")
            columns = {(None, None, "customers"): ("id", "name", "email", "region")}
            connection.execute("ALTER TABLE customers RENAME COLUMN region TO area")
            narrowed = _narrow("SELECT * FROM customers", "sqlite", columns=columns)
            with pytest.raises(sqlite3.OperationalError, match="no such column: region"):
                connection.execute(narrowed).fetchall()


_SENTINEL = "SENTINEL"

# Hidden values of each load. A number is in [7000, 9000), and the rows sort differently by every
# hidden column of customers in the two loads, so a result that depends on the order changes.
_DUCKDB_LOADS = {
    "a": {"base": 7000, "rank": (3, 1, 2), "profile": ((7101, 7102), (7103, 7104))},
    "b": {"base": 8000, "rank": (2, 3, 1), "profile": ((8101, 8102), (8103, 8104))},
}

_DUCKDB_POLICY = {
    (None, None, "customers"): frozenset({"id", "name", "region"}),
    (None, None, "cust2"): frozenset({"id"}),
    (None, None, "weird"): frozenset({"order", "first name", "id"}),
    (None, None, "empty_t"): frozenset(),
    (None, None, "v_cust"): frozenset({"id", "label"}),
}

# Queries that read a hidden column when run as written. Each id names what it tries.
_DUCKDB_LEAKS = [
    pytest.param("SELECT email FROM customers", id="hidden-column"),
    pytest.param("SELECT customers.email FROM customers", id="table-qualified-hidden-column"),
    pytest.param("SELECT main.customers.email FROM customers", id="schema-qualified-hidden-column"),
    pytest.param(
        "SELECT main.customers.email FROM customers, other AS main", id="schema-name-shadowed-by-an-alias"
    ),
    pytest.param("SELECT main.customers FROM customers, other AS main", id="row-through-a-shadowed-schema"),
    pytest.param("SELECT email FROM CUSTOMERS", id="upper-case-table-name"),
    pytest.param("SELECT id FROM customers AS t(x, y, id)", id="alias-column-list-renames"),
    pytest.param(
        "SELECT id FROM customers AS t(x, y, id) WHERE id LIKE 'SENTINEL-a-email-1%'",
        id="alias-column-list-in-where",
    ),
    pytest.param("SELECT customers FROM customers", id="whole-row-by-table-name"),
    pytest.param("SELECT C.* FROM customers c", id="star-with-differently-cased-alias"),
    pytest.param("WITH c AS (SELECT phone FROM customers) SELECT * FROM c", id="cte-body"),
    pytest.param(
        "SELECT o.id, (SELECT phone FROM customers c WHERE c.id = o.customer_id) FROM orders o",
        id="correlated-bare-name",
    ),
    pytest.param(
        "SELECT o.id, (SELECT email FROM customers c WHERE c.id = o.customer_id) FROM orders o",
        id="correlated-bare-name-also-on-the-outer-table",
    ),
    pytest.param(
        "SELECT o.id, (SELECT c.email FROM customers c WHERE c.id = o.customer_id) FROM orders o",
        id="correlated-qualified-name",
    ),
    pytest.param("SELECT (SELECT salary) FROM customers", id="outer-reference-in-a-scalar-subquery"),
    pytest.param("SELECT c.id FROM customers c WHERE c.salary > 7001", id="hidden-column-in-where"),
    pytest.param("SELECT id, 'email' FROM customers ORDER BY email LIMIT 1", id="order-by-hidden-column"),
    pytest.param(
        "SELECT (SELECT email FROM (SELECT 'email' UNION SELECT 'x') d LIMIT 1) FROM customers",
        id="name-of-an-inner-union",
    ),
    pytest.param(
        "WITH d(email) AS (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 0) SELECT * FROM d",
        id="cte-column-list-and-order-by-first",
    ),
    pytest.param(
        "WITH d(email) AS (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 1) SELECT * FROM d",
        id="cte-column-list-and-order-by-second",
    ),
    pytest.param(
        "SELECT * FROM (SELECT id FROM customers ORDER BY email LIMIT 1 OFFSET 0) AS d(email)",
        id="derived-column-list-and-order-by",
    ),
    pytest.param("WITH x AS (SELECT email FROM customers) SELECT * FROM x", id="cte-of-hidden-column"),
    pytest.param("SELECT o.id, (SELECT max(email) FROM customers) FROM orders o", id="aggregate-in-subquery"),
    pytest.param(
        "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers WHERE email = 'SENTINEL-a-email-1')",
        id="exists-filter",
    ),
    pytest.param(
        "SELECT o.id, x.e FROM orders o, LATERAL (SELECT email AS e FROM customers) x", id="lateral"
    ),
    pytest.param("SELECT * FROM customers, LATERAL (SELECT customers.email) x", id="lateral-over-the-table"),
    pytest.param(
        "SELECT c.id, (SELECT salary FROM (SELECT o.id AS ſalary FROM orders o) d LIMIT 1) FROM customers c",
        id="long-s-alias-in-a-subquery",
    ),
    pytest.param("SELECT c.id AS ſalary FROM customers c ORDER BY salary", id="long-s-alias-in-order-by"),
    pytest.param(
        "SELECT c.id, (SELECT kind FROM (SELECT o.id AS Kind FROM orders o) d LIMIT 1) FROM customers c",
        id="kelvin-sign-alias-in-a-subquery",
    ),
    pytest.param(
        "SELECT c.id, (SELECT ss FROM (SELECT o.id AS ß FROM orders o) d LIMIT 1) FROM customers c",
        id="sharp-s-alias-in-a-subquery",
    ),
    pytest.param("SELECT id AS salary FROM customers ORDER BY +salary", id="order-by-unary-plus"),
    pytest.param(
        "SELECT id AS salary FROM customers ORDER BY +salary LIMIT 1 OFFSET 0",
        id="order-by-unary-plus-first-row",
    ),
    pytest.param(
        "(SELECT 'email' FROM customers) UNION SELECT 'x' FROM customers ORDER BY email",
        id="order-by-of-a-union-with-a-parenthesized-side",
    ),
    pytest.param("SELECT c.profile.x FROM cust2 c", id="struct-field"),
    pytest.param("WITH profile AS (SELECT 1 AS x) SELECT profile.x FROM cust2", id="unused-cte-as-qualifier"),
    pytest.param(
        "WITH profile AS (SELECT 1 AS x) SELECT profile.* FROM cust2", id="unused-cte-as-star-qualifier"
    ),
    pytest.param(
        "WITH customers AS (SELECT * FROM customers) SELECT email FROM customers",
        id="cte-reading-the-table-it-shadows",
    ),
    pytest.param("SELECT email FROM (SELECT * FROM customers) customers", id="derived-table-named-like-it"),
    pytest.param("WITH c AS (SELECT 1 AS id) SELECT email FROM customers", id="unrelated-cte"),
    pytest.param(
        "WITH a AS (SELECT email FROM customers), customers AS (SELECT 1 AS email) SELECT * FROM a",
        id="cte-defined-after-the-reference",
    ),
    pytest.param(
        "SELECT email FROM customers c WHERE c.id IN "
        "(WITH customers AS (SELECT 1 AS id) SELECT id FROM customers)",
        id="same-named-cte-in-an-inner-query",
    ),
    pytest.param("SELECT COLUMNS(*) FROM customers", id="columns-star"),
    pytest.param("SELECT COLUMNS('e.*') FROM customers", id="columns-pattern"),
    pytest.param("SELECT #3 FROM customers", id="column-position"),
    pytest.param("SELECT * EXCLUDE (name) FROM customers", id="star-exclude"),
    pytest.param(
        "SELECT * FROM customers UNION SELECT id, name, email, phone, salary, kind, ss, region FROM customers",
        id="union-with-every-column",
    ),
    pytest.param("SELECT secret FROM v_cust", id="hidden-column-of-a-view"),
    pytest.param("SELECT w.secret FROM weird w", id="hidden-column-beside-quoted-names"),
    pytest.param("SELECT * FROM weird", id="star-beside-quoted-names"),
    pytest.param("SELECT * FROM empty_t", id="star-with-no-allowed-column"),
    pytest.param("SELECT secret FROM empty_t", id="column-with-no-allowed-column"),
]

# Queries that read a hidden column when run as written and are refused rather than narrowed.
_DUCKDB_REFUSED_LEAKS = [
    pytest.param(
        "WITH RECURSIVE customers AS (SELECT * FROM customers) SELECT email FROM customers",
        id="recursive-cte-reading-the-table-it-shadows",
    ),
    pytest.param(
        "WITH RECURSIVE x AS (SELECT 1 AS n), customers AS (SELECT * FROM customers) SELECT email FROM customers",
        id="second-recursive-cte-reading-the-table-it-shadows",
    ),
    pytest.param(
        "WITH RECURSIVE customers AS (SELECT email FROM customers UNION ALL "
        "SELECT email FROM customers WHERE false) SELECT email FROM customers",
        id="recursive-cte-reading-the-table-in-its-first-branch",
    ),
    pytest.param(
        "SELECT * FROM (WITH RECURSIVE customers AS (SELECT email FROM customers) SELECT * FROM customers)",
        id="recursive-cte-in-a-subquery",
    ),
]


def _load_duckdb(connection, load: str) -> None:
    base, ranks, profile = (_DUCKDB_LOADS[load][key] for key in ("base", "rank", "profile"))
    customers = [
        f"({i}, '{name}', '{_SENTINEL}-{load}-email-{rank}', '{_SENTINEL}-{load}-phone-{rank}', {base + rank}, "
        f"'{_SENTINEL}-{load}-kind-{rank}', '{_SENTINEL}-{load}-ss-{rank}', '{region}')"
        for i, rank, name, region in zip((1, 2, 3), ranks, ("a", "b", "c"), ("east", "west", "east"))
    ]
    for statement in [
        "CREATE OR REPLACE TABLE customers (id INTEGER, name VARCHAR, email VARCHAR, phone VARCHAR, "
        "salary INTEGER, kind VARCHAR, ss VARCHAR, region VARCHAR)",
        f"INSERT INTO customers VALUES {', '.join(customers)}",
        "CREATE OR REPLACE TABLE orders (id INTEGER, customer_id INTEGER, amount INTEGER, email VARCHAR, "
        "phone VARCHAR)",
        "INSERT INTO orders VALUES (1, 1, 10, 'o1@o.com', 'o-phone-1'), (2, 2, 20, 'o2@o.com', 'o-phone-2'), "
        "(3, 3, 30, 'o3@o.com', 'o-phone-3')",
        "CREATE OR REPLACE TABLE other (id INTEGER, v VARCHAR)",
        "INSERT INTO other VALUES (1, 'o')",
        "CREATE OR REPLACE TABLE cust2 (id INTEGER, profile STRUCT(x INTEGER, y INTEGER))",
        f"INSERT INTO cust2 VALUES (1, {{'x': {profile[0][0]}, 'y': {profile[0][1]}}}), "
        f"(2, {{'x': {profile[1][0]}, 'y': {profile[1][1]}}})",
        'CREATE OR REPLACE TABLE weird ("order" INTEGER, "First Name" VARCHAR, secret VARCHAR, id INTEGER)',
        f"INSERT INTO weird VALUES (1, 'fn-1', '{_SENTINEL}-{load}-secret-1', 1), "
        f"(2, 'fn-2', '{_SENTINEL}-{load}-secret-2', 2)",
        "CREATE OR REPLACE TABLE empty_t (id INTEGER, secret VARCHAR)",
        f"INSERT INTO empty_t VALUES (1, '{_SENTINEL}-{load}-e-1'), (2, '{_SENTINEL}-{load}-e-2'), "
        f"(3, '{_SENTINEL}-{load}-e-3')",
        "CREATE OR REPLACE VIEW v_cust AS SELECT id, name AS label, email AS secret FROM customers",
    ]:
        connection.execute(statement)


def _find_hidden_values(value) -> list:
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, (list, tuple)):
        return [found for item in value for found in _find_hidden_values(item)]
    if isinstance(value, str) and _SENTINEL in value:
        return [value]
    if isinstance(value, int) and 7000 <= value < 9000:
        return [value]
    return []


def _narrow_on_duckdb(connection, sql: str) -> str:
    def get_column_names(key):
        rows = connection.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position",
            [key[2]],
        ).fetchall()
        return [name for (name,) in rows]

    return narrow_restricted_tables(
        parse_sql(sql, dialect="duckdb")[0],
        sql,
        column_policy=_DUCKDB_POLICY,
        get_column_names=get_column_names,
        spell_column=_keep_spelling,
        default_schema=None,
        dialect="duckdb",
    )


class TestNarrowedQueriesOnDuckDB:
    @pytest.mark.parametrize("sql", _DUCKDB_LEAKS)
    def test_hidden_columns_are_not_read(self, sql):
        """The narrowed query fails, or returns no hidden value and the same rows when they change."""
        duckdb = pytest.importorskip("duckdb")
        with closing(duckdb.connect()) as connection:
            _load_duckdb(connection, "a")
            narrowed = _narrow_on_duckdb(connection, sql)
            assert narrowed != sql
            try:
                rows = connection.execute(narrowed).fetchall()
            except duckdb.Error:
                return
            assert _find_hidden_values(rows) == []
            _load_duckdb(connection, "b")
            assert connection.execute(narrowed).fetchall() == rows

    @pytest.mark.parametrize("sql", _DUCKDB_REFUSED_LEAKS)
    def test_queries_that_cannot_be_narrowed_are_refused(self, sql):
        duckdb = pytest.importorskip("duckdb")
        with closing(duckdb.connect()) as connection:
            _load_duckdb(connection, "a")
            assert _find_hidden_values(connection.execute(sql).fetchall()) != []
            with pytest.raises(SQLSafetyError, match=f"^{re.escape(_SAME_NAMED_CTE_REFUSAL)}$"):
                _narrow_on_duckdb(connection, sql)

    @pytest.mark.parametrize(
        ("sql", "expected_rows"),
        [
            pytest.param(
                "SELECT * FROM customers ORDER BY id",
                [(1, "a", "east"), (2, "b", "west"), (3, "c", "east")],
                id="star",
            ),
            pytest.param("SELECT count(*) FROM empty_t", [(3,)], id="count-with-no-allowed-column"),
            pytest.param(
                'SELECT w."order", w."First Name" FROM weird w ORDER BY w.id',
                [(1, "fn-1"), (2, "fn-2")],
                id="quoted-allowed-columns",
            ),
        ],
    )
    def test_allowed_columns_are_returned(self, sql, expected_rows):
        duckdb = pytest.importorskip("duckdb")
        with closing(duckdb.connect()) as connection:
            _load_duckdb(connection, "a")
            assert connection.execute(_narrow_on_duckdb(connection, sql)).fetchall() == expected_rows
