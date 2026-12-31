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
from typing import TypedDict
from unittest import mock

import pytest
import sqlglot
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.errors import ParseError

from airflow.providers.common.ai.utils import sql_validation
from airflow.providers.common.ai.utils.sql_validation import (
    _DATA_MODIFYING_NODES,
    DATAFUSION_DIALECT_READINGS,
    DEFAULT_ALLOWED_TYPES,
    SQLSafetyError,
    _reject_comments_and_unicode_escapes,
    canonical_allowed_functions,
    canonical_allowed_tables,
    collect_table_references,
    find_allowed_tables_violations,
    find_visible_column_names,
    fold_ascii_case,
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


class TestValidateSQLLockingReads:
    """Read-only mode refuses reads that take row or table locks."""

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM t FOR UPDATE", "postgres"),
            ("SELECT * FROM t FOR NO KEY UPDATE SKIP LOCKED", "postgres"),
            ("SELECT * FROM t FOR SHARE", "postgres"),
            ("SELECT * FROM t FOR KEY SHARE", "postgres"),
            ("SELECT * FROM t LOCK IN SHARE MODE", "mysql"),
            ("SELECT * FROM t FOR UPDATE NOWAIT", "oracle"),
            ("SELECT * FROM t FOR UPDATE", None),
            ("SELECT * FROM (SELECT id FROM t FOR UPDATE) AS s", "postgres"),
            ("SELECT * FROM t UNION SELECT * FROM u FOR UPDATE", "postgres"),
        ],
        ids=[
            "for_update",
            "for_no_key_update",
            "for_share",
            "for_key_share",
            "lock_in_share_mode",
            "oracle",
            "no_dialect",
            "subquery",
            "set_operation",
        ],
    )
    def test_locking_clause_blocked(self, sql, dialect):
        with pytest.raises(SQLSafetyError, match="Locking clauses"):
            validate_sql(sql, dialect=dialect)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM t WITH (UPDLOCK, ROWLOCK)",
            "SELECT * FROM t WITH (updlock)",
            "SELECT * FROM t (UPDLOCK)",
            "SELECT * FROM t WITH (XLOCK)",
            "SELECT * FROM t WITH (HOLDLOCK)",
            "SELECT * FROM t WITH (TABLOCK)",
            "SELECT * FROM t WITH (TABLOCKX)",
            "SELECT * FROM t WITH (SERIALIZABLE)",
            "SELECT * FROM t WITH (REPEATABLEREAD)",
            "SELECT * FROM t WITH (INDEX(ix), UPDLOCK)",
            "SELECT * FROM t AS a JOIN u WITH (XLOCK) ON a.id = u.id",
            "SELECT * FROM (SELECT * FROM t WITH (UPDLOCK)) AS s",
            "SELECT * FROM t HOLDLOCK",
            "SELECT * FROM t holdlock",
            "SELECT * FROM t (HOLDLOCK)",
            "SELECT * FROM t UPDLOCK",
            "SELECT * FROM t TABLOCKX",
            "SELECT * FROM t AS a JOIN u SERIALIZABLE ON a.id = u.id",
        ],
    )
    def test_locking_table_hint_blocked(self, sql):
        with pytest.raises(SQLSafetyError, match="Table hint"):
            validate_sql(sql, dialect="tsql")

    @pytest.mark.parametrize("dialect", [None, "tsql"])
    def test_locking_hint_after_alias_blocked(self, dialect):
        """Without a dialect, ``FROM t a (UPDLOCK)`` parses the hint as a column alias."""
        with pytest.raises(SQLSafetyError, match="Table hint 'UPDLOCK'"):
            validate_sql("SELECT * FROM t a (UPDLOCK)", dialect=dialect)

    def test_column_aliases_after_table_alias_allowed(self):
        assert len(validate_sql("SELECT * FROM t AS a (x, y)")) == 1

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM t WITH (NOLOCK)",
            "SELECT * FROM t (NOLOCK)",
            "SELECT * FROM t WITH (READUNCOMMITTED, NOWAIT)",
            "SELECT * FROM t WITH (READPAST, ROWLOCK)",
            "SELECT * FROM t WITH (INDEX(ix))",
            "SELECT * FROM t WITH (FORCESEEK)",
        ],
    )
    def test_read_table_hint_allowed(self, sql):
        assert len(validate_sql(sql, dialect="tsql")) == 1

    def test_locking_clause_allowed_when_writes_allowed(self):
        stmts = validate_sql(
            "SELECT * FROM t FOR UPDATE", allowed_types=(exp.Select, exp.Update), dialect="postgres"
        )
        assert len(stmts) == 1

    def test_locking_clause_blocked_with_narrow_read_only_types(self):
        with pytest.raises(SQLSafetyError, match="Locking clauses"):
            validate_sql("SELECT * FROM t FOR UPDATE", allowed_types=(exp.Select,), dialect="postgres")


class TestValidateSQLDialectFunctions:
    """Functions with effects beyond a read are refused for the dialect they belong to only."""

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT pg_sleep(10)", "postgres"),
            ("SELECT PG_SLEEP(10)", "postgres"),
            ("SELECT pg_catalog.pg_sleep(10)", "postgres"),
            ("SELECT set_config('search_path', 'x', false)", "postgres"),
            ("SELECT nextval('s')", "postgres"),
            ("SELECT lo_creat(-1)", "postgres"),
            ("SELECT lowrite(lo_open(1, 131072), 'x')", "postgres"),
            ("SELECT lo_truncate(lo_open(1, 131072), 0)", "postgres"),
            ("SELECT lo_truncate64(lo_open(1, 131072), 0)", "postgres"),
            ("SELECT pg_read_file('/etc/hosts')", "postgres"),
            ("SELECT pg_terminate_backend(1)", "postgres"),
            ("SELECT pg_advisory_lock(1)", "postgres"),
            ("SELECT * FROM dblink('c', 'SELECT 1') AS t(a INT)", "postgres"),
            ("SELECT id FROM t WHERE id IN (SELECT pg_sleep(1))", "postgres"),
            ("SELECT SLEEP(10)", "mysql"),
            ("SELECT BENCHMARK(1000000, MD5('a'))", "mysql"),
            ("SELECT LOAD_FILE('/etc/hosts')", "mysql"),
            ("SELECT GET_LOCK('a', 1)", "mysql"),
            ("SELECT * FROM read_csv('x.csv')", "duckdb"),
            ("SELECT * FROM read_csv_auto('x.csv')", "duckdb"),
            ("SELECT * FROM read_parquet('x.parquet')", "duckdb"),
            ("SELECT * FROM read_json('x.json')", "duckdb"),
            ("SELECT * FROM read_text('x.txt')", "duckdb"),
            ("SELECT * FROM glob('*')", "duckdb"),
            ("SELECT * FROM main.read_csv('x.csv')", "duckdb"),
            ("SELECT * FROM read_duckdb('x.duckdb')", "duckdb"),
            ("SELECT * FROM read_single_csv_file('x.csv')", "duckdb"),
            ("SELECT * FROM read_single_parquet_file('x.parquet')", "duckdb"),
            ("SELECT * FROM read_single_json_file('x.json')", "duckdb"),
            ("SELECT * FROM parquet_page_index('x.parquet')", "duckdb"),
            ("SELECT * FROM parquet_full_metadata('x.parquet')", "duckdb"),
            ("SELECT * FROM parquet_bloom_probe('x.parquet', 'c', 1)", "duckdb"),
            ("SELECT sleep_ms(1000)", "duckdb"),
            (
                "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT * FROM t'))",
                "duckdb",
            ),
            # They run a query string the walk cannot see into.
            ("SELECT * FROM ts_stat('SELECT to_tsvector(body) FROM t')", "postgres"),
            ("SELECT ts_rewrite('a'::tsquery, 'SELECT t, s FROM aliases')", "postgres"),
            ("SELECT load_extension('x')", "sqlite"),
            ("SELECT * FROM OPENROWSET('a', 'b', 'c')", "tsql"),
            ("SELECT SYSTEM$WAIT(10)", "snowflake"),
            ("SELECT * FROM file('x', 'CSV')", "clickhouse"),
            ("SELECT sleepEachRow(1)", "clickhouse"),
            # Extensions install into any schema, so a qualifier does not exempt a name.
            ("SELECT * FROM public.dblink('c', 'SELECT 1') AS t(a INT)", "postgres"),
            ("SELECT ext.dblink_exec('c', 'DELETE FROM t')", "postgres"),
            ("SELECT ext.pg_file_write('f', 'x', false)", "postgres"),
            ("SELECT myschema.pg_sleep(1)", "postgres"),
            ("SELECT analytics.sleep(1)", "mysql"),
            # Server-state functions.
            ("SELECT pg_create_physical_replication_slot('s')", "postgres"),
            ("SELECT pg_copy_logical_replication_slot('a', 'b')", "postgres"),
            ("SELECT pg_replication_slot_advance('s', '0/0')", "postgres"),
            ("SELECT * FROM pg_logical_slot_get_changes('s', NULL, NULL)", "postgres"),
            ("SELECT * FROM pg_logical_slot_peek_binary_changes('s', NULL, NULL)", "postgres"),
            ("SELECT pg_logical_emit_message(true, 'p', 'x')", "postgres"),
            ("SELECT pg_stat_reset()", "postgres"),
            ("SELECT pg_stat_reset_shared('bgwriter')", "postgres"),
            ("SELECT pg_backup_start('l')", "postgres"),
            ("SELECT pg_stop_backup()", "postgres"),
            ("SELECT pg_wal_replay_pause()", "postgres"),
            ("SELECT pg_promote()", "postgres"),
            ("SELECT pg_reload_conf()", "postgres"),
            ("SELECT pg_log_backend_memory_contexts(1)", "postgres"),
            ("SELECT pg_import_system_collations('pg_catalog')", "postgres"),
            ("SELECT dbms_lock.sleep(1) FROM dual", "oracle"),
            ("SELECT sys.dbms_lock.sleep(1) FROM dual", "oracle"),
            ("SELECT DBMS_SESSION.SLEEP(1) FROM dual", "oracle"),
            ("SELECT dbms_pipe.receive_message('p', 10) FROM dual", "oracle"),
            ("SELECT utl_http.request('http://example.com') FROM dual", "oracle"),
            ("SELECT sys.utl_inaddr.get_host_address('h') FROM dual", "oracle"),
            ("SELECT utl_file.fopen('d', 'f', 'r') FROM dual", "oracle"),
            ("SELECT dbms_xmlgen.getxml('SELECT 1 FROM dual') FROM dual", "oracle"),
            ("SELECT dbms_scheduler.run_job('j') FROM dual", "oracle"),
            ("SELECT httpuritype('http://example.com').getclob() FROM dual", "oracle"),
            ("SELECT sys.httpuritype('http://example.com').getclob() FROM dual", "oracle"),
            ("SELECT app.utl_http.request('x') FROM dual", "oracle"),
            ("SELECT app.httpuritype('x') FROM dual", "oracle"),
        ],
    )
    def test_function_blocked(self, sql, dialect):
        with pytest.raises(SQLSafetyError, match="not allowed in read-only mode"):
            validate_sql(sql, dialect=dialect)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM 'data.csv'",
            "SELECT * FROM 's3://bucket/data.parquet'",
            "SELECT * FROM 'dir/*.json'",
            "SELECT * FROM 'data'",
            "SELECT * FROM 'data.csv' AS f",
            "SELECT * FROM orders JOIN 'data.parquet' AS d ON orders.id = d.id",
            "SELECT * FROM (SELECT * FROM 'data.json') AS s",
        ],
    )
    def test_duckdb_file_reference_blocked(self, sql):
        with pytest.raises(SQLSafetyError, match="names a file"):
            validate_sql(sql, dialect="duckdb")

    @pytest.mark.parametrize(
        "sql",
        [
            'SELECT * FROM "/tmp/data.csv"',
            'SELECT * FROM "data.csv"',
            'SELECT * FROM "dir/data"',
            'SELECT * FROM "C:\\data\\orders"',
            'SELECT * FROM "s3://bucket/orders"',
            'SELECT * FROM "https://example.com/orders"',
            'SELECT * FROM "Data.CSV"',
            'SELECT * FROM "orders.parquet"',
            'SELECT * FROM "orders.jsonl"',
            'SELECT * FROM "orders.xlsx"',
            'SELECT * FROM "orders.sqlite"',
            'SELECT * FROM "orders.csv.gz"',
            'SELECT * FROM "orders.json.zst"',
            'SELECT * FROM "orders.zip"',
            'SELECT * FROM "orders*"',
            'SELECT * FROM "orders_?"',
            'SELECT * FROM "orders_[0-9]"',
            'SELECT * FROM main."orders.csv"',
            'SELECT * FROM t JOIN "data.parquet" AS d ON t.id = d.id',
            # DuckDB joins the name parts into the path.
            'SELECT * FROM "/abs/dir/data".csv',
            'SELECT * FROM "data".csv',
        ],
    )
    def test_duckdb_file_like_quoted_table_blocked(self, sql):
        with pytest.raises(SQLSafetyError, match="names a file"):
            validate_sql(sql, dialect="duckdb")

    def test_duckdb_summarize_of_file_blocked(self):
        with pytest.raises(SQLSafetyError, match="SUMMARIZE 'data.csv' reads a file"):
            validate_sql("SELECT * FROM (SUMMARIZE 'data.csv')", dialect="duckdb")

    def test_duckdb_summarize_of_table_allowed(self):
        assert len(validate_sql("SELECT * FROM (SUMMARIZE orders)", dialect="duckdb")) == 1

    @pytest.mark.parametrize(
        ("sql", "dialect", "allowed"),
        [
            ("SELECT * FROM read_parquet('x.parquet')", "duckdb", "read_parquet"),
            ("SELECT * FROM READ_PARQUET('x.parquet')", "duckdb", "read_parquet"),
            ("SELECT dbms_lock.sleep(1) FROM dual", "oracle", "dbms_lock.sleep"),
        ],
    )
    def test_function_let_through_by_allowed_functions(self, sql, dialect, allowed):
        assert len(validate_sql(sql, dialect=dialect, allowed_functions=frozenset({allowed}))) == 1

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM read_csv('x.csv')", "duckdb"),
            ("SELECT * FROM 'x.parquet'", "duckdb"),
            ("SELECT * FROM read_parquet('x.parquet') FOR UPDATE", "postgres"),
        ],
    )
    def test_allowed_functions_leaves_other_checks_on(self, sql, dialect):
        with pytest.raises(SQLSafetyError, match="not allowed"):
            validate_sql(sql, dialect=dialect, allowed_functions=frozenset({"read_parquet"}))

    @pytest.mark.parametrize(
        "sql",
        [
            'SELECT * FROM "/tmp/data.csv"',
            'SELECT * FROM "data.csv"',
            'SELECT * FROM "dir/data"',
            'SELECT * FROM "orders.csv.gz"',
            'SELECT * FROM "orders*"',
        ],
    )
    def test_file_like_quoted_table_allowed_on_other_dialects(self, sql):
        assert len(validate_sql(sql, dialect="postgres")) == 1

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            # Listed for another dialect only.
            ("SELECT * FROM t WHERE glob('*a', name)", "sqlite"),
            ("SELECT sleep(1)", "postgres"),
            ("SELECT read_csv('x')", "postgres"),
            ("SELECT pg_sleep(1)", "mysql"),
            # No dialect: no list applies.
            ("SELECT pg_sleep(1)", None),
            ("SELECT * FROM read_csv('x.csv')", None),
            # A column or table with a listed name is not a call.
            ("SELECT sleep FROM t", "mysql"),
            ("SELECT read_csv FROM t", "duckdb"),
            ("SELECT * FROM main.orders", "duckdb"),
            # A quoted table name that does not look like a file path passes.
            ('SELECT * FROM "a.b"', "duckdb"),
            ('SELECT * FROM main."orders.2024"', "duckdb"),
            ('SELECT * FROM "My Table"', "duckdb"),
            ('SELECT * FROM "main"."orders"', "duckdb"),
            ('SELECT * FROM "orders.csv_backup"', "duckdb"),
            ('SELECT * FROM "dbo.orders"', "duckdb"),
            ("SELECT * FROM x.csv", "duckdb"),
            # Oracle: members not listed, and packages with other names.
            ("SELECT dbms_lock.request(1) FROM dual", "oracle"),
            ("SELECT mypkg.sleep(1) FROM dual", "oracle"),
            ("SELECT app.mypkg.request('x') FROM dual", "oracle"),
            ("SELECT utl_http.request('x') FROM dual", "postgres"),
        ],
    )
    def test_function_allowed(self, sql, dialect):
        assert len(validate_sql(sql, dialect=dialect)) == 1

    def test_function_allowed_when_writes_allowed(self):
        stmts = validate_sql("SELECT pg_sleep(1)", allowed_types=(exp.Select, exp.Insert), dialect="postgres")
        assert len(stmts) == 1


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

    def test_rejects_untokenizable(self):
        """An unbalanced quote fails in sqlglot's tokenizer (TokenError), not its parser."""
        with pytest.raises(SQLSafetyError, match="parse error"):
            parse_sql("I can't write that query")


# The Kelvin sign and the long s, which str.casefold() folds to "k" and "s".
_KELVIN_SIGN = "K"
_LONG_S = "ſ"

# "secret" with its first letter replaced by the long s.
_LONG_S_SECRET = "secret".replace("s", _LONG_S, 1)

# Recursive CTEs whose own name is referenced only in the recursive member, where it is taken for the CTE.
_RECURSIVE_SELF_REFERENCES = [
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret WHERE n < 3) "
        "SELECT n FROM secret",
        id="union-all",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION SELECT n + 1 FROM secret WHERE n < 3) SELECT n FROM secret",
        id="union",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT s.n + 1 FROM secret s "
        "JOIN (SELECT 1 AS k) k ON k.k = 1 WHERE s.n < 3) SELECT n FROM secret",
        id="in-a-join",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM (SELECT * FROM secret) s "
        "WHERE n < 3) SELECT n FROM secret",
        id="in-a-subquery",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 1 FROM secret "
        "WHERE n < 3) SELECT n FROM secret",
        id="in-the-last-of-three-branches",
    ),
    pytest.param(
        "WITH RECURSIVE a AS (SELECT 1 AS k), secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret "
        "WHERE n < 3) SELECT n FROM secret, a",
        id="second-cte",
    ),
    pytest.param(
        "SELECT n FROM (WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret "
        "WHERE n < 3) SELECT n FROM secret) t",
        id="in-a-nested-with",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS ((SELECT 1) UNION ALL (SELECT n + 1 FROM secret WHERE n < 3)) "
        "SELECT n FROM secret",
        id="parenthesized-branches",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret WHERE n < 3 ORDER BY 1) "
        "SELECT n FROM secret",
        id="order-by-on-the-union",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret WHERE n < 3 LIMIT 10) "
        "SELECT n FROM secret",
        id="limit-on-the-union",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM secret WHERE n < 3 LIMIT 10 OFFSET 0) "
        "SELECT n FROM secret",
        id="limit-and-offset-on-the-union",
    ),
    pytest.param(
        "WITH RECURSIVE secret(n) AS (WITH x AS (SELECT 1 AS k) SELECT k FROM x UNION ALL "
        "SELECT n + 1 FROM secret WHERE n < 3) SELECT n FROM secret",
        id="with-on-the-union",
    ),
]

# CTEs whose own name is read outside a recursive member, where it names the table.
_NON_RECURSIVE_SELF_REFERENCES = [
    pytest.param("WITH RECURSIVE secret AS (SELECT * FROM secret) SELECT * FROM secret", id="no-union"),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT v FROM secret UNION ALL SELECT v FROM secret WHERE false) "
        "SELECT * FROM secret",
        id="first-branch",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT v FROM (SELECT * FROM secret) s UNION ALL SELECT 'x') "
        "SELECT * FROM secret",
        id="subquery-in-the-first-branch",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v UNION ALL SELECT v FROM secret UNION ALL SELECT 'y') "
        "SELECT * FROM secret",
        id="middle-of-three-branches",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v INTERSECT SELECT v FROM secret) SELECT * FROM secret",
        id="intersect",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v EXCEPT SELECT v FROM secret) SELECT * FROM secret",
        id="except",
    ),
    pytest.param(
        "WITH RECURSIVE a AS (SELECT 1 AS k), secret AS (SELECT * FROM secret) SELECT * FROM secret",
        id="second-cte",
    ),
    pytest.param(
        "SELECT * FROM (WITH RECURSIVE secret AS (SELECT * FROM secret) SELECT * FROM secret) t",
        id="in-a-nested-with",
    ),
    pytest.param(
        "WITH RECURSIVE secret(v) AS (SELECT 'x' UNION ALL SELECT v FROM secret LIMIT (SELECT count(*) "
        "FROM secret)) SELECT * FROM secret",
        id="limit-of-the-union",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v UNION ALL BY NAME SELECT v FROM secret) SELECT * FROM secret",
        id="union-all-by-name",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v UNION BY NAME SELECT v FROM secret) SELECT * FROM secret",
        id="union-by-name",
    ),
    pytest.param(
        "WITH RECURSIVE secret AS (SELECT 'x' AS v UNION ALL BY NAME SELECT v FROM secret ORDER BY 1) "
        "SELECT * FROM secret",
        id="union-all-by-name-with-order-by",
    ),
    pytest.param(
        "WITH secret AS (SELECT 'x' AS v UNION ALL SELECT v FROM secret) SELECT * FROM secret",
        id="union-without-recursive",
    ),
]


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
        ("sql", "table"),
        [
            pytest.param(
                f"WITH {_LONG_S_SECRET} AS (SELECT 1 AS x) SELECT * FROM secret",
                "secret",
                id="long-s-in-the-cte",
            ),
            pytest.param(
                f"WITH secret AS (SELECT 1 AS x) SELECT * FROM {_LONG_S_SECRET}",
                _LONG_S_SECRET,
                id="long-s-in-the-table",
            ),
            pytest.param(
                f"WITH {_KELVIN_SIGN}eys AS (SELECT 1 AS x) SELECT * FROM keys", "keys", id="kelvin-sign"
            ),
        ],
    )
    def test_cte_name_matches_a_table_by_ascii_case_only(self, sql, table):
        scan = collect_table_references(parse_sql(sql))
        assert scan.tables == [("", "", table)]

    @pytest.mark.parametrize(
        ("sql", "dialect", "table"),
        [
            pytest.param(
                "WITH Secret AS (SELECT 1 AS x) SELECT * FROM secret", None, "secret", id="cte-in-upper-case"
            ),
            pytest.param(
                "WITH secret AS (SELECT 1 AS x) SELECT * FROM SECRET",
                None,
                "SECRET",
                id="table-in-upper-case",
            ),
            pytest.param(
                "WITH SECRETS AS (SELECT 1) SELECT * FROM secrets",
                "mysql",
                "secrets",
                id="mysql-cte-in-upper-case",
            ),
        ],
    )
    def test_cte_name_in_another_ascii_case_is_a_table(self, sql, dialect, table):
        """A CTE name is compared exactly: MySQL reads the real table for a name in another case."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == [("", "", table)]

    def test_cte_reference_in_the_same_case_is_the_cte(self):
        scan = collect_table_references(
            parse_sql("WITH SECRETS AS (SELECT 1) SELECT * FROM SECRETS", dialect="mysql")
        )
        assert scan.tables == []

    @pytest.mark.parametrize(
        ("sql", "dialect", "expected"),
        [
            pytest.param(
                "WITH Recent AS (SELECT 1 AS x) SELECT * FROM recent",
                dialect,
                {"recent": ("Recent",)},
                id=f"{dialect}-cte-in-another-case",
            )
            for dialect in ("postgres", "sqlite", "duckdb", "mysql")
        ]
        + [
            pytest.param(
                "WITH RECENT AS (SELECT 1 AS x) "
                "SELECT * FROM (WITH Recent AS (SELECT 1 AS x) SELECT * FROM recent) t",
                None,
                {"recent": ("RECENT", "Recent")},
                id="two-spellings-in-scope",
            ),
            pytest.param(
                "WITH RECURSIVE Recent AS (SELECT 1 AS n UNION ALL SELECT n FROM recent) SELECT n FROM Recent",
                "postgres",
                {"recent": ("Recent",)},
                id="recursive-member",
            ),
            pytest.param(
                "WITH a AS (SELECT * FROM recent), Recent AS (SELECT 1 AS x) SELECT * FROM a",
                None,
                {},
                id="later-sibling-is-not-in-scope",
            ),
            pytest.param(
                "SELECT * FROM recent WHERE id IN (WITH Recent AS (SELECT 1 AS id) SELECT id FROM Recent)",
                None,
                {},
                id="inner-subquery-cte-is-not-in-scope",
            ),
            pytest.param(
                "WITH Recent AS (SELECT * FROM recent) SELECT * FROM Recent",
                None,
                {},
                id="non-recursive-cte-is-not-in-scope-in-its-own-body",
            ),
            pytest.param(
                "WITH Recent AS (SELECT 1) SELECT * FROM Recent", "mysql", {}, id="cte-in-the-same-case"
            ),
            pytest.param("SELECT * FROM recent", None, {}, id="no-cte"),
            pytest.param(
                "WITH Recent AS (SELECT 1) SELECT * FROM main.recent", None, {}, id="schema-qualified"
            ),
            pytest.param(
                'WITH "Recent" AS (SELECT 1) SELECT * FROM recent', "postgres", {}, id="quoted-cte-alias"
            ),
            pytest.param(
                "WITH Recent AS (SELECT 1 AS id) INSERT INTO recent SELECT id FROM Recent",
                "postgres",
                {},
                id="dml-write-target",
            ),
        ],
    )
    def test_a_cte_spelled_in_another_case_is_reported_as_a_near_miss(self, sql, dialect, expected):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.near_miss_ctes == expected

    @pytest.mark.parametrize("sql", _RECURSIVE_SELF_REFERENCES)
    def test_a_reference_in_the_recursive_member_of_a_cte_is_the_cte(self, sql):
        scan = collect_table_references(parse_sql(sql, dialect="duckdb"))
        assert ("", "", "secret") not in scan.tables
        assert scan.unverifiable_sources == []

    @pytest.mark.parametrize("sql", _NON_RECURSIVE_SELF_REFERENCES)
    def test_a_reference_in_the_non_recursive_part_of_a_cte_is_a_table_reference(self, sql):
        scan = collect_table_references(parse_sql(sql, dialect="duckdb"))
        assert ("", "", "secret") in scan.tables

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
        ("sql", "dialect", "name"),
        [
            pytest.param('SELECT * FROM public."Orders"', "postgres", 'public."Orders"', id="quoted-table"),
            pytest.param('SELECT * FROM "Orders" AS o', "postgres", '"Orders"', id="quoted-bare-with-alias"),
            pytest.param('SELECT * FROM "PUBLIC".orders', "postgres", '"PUBLIC".orders', id="quoted-schema"),
            pytest.param(
                'SELECT * FROM "Db".public.orders', "postgres", '"Db".public.orders', id="quoted-catalog"
            ),
            pytest.param("SELECT * FROM `salaries`", "mysql", '"salaries"', id="backticks"),
            pytest.param("SELECT * FROM [salaries]", "tsql", '"salaries"', id="brackets"),
            pytest.param("SELECT * FROM public..[orders]", "tsql", 'public.."orders"', id="omitted-schema"),
            pytest.param('SELECT * FROM "sal\r\naries"', "postgres", r'"sal\r\naries"', id="line-break"),
        ],
    )
    def test_flags_quoted_identifier_as_unverifiable(self, sql, dialect, name):
        """A quoted identifier is case-sensitive; case-insensitive matching can't verify it."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))

        assert scan.unverifiable_sources == [f"a quoted identifier ({name})"]

    @pytest.mark.parametrize(
        ("sql", "dialect", "source"),
        [
            pytest.param(
                "SELECT * FROM orders WHERE a IN payroll OR b IN bonuses OR c IN payroll",
                "sqlite",
                "an IN <table name> form (payroll, bonuses)",
                id="in-table-names",
            ),
            pytest.param(
                "SELECT * FROM TABLE('salaries')",
                "snowflake",
                "a TABLE(...) row source (TABLE('salaries'))",
                id="table-row-source",
            ),
            pytest.param(
                "SELECT * FROM orders WHERE id IN json_each('a\nb')",
                "sqlite",
                r"an IN <table name> form (JSON_EACH('a\nb'))",
                id="line-break-in-argument",
            ),
        ],
    )
    def test_unverifiable_source_is_named_on_one_line(self, sql, dialect, source):
        scan = collect_table_references(
            parse_sql(sql, dialect=dialect), allowed_functions=frozenset({"json_each"})
        )

        assert scan.unverifiable_sources == [source]

    def test_omitted_schema_is_kept_in_a_disallowed_table_name(self):
        statements = parse_sql("SELECT * FROM otherdb..orders", dialect="tsql")

        violations = find_allowed_tables_violations(
            statements, canonical_allowed_tables(["orders"]), dialect="tsql"
        )

        assert violations.disallowed_tables == ["otherdb..orders"]

    def test_line_break_in_a_function_name_is_escaped(self):
        scan = collect_table_references(parse_sql('SELECT "pg\nsleep"(1)', dialect="postgres"))

        [source] = scan.unverifiable_sources
        assert r"(pg\nsleep)" in source
        assert "\n" not in source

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
            ("SELECT * FROM LATERAL read_parquet('/tmp/private.parquet')", "duckdb"),
            ("SELECT * FROM LATERAL generate_series(1, 10)", "postgres"),
        ],
        ids=["dblink", "generate_series", "lateral_read_parquet", "lateral_generate_series"],
    )
    def test_flags_table_valued_functions_as_unverifiable(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == []
        assert scan.unverifiable_sources

    def test_lateral_subquery_tables_are_still_reported(self):
        """A LATERAL subquery is checkable: its tables are scanned like any other."""
        sql = "SELECT * FROM orders o, LATERAL (SELECT * FROM items i WHERE i.order_id = o.id) x"
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert set(scan.tables) == {("", "", "orders"), ("", "", "items")}
        assert scan.unverifiable_sources == []

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM orders o CROSS JOIN LATERAL unnest(o.tags) t", "postgres"),
            ("SELECT * FROM orders o, LATERAL FLATTEN(input => o.tags) f", "snowflake"),
            ("SELECT * FROM orders LATERAL VIEW explode(items) t AS item", "spark"),
            ("SELECT * FROM orders LATERAL VIEW OUTER inline(items) t", "hive"),
            ("SELECT * FROM orders o CROSS APPLY OPENJSON(o.doc) AS j", "tsql"),
        ],
        ids=["unnest", "flatten", "explode", "inline", "openjson"],
    )
    def test_lateral_column_generators_are_checkable(self, sql, dialect):
        """A column generator under LATERAL only expands its arguments, like UNNEST in FROM."""
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == [("", "", "orders")]
        assert scan.unverifiable_sources == []

    def test_lateral_column_generator_arguments_are_scanned(self):
        sql = "SELECT * FROM orders o CROSS JOIN LATERAL unnest(ARRAY(SELECT name FROM salaries)) t"
        scan = collect_table_references(parse_sql(sql, dialect="postgres"))
        assert set(scan.tables) == {("", "", "orders"), ("", "", "salaries")}

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM LATERAL dblink('h', 'SELECT 1') AS t(x int)",
            "SELECT * FROM LATERAL pg_catalog.dblink('h', 'SELECT 1') AS t(x int)",
        ],
        ids=["lateral", "lateral_schema_qualified"],
    )
    def test_flags_allowed_function_under_lateral_as_unverifiable(self, sql):
        """allowed_functions permits a function call, not an unchecked LATERAL row source."""
        scan = collect_table_references(
            parse_sql(sql, dialect="postgres"), allowed_functions=frozenset({"dblink"})
        )
        assert scan.unverifiable_sources

    def test_flags_allowed_function_after_in_as_unverifiable(self):
        """allowed_functions permits a function call, not SQLite's `IN json_each(...)` row source."""
        scan = collect_table_references(
            parse_sql("SELECT * FROM orders WHERE id IN json_each('[1]')", dialect="sqlite"),
            allowed_functions=frozenset({"json_each"}),
        )
        assert scan.unverifiable_sources == ["an IN <table name> form (JSON_EACH('[1]'))"]

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            ("SELECT * FROM orders WHERE id IN (1, 2)", "sqlite"),
            ("SELECT * FROM orders WHERE id IN (id)", "sqlite"),
            ("SELECT * FROM orders WHERE id IN UNNEST([1, 2])", "bigquery"),
        ],
        ids=["list", "parenthesized_column", "unnest"],
    )
    def test_in_list_and_unnest_are_checkable(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))
        assert scan.tables == [("", "", "orders")]
        assert scan.unverifiable_sources == []

    def test_in_subquery_tables_are_still_reported(self):
        sql = "SELECT * FROM orders WHERE id IN (SELECT order_id FROM salaries)"
        scan = collect_table_references(parse_sql(sql, dialect="sqlite"))
        assert set(scan.tables) == {("", "", "orders"), ("", "", "salaries")}
        assert scan.unverifiable_sources == []

    def test_dialect_decides_where_a_backslash_string_ends(self):
        """MySQL's backslash escape ends the first literal early, so the subquery on secret is real."""
        sql = "SELECT 'a\\' AS x, ' , (SELECT pw FROM secret) AS b -- '\nFROM orders"

        def tables(dialect):
            return {table.name for table in parse_sql(sql, dialect=dialect)[0].find_all(exp.Table)}

        assert tables("mysql") == {"secret", "orders"}
        assert tables(None) == {"orders"}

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

    def test_allowed_functions_are_matched_by_ascii_case_only(self):
        scan = collect_table_references(
            parse_sql(f"SELECT j{_LONG_S}on_build_object('id', id) FROM orders", dialect="postgres"),
            allowed_functions=frozenset({"json_build_object"}),
        )
        assert scan.unverifiable_sources == [
            f"function(s) the parser cannot verify (j{_LONG_S}on_build_object); "
            "if these functions are trusted, permit them via allowed_functions, "
            "which does not cover a function used as a table, except the dialect's own column "
            "generators under LATERAL"
        ]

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

    @pytest.mark.parametrize(
        ("sql", "name"),
        [
            ("SELECT * FROM orders WHERE (1, 'a') IN customers", "customers"),
            ("SELECT * FROM orders WHERE id IN customers", "customers"),
            ("SELECT * FROM orders WHERE id NOT IN customers", "customers"),
            ("SELECT * FROM orders WHERE id IN main.customers", "main.customers"),
            ('SELECT * FROM orders WHERE id IN "customers"', '"customers"'),
        ],
        ids=["tuple", "bare", "not-in", "qualified", "quoted"],
    )
    def test_flags_sqlite_in_table_name_as_unverifiable(self, sql, name):
        """SQLite reads ``x IN customers`` as a subquery over the table; sqlglot parses a column."""
        scan = collect_table_references(parse_sql(sql, dialect="sqlite"))
        assert scan.unverifiable_sources == [f"an IN <table name> form ({name})"]

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM orders WHERE id IN (SELECT id FROM orders)",
            "SELECT * FROM orders WHERE id IN (1, 2)",
            "SELECT * FROM orders WHERE id IN (1)",
        ],
        ids=["subquery", "list", "single"],
    )
    def test_does_not_flag_ordinary_in(self, sql):
        scan = collect_table_references(parse_sql(sql, dialect="sqlite"))
        assert scan.unverifiable_sources == []

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param("SELECT age(created_at) FROM salaries", "postgres", id="unrecognized-function"),
            pytest.param(
                "SELECT * FROM salaries, TABLE(FLATTEN(input => salaries.tags))",
                "snowflake",
                id="table-row-source",
            ),
            pytest.param("SELECT * FROM salaries WHERE id IN payroll", "sqlite", id="in-table-name"),
        ],
    )
    def test_tables_are_reported_next_to_an_unverifiable_construct(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect), dialect=dialect)

        assert len(scan.unverifiable_sources) == 1
        assert scan.tables == [("", "", "salaries")]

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


class TestCanonicalAllowLists:
    def test_unqualified_entry_resolves_to_default_schema(self):
        assert canonical_allowed_tables(["orders", "Sales.Items"], "public") == {
            (None, "public", "orders"),
            (None, "sales", "items"),
        }

    @pytest.mark.parametrize(
        "entry",
        ["db.sales.orders", "", ".orders", "sales."],
        ids=["three_parts", "empty", "empty_schema", "empty_table"],
    )
    def test_rejects_malformed_table_entry(self, entry):
        with pytest.raises(ValueError, match="must be 'table' or 'schema.table'"):
            canonical_allowed_tables([entry])

    @pytest.mark.parametrize("helper", [canonical_allowed_tables, canonical_allowed_functions])
    def test_rejects_a_bare_string(self, helper):
        """Iterating "orders" would allow the tables o, r, d, e and s."""
        with pytest.raises(TypeError, match="not a string"):
            helper("orders")

    @pytest.mark.parametrize("entry", [None, {"table": "orders"}], ids=["none", "dict"])
    def test_rejects_non_string_table_entry(self, entry):
        with pytest.raises(TypeError, match="entries must be strings"):
            canonical_allowed_tables([entry])

    def test_functions_are_case_folded(self):
        assert canonical_allowed_functions(["JSON_Build_Object"]) == {"json_build_object"}
        assert canonical_allowed_functions(None) == frozenset()

    @pytest.mark.parametrize("entry", [1, None], ids=["int", "none"])
    def test_rejects_non_string_function_entry(self, entry):
        with pytest.raises(TypeError, match="allowed_functions entries must be strings"):
            canonical_allowed_functions([entry])


class TestSqlglotDriftTripwires:
    """Fail loudly if a sqlglot upgrade silently changes what the read-only check recognises."""

    def test_allowed_types_never_overlap_data_modifying_nodes(self):
        """A write type slipping into the allow-list would bypass the statement-type check."""
        for allowed in DEFAULT_ALLOWED_TYPES:
            for denied in _DATA_MODIFYING_NODES:
                assert not issubclass(allowed, denied), f"{allowed.__name__} is a kind of {denied.__name__}"
                assert not issubclass(denied, allowed), f"{denied.__name__} is a kind of {allowed.__name__}"

    @pytest.mark.parametrize("arg", sorted(sql_validation._NARROWABLE_TABLE_ARGS))
    def test_narrowable_table_arg_is_still_a_table_arg(self, arg):
        """A renamed Table arg would no longer be kept as written and every table using it would be refused."""
        assert arg in exp.Table.arg_types, f"exp.Table has no {arg!r} arg; review _NARROWABLE_TABLE_ARGS"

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
    def test_side_effect_function_is_flagged_by_dialect_list_and_allowed_tables(self, name):
        """validate_sql rejects these calls for postgres only (no list without a dialect);
        collect_table_references (used when allowed_tables is set) flags them too, as
        exp.Anonymous functions with no exp.Table."""
        sql = f"SELECT {name}('x')"
        with pytest.raises(SQLSafetyError, match="not allowed in read-only mode on postgres"):
            validate_sql(sql, dialect="postgres")
        assert validate_sql(sql)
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
                'SELECT * FROM (SELECT "order", "First Name", "id" FROM weird) weird',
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
                "WITH customers AS (SELECT 1 AS id), Customers AS (SELECT * FROM customers) "
                "SELECT id FROM Customers",
                "mysql",
                "Query uses a CTE named customers inside the definition of a CTE named Customers, "
                "whose name differs from it only in case. That is not supported on a table with "
                "allowed_columns. Rename one of the CTEs.",
                id="cte-reading-an-earlier-cte-that-differs-only-in-case",
            ),
            pytest.param(
                "WITH RECURSIVE customers AS (SELECT 1 AS id UNION ALL SELECT id FROM "
                "(WITH Customers AS (SELECT * FROM customers) SELECT 1 AS id) t) "
                "SELECT * FROM customers",
                "postgres",
                _SAME_NAMED_CTE_REFUSAL,
                id="cte-inside-an-exact-and-a-differing-case-cte",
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
                # sqlglot < 30.37 parses TABLE t as exp.Alias, which has no table to narrow; later
                # versions parse it as SELECT * FROM t, and the rewritten text is no longer valid
                # TABLE syntax, so it is refused when the rewrite is read back
                _NOT_NARROWED
                if isinstance(sqlglot.parse_one("TABLE customers", read="postgres"), exp.Select)
                else _build_unnamed_table_statement_refusal("an Alias statement"),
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
        "sql",
        [
            "SELECT id FROM orders WHERE (1, 'a') IN customers",
            "SELECT id FROM customers WHERE id IN customers",
            "SELECT id FROM orders WHERE id NOT IN customers",
            "SELECT id FROM orders WHERE id IN main.customers",
            'SELECT id FROM orders WHERE id IN "customers"',
        ],
        ids=["no-restricted-table-in-from", "restricted-table-in-from", "not-in", "qualified", "quoted"],
    )
    def test_refuses_in_with_a_table_name(self, sql):
        message = (
            "Query uses a form that cannot be narrowed to allowed_columns: IN <name> with a table name. "
            "Use IN (SELECT <allowed column> FROM <table>) instead."
        )
        with pytest.raises(SQLSafetyError, match=f"^{re.escape(message)}$"):
            _narrow(sql, "sqlite")

    @pytest.mark.parametrize(
        "sql",
        ["SELECT id FROM orders WHERE id IN (1, 2)", "SELECT id FROM orders WHERE id IN (SELECT 1)"],
        ids=["list", "subquery"],
    )
    def test_in_without_a_table_name_is_not_refused(self, sql):
        assert _narrow(sql, "sqlite") == sql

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

    def test_a_cte_named_in_another_case_does_not_stand_for_the_table(self):
        """MySQL compares CTE names case-sensitively: ``customers`` is the table after ``WITH CUSTOMERS``."""
        sql = "WITH CUSTOMERS AS (SELECT 1 AS id) SELECT * FROM customers"
        assert _narrow(sql, "mysql") == (
            "WITH CUSTOMERS AS (SELECT 1 AS id) SELECT * FROM "
            "(SELECT `id`, `name`, `region` FROM customers) customers"
        )

    def test_a_cte_named_in_the_same_case_is_not_narrowed(self):
        sql = "WITH CUSTOMERS AS (SELECT 1 AS id) SELECT * FROM CUSTOMERS"
        assert _narrow(sql, "mysql") == sql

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

    def test_sqlite_in_table_name_reads_hidden_columns_and_is_refused(self):
        sql = "SELECT id FROM orders WHERE (1, 'a', 'a@x.com') IN customers"
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.execute("CREATE TABLE customers (id INTEGER, name TEXT, email TEXT)")
            connection.execute("INSERT INTO customers VALUES (1, 'a', 'a@x.com')")
            connection.execute("CREATE TABLE orders (id INTEGER)")
            connection.execute("INSERT INTO orders VALUES (7)")
            assert connection.execute(sql).fetchall() == [(7,)]
            with pytest.raises(SQLSafetyError, match="IN <name> with a table name"):
                _narrow(sql, "sqlite")

    @pytest.mark.parametrize("dialect", ["postgres", "mysql", "tsql", "bigquery", "snowflake"])
    def test_the_selected_columns_do_not_depend_on_the_dialect(self, dialect):
        spelled: list[str] = []

        def spell_column(name: str) -> str:
            spelled.append(name)
            return name

        _narrow(
            "SELECT id FROM customers",
            dialect,
            policy={(None, None, "customers"): frozenset({"id", "customerid", "email"})},
            columns={(None, None, "customers"): ("id", "CustomerId", "Email", "email", "region")},
            spell_column=spell_column,
        )
        assert spelled == ["id", "CustomerId"]

    @pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb"])
    def test_the_statement_is_not_changed(self, dialect):
        sql = (
            "SELECT c.id, (SELECT max(id) FROM customers) FROM customers c "
            "JOIN weird ON weird.id = c.id WHERE c.id IN (SELECT id FROM empty_t)"
        )
        statement = parse_sql(sql, dialect=dialect)[0]
        unchanged = statement.copy()
        before = (statement.sql(dialect=dialect), len(list(statement.walk())))

        narrowed = narrow_restricted_tables(
            statement,
            sql,
            column_policy=_NARROW_POLICY,
            get_column_names=_NARROW_COLUMNS.__getitem__,
            spell_column=_keep_spelling,
            default_schema=None,
            dialect=dialect,
        )

        assert narrowed != sql
        assert (statement.sql(dialect=dialect), len(list(statement.walk()))) == before
        assert statement == unchanged


class TestFindVisibleColumnNames:
    @pytest.mark.parametrize(
        ("names", "allowed", "visible"),
        [
            pytest.param(["id", "Email"], ["email"], ["Email"], id="one-spelling-in-another-case"),
            pytest.param(["id", "email"], ["Email"], ["email"], id="allowed-name-in-another-case"),
            pytest.param(
                ["CustomerId", "Name"], ["customerid", "name"], ["CustomerId", "Name"], id="mixed-case-names"
            ),
            pytest.param(["id", "Email", "email"], ["id", "email"], ["id"], id="two-spellings"),
            pytest.param(["id", "Email", "email"], ["id", "Email"], ["id"], id="two-spellings-one-written"),
            pytest.param(
                ["id", quoted_name("email", quote=True), "email"],
                ["id", "email"],
                ["id"],
                id="equal-strings-quoted-and-unquoted",
            ),
            pytest.param(["id", "region"], ["id", "email"], ["id"], id="no-spelling"),
            pytest.param(["id", "email"], [], [], id="nothing-allowed"),
            pytest.param(
                ["salary", f"{_LONG_S}alary"], ["salary"], ["salary"], id="long-s-is-another-column"
            ),
            pytest.param(["id", f"{_LONG_S}alary"], ["id", "salary"], ["id"], id="long-s-is-not-allowed"),
            pytest.param(
                ["id", f"{_KELVIN_SIGN}ind"], ["id", "kind"], ["id"], id="kelvin-sign-is-not-allowed"
            ),
            pytest.param(["straße", "STRASSE"], ["strasse"], ["STRASSE"], id="sharp-s-is-another-column"),
            pytest.param(["straße", "STRASSE"], ["straße"], ["straße"], id="sharp-s-allowed"),
            pytest.param(["id", "Straße"], ["straße"], ["Straße"], id="non-ascii-name-allowed"),
        ],
    )
    def test_visible_names(self, names, allowed, visible):
        assert find_visible_column_names(names, frozenset(allowed)) == visible

    def test_the_reflected_name_objects_are_returned(self):
        quoted = quoted_name("lower", quote=True)
        unquoted = quoted_name("other", quote=None)

        visible = find_visible_column_names(["id", quoted, unquoted], frozenset({"LOWER", "Other"}))

        assert visible == ["lower", "other"]
        assert visible[0] is quoted
        assert visible[0].quote is True
        assert visible[1] is unquoted

    def test_only_ascii_letters_are_folded(self):
        assert fold_ascii_case(f"AZaz09_ {_KELVIN_SIGN}{_LONG_S}ßİÉ") == (
            f"azaz09_ {_KELVIN_SIGN}{_LONG_S}ßİÉ"
        )


_SENTINEL = "SENTINEL"

# Hidden values of each load. A number is in [7000, 9000), and the rows sort differently by every
# hidden column of customers in the two loads, so a result that depends on the order changes.


class _DuckdbLoad(TypedDict):
    base: int
    rank: tuple[int, int, int]
    profile: tuple[tuple[int, int], tuple[int, int]]


_DUCKDB_LOADS: dict[str, _DuckdbLoad] = {
    "a": {"base": 7000, "rank": (3, 1, 2), "profile": ((7101, 7102), (7103, 7104))},
    "b": {"base": 8000, "rank": (2, 3, 1), "profile": ((8101, 8102), (8103, 8104))},
}

_DUCKDB_POLICY: dict[tuple[str | None, str | None, str], frozenset[str]] = {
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
        "WITH RECURSIVE CUSTOMERS AS (SELECT * FROM customers) SELECT email FROM customers",
        id="recursive-cte-in-another-case",
    ),
    pytest.param(
        "WITH RECURSIVE customers AS (SELECT * FROM CUSTOMERS) SELECT email FROM customers",
        id="recursive-cte-in-another-case-reversed",
    ),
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
        _SAME_NAMED_CTE_REFUSAL,
        id="recursive-cte-reading-the-table-it-shadows",
    ),
    pytest.param(
        "WITH RECURSIVE x AS (SELECT 1 AS n), customers AS (SELECT * FROM customers) SELECT email FROM customers",
        _SAME_NAMED_CTE_REFUSAL,
        id="second-recursive-cte-reading-the-table-it-shadows",
    ),
    pytest.param(
        "WITH RECURSIVE customers AS (SELECT email FROM customers UNION ALL "
        "SELECT email FROM customers WHERE false) SELECT email FROM customers",
        _SAME_NAMED_CTE_REFUSAL,
        id="recursive-cte-reading-the-table-in-its-first-branch",
    ),
    pytest.param(
        "SELECT * FROM (WITH RECURSIVE customers AS (SELECT email FROM customers) SELECT * FROM customers)",
        _SAME_NAMED_CTE_REFUSAL,
        id="recursive-cte-in-a-subquery",
    ),
]


def _load_duckdb(connection, load: str) -> None:
    values = _DUCKDB_LOADS[load]
    base, ranks, profile = values["base"], values["rank"], values["profile"]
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

    @pytest.mark.parametrize(("sql", "message"), _DUCKDB_REFUSED_LEAKS)
    def test_queries_that_cannot_be_narrowed_are_refused(self, sql, message):
        duckdb = pytest.importorskip("duckdb")
        with closing(duckdb.connect()) as connection:
            _load_duckdb(connection, "a")
            assert _find_hidden_values(connection.execute(sql).fetchall()) != []
            with pytest.raises(SQLSafetyError, match=f"^{re.escape(message)}$"):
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


class TestLateralAndApplySources:
    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param("SELECT * FROM orders o CROSS APPLY salaries", "tsql", id="cross-apply"),
            pytest.param("SELECT * FROM orders o CROSS APPLY hr.dbo.salaries s", "tsql", id="qualified"),
            pytest.param("SELECT * FROM orders o OUTER APPLY salaries AS s", "oracle", id="outer-apply"),
            pytest.param("SELECT * FROM orders JOIN LATERAL salaries ON true", "postgres", id="join"),
            pytest.param("SELECT * FROM orders, LATERAL hr.salaries", None, id="comma"),
            pytest.param("SELECT * FROM orders, LATERAL read_parquet('f') t", "duckdb", id="parquet"),
            pytest.param("SELECT * FROM orders CROSS JOIN LATERAL read_csv('f') t", "duckdb", id="csv"),
            pytest.param("SELECT * FROM orders, LATERAL hr.generate_series(1, 2)", "postgres", id="udf"),
            pytest.param(
                "SELECT * FROM orders o, LATERAL generate_series(1, o.n) g", "postgres", id="series"
            ),
            pytest.param("SELECT * FROM orders o, LATERAL generate_series(1, 3) g", None, id="generic"),
            # A user function can carry this name, and sqlglot types it with or without COLUMNS.
            pytest.param(
                "SELECT * FROM orders o, LATERAL JSON_TABLE(o.j, '$' COLUMNS (a INT PATH '$.a')) j",
                "mysql",
                id="json-table",
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL json_table(o.a, 'secrets') j",
                "postgres",
                id="json-table-without-columns",
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL json_table() j", "snowflake", id="json-table-empty"
            ),
            pytest.param(
                "SELECT * FROM orders o CROSS APPLY json_table(o.a, 'secrets') j",
                "tsql",
                id="json-table-apply",
            ),
            # sqlglot cannot turn these two back into SQL.
            pytest.param(
                "SELECT * FROM orders o, LATERAL OBJECT_CONSTRUCT(o.a, 1)", "snowflake", id="struct"
            ),
            pytest.param("SELECT * FROM orders o LATERAL VIEW DATEDIFF(o.a) t AS x", "spark", id="datediff"),
        ],
    )
    def test_uncheckable_source_is_reported(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))

        assert len(scan.unverifiable_sources) == 1
        assert scan.unverifiable_sources[0].startswith("a LATERAL or APPLY source (")

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param("SELECT * FROM orders o, LATERAL (SELECT o.id) s", "postgres", id="subquery"),
            pytest.param("SELECT * FROM orders o CROSS APPLY (SELECT o.id AS i) s", "tsql", id="apply"),
            pytest.param("SELECT * FROM orders o, LATERAL unnest(o.tags) t", "postgres", id="unnest"),
            pytest.param("SELECT * FROM orders LATERAL VIEW explode(a) v AS x", "spark", id="explode"),
            pytest.param("SELECT * FROM orders LATERAL VIEW posexplode(a) v AS p, x", "hive", id="pos"),
            pytest.param("SELECT * FROM orders LATERAL VIEW inline(a) v AS x", "spark", id="inline"),
            pytest.param("SELECT * FROM orders o, LATERAL FLATTEN(input => o.a) f", "snowflake", id="flat"),
            pytest.param("SELECT * FROM orders o CROSS APPLY OPENJSON(o.j)", "tsql", id="openjson"),
        ],
    )
    def test_checkable_source_is_accepted(self, sql, dialect):
        scan = collect_table_references(parse_sql(sql, dialect=dialect))

        assert scan.unverifiable_sources == []
        assert [name for _, _, name in scan.tables] == ["orders"]

    @pytest.mark.parametrize("function", ["json_each(o.j)", "public.json_each(o.j)"])
    def test_allowed_function_is_still_refused_as_a_source(self, function):
        statements = parse_sql(f"SELECT * FROM orders o, LATERAL {function} j", dialect="postgres")

        scan = collect_table_references(statements, allowed_functions=frozenset({"json_each"}))
        assert scan.unverifiable_sources

    # Releases of sqlglot differ on whether they type these, so each is listed by name.
    @pytest.mark.parametrize(
        ("sql", "dialect", "function"),
        [
            pytest.param(
                "SELECT * FROM orders LATERAL VIEW stack(2, 1, 2) v AS x", "spark", "stack", id="stack"
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL SPLIT_TO_TABLE(o.a, ',') s",
                "snowflake",
                "split_to_table",
                id="split",
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL STRTOK_SPLIT_TO_TABLE(o.a, ',') s",
                "snowflake",
                "strtok_split_to_table",
                id="strtok-split",
            ),
        ],
    )
    def test_versioned_generators_are_accepted(self, sql, dialect, function):
        statements = parse_sql(sql, dialect=dialect)

        scan = collect_table_references(statements, allowed_functions=frozenset({function}), dialect=dialect)

        assert scan.unverifiable_sources == []

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param(
                "SELECT * FROM orders LATERAL VIEW `stack`(2, 1, 2) v AS x", "spark", id="spark-stack"
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL \"split_to_table\"(o.a, ',') s", "snowflake", id="split"
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL \"strtok_split_to_table\"(o.a, ',') s",
                "snowflake",
                id="strtok-split",
            ),
        ],
    )
    def test_quoted_generator_name_is_refused(self, sql, dialect):
        """A quoted name can be a user function that reads other tables."""
        functions = frozenset({"split_to_table", "strtok_split_to_table", "stack"})

        scan = collect_table_references(
            parse_sql(sql, dialect=dialect), allowed_functions=functions, dialect=dialect
        )

        [source] = scan.unverifiable_sources
        assert source.startswith("a LATERAL or APPLY source with a quoted function name (")

    def test_repeated_source_is_reported_once(self):
        statements = parse_sql(
            "SELECT * FROM `orders` a JOIN `orders` b ON a.id = b.id JOIN `items` c ON a.id = c.id",
            dialect="mysql",
        )

        scan = collect_table_references(statements, dialect="mysql")

        assert scan.unverifiable_sources == [
            "a quoted identifier (`orders`)",
            "a quoted identifier (`items`)",
        ]

    @pytest.mark.parametrize("function", ["split_to_table", "strtok_split_to_table", "stack"])
    @pytest.mark.parametrize("dialect", [None, "postgres", "mysql", "tsql", "duckdb"])
    def test_generator_is_refused_on_a_dialect_without_it(self, dialect, function):
        statements = parse_sql(f"SELECT * FROM orders o, LATERAL {function}(o.a, ',') s", dialect=dialect)

        scan = collect_table_references(statements, allowed_functions=frozenset({function}), dialect=dialect)

        [source] = scan.unverifiable_sources
        assert source.startswith("a LATERAL or APPLY source (")

    @pytest.mark.parametrize(
        ("function", "dialects"),
        [
            ("split_to_table", {"snowflake"}),
            ("strtok_split_to_table", {"snowflake"}),
            ("stack", {"databricks", "hive", "spark", "spark2"}),
        ],
    )
    def test_anonymous_generator_follows_the_dialect(self, function, dialects):
        """Releases of sqlglot that do not type a generator parse it as exp.Anonymous."""
        statements = parse_sql("SELECT * FROM orders o, LATERAL some_udtf(o.a) s", dialect="postgres")
        [lateral] = statements[0].find_all(exp.Lateral)
        lateral.this.set("this", function.upper())

        accepted = {
            dialect
            for dialect in (None, "databricks", "hive", "postgres", "snowflake", "spark", "spark2")
            if not collect_table_references(
                statements, allowed_functions=frozenset({function}), dialect=dialect
            ).unverifiable_sources
        }

        assert accepted == dialects

    @pytest.mark.parametrize(
        ("sql", "dialect", "label"),
        [
            pytest.param(
                "SELECT * FROM orders o CROSS APPLY hr.dbo.salaries s", "tsql", "hr.dbo.salaries", id="dotted"
            ),
            pytest.param("SELECT * FROM orders, LATERAL salaries", "postgres", "salaries", id="bare"),
            pytest.param(
                "SELECT * FROM orders o, LATERAL OBJECT_CONSTRUCT(o.a, 1)",
                "snowflake",
                "OBJECT_CONSTRUCT(o.a, 1)",
                id="snowflake-function",
            ),
            pytest.param(
                "SELECT * FROM orders o LATERAL VIEW DATEDIFF(o.a) t AS x",
                "spark",
                "DATEDIFF(o.a, )",
                id="spark-function",
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL J_S_O_N_OBJECT(o.a) s",
                "postgres",
                "JSONObject",
                id="type-error",
            ),
        ],
    )
    def test_refused_source_is_named(self, sql, dialect, label):
        scan = collect_table_references(parse_sql(sql, dialect=dialect), dialect=dialect)

        assert scan.unverifiable_sources == [f"a LATERAL or APPLY source ({label})"]

    @pytest.mark.parametrize(
        ("sql", "dialect", "entry"),
        [
            pytest.param(
                "SELECT * FROM orders o, TABLE(FLATTEN(input => o.a)) f",
                "snowflake",
                "a TABLE(...) row source (TABLE(FLATTEN(input => o.a)) AS f)",
                id="table-row-source",
            ),
            pytest.param(
                "SELECT * FROM orders o, LATERAL `salaries`",
                "mysql",
                "a LATERAL or APPLY source (`salaries`)",
                id="lateral",
            ),
            pytest.param(
                "SELECT * FROM orders WHERE id IN `payroll`",
                "mysql",
                "an IN <table name> form (`payroll`)",
                id="in-table-name",
            ),
            pytest.param(
                "SELECT * FROM read_csv(`a`)",
                "mysql",
                "table-valued function (READ_CSV(`a`))",
                id="table-function",
            ),
            pytest.param(
                "SELECT * FROM `orders`", "mysql", "a quoted identifier (`orders`)", id="mysql-quoted"
            ),
            pytest.param(
                "SELECT * FROM [dbo].[orders]",
                "tsql",
                "a quoted identifier ([dbo].[orders])",
                id="tsql-quoted",
            ),
        ],
    )
    def test_entry_shows_sql_in_the_parsed_dialect(self, sql, dialect, entry):
        scan = collect_table_references(parse_sql(sql, dialect=dialect), dialect=dialect)

        assert scan.unverifiable_sources == [entry]

    # What sqlglot raises for a node it cannot render differs between releases and dialects, so it is patched in.
    @pytest.mark.parametrize("error", [AttributeError, KeyError, ParseError, ValueError])
    @mock.patch.object(exp.Identifier, "sql", autospec=True)
    def test_refused_source_that_cannot_be_rendered_is_named_by_type(self, mock_sql, error):
        mock_sql.side_effect = error("expression")
        statements = parse_sql("SELECT * FROM orders, LATERAL salaries", dialect="postgres")

        scan = collect_table_references(statements, dialect="postgres")

        assert scan.unverifiable_sources == ["a LATERAL or APPLY source (Identifier)"]
