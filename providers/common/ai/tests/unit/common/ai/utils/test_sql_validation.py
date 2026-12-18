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

import pytest
from sqlglot import exp

from airflow.providers.common.ai.utils.sql_validation import (
    _DATA_MODIFYING_NODES,
    DATAFUSION_DIALECT_READINGS,
    DEFAULT_ALLOWED_TYPES,
    SQLSafetyError,
    _reject_comments_and_unicode_escapes,
    collect_table_references,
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
