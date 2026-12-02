#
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

from unittest.mock import MagicMock, call

import pytest

import airflow.providers.postgres.hooks.postgres as postgres_module
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.postgres.hooks.postgres import PostgresHook


@pytest.fixture
def streaming_setup(monkeypatch):
    if not postgres_module.USE_PSYCOPG3:
        pytest.skip("psycopg 3 and SQLAlchemy 2.x required")

    source = PostgresHook(postgres_conn_id="source")
    destination = PostgresHook(postgres_conn_id="destination")

    source_conn = MagicMock(spec=postgres_module.psycopg.Connection)
    destination_conn = MagicMock(spec=postgres_module.psycopg.Connection)

    source_conn.__enter__.return_value = source_conn
    destination_conn.__enter__.return_value = destination_conn

    source_cursor = MagicMock(spec=postgres_module.psycopg.Cursor)
    destination_cursor = MagicMock(spec=postgres_module.psycopg.Cursor)

    source_conn.cursor.return_value = source_cursor
    destination_conn.cursor.return_value = destination_cursor

    source_cursor.__enter__.return_value = source_cursor
    destination_cursor.__enter__.return_value = destination_cursor

    reader = MagicMock(spec=postgres_module.psycopg.Copy)
    writer = MagicMock(spec=postgres_module.psycopg.Copy)

    source_cursor.copy.return_value.__enter__.return_value = reader
    destination_cursor.copy.return_value.__enter__.return_value = writer

    monkeypatch.setattr(source, "get_conn", MagicMock(spec=source.get_conn, return_value=source_conn))
    monkeypatch.setattr(
        destination, "get_conn", MagicMock(spec=destination.get_conn, return_value=destination_conn)
    )

    return source, destination, source_conn, destination_conn, reader, writer


def test_copy_to_streams_without_materializing(streaming_setup):
    source, destination, source_conn, destination_conn, reader, writer = streaming_setup

    chunks = [b"1\talpha\n", b"2\t\\N\n", b"3\tomega\n"]
    reader.__iter__.return_value = iter(chunks)

    source.copy_to(destination, "SELECT id, name FROM events", "public.events")

    writer.write.assert_has_calls([call(chunk) for chunk in chunks])
    assert writer.write.call_count == len(chunks)
    source.get_conn.assert_called_once_with()
    destination.get_conn.assert_called_once_with()
    source_conn.__exit__.assert_called_once()
    destination_conn.__exit__.assert_called_once()


def test_copy_to_propagates_failure_for_transaction_rollback(streaming_setup):
    source, destination, source_conn, destination_conn, reader, writer = streaming_setup

    def failing_reader():
        yield b"first chunk\n"
        raise RuntimeError("Source COPY failed")

    reader.__iter__.return_value = failing_reader()

    with pytest.raises(RuntimeError, match="Source COPY failed"):
        source.copy_to(destination, "SELECT * FROM events", "public.events")

    writer.write.assert_called_once_with(b"first chunk\n")
    assert destination_conn.__exit__.call_args.args[0] is RuntimeError
    assert source_conn.__exit__.call_args.args[0] is RuntimeError


@pytest.mark.parametrize("table", ["", ".events", "public.", "public..events"])
def test_copy_to_rejects_invalid_table(streaming_setup, table):
    source, destination, *_ = streaming_setup

    with pytest.raises(ValueError, match="table"):
        source.copy_to(destination, "SELECT 1", table)


@pytest.mark.parametrize("query", ["", "  ", "SELECT 1;"])
def test_copy_to_rejects_invalid_query(streaming_setup, query):
    source, destination, *_ = streaming_setup

    with pytest.raises(ValueError, match="sql"):
        source.copy_to(destination, query, "public.events")


def test_copy_to_requires_psycopg3(monkeypatch):
    source = PostgresHook(postgres_conn_id="source")
    destination = PostgresHook(postgres_conn_id="destination")
    monkeypatch.setattr(postgres_module, "USE_PSYCOPG3", False)

    with pytest.raises(AirflowOptionalProviderFeatureException, match="psycopg 3"):
        source.copy_to(destination, "SELECT 1", "public.events")


def test_copy_to_rejects_non_postgres_destination(streaming_setup):
    source, _, *_ = streaming_setup

    with pytest.raises(TypeError, match="PostgresHook"):
        source.copy_to(object(), "SELECT 1", "public.events")


def test_copy_to_finalizes_source_before_destination(streaming_setup):
    source, destination, source_conn, destination_conn, reader, _ = streaming_setup

    reader.__iter__.return_value = iter([b"1\n"])
    events = []

    source_conn.__exit__.side_effect = lambda *args: events.append("source")
    destination_conn.__exit__.side_effect = lambda *args: events.append("destination")

    source.copy_to(destination, "SELECT 1", "public.events")

    assert events == ["source", "destination"]
    assert source_conn.autocommit is False
    assert destination_conn.autocommit is False


def test_copy_to_source_finalization_failure(streaming_setup):
    source, destination, source_conn, destination_conn, reader, _ = streaming_setup

    reader.__iter__.return_value = iter([b"1\n"])

    source_conn.__exit__.side_effect = RuntimeError("Source transaction finalization failed")

    with pytest.raises(RuntimeError, match="Source transaction finalization failed"):
        source.copy_to(destination, "SELECT 1", "public.events")

    assert destination_conn.__exit__.call_args.args[0] is RuntimeError


def test_copy_to_destination_writer_failure(streaming_setup):
    source, destination, source_conn, destination_conn, reader, writer = streaming_setup

    reader.__iter__.return_value = iter([b"1\n", b"2\n"])
    writer.write.side_effect = RuntimeError("Destination COPY failed")

    with pytest.raises(RuntimeError, match="Destination COPY failed"):
        source.copy_to(destination, "SELECT 1", "public.events")

    writer.write.assert_called_once_with(b"1\n")
    assert source_conn.__exit__.call_args.args[0] is RuntimeError
    assert destination_conn.__exit__.call_args.args[0] is RuntimeError


def test_copy_to_interleaves_reads_and_writes(streaming_setup):
    source, destination, _, _, reader, writer = streaming_setup

    def chunks():
        yield b"first\n"
        writer.write.assert_called_once_with(b"first\n")
        yield b"second\n"

    reader.__iter__.return_value = chunks()

    source.copy_to(destination, "SELECT 1", "public.events")

    assert writer.write.call_args_list == [
        call(b"first\n"),
        call(b"second\n"),
    ]


@pytest.mark.backend("postgres")
@pytest.mark.skipif(not postgres_module.USE_PSYCOPG3, reason="psycopg 3 required")
def test_copy_to_real_postgres_roundtrip():
    """COPY preserves special values when transferring between connections."""
    source = PostgresHook()
    destination = PostgresHook()

    with source.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS airflow_stream_copy_source")
            cursor.execute("CREATE TABLE airflow_stream_copy_source (id INTEGER PRIMARY KEY, payload TEXT)")
            cursor.execute(
                "INSERT INTO airflow_stream_copy_source VALUES "
                "(1, 'plain'), (2, NULL), (3, E'tab\\tnewline\\n'), "
                "(4, 'Unicode café'), (5, E'\\\\N')"
            )

    try:
        with destination.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute("DROP TABLE IF EXISTS airflow_stream_copy_target")
                cursor.execute(
                    "CREATE TABLE airflow_stream_copy_target (id INTEGER PRIMARY KEY, payload TEXT)"
                )

        source.copy_to(
            destination,
            "SELECT id, payload FROM airflow_stream_copy_source ORDER BY id",
            "public.airflow_stream_copy_target",
        )

        with destination.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, payload FROM airflow_stream_copy_target ORDER BY id")
                assert cursor.fetchall() == [
                    (1, "plain"),
                    (2, None),
                    (3, "tab\tnewline\n"),
                    (4, "Unicode café"),
                    (5, r"\N"),
                ]
    finally:
        with destination.get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_target")
        with source.get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_source")


@pytest.mark.backend("postgres")
@pytest.mark.skipif(not postgres_module.USE_PSYCOPG3, reason="psycopg 3 required")
def test_copy_to_real_postgres_rolls_back_on_duplicate_key():
    """A failed COPY does not commit partially inserted rows."""
    source = PostgresHook()
    destination = PostgresHook()

    with source.get_conn() as conn:
        conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_source")
        conn.execute("CREATE TABLE airflow_stream_copy_source (id INTEGER PRIMARY KEY, payload TEXT)")
        conn.execute(
            "INSERT INTO airflow_stream_copy_source VALUES (1, 'first'), (2, 'second'), (3, 'third')"
        )

    try:
        with destination.get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_target")
            conn.execute("CREATE TABLE airflow_stream_copy_target (id INTEGER PRIMARY KEY, payload TEXT)")
            conn.execute("INSERT INTO airflow_stream_copy_target VALUES (2, 'existing')")

        with pytest.raises(postgres_module.psycopg.errors.UniqueViolation):
            source.copy_to(
                destination,
                "SELECT id, payload FROM airflow_stream_copy_source ORDER BY id",
                "public.airflow_stream_copy_target",
            )

        with destination.get_conn() as conn:
            rows = conn.execute("SELECT id, payload FROM airflow_stream_copy_target ORDER BY id").fetchall()
            assert rows == [(2, "existing")]

        with destination.get_conn() as conn:
            conn.execute("TRUNCATE airflow_stream_copy_target")

        source.copy_to(
            destination,
            "SELECT id, payload FROM airflow_stream_copy_source ORDER BY id",
            "public.airflow_stream_copy_target",
        )

        with destination.get_conn() as conn:
            assert conn.execute("SELECT COUNT(*) FROM airflow_stream_copy_target").fetchone()[0] == 3
    finally:
        with destination.get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_target")
        with source.get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS airflow_stream_copy_source")
