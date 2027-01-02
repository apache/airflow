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

import json
import logging
import sqlite3
from dataclasses import dataclass
from unittest import mock
from unittest.mock import patch
from urllib.parse import quote_plus, urlsplit

import pyodbc
import pytest
from sqlalchemy.exc import ArgumentError

from airflow.providers.odbc.hooks.odbc import OdbcHook

from tests_common.test_utils.common_sql import mock_db_hook


@pytest.fixture
def pyodbc_row_mock():
    """Mock a pyodbc.Row instantiated object.

    This object is used in the tests to replace the real pyodbc.Row object.
    pyodbc.Row is a C object that can only be created from C API of pyodbc.

    This mock implements the two features used by the hook:
        - cursor_description: which return column names and type
        - __iter__: which allows exploding a row instance (*row)
    """

    @dataclass
    class Row:
        key: int
        column: str

        def __iter__(self):
            yield self.key
            yield self.column

        @property
        def cursor_description(self):
            return [
                ("key", int, None, 11, 11, 0, None),
                ("column", str, None, 256, 256, 0, None),
            ]

    return Row


@pytest.fixture
def pyodbc_instancecheck():
    """Mock a pyodbc.Row class which returns True to any isinstance() checks."""

    class PyodbcRowMeta(type):
        def __instancecheck__(self, instance):
            return True

    class PyodbcRow(metaclass=PyodbcRowMeta):
        pass

    return PyodbcRow


def raise_argument_error():
    raise ArgumentError()


class TestOdbcHook:
    def test_driver_in_extra_not_used(self):
        conn_params = dict(extra=json.dumps(dict(Driver="Fake Driver", Fake_Param="Fake Param")))
        hook_params = {"driver": "ParamDriver"}
        hook = mock_db_hook(OdbcHook, conn_params=conn_params, hook_params=hook_params)
        expected = (
            "DRIVER={ParamDriver};"
            "SERVER=host;"
            "DATABASE=schema;"
            "UID=login;"
            "PWD=password;"
            "PORT=1234;"
            "Fake_Param=Fake Param;"
        )
        assert hook.odbc_connection_string == expected

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param("plain value", "plain value", id="plain"),
            pytest.param("a}b", "a}b", id="closing-brace"),
            pytest.param("a;b=c", "{a;b=c}", id="semicolon"),
            pytest.param("a};b=c", "{a}};b=c}", id="closing-brace-and-semicolon"),
            pytest.param("{a;b}", "{a;b}", id="already-in-braces"),
            pytest.param("{a}};b}", "{a}};b}", id="already-in-braces-with-doubled-brace"),
            pytest.param("{a};b={c}", "{{a}};b={c}}}", id="two-values-in-braces"),
            pytest.param("{a", "{{a}", id="unclosed-brace"),
            pytest.param("\u017dena", "\u017dena", id="read-as-closing-brace"),
            pytest.param("\u0441\u0442\u043e\u043b", "\u0441\u0442\u043e\u043b", id="read-as-semicolon"),
            pytest.param("a\u523b\u597d", "a\u523b\u597d", id="read-as-semicolon-and-closing-brace"),
            pytest.param("a\u013bb\u013dc", "{a\u013bb\u013dc}", id="read-as-another-parameter"),
        ],
    )
    def test_each_value_stays_one_value(self, value, expected):
        conn_params = dict(
            host=value,
            schema=value,
            login=value,
            password=value,
            extra=json.dumps({"DSN": value, "App": value, "connect_kwargs": {"app": value}}),
        )
        hook = mock_db_hook(OdbcHook, conn_params=conn_params, hook_params=dict(driver="ParamDriver"))
        assert hook.odbc_connection_string == (
            f"DRIVER={{ParamDriver}};DSN={expected};SERVER={expected};DATABASE={expected};"
            f"UID={expected};PWD={expected};PORT=1234;App={expected};"
        )
        assert hook.connect_kwargs == {"app": expected}

    @pytest.mark.parametrize(("value", "expected"), [(" {a", "{ {a}"), (" {a;b}", "{ {a;b}}}")])
    def test_braces_after_space_do_not_enclose_the_value(self, value, expected):
        hook = mock_db_hook(OdbcHook, conn_params=dict(password=value, extra=json.dumps({"App": value})))
        assert hook.odbc_connection_string.endswith(f"PWD={expected};PORT=1234;App={expected};")

    def test_extra_values_that_are_not_strings(self):
        extra = {"Encrypt": True, "Retries": 3, "connect_kwargs": {"ansi": True, "port": 1433, "timeout": 5}}
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=json.dumps(extra)))
        assert hook.odbc_connection_string.endswith("PORT=1234;Encrypt=True;Retries=3;")
        assert hook.connect_kwargs == {"ansi": True, "port": 1433, "timeout": 5}

    def test_value_that_cannot_be_represented(self):
        hook = mock_db_hook(OdbcHook, conn_params=dict(password="\u017d;secret-part"))
        with pytest.raises(ValueError, match="The value of password cannot be represented") as ctx:
            hook.odbc_connection_string
        assert "secret-part" not in str(ctx.value)

    @pytest.mark.parametrize("key", ["App=a;Other", "App;Other", "App\u013bOther", "{App"])
    def test_invalid_keyword_in_extra(self, key):
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=json.dumps({key: "a"})))
        with pytest.raises(ValueError, match="is not a valid ODBC connection string keyword"):
            hook.odbc_connection_string
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=json.dumps({"connect_kwargs": {key: "a"}})))
        with pytest.raises(ValueError, match="is not a valid ODBC connection string keyword"):
            hook.connect_kwargs

    @pytest.mark.parametrize("key", [" Driver", "\tDRIVER ", "FileDSN", "SAVEFILE", "\u0144river"])
    def test_driver_keywords_in_extra_not_used(self, key, caplog):
        extra = json.dumps({key: "Other", "Fake_Param": "a", "connect_kwargs": {key: "Other", "app": "a"}})
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=extra), hook_params=dict(driver="ParamDriver"))
        with caplog.at_level(logging.WARNING):
            assert hook.odbc_connection_string == (
                "DRIVER={ParamDriver};SERVER=host;DATABASE=schema;UID=login;PWD=password;PORT=1234;Fake_Param=a;"
            )
            assert hook.connect_kwargs == {"app": "a"}
        assert f"You have supplied {key!r} via connection extra but it will not be used" in caplog.text
        assert f"You have supplied {key!r} via 'connect_kwargs' in connection extra" in caplog.text

    def test_driver_and_encoding_in_connect_kwargs_from_conn_not_used(self):
        extra = json.dumps({"connect_kwargs": {"driver": "Other", "encoding": "utf-8", "timeout": 5}})
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=extra))
        assert hook.connect_kwargs == {"timeout": 5}

    def test_driver_and_encoding_in_connect_kwargs_from_hook_used(self):
        connect_kwargs = {"driver": "Other", "encoding": "utf-8", "app": "a;b"}
        hook = mock_db_hook(OdbcHook, hook_params=dict(connect_kwargs=connect_kwargs))
        assert hook.connect_kwargs == connect_kwargs

    @mock.patch.dict("os.environ", {"AIRFLOW__PROVIDERS_ODBC__ALLOW_DRIVER_IN_EXTRA": "TRUE"})
    def test_driver_keywords_in_extra_used_when_allowed(self):
        connect_kwargs = {"driver": "Other", "encoding": "utf-8"}
        extra = json.dumps({"FileDSN": "/files/my.dsn", "connect_kwargs": connect_kwargs})
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=extra))
        assert hook.odbc_connection_string.endswith("PORT=1234;FileDSN=/files/my.dsn;")
        assert hook.connect_kwargs == connect_kwargs

    def test_driver_in_both(self):
        conn_params = dict(extra=json.dumps(dict(Driver="Fake Driver", Fake_Param="Fake Param")))
        hook_params = dict(driver="ParamDriver")
        hook = mock_db_hook(OdbcHook, conn_params=conn_params, hook_params=hook_params)
        expected = (
            "DRIVER={ParamDriver};"
            "SERVER=host;"
            "DATABASE=schema;"
            "UID=login;"
            "PWD=password;"
            "PORT=1234;"
            "Fake_Param=Fake Param;"
        )
        assert hook.odbc_connection_string == expected

    def test_dsn_in_extra(self):
        conn_params = dict(extra=json.dumps(dict(DSN="MyDSN", Fake_Param="Fake Param")))
        hook = mock_db_hook(OdbcHook, conn_params=conn_params)
        expected = (
            "DSN=MyDSN;SERVER=host;DATABASE=schema;UID=login;PWD=password;PORT=1234;Fake_Param=Fake Param;"
        )
        assert hook.odbc_connection_string == expected

    def test_dsn_in_both(self):
        conn_params = dict(extra=json.dumps(dict(DSN="MyDSN", Fake_Param="Fake Param")))
        hook_params = dict(driver="ParamDriver", dsn="ParamDSN")
        hook = mock_db_hook(OdbcHook, conn_params=conn_params, hook_params=hook_params)
        expected = (
            "DRIVER={ParamDriver};"
            "DSN=ParamDSN;"
            "SERVER=host;"
            "DATABASE=schema;"
            "UID=login;"
            "PWD=password;"
            "PORT=1234;"
            "Fake_Param=Fake Param;"
        )
        assert hook.odbc_connection_string == expected

    def test_get_uri(self):
        conn_params = dict(extra=json.dumps(dict(DSN="MyDSN", Fake_Param="Fake Param")))
        hook_params = dict(dsn="ParamDSN")
        hook = mock_db_hook(OdbcHook, conn_params=conn_params, hook_params=hook_params)
        uri_param = quote_plus(
            "DSN=ParamDSN;SERVER=host;DATABASE=schema;UID=login;PWD=password;PORT=1234;Fake_Param=Fake Param;"
        )
        expected = "mssql+pyodbc:///?odbc_connect=" + uri_param
        assert hook.get_uri() == expected

    def test_connect_kwargs_from_hook(self):
        hook = mock_db_hook(
            OdbcHook,
            hook_params=dict(
                connect_kwargs={
                    "attrs_before": {
                        1: 2,
                        pyodbc.SQL_TXN_ISOLATION: pyodbc.SQL_TXN_READ_UNCOMMITTED,
                    },
                    "readonly": True,
                    "autocommit": False,
                }
            ),
        )
        assert hook.connect_kwargs == {
            "attrs_before": {1: 2, pyodbc.SQL_TXN_ISOLATION: pyodbc.SQL_TXN_READ_UNCOMMITTED},
            "readonly": True,
            "autocommit": False,
        }

    def test_connect_kwargs_from_conn(self):
        extra = json.dumps(
            dict(
                connect_kwargs={
                    "attrs_before": {
                        1: 2,
                        pyodbc.SQL_TXN_ISOLATION: pyodbc.SQL_TXN_READ_UNCOMMITTED,
                    },
                    "readonly": True,
                    "autocommit": True,
                }
            )
        )

        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=extra))
        assert hook.connect_kwargs == {
            "attrs_before": {1: 2, pyodbc.SQL_TXN_ISOLATION: pyodbc.SQL_TXN_READ_UNCOMMITTED},
            "readonly": True,
            "autocommit": True,
        }

    def test_connect_kwargs_from_conn_and_hook(self):
        """
        When connect_kwargs in both hook and conn, should be merged properly.
        Hook beats conn.
        """
        conn_extra = json.dumps(dict(connect_kwargs={"attrs_before": {1: 2, 3: 4}, "readonly": False}))
        hook_params = dict(
            connect_kwargs={"attrs_before": {3: 5, pyodbc.SQL_TXN_ISOLATION: 0}, "readonly": True}
        )

        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=conn_extra), hook_params=hook_params)
        assert hook.connect_kwargs == {
            "attrs_before": {1: 2, 3: 5, pyodbc.SQL_TXN_ISOLATION: 0},
            "readonly": True,
        }

    def test_connect_kwargs_bool_from_uri(self):
        """
        Bools will be parsed from uri as strings
        """
        conn_extra = json.dumps(dict(connect_kwargs={"ansi": True}))
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=conn_extra))
        assert hook.connect_kwargs == {
            "ansi": True,
        }

    def test_driver(self):
        hook = mock_db_hook(OdbcHook, hook_params=dict(driver="Blah driver"))
        assert hook.driver == "Blah driver"
        hook = mock_db_hook(OdbcHook, hook_params=dict(driver="{Blah driver}"))
        assert hook.driver == "Blah driver"

    def test_driver_extra_raises_warning_by_default(self, caplog):
        with caplog.at_level(logging.WARNING, logger="airflow.providers.odbc.hooks.test_odbc"):
            driver = mock_db_hook(OdbcHook, conn_params=dict(extra='{"driver": "Blah driver"}')).driver
            assert "You have supplied 'driver' via connection extra but it will not be used" in caplog.text
            assert driver is None

    @mock.patch.dict("os.environ", {"AIRFLOW__PROVIDERS_ODBC__ALLOW_DRIVER_IN_EXTRA": "TRUE"})
    def test_driver_extra_works_when_allow_driver_extra(self):
        hook = mock_db_hook(
            OdbcHook,
            conn_params=dict(extra='{"driver": "Blah driver"}'),
            hook_params=dict(allow_driver_extra=True),
        )
        assert hook.driver == "Blah driver"

    def test_allow_driver_in_extra_is_declared_in_provider_config(self):
        """
        The hook reads ``[providers.odbc] allow_driver_in_extra``. The option has to be declared in
        ``provider.yaml`` so that ``airflow config list`` and the configuration reference know about it.
        """
        from airflow.providers.odbc.get_provider_info import get_provider_info

        option = get_provider_info()["config"]["providers.odbc"]["options"]["allow_driver_in_extra"]
        assert option["type"] == "boolean"
        assert option["default"] == "False"

    def test_allow_driver_in_extra_default_is_resolved_without_fallback(self):
        from airflow.providers.common.compat.sdk import conf

        assert conf.getboolean("providers.odbc", "allow_driver_in_extra") is False

    def test_default_driver_set(self, caplog):
        with (
            patch.object(OdbcHook, "default_driver", "Blah driver"),
            caplog.at_level(logging.WARNING, logger="airflow.providers.odbc.hooks.odbc"),
        ):
            hook = mock_db_hook(OdbcHook)
            assert hook.driver == "Blah driver"
            assert "You have supplied 'driver' via connection extra" not in caplog.text

    def test_driver_extra_works_when_default_driver_set(self):
        with patch.object(OdbcHook, "default_driver", "Blah driver"):
            hook = mock_db_hook(OdbcHook)
            assert hook.driver == "Blah driver"

    def test_driver_none_by_default(self):
        hook = mock_db_hook(OdbcHook)
        assert hook.driver is None

    def test_driver_extra_raises_warning_and_returns_default_driver_by_default(self, caplog):
        with patch.object(OdbcHook, "default_driver", "Blah driver"):
            with caplog.at_level(logging.WARNING, logger="airflow.providers.odbc.hooks.test_odbc"):
                driver = mock_db_hook(OdbcHook, conn_params=dict(extra='{"driver": "Blah driver2"}')).driver
                assert "have supplied 'driver' via connection extra but it will not be used" in caplog.text
                assert driver == "Blah driver"

    def test_database(self):
        hook = mock_db_hook(OdbcHook, hook_params=dict(database="abc"))
        assert hook.database == "abc"
        hook = mock_db_hook(OdbcHook)
        assert hook.database == "schema"

    def test_sqlalchemy_scheme_default(self):
        hook = mock_db_hook(OdbcHook)
        uri = hook.get_uri()
        assert urlsplit(uri).scheme == "mssql+pyodbc"

    def test_sqlalchemy_scheme_param(self):
        hook = mock_db_hook(OdbcHook, hook_params=dict(sqlalchemy_scheme="my-scheme"))
        uri = hook.get_uri()
        assert urlsplit(uri).scheme == "my-scheme"

    def test_sqlalchemy_scheme_extra(self):
        hook = mock_db_hook(OdbcHook, conn_params=dict(extra=json.dumps(dict(sqlalchemy_scheme="my-scheme"))))
        uri = hook.get_uri()
        assert urlsplit(uri).scheme == "my-scheme"

    def test_pyodbc_mock(self):
        """Ensure that pyodbc.Row object has a `cursor_description` method.

        In subsequent tests, pyodbc.Row is replaced by the 'pyodbc_row_mock' fixture, which implements the
        `cursor_description` method. We want to detect any breaking change in the pyodbc object. If this test
        fails, the 'pyodbc_row_mock' fixture needs to be updated.
        """
        assert hasattr(pyodbc.Row, "cursor_description")

    def test_query_return_serializable_result_with_fetchall(
        self, pyodbc_row_mock, monkeypatch, pyodbc_instancecheck
    ):
        """
        Simulate a cursor.fetchall which returns an iterable of pyodbc.Row object, and check if this iterable
        get converted into a list of tuples.
        """
        pyodbc_result = [pyodbc_row_mock(key=1, column="value1"), pyodbc_row_mock(key=2, column="value2")]
        hook_result = [(1, "value1"), (2, "value2")]

        def mock_handler(*_):
            return pyodbc_result

        hook = mock_db_hook(OdbcHook)
        with monkeypatch.context() as patcher:
            patcher.setattr("pyodbc.Row", pyodbc_instancecheck)
            result = hook.run("SQL", handler=mock_handler)
        assert hook_result == result

    def test_query_return_serializable_result_empty(self, pyodbc_row_mock, monkeypatch, pyodbc_instancecheck):
        """
        Simulate a cursor.fetchall which returns an iterable of pyodbc.Row object, and check if this iterable
        get converted into a list of tuples.
        """
        pyodbc_result = []
        hook_result = []

        def mock_handler(*_):
            return pyodbc_result

        hook = mock_db_hook(OdbcHook)
        with monkeypatch.context() as patcher:
            patcher.setattr("pyodbc.Row", pyodbc_instancecheck)
            result = hook.run("SQL", handler=mock_handler)
        assert hook_result == result

    def test_query_return_serializable_result_with_fetchone(
        self, pyodbc_row_mock, monkeypatch, pyodbc_instancecheck
    ):
        """
        Simulate a cursor.fetchone which returns one single pyodbc.Row object, and check if this object gets
        converted into a tuple.
        """
        pyodbc_result = pyodbc_row_mock(key=1, column="value1")
        hook_result = (1, "value1")

        def mock_handler(*_):
            return pyodbc_result

        hook = mock_db_hook(OdbcHook)
        with monkeypatch.context() as patcher:
            patcher.setattr("pyodbc.Row", pyodbc_instancecheck)
            result = hook.run("SQL", handler=mock_handler)
        assert hook_result == result

    def test_query_no_handler_return_none(self):
        hook = mock_db_hook(OdbcHook)
        result = hook.run("SQL")
        assert result is None

    def test_dialect_name_when_resolved_from_sqlalchemy_uri(self):
        hook = mock_db_hook(OdbcHook)
        assert hook.dialect_name == "mssql"

    def test_dialect_name_when_resolved_from_conn_type(self):
        hook = mock_db_hook(OdbcHook)
        hook.get_conn().conn_type = "sqlite"
        hook.get_uri = raise_argument_error
        assert hook.dialect_name == "default"

    def test_dialect_name_when_resolved_from_sqlalchemy_scheme_in_extra(self):
        hook = mock_db_hook(OdbcHook, conn_params={"extra": {"sqlalchemy_scheme": "mssql+pymssql"}})
        hook.get_uri = raise_argument_error
        assert hook.dialect_name == "mssql"

    def test_dialect_name_when_resolved_from_dialect_in_extra(self):
        hook = mock_db_hook(OdbcHook, conn_params={"extra": {"dialect": "oracle"}})
        hook.get_uri = raise_argument_error
        assert hook.dialect_name == "oracle"

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    def test_run_hook_lineage(self, mock_send_lineage):
        hook = mock_db_hook(OdbcHook)
        sql = "SELECT 1"
        hook.run(sql)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] is None

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df")
    def test_get_df_hook_lineage(self, mock_get_pandas_df, mock_send_lineage):
        hook = mock_db_hook(OdbcHook)
        sql = "SELECT 1"
        hook.get_df(sql, df_type="pandas")

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] is None

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks")
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        hook = mock_db_hook(OdbcHook)
        sql = "SELECT 1"
        parameters = ("x",)
        hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    def test_get_sqlalchemy_engine_verify_creator_is_being_used(self):
        hook = mock_db_hook(OdbcHook, conn_params={"extra": {"sqlalchemy_scheme": "sqlite"}})

        with sqlite3.connect(":memory:") as connection:
            hook.get_conn = lambda: connection
            engine = hook.get_sqlalchemy_engine()
            assert engine.connect().connection.connection == connection
