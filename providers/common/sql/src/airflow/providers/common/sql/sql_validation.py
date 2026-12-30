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
from collections.abc import Sequence
from typing import Any

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

try:
    import sqlglot
    from sqlglot import exp
    from sqlglot.dialects import Dialects
    from sqlglot.errors import ErrorLevel, ParseError
except ImportError as err:
    raise AirflowOptionalProviderFeatureException(
        "sqlglot is required for SQL query pre-flight validation. "
        "Install it with: pip install 'apache-airflow-providers-common-sql[sqlglot]'"
    ) from err

_KNOWN_SQLGLOT_DIALECTS: frozenset[str] = frozenset(d.value.lower() for d in Dialects if d.value)

_DIALECT_MAPPING: dict[str, str] = {
    "postgresql": "postgres",
    "mariadb": "mysql",
    "google_cloud_platform": "bigquery",
    "gcpbigquery": "bigquery",
    "gcp": "bigquery",
    "mssql": "tsql",
    "microsoft-sql-server": "tsql",
    "microsoft_sql_server": "tsql",
    "awsathena": "athena",
    "duckdb_aws": "duckdb",
    "duckdb_azure": "duckdb",
    "sparksql": "spark",
    "spark_sql": "spark",
    "hiveserver2": "hive",
    "exa": "exasol",
    "teradatasql": "teradata",
    "clickhousedb": "clickhouse",
}

_DBAPI_PARAM_PATTERN: re.Pattern[str] = re.compile(r"%%|%\([a-zA-Z0-9_]+\)s|%s")
_ORACLE_POS_PARAM_PATTERN: re.Pattern[str] = re.compile(r"(?<![:\w]):\d+")


def _normalize_placeholders(sql: str, *, dialect: str | None, placeholder: str) -> str:
    norm_sql = _DBAPI_PARAM_PATTERN.sub(
        lambda match: "%" if match.group(0) == "%%" else placeholder,
        sql,
    )
    if dialect == "oracle":
        norm_sql = _ORACLE_POS_PARAM_PATTERN.sub(placeholder, norm_sql)
    return norm_sql


class SQLValidationError(ValueError):
    """Raised when SQL pre-flight validation fails."""


def resolve_sqlglot_dialect(dialect_name: str | None) -> str | None:
    """
    Normalize a SQLAlchemy dialect name or Airflow connection type to a sqlglot dialect.

    Returns ``None`` (dialect-agnostic parsing) for empty, non-string, or unknown inputs.

    :param dialect_name: For example ``"postgresql"``, ``"mssql+pyodbc"`` or ``"gcpbigquery"``.
    """
    if not isinstance(dialect_name, str) or not dialect_name.strip():
        return None
    normalized = dialect_name.strip().lower()
    if "+" in normalized:
        normalized = normalized.split("+", 1)[0].strip()
    if normalized in _DIALECT_MAPPING:
        return _DIALECT_MAPPING[normalized]
    if normalized in _KNOWN_SQLGLOT_DIALECTS:
        return normalized
    return None


def _extract_statements(statements: list[Any]) -> list[Any]:
    parsed = [s for s in statements if s is not None and not isinstance(s, exp.Semicolon)]
    if not parsed:
        raise SQLValidationError("SQL query string cannot be empty.")
    return parsed


def parse_sql_query(
    sql: str,
    *,
    dialect: str | None = None,
) -> list[Any]:
    if not isinstance(sql, str):
        raise SQLValidationError(f"Expected SQL query as str, got {type(sql).__name__}.")
    if not sql.strip():
        raise SQLValidationError("SQL query string cannot be empty.")
    resolved_dialect = resolve_sqlglot_dialect(dialect) if dialect else None
    try:
        statements = sqlglot.parse(sql, read=resolved_dialect, error_level=ErrorLevel.RAISE)
    except ParseError as err:
        for placeholder in ("?", "NULL"):
            norm_sql = _normalize_placeholders(sql, dialect=resolved_dialect, placeholder=placeholder)
            if norm_sql == sql:
                break
            try:
                statements = sqlglot.parse(norm_sql, read=resolved_dialect, error_level=ErrorLevel.RAISE)
            except Exception:
                continue
            return _extract_statements(statements)
        dialect_msg = f" for dialect '{resolved_dialect}'" if resolved_dialect else ""
        raise SQLValidationError(f"SQL syntax error{dialect_msg}: {err}") from err
    except Exception as err:
        raise SQLValidationError(f"Failed to parse SQL: {err}") from err

    return _extract_statements(statements)


def validate_query(
    sql: str | Sequence[str],
    *,
    dialect: str | None = None,
) -> list[Any]:
    if isinstance(sql, str):
        sql_list = [sql]
    elif isinstance(sql, (bytes, bytearray)):
        raise SQLValidationError(f"Expected SQL query as str or Sequence[str], got {type(sql).__name__}.")
    elif isinstance(sql, Sequence):
        if not sql:
            raise SQLValidationError("SQL query sequence cannot be empty.")
        sql_list = list(sql)
    else:
        raise SQLValidationError(f"Expected SQL query as str or Sequence[str], got {type(sql).__name__}.")

    all_statements: list[Any] = []
    for query in sql_list:
        all_statements.extend(parse_sql_query(query, dialect=dialect))

    return all_statements
