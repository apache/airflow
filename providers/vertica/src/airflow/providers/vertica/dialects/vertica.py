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

from collections.abc import Callable

from methodtools import lru_cache

from airflow.providers.common.sql.dialects.dialect import Dialect, T


class VerticaDialect(Dialect):
    """
    Vertica dialect implementation.

    Reads table columns from the ``v_catalog.columns`` system table, so it needs no SQLAlchemy
    dialect for Vertica.
    """

    @property
    def name(self) -> str:
        return "vertica"

    @staticmethod
    def _to_row(row):
        return {
            "name": row[0],
            "type": row[1],
            "nullable": row[2],
            "default": row[3],
            "identity": row[4],
        }

    @lru_cache(maxsize=None)
    def get_column_names(
        self, table: str, schema: str | None = None, predicate: Callable[[T], bool] = lambda column: True
    ) -> list[str] | None:
        """
        Get the table's column names, in the table's column order.

        :param table: Name of the target table, optionally with its schema as ``schema.table``
        :param schema: Name of the target schema; without it, the session's ``current_schema()`` is used
        :param predicate: Keep only the columns for which it returns True
        :return: Column names list
        """
        if schema is None:
            table, schema = self.extract_schema_from_table(table)
        table = self.unescape_word(table) or table
        if schema:
            schema = self.unescape_word(schema)
        else:
            # current_schema() is a meta-function that Vertica allows only in the select list,
            # so it can't go into the catalog query's where clause.
            schema = self.get_records("select current_schema()")[0][0]
        # Vertica compares identifiers without regard to case, while the catalog keeps the case they
        # were created with. The placeholder follows the connection: "?" with server-side prepared
        # statements, "%s" otherwise.
        query = f"""
            select column_name,
                    data_type,
                    is_nullable,
                    column_default,
                    is_identity
            from v_catalog.columns
            where lower(table_schema) = lower({self.placeholder})
                and lower(table_name) = lower({self.placeholder})
            order by ordinal_position
        """
        column_names = []
        for row in map(self._to_row, self.get_records(query, (schema, table))):
            if predicate(row):
                column_names.append(row["name"])
        self.log.debug("Column names for table '%s': %s", table, column_names)
        return column_names
