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
"""Helpers for building schema context strings for LLM operators."""

from __future__ import annotations


def format_columns_for_prompt(columns: list[dict[str, str]]) -> str:
    """Format the columns type from list[dict[str, str]] to str."""
    return ", ".join(f"{c['name']} {c['type']}" for c in columns)


def split_table_name(table_name: str) -> tuple[str | None, str]:
    """Split ``"SCHEMA.TABLE"`` into ``(schema, table)``; the schema is ``None`` when unqualified."""
    schema, _, table = table_name.rpartition(".")
    return schema or None, table
