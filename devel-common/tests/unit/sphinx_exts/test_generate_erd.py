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

import sys
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import Column, ForeignKey, ForeignKeyConstraint, Index, Integer, MetaData, String, Table

SPHINX_EXTS_PATH = Path(__file__).parents[3] / "src" / "sphinx_exts"
if SPHINX_EXTS_PATH.as_posix() not in sys.path:
    sys.path.append(SPHINX_EXTS_PATH.as_posix())

import generate_erd  # noqa: E402


def _sample_metadata() -> MetaData:
    metadata = MetaData()
    # Declared child-first on purpose: the DDL must still create the parent table first.
    Table(
        "task_instance",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("dag_id", String(250), ForeignKey("dag.dag_id"), nullable=False),
        Index("ti_dag_id", "dag_id"),
    )
    Table("dag", metadata, Column("dag_id", String(250), primary_key=True))
    return metadata


def test_metadata_to_ddl_renders_postgres_ddl_in_dependency_order():
    ddl = generate_erd.metadata_to_ddl(_sample_metadata())

    assert ddl.index("CREATE TABLE dag ") < ddl.index("CREATE TABLE task_instance ")
    # Foreign keys come after all tables, as ALTER TABLE statements, so composite keys import too.
    fk_pos = ddl.index("ALTER TABLE task_instance ADD FOREIGN KEY(dag_id) REFERENCES dag (dag_id);")
    assert fk_pos > ddl.index("CREATE TABLE task_instance ")
    assert ddl.count("REFERENCES") == 1
    assert "CREATE INDEX ti_dag_id ON task_instance (dag_id);" in ddl
    assert "VARCHAR(250)" in ddl
    assert ddl.endswith(";\n")


def test_builder_inited_writes_sql_even_without_eralchemy(tmp_path, monkeypatch):
    monkeypatch.setenv("AIRFLOW_PACKAGE_NAME", "apache-airflow")
    monkeypatch.setitem(generate_erd._PACKAGE_ERD_CONFIG, "apache-airflow", (_sample_metadata, "airflow_erd"))
    # Make "import eralchemy.main" fail regardless of whether it is installed.
    monkeypatch.setitem(sys.modules, "eralchemy", None)
    monkeypatch.setitem(sys.modules, "eralchemy.main", None)

    generate_erd.builder_inited(SimpleNamespace(srcdir=str(tmp_path)))

    sql = (tmp_path / "img" / "airflow_erd.sql").read_text()
    assert "CREATE TABLE task_instance" in sql
    assert (tmp_path / "img" / "airflow_erd.mmd").read_text() == generate_erd.PLACEHOLDER_MERMAID


def test_builder_inited_writes_placeholders_when_models_cannot_be_imported(tmp_path, monkeypatch):
    def _failing_collector():
        raise ImportError("no models")

    monkeypatch.setenv("AIRFLOW_PACKAGE_NAME", "apache-airflow")
    monkeypatch.setitem(
        generate_erd._PACKAGE_ERD_CONFIG, "apache-airflow", (_failing_collector, "airflow_erd")
    )

    generate_erd.builder_inited(SimpleNamespace(srcdir=str(tmp_path)))

    assert (tmp_path / "img" / "airflow_erd.sql").read_text() == generate_erd.PLACEHOLDER_SQL
    assert (tmp_path / "img" / "airflow_erd.mmd").read_text() == generate_erd.PLACEHOLDER_MERMAID


def test_metadata_to_ddl_keeps_composite_foreign_keys():
    metadata = MetaData()
    Table(
        "dag_run",
        metadata,
        Column("dag_id", String(250), primary_key=True),
        Column("run_id", String(250), primary_key=True),
    )
    Table(
        "task_instance",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("dag_id", String(250), nullable=False),
        Column("run_id", String(250), nullable=False),
        ForeignKeyConstraint(
            ["dag_id", "run_id"], ["dag_run.dag_id", "dag_run.run_id"], name="task_instance_dag_run_fkey"
        ),
    )

    ddl = generate_erd.metadata_to_ddl(metadata)

    assert (
        "ALTER TABLE task_instance ADD CONSTRAINT task_instance_dag_run_fkey "
        "FOREIGN KEY(dag_id, run_id) REFERENCES dag_run (dag_id, run_id);"
    ) in ddl
