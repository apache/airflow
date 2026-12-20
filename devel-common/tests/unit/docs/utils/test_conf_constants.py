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

import logging
import runpy

import pytest

from docs.utils import conf_constants

SHARED_INVENTORIES = {"dateutil", "jinja2", "python", "requests", "sqlalchemy"}


@pytest.fixture
def inventory_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(conf_constants, "INVENTORY_CACHE_DIR", tmp_path)
    for name in (*SHARED_INVENTORIES, "boto3", "celery", "docker", "hdfs", "mongodb", "pandas"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "objects.inv").touch()


def test_non_provider_docs_use_shared_inventories(inventory_cache):
    assert set(conf_constants.get_intersphinx_mapping()) == SHARED_INVENTORIES


@pytest.mark.parametrize(
    ("provider", "expected"),
    [
        ("ftp", SHARED_INVENTORIES),
        ("amazon", SHARED_INVENTORIES | {"boto3"}),
        ("apache-hdfs", SHARED_INVENTORIES | {"hdfs"}),
        ("celery", SHARED_INVENTORIES | {"celery"}),
        ("docker", SHARED_INVENTORIES | {"docker"}),
        ("mongo", SHARED_INVENTORIES | {"mongodb"}),
        ("apache-hive", SHARED_INVENTORIES | {"pandas"}),
        ("common-sql", SHARED_INVENTORIES | {"pandas"}),
        ("google", SHARED_INVENTORIES | {"pandas"}),
        ("influxdb", SHARED_INVENTORIES | {"pandas"}),
        ("postgres", SHARED_INVENTORIES | {"pandas"}),
        ("salesforce", SHARED_INVENTORIES | {"pandas"}),
        ("weaviate", SHARED_INVENTORIES | {"pandas"}),
    ],
)
def test_provider_intersphinx_mapping(inventory_cache, monkeypatch, provider, expected):
    monkeypatch.setenv("AIRFLOW_PACKAGE_NAME", f"apache-airflow-providers-{provider}")
    # The provider configuration mutates these process-wide settings on import.
    monkeypatch.setenv("BUILDING_AIRFLOW_DOCS", "TRUE")
    monkeypatch.setattr(conf_constants, "BASIC_SPHINX_EXTENSIONS", [])
    monkeypatch.setattr(conf_constants, "BASIC_AUTOAPI_IGNORE_PATTERNS", [])
    monkeypatch.setattr(logging.getLogger("sphinx.autoapi.mappers.base"), "filters", [])

    config = runpy.run_module("docs.provider_conf")

    assert set(config["intersphinx_mapping"]) == expected
