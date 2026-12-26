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

import pytest

from airflow.sdk.importers.yaml_importer.envsub import substitute_env


@pytest.fixture(autouse=True)
def _environment(monkeypatch):
    monkeypatch.setenv("BUCKET", "data")
    monkeypatch.setenv("_N1", "n")
    monkeypatch.setenv("EMPTY", "")
    monkeypatch.setenv("NESTED", "${BUCKET}")
    monkeypatch.delenv("UNSET", raising=False)


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        pytest.param("${BUCKET}", "data", id="whole"),
        pytest.param("s3://${BUCKET}/raw/${_N1}", "s3://data/raw/n", id="several-in-text"),
        pytest.param("${BUCKET:-x}", "data", id="default-unused"),
        pytest.param("${UNSET:-x y}", "x y", id="default-for-unset"),
        pytest.param("${EMPTY:-x}", "x", id="default-for-empty"),
        pytest.param("${UNSET:-}", "", id="empty-default"),
        pytest.param("${UNSET:-a:-$b}", "a:-$b", id="default-is-plain-text"),
        pytest.param("[${EMPTY}]", "[]", id="set-but-empty"),
        pytest.param("$5 $BUCKET $$ ${BUCKET} $", "$5 $BUCKET $$ data $", id="lone-dollar"),
        pytest.param("$${BUCKET}", "$data", id="dollar-does-not-escape"),
        pytest.param("${NESTED}", "${BUCKET}", id="value-is-not-substituted-again"),
        pytest.param("a\n${BUCKET}\nb", "a\ndata\nb", id="multiline"),
    ],
)
def test_substitute_env(template, expected):
    assert substitute_env(template) == expected


@pytest.mark.parametrize(
    ("template", "snippet"),
    [
        pytest.param("a ${BUCKET:?message} b", "${BUCKET:?message}", id="required-message"),
        pytest.param("${BUCKET-x}", "${BUCKET-x}", id="unset-default"),
        pytest.param("${BUCKET:+x}", "${BUCKET:+x}", id="alternative"),
        pytest.param("${UNSET:-${BUCKET}}", "${UNSET:-${BUCKET}", id="nested"),
        pytest.param("${UNSET:-{}", "${UNSET:-{}", id="brace-in-default"),
        pytest.param("${1A}", "${1A}", id="bad-name"),
        pytest.param("${}", "${}", id="no-name"),
        pytest.param("${BUCKET} ${BUCKET", "${BUCKET", id="unclosed"),
    ],
)
def test_substitute_env_rejects_other_forms(template, snippet):
    with pytest.raises(ValueError, match=re.escape(f"does not support {snippet!r}")):
        substitute_env(template)


@pytest.mark.parametrize("template", ["", "BUCKET", "$BUCKET"])
def test_substitute_env_needs_a_reference(template):
    with pytest.raises(ValueError, match="needs a variable reference"):
        substitute_env(template)


def test_substitute_env_names_the_unset_variable():
    with pytest.raises(ValueError, match="environment variable 'UNSET' used in \\$envsub is not set"):
        substitute_env("${BUCKET}/${UNSET}")
