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
import re
from unittest import mock

import pytest

from airflow.providers.common.search.log.json_formatter import SearchJSONFormatter

ISO8601_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}[+-]\d{4}$")


@pytest.mark.parametrize("is_v3_3_plus", [True, False])
def test_search_json_formatter_iso8601_and_extras(is_v3_3_plus):
    formatter = SearchJSONFormatter(
        fmt="%(asctime)s %(message)s",
        json_fields=["asctime", "levelname", "message"],
        extras={"dag_id": "sample_dag", "log_id": "sample-log-id"},
    )
    record = logging.LogRecord(
        name="airflow.task",
        level=logging.INFO,
        pathname="sample.py",
        lineno=10,
        msg="hello world",
        args=(),
        exc_info=None,
    )
    with mock.patch(
        "airflow.providers.common.search.log.json_formatter.AIRFLOW_V_3_3_PLUS",
        is_v3_3_plus,
    ):
        formatted = formatter.format(record)

    payload = json.loads(formatted)
    assert payload["message"] == "hello world"
    assert payload["levelname"] == "INFO"
    assert payload["dag_id"] == "sample_dag"
    assert payload["log_id"] == "sample-log-id"
    assert ISO8601_RE.match(payload["asctime"])
