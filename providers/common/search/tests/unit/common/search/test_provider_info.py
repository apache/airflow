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

import inspect

import pytest

from airflow.providers.common.search import __version__
from airflow.providers.common.search.get_provider_info import get_provider_info
from airflow.providers.common.search.log import SearchRemoteLogIO, SearchTaskHandler

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS


def test_get_provider_info():
    provider_info = get_provider_info()

    assert provider_info["package-name"] == "apache-airflow-providers-common-search"
    assert provider_info["name"] == "Common Search"
    assert __version__ == "1.0.0"
    assert "remote-logging" not in provider_info
    assert "logging" not in provider_info


def test_search_task_handler_is_abstract():
    assert inspect.isabstract(SearchTaskHandler) is True


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="RemoteLogStreamIO exists only on Airflow 3+")
def test_search_remote_log_io_satisfies_stream_protocol(tmp_path):
    from airflow._shared.logging.remote import RemoteLogStreamIO

    io = SearchRemoteLogIO(base_log_folder=tmp_path)
    assert isinstance(io, RemoteLogStreamIO)
