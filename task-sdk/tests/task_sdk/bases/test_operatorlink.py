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

import pytest

from airflow.sdk import StaticOperatorLink
from airflow.sdk.types import TaskInstanceKey


class DocsLink(StaticOperatorLink):
    name = "Docs"
    static_url = "https://docs.example.com/operator"


def test_static_link_returns_its_url():
    ti_key = TaskInstanceKey(dag_id="dag", task_id="task", run_id="run", try_number=1, map_index=-1)

    assert DocsLink().get_link(operator=None, ti_key=ti_key) == "https://docs.example.com/operator"


def test_static_link_without_url_cannot_be_created():
    class NameOnlyLink(StaticOperatorLink):
        name = "Docs"

    with pytest.raises(TypeError, match="static_url"):
        NameOnlyLink()


def test_static_link_without_name_cannot_be_created():
    class UrlOnlyLink(StaticOperatorLink):
        static_url = "https://docs.example.com/operator"

    with pytest.raises(TypeError, match="name"):
        UrlOnlyLink()
