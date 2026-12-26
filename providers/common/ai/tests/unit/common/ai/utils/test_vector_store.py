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
from llama_index.core.vector_stores import SimpleVectorStore

from airflow.providers.common.ai.utils.vector_store import (
    check_vector_store_factory,
    open_vector_store,
    query_text_problem,
)
from airflow.providers.common.compat.sdk import AirflowFailException

from unit.common.ai.utils.memory_vector_store import MemoryVectorStore


class TestCheckVectorStoreFactory:
    def test_refuses_a_store_built_in_the_dag_file(self):
        with pytest.raises(TypeError, match="must be a function that returns a LlamaIndex vector store"):
            check_vector_store_factory(MemoryVectorStore())


class TestOpenVectorStore:
    def test_returns_the_store_the_function_builds(self):
        store = MemoryVectorStore()

        assert open_vector_store(lambda: store) is store

    def test_fails_when_the_function_returns_something_else(self):
        with pytest.raises(AirflowFailException, match="got NoneType"):
            open_vector_store(lambda: None)

    def test_fails_when_the_store_does_not_keep_the_text(self):
        with pytest.raises(AirflowFailException, match="SimpleVectorStore does not keep each chunk's text"):
            open_vector_store(SimpleVectorStore)


class TestQueryTextProblem:
    @pytest.mark.parametrize(
        ("value", "problem"),
        [
            ("filings/O'Neil 10-K.htm", "a single quote or a backslash"),
            ("C:\\filings\\aapl.htm", "a single quote or a backslash"),
            # A colon that starts a word is a named parameter to SQLAlchemy's text().
            ("doc :1", "a colon that starts a word"),
            ("filings/:aapl.htm", "a colon that starts a word"),
            ("notes (:draft)", "a colon that starts a word"),
            ("AAPL:", None),
            ("s3://filings/aapl.htm", None),
            ("urn:sec:0000320193", None),
            ("10:30 call", None),
            ("a ::b", None),
            ("0000320193/10-K/2025-09-27", None),
        ],
    )
    def test_names_what_a_store_could_misread(self, value, problem):
        assert query_text_problem(value) == problem
