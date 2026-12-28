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
"""Open the LlamaIndex vector store that an embedding or retrieval operator is given."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import AirflowFailException

if TYPE_CHECKING:
    from llama_index.core.vector_stores.types import BasePydanticVectorStore

# How SQLAlchemy's ``text()`` finds a named parameter: a colon that starts a word, as in
# "doc :1" or "path/:x", but not "s3://" or "urn:isbn:1".
_NAMED_PARAMETER = re.compile(r"(?<![:\w\\]):\w+(?![:\w])")


def query_text_problem(value: str) -> str | None:
    """
    Say what in ``value`` a vector store could misread, or return ``None`` if nothing.

    Some stores write a filter's value into their query text as it is, such as SQL built with
    SQLAlchemy's ``text()``, where a single quote ends the value and a colon that starts a word is
    read as a parameter.
    """
    if "'" in value or "\\" in value:
        return "a single quote or a backslash"
    if _NAMED_PARAMETER.search(value):
        return "a colon that starts a word"
    return None


def check_vector_store_factory(vector_store: Any) -> None:
    """Refuse a ``vector_store`` that is not a function, such as a store built in the Dag file."""
    if vector_store is not None and not callable(vector_store):
        raise TypeError(
            "vector_store must be a function that returns a LlamaIndex vector store, got "
            f"{type(vector_store).__name__}. Build the store inside the function, so its connection "
            "is read when the task runs, not when the Dag file is parsed."
        )


def open_vector_store(vector_store: Callable[[], Any]) -> BasePydanticVectorStore:
    """
    Call ``vector_store`` and check what it returns.

    A function that returns something else, or a store that does not keep each chunk's text,
    fails the task without retrying: a retry calls the same function.
    """
    from llama_index.core.vector_stores.types import BasePydanticVectorStore

    store = vector_store()
    if not isinstance(store, BasePydanticVectorStore):
        raise AirflowFailException(
            "vector_store must return a LlamaIndex vector store (BasePydanticVectorStore), "
            f"got {type(store).__name__}."
        )
    if not store.stores_text:
        # LlamaIndex keeps the text of such a store's chunks in a separate document store,
        # which this task does not keep, so retrieval would find chunks without their text.
        raise AirflowFailException(
            f"{type(store).__name__} does not keep each chunk's text, so the chunks could not be "
            "retrieved with it. Use a store that keeps the text, such as PGVectorStore."
        )
    return store
