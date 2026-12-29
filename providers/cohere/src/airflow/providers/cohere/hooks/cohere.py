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
import warnings
from typing import TYPE_CHECKING, Any

import cohere
from cohere.types import UserChatMessageV2

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from cohere.core.request_options import RequestOptions
    from cohere.types import ChatMessages


logger = logging.getLogger(__name__)

# The Cohere API rejects embed requests with more texts than this.
MAX_TEXTS_PER_EMBED_CALL = 96


class CohereHook(BaseHook):
    """
    Use Cohere Python SDK to interact with Cohere platform using API v2.

    .. seealso:: https://docs.cohere.com/docs

    :param conn_id: :ref:`Cohere connection id <howto/connection:cohere>`
    :param timeout: Request timeout in seconds. Optional.
    :param max_retries: Maximal number of retries for requests. Deprecated, use request_options instead. Optional.
    :param request_options: Dictionary for function-specific request configuration. Optional.
    """

    conn_name_attr = "conn_id"
    default_conn_name = "cohere_default"
    conn_type = "cohere"
    hook_name = "Cohere"

    def __init__(
        self,
        conn_id: str = default_conn_name,
        timeout: int | None = None,
        max_retries: int | None = None,
        request_options: RequestOptions | None = None,
    ) -> None:
        super().__init__()
        self.conn_id = conn_id
        self.timeout = timeout
        self.max_retries = max_retries
        self.request_options = request_options
        self._client: cohere.ClientV2 | None = None

        if self.max_retries:
            warnings.warn(
                "Argument `max_retries` is deprecated. Use `request_options` dict for function-specific request configuration.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
            if self.request_options is None:
                self.request_options = {"max_retries": self.max_retries}
            else:
                self.request_options.update({"max_retries": self.max_retries})

    def get_conn(self) -> cohere.ClientV2:
        """Return a new or cached Cohere client instance."""
        if self._client is None:
            # create a new client instance if there is no existing client
            conn = self.get_connection(self.conn_id)
            self._client = cohere.ClientV2(
                api_key=conn.password,
                timeout=self.timeout,
                base_url=conn.host or None,
            )
        return self._client

    def create_embeddings(
        self, texts: list[str], model: str = "embed-multilingual-v3.0"
    ) -> list[list[float]]:
        """
        Create one embedding per text, in the same order.

        The texts are sent in batches of 96, the most that the Cohere API accepts in one call.

        :param texts: The texts to embed.
        :param model: The Cohere embedding model to use.
        """
        logger.info("Creating embeddings with model: %s", model)
        client = self.get_conn()
        embeddings: list[list[float]] = []
        # An empty list still makes one call, so that the API reports the error.
        for start in range(0, len(texts) or 1, MAX_TEXTS_PER_EMBED_CALL):
            response = client.embed(
                texts=texts[start : start + MAX_TEXTS_PER_EMBED_CALL],
                model=model,
                input_type="search_document",
                embedding_types=["float"],
                request_options=self.request_options,
            )
            if response.embeddings.float_ is None:
                raise ValueError("Embeddings response is missing float_ field")
            embeddings.extend(response.embeddings.float_)
        # NOTE: Return type `EmbedByTypeResponseEmbeddings` was removed temporarily due to limitations
        # in XCom serialization/deserialization of complex types like Cohere embeddings and Pydantic models.
        #
        # Tracking issue: https://github.com/apache/airflow/issues/50867
        # Once that issue is resolved, XCom (de)serialization of such types will be supported and
        # we can safely restore the `EmbedByTypeResponseEmbeddings` return type here.
        return embeddings

    def rerank(
        self,
        *,
        query: str,
        documents: list[str],
        model: str = "rerank-v3.5",
        top_n: int | None = None,
        max_tokens_per_doc: int | None = None,
    ) -> dict[str, Any]:
        """Rerank documents by their relevance to a query."""
        rerank_kwargs: dict[str, Any] = {
            "query": query,
            "documents": documents,
            "model": model,
            "request_options": self.request_options,
        }
        if top_n is not None:
            rerank_kwargs["top_n"] = top_n
        if max_tokens_per_doc is not None:
            rerank_kwargs["max_tokens_per_doc"] = max_tokens_per_doc

        response = self.get_conn().rerank(
            **rerank_kwargs,
        )
        return response.model_dump(mode="json")

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        return {
            "hidden_fields": ["schema", "login", "port", "extra"],
            "relabeling": {
                "password": "API Key",
            },
        }

    def test_connection(
        self,
        model: str = "command-r-plus-08-2024",
        messages: ChatMessages | None = None,
    ) -> tuple[bool, str]:
        try:
            if messages is None:
                messages = [UserChatMessageV2(role="user", content="hello world!")]
            self.get_conn().chat(model=model, messages=messages)
            return True, "Connection successfully established."
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"
