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

from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec, patch

import cohere
import pytest

from airflow.models import Connection
from airflow.providers.cohere.hooks.cohere import (
    CohereHook,
)
from airflow.providers.common.compat.sdk import BaseHook


class TestCohereHook:
    """
    Test for CohereHook
    """

    def test__get_api_key(self):
        api_key = "test"
        base_url = "http://some_host.com"
        timeout = 150
        with (
            patch.object(
                BaseHook,
                "get_connection",
                autospec=True,
                return_value=Connection(conn_type="cohere", password=api_key, host=base_url),
            ) as get_connection,
            patch("cohere.ClientV2", autospec=True) as client,
        ):
            hook = CohereHook(timeout=timeout)
            _ = hook.get_conn()
            get_connection.assert_called_once_with("cohere_default")
            client.assert_called_once_with(api_key=api_key, timeout=timeout, base_url=base_url)

    @pytest.mark.parametrize(
        ("text_count", "batch_sizes"),
        [(0, [0]), (1, [1]), (96, [96]), (97, [96, 1]), (200, [96, 96, 8])],
    )
    @patch.object(CohereHook, "get_conn", autospec=True)
    def test_create_embeddings_splits_texts_into_batches(self, mock_get_conn, text_count, batch_sizes):
        client = create_autospec(cohere.ClientV2, instance=True)
        client.embed.side_effect = lambda *, texts, **_: SimpleNamespace(
            embeddings=SimpleNamespace(float_=[[float(text)] for text in texts])
        )
        mock_get_conn.return_value = client
        request_options = {"timeout_in_seconds": 10}
        texts = [str(i) for i in range(text_count)]

        result = CohereHook(request_options=request_options).create_embeddings(texts, model="embed-v4.0")

        assert result == [[float(i)] for i in range(text_count)]
        assert [len(call.kwargs["texts"]) for call in client.embed.call_args_list] == batch_sizes
        for call in client.embed.call_args_list:
            assert call.kwargs["model"] == "embed-v4.0"
            assert call.kwargs["request_options"] == request_options

    @patch.object(CohereHook, "get_conn", autospec=True)
    def test_create_embeddings_raises_when_a_batch_has_no_float_embeddings(self, mock_get_conn):
        client = create_autospec(cohere.ClientV2, instance=True)
        client.embed.side_effect = [
            SimpleNamespace(embeddings=SimpleNamespace(float_=[[1.0]] * 96)),
            SimpleNamespace(embeddings=SimpleNamespace(float_=None)),
        ]
        mock_get_conn.return_value = client

        with pytest.raises(ValueError, match="missing float_ field"):
            CohereHook().create_embeddings(["text"] * 97)

    @patch.object(CohereHook, "get_conn", autospec=True)
    def test_rerank(self, mock_get_conn):
        response = MagicMock(spec=["model_dump"])
        response.model_dump.return_value = {
            "id": "rerank-id",
            "results": [{"index": 1, "relevance_score": 0.9}],
        }
        mock_get_conn.return_value.rerank.return_value = response
        request_options = {"timeout_in_seconds": 10}
        hook = CohereHook(request_options=request_options)

        result = hook.rerank(
            query="Where is the capital?",
            documents=["first", "second"],
            model="rerank-v3.5",
            top_n=1,
            max_tokens_per_doc=512,
        )

        mock_get_conn.return_value.rerank.assert_called_once_with(
            query="Where is the capital?",
            documents=["first", "second"],
            model="rerank-v3.5",
            top_n=1,
            max_tokens_per_doc=512,
            request_options=request_options,
        )
        response.model_dump.assert_called_once_with(mode="json")
        assert result == {"id": "rerank-id", "results": [{"index": 1, "relevance_score": 0.9}]}

    @patch.object(CohereHook, "get_conn", autospec=True)
    def test_rerank_uses_default_model_and_omits_unset_limits(self, mock_get_conn):
        response = MagicMock(spec=["model_dump"])
        response.model_dump.return_value = {"results": []}
        mock_get_conn.return_value.rerank.return_value = response
        hook = CohereHook()

        result = hook.rerank(query="Where is the capital?", documents=["first", "second"])

        mock_get_conn.return_value.rerank.assert_called_once_with(
            query="Where is the capital?",
            documents=["first", "second"],
            model="rerank-v3.5",
            request_options=None,
        )
        assert result == {"results": []}
