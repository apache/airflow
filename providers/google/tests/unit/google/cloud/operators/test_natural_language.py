#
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

from unittest.mock import patch

import pytest
from google.api_core.gapic_v1.method import DEFAULT
from google.cloud.language_v1 import (
    AnalyzeEntitiesResponse,
    AnalyzeEntitySentimentResponse,
    AnalyzeSentimentResponse,
    ClassifyTextResponse,
    Document,
    EncodingType,
)

from airflow.providers.google.cloud.operators.natural_language import (
    CloudNaturalLanguageAnalyzeEntitiesOperator,
    CloudNaturalLanguageAnalyzeEntitySentimentOperator,
    CloudNaturalLanguageAnalyzeSentimentOperator,
    CloudNaturalLanguageClassifyTextOperator,
)

DOCUMENT = Document(
    content="Airflow is a platform to programmatically author, schedule and monitor workflows."
)

CLASSIFY_TEXT_RESPONSE = ClassifyTextResponse()
ANALYZE_ENTITIES_RESPONSE = AnalyzeEntitiesResponse()
ANALYZE_ENTITY_SENTIMENT_RESPONSE = AnalyzeEntitySentimentResponse()
ANALYZE_SENTIMENT_RESPONSE = AnalyzeSentimentResponse()

ENCODING_TYPE = EncodingType.UTF32


class TestCloudLanguageAnalyzeEntitiesOperator:
    @patch("airflow.providers.google.cloud.operators.natural_language.CloudNaturalLanguageHook")
    def test_minimal_green_path(self, hook_mock):
        hook_mock.return_value.analyze_entities.return_value = ANALYZE_ENTITIES_RESPONSE
        op = CloudNaturalLanguageAnalyzeEntitiesOperator(task_id="task-id", document=DOCUMENT)
        resp = op.execute({})
        assert resp == {}


class TestCloudLanguageAnalyzeEntitySentimentOperator:
    @patch("airflow.providers.google.cloud.operators.natural_language.CloudNaturalLanguageHook")
    def test_minimal_green_path(self, hook_mock):
        hook_mock.return_value.analyze_entity_sentiment.return_value = ANALYZE_ENTITY_SENTIMENT_RESPONSE
        op = CloudNaturalLanguageAnalyzeEntitySentimentOperator(task_id="task-id", document=DOCUMENT)
        resp = op.execute({})
        assert resp == {}


class TestCloudLanguageAnalyzeSentimentOperator:
    @patch("airflow.providers.google.cloud.operators.natural_language.CloudNaturalLanguageHook")
    def test_minimal_green_path(self, hook_mock):
        hook_mock.return_value.analyze_sentiment.return_value = ANALYZE_SENTIMENT_RESPONSE
        op = CloudNaturalLanguageAnalyzeSentimentOperator(task_id="task-id", document=DOCUMENT)
        resp = op.execute({})
        assert resp == {}


class TestCloudLanguageClassifyTextOperator:
    @patch("airflow.providers.google.cloud.operators.natural_language.CloudNaturalLanguageHook")
    def test_minimal_green_path(self, hook_mock):
        hook_mock.return_value.classify_text.return_value = CLASSIFY_TEXT_RESPONSE
        op = CloudNaturalLanguageClassifyTextOperator(task_id="task-id", document=DOCUMENT)
        resp = op.execute({})
        assert resp == {}


@pytest.mark.parametrize(
    ("operator_class", "hook_method", "response"),
    [
        pytest.param(
            CloudNaturalLanguageAnalyzeEntitiesOperator,
            "analyze_entities",
            ANALYZE_ENTITIES_RESPONSE,
            id="entities",
        ),
        pytest.param(
            CloudNaturalLanguageAnalyzeSentimentOperator,
            "analyze_sentiment",
            ANALYZE_SENTIMENT_RESPONSE,
            id="sentiment",
        ),
    ],
)
@patch("airflow.providers.google.cloud.operators.natural_language.CloudNaturalLanguageHook", autospec=True)
def test_encoding_type_is_passed_to_hook(hook_mock, operator_class, hook_method, response):
    method_mock = getattr(hook_mock.return_value, hook_method)
    method_mock.return_value = response

    operator_class(task_id="task-id", document=DOCUMENT, encoding_type=ENCODING_TYPE).execute({})

    method_mock.assert_called_once_with(
        document=DOCUMENT, encoding_type=ENCODING_TYPE, retry=DEFAULT, timeout=None, metadata=()
    )
