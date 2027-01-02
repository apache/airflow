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

from unittest.mock import MagicMock, patch

import pytest
from pydantic_ai.messages import ImageUrl

from airflow.providers.common.ai.decorators.llm_schema_compare import _LLMSchemaCompareDecoratedOperator
from airflow.providers.common.ai.operators.llm_schema_compare import (
    LLMSchemaCompareOperator,
    SchemaCompareResult,
)
from airflow.providers.common.compat.sdk import DAG, task


def _make_compare_result():
    return SchemaCompareResult(
        mismatches=[],
        summary="Schemas are compatible.",
        compatible=True,
    )


def _make_mock_agent(output: SchemaCompareResult, make_mock_run_result):
    mock_agent = MagicMock(spec=["run_sync", "instrument"])
    mock_agent.run_sync.return_value = make_mock_run_result(output)
    return mock_agent


class TestLLMSchemaCompareDecoratedOperator:
    def test_custom_operator_name(self):
        assert _LLMSchemaCompareDecoratedOperator.custom_operator_name == "@task.llm_schema_compare"

    def test_output_type_rejected(self):
        @task.llm_schema_compare(
            llm_conn_id="my_llm", db_conn_ids=["conn_a", "conn_b"], table_names=["t"], output_type=int
        )
        def my_prompt_fn():
            return "Compare schemas"

        with (
            DAG(dag_id="dag"),
            pytest.raises(TypeError, match="LLMSchemaCompareOperator does not accept 'output_type'"),
        ):
            my_prompt_fn()

    def test_literal_sources_checked_when_task_is_created(self):
        @task.llm_schema_compare(llm_conn_id="my_llm", db_conn_ids=["a"], table_names=["t"])
        def my_prompt_fn():
            return "Compare schemas"

        with DAG(dag_id="dag"), pytest.raises(ValueError, match="at-least two combinations"):
            my_prompt_fn()

    def test_literal_source_types_checked_when_task_is_created(self):
        @task.llm_schema_compare(llm_conn_id="my_llm", db_conn_ids={"a": 1, "b": 2}, table_names=["t"])
        def my_prompt_fn():
            return "Compare schemas"

        with DAG(dag_id="dag"), pytest.raises(ValueError, match="'db_conn_ids' must be a list, got dict"):
            my_prompt_fn()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch.object(
        LLMSchemaCompareOperator, "_build_schema_context", return_value="mocked schema", autospec=True
    )
    def test_execute_calls_callable_and_uses_result_as_prompt(
        self, mock_build_ctx, mock_hook_cls, make_mock_run_result
    ):
        """The user's callable return value becomes the LLM prompt."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            _make_compare_result(), make_mock_run_result
        )

        def my_prompt_fn():
            return "Compare schemas and flag breaking changes"

        op = _LLMSchemaCompareDecoratedOperator(
            task_id="test",
            python_callable=my_prompt_fn,
            llm_conn_id="llm_conn",
            db_conn_ids=["postgres_default", "snowflake_default"],
            table_names=["test_table"],
        )
        result = op.execute(context={})

        assert result["compatible"] is True
        assert op.prompt == "Compare schemas and flag breaking changes"

    @pytest.mark.parametrize(
        "return_value",
        [42, "", "   ", None, b"bytes", bytearray(b"x"), [], ()],
        ids=["non-string", "empty", "whitespace", "none", "bytes", "bytearray", "empty-list", "empty-tuple"],
    )
    def test_execute_raises_on_invalid_prompt(self, return_value):
        """TypeError when the callable returns an unsupported prompt shape."""
        op = _LLMSchemaCompareDecoratedOperator(
            task_id="test",
            python_callable=lambda: return_value,
            llm_conn_id="llm_conn",
            db_conn_ids=["postgres_default", "snowflake_default"],
            table_names=["test_table"],
        )
        with pytest.raises(TypeError, match="must be"):
            op.execute(context={})

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch.object(
        LLMSchemaCompareOperator, "_build_schema_context", return_value="mocked schema", autospec=True
    )
    def test_execute_accepts_sequence_prompt(self, mock_build_ctx, mock_hook_cls, make_mock_run_result):
        """A non-empty Sequence[UserContent] return value is forwarded to run_sync as-is."""
        mock_agent = _make_mock_agent(_make_compare_result(), make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        image = ImageUrl(url="https://example.com/x.png")
        prompt = ["Compare these schemas:", image]

        def my_prompt_fn():
            return prompt

        op = _LLMSchemaCompareDecoratedOperator(
            task_id="test",
            python_callable=my_prompt_fn,
            llm_conn_id="llm_conn",
            db_conn_ids=["postgres_default", "snowflake_default"],
            table_names=["test_table"],
        )
        op.execute(context={})

        assert op.prompt == prompt
        forwarded_prompt = mock_agent.run_sync.call_args[0][0]
        assert forwarded_prompt == prompt

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch.object(
        LLMSchemaCompareOperator, "_build_schema_context", return_value="mocked schema", autospec=True
    )
    def test_execute_merges_op_kwargs_into_callable(
        self, mock_build_ctx, mock_hook_cls, make_mock_run_result, reporting_task_instance
    ):
        """op_kwargs are resolved by the callable to build the prompt."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            _make_compare_result(), make_mock_run_result
        )

        def my_prompt_fn(target_env):
            return f"Compare schemas for {target_env} environment"

        op = _LLMSchemaCompareDecoratedOperator(
            task_id="test",
            python_callable=my_prompt_fn,
            llm_conn_id="llm_conn",
            op_kwargs={"target_env": "production"},
            db_conn_ids=["postgres_default", "snowflake_default"],
            table_names=["test_table"],
        )
        op.execute(context={"task_instance": reporting_task_instance})

        assert op.prompt == "Compare schemas for production environment"

    @patch(
        "airflow.providers.common.ai.operators.llm_schema_compare.LLMSchemaCompareOperator.execute",
        autospec=True,
    )
    def test_execute_renders_only_the_returned_prompt(self, mock_execute):
        """Fields rendered before execute() are not rendered again; only the returned value is."""
        op = _LLMSchemaCompareDecoratedOperator(
            task_id="test",
            python_callable=lambda: "Summarize {{ topic }}",
            llm_conn_id="my_llm",
            system_prompt="{{ note }}",
            db_conn_ids=["postgres_default", "snowflake_default"],
            table_names=["test_table"],
        )
        context = {"topic": "logs", "note": "{{ other }}", "other": "rendered twice"}

        op.render_template_fields(context)
        op.execute(context=context)

        assert op.prompt == "Summarize logs"
        assert op.system_prompt == "{{ other }}"
