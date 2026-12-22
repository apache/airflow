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

from unittest.mock import ANY, MagicMock, patch

import pytest
from pydantic_ai.messages import ImageUrl

from airflow.providers.common.ai.decorators.llm_sql import _LLMSQLDecoratedOperator
from airflow.providers.common.compat.sdk import DAG, task


class TestLLMSQLDecoratedOperator:
    def test_custom_operator_name(self):
        assert _LLMSQLDecoratedOperator.custom_operator_name == "@task.llm_sql"

    def test_output_type_rejected(self):
        @task.llm_sql(llm_conn_id="my_llm", output_type=int)
        def my_prompt_fn():
            return "Get all users"

        with (
            DAG(dag_id="dag"),
            pytest.raises(TypeError, match="LLMSQLQueryOperator does not accept 'output_type'"),
        ):
            my_prompt_fn()

    @pytest.mark.parametrize(
        ("db_conn_id", "schema_context"),
        [
            pytest.param(None, "{{ params.schema_context }}", id="manual_schema"),
            pytest.param(None, None, id="missing_connection"),
            pytest.param("{{ params.db_conn_id }}", None, id="rendered_empty_connection"),
        ],
    )
    @patch(
        "airflow.providers.common.ai.operators.llm_sql.LLMSQLQueryOperator._introspect_schemas", autospec=True
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_schema_context_override_and_connection_validation_after_rendering(
        self, mock_hook_cls, mock_introspect, make_mock_run_result, schema_context, db_conn_id
    ):
        schema = "Table: users\nColumns: id INTEGER"
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("SELECT id FROM users")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        @task.llm_sql(
            llm_conn_id="my_llm",
            db_conn_id=db_conn_id,
            table_names=["users"],
            schema_context=schema_context,
            # Without db_conn_id, checking the SQL against table_names needs a dialect.
            dialect="postgres",
        )
        def build_query():
            return "Get user IDs"

        with DAG(dag_id="sql_schema"):
            op = build_query().operator
        context = {"params": {"db_conn_id": "", "schema_context": schema}}
        op.render_template_fields(context)

        if schema_context:
            assert op.execute(context=context) == "SELECT id FROM users"
            instructions = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs["instructions"]
            assert schema in instructions
        else:
            with pytest.raises(ValueError, match="'db_conn_id' is required when using 'table_names'"):
                op.execute(context=context)
            mock_hook_cls.get_hook.assert_not_called()
        mock_introspect.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_calls_callable_and_uses_result_as_prompt(self, mock_hook_cls, make_mock_run_result):
        """The user's callable return value becomes the LLM prompt."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("SELECT 1")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        def my_prompt_fn():
            return "Get all users"

        op = _LLMSQLDecoratedOperator(task_id="test", python_callable=my_prompt_fn, llm_conn_id="my_llm")
        result = op.execute(context={})

        assert result == "SELECT 1"
        assert op.prompt == "Get all users"
        mock_agent.run_sync.assert_called_once_with(
            "Get all users", usage=ANY, usage_limits=None, cancellation_token=ANY
        )

    @pytest.mark.parametrize(
        "return_value",
        [42, "", "   ", None, b"bytes", bytearray(b"x"), [], ()],
        ids=["non-string", "empty", "whitespace", "none", "bytes", "bytearray", "empty-list", "empty-tuple"],
    )
    def test_execute_raises_on_invalid_prompt(self, return_value):
        """TypeError when the callable returns an unsupported prompt shape."""
        op = _LLMSQLDecoratedOperator(
            task_id="test",
            python_callable=lambda: return_value,
            llm_conn_id="my_llm",
        )
        with pytest.raises(TypeError, match="must be"):
            op.execute(context={})

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_accepts_sequence_prompt(self, mock_hook_cls, make_mock_run_result):
        """A non-empty Sequence[UserContent] return value is forwarded to run_sync as-is."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("SELECT 1")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        image = ImageUrl(url="https://example.com/x.png")
        prompt = ["Write SQL for this diagram:", image]

        def my_prompt_fn():
            return prompt

        op = _LLMSQLDecoratedOperator(task_id="test", python_callable=my_prompt_fn, llm_conn_id="my_llm")
        op.execute(context={})

        assert op.prompt == prompt
        mock_agent.run_sync.assert_called_once_with(
            prompt, usage=ANY, usage_limits=None, cancellation_token=ANY
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_merges_op_kwargs_into_callable(
        self, mock_hook_cls, make_mock_run_result, reporting_task_instance
    ):
        """op_kwargs are resolved by the callable to build the prompt."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("SELECT 1")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        def my_prompt_fn(table_name):
            return f"Get all rows from {table_name}"

        op = _LLMSQLDecoratedOperator(
            task_id="test",
            python_callable=my_prompt_fn,
            llm_conn_id="my_llm",
            op_kwargs={"table_name": "users"},
        )
        op.execute(context={"task_instance": reporting_task_instance})

        assert op.prompt == "Get all rows from users"

    @patch("airflow.providers.common.ai.operators.llm_sql.LLMSQLQueryOperator.execute", autospec=True)
    def test_execute_renders_only_the_returned_prompt(self, mock_execute):
        """Fields rendered before execute() are not rendered again; only the returned value is."""
        op = _LLMSQLDecoratedOperator(
            task_id="test",
            python_callable=lambda: "Summarize {{ topic }}",
            llm_conn_id="my_llm",
            system_prompt="{{ note }}",
        )
        context = {"topic": "logs", "note": "{{ other }}", "other": "rendered twice"}

        op.render_template_fields(context)
        op.execute(context=context)

        assert op.prompt == "Summarize logs"
        assert op.system_prompt == "{{ other }}"
