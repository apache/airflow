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

import subprocess
import sys
from datetime import timedelta
from decimal import Decimal
from unittest.mock import ANY, MagicMock, patch
from uuid import uuid4

import pytest
from pydantic_ai import Agent
from pydantic_ai.exceptions import UnexpectedModelBehavior, UsageLimitExceeded
from pydantic_ai.messages import ModelResponse, TextPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.usage import UsageLimits

from airflow.providers.common.ai.mixins.approval import (
    LLMApprovalMixin,
)
from airflow.providers.common.ai.operators.llm import DecisionPolicy
from airflow.providers.common.ai.operators.llm_sql import LLMSQLQueryOperator
from airflow.providers.common.ai.utils.sql_validation import DATAFUSION_DIALECT_READINGS, SQLSafetyError
from airflow.providers.common.ai.utils.usage_budget import USAGE_BUDGET_KEY
from airflow.providers.common.compat.sdk import DAG, BaseHook, TaskDeferred
from airflow.providers.common.sql.config import DataSourceConfig

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS

if AIRFLOW_V_3_3_PLUS:
    # On Airflow 3.3+ require_approval pauses the task in AWAITING_INPUT; older Airflow versions defer to
    # HITLTrigger. Both signals carry method_name/kwargs/timeout, so the approval tests assert
    # against whichever pause signal the running Airflow version uses.
    from airflow.sdk.exceptions import TaskAwaitingInput as ApprovalPauseSignal
else:
    ApprovalPauseSignal = TaskDeferred  # type: ignore[assignment, misc]


def _make_mock_agent(output: str, make_mock_run_result):
    """Create a mock agent that returns the given output string."""
    mock_agent = MagicMock(spec=["run_sync", "instrument", "output_validator"])
    mock_agent.run_sync.return_value = make_mock_run_result(output)
    return mock_agent


def _run_python_without_datafusion(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-c",
            f"""
import builtins

real_import = builtins.__import__


def blocked_import(name, *args, **kwargs):
    if name == "datafusion" or name.startswith("datafusion."):
        raise ModuleNotFoundError("No module named 'datafusion'")
    return real_import(name, *args, **kwargs)


builtins.__import__ = blocked_import
{code}
""",
        ],
        capture_output=True,
        text=True,
        check=False,
    )


class TestDataFusionOptionalDependency:
    def test_relational_sql_imports_do_not_require_datafusion(self):
        result = _run_python_without_datafusion(
            """
from airflow.providers.common.ai.decorators.llm_sql import llm_sql_task
from airflow.providers.common.ai.operators.llm_sql import LLMSQLQueryOperator
"""
        )

        assert result.returncode == 0, result.stderr

    def test_object_storage_error_explains_how_to_install_datafusion(self):
        result = _run_python_without_datafusion(
            """
from airflow.providers.common.ai.operators.llm_sql import LLMSQLQueryOperator
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.config import DataSourceConfig

operator = LLMSQLQueryOperator(
    task_id="test",
    prompt="test",
    llm_conn_id="test",
    datasource_config=DataSourceConfig(
        conn_id="aws_default",
        table_name="sales",
        uri="s3://bucket/sales/",
        format="parquet",
    ),
)

try:
    operator._introspect_object_storage_schema(operator.datasource_config)
except AirflowOptionalProviderFeatureException as error:
    expected = 'pip install "apache-airflow-providers-common-sql[datafusion]"'
    if expected not in str(error):
        raise AssertionError(f"Missing installation guidance in: {{error}}") from error
else:
    raise AssertionError("Expected object-storage introspection to require DataFusion")
"""
        )

        assert result.returncode == 0, result.stderr


class TestStripLLMOutput:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        (
            pytest.param("SELECT 1", "SELECT 1", id="plain_sql"),
            pytest.param("  SELECT 1  ", "SELECT 1", id="leading_trailing_whitespace"),
            pytest.param("```sql\nSELECT 1\n```", "SELECT 1", id="sql_code_fence"),
            pytest.param("```\nSELECT 1\n```", "SELECT 1", id="bare_code_fence"),
            pytest.param("```SQL\nSELECT 1\n```", "SELECT 1", id="uppercase_language_tag"),
            pytest.param(
                "```sql\nSELECT id\nFROM users\nWHERE active\n```",
                "SELECT id\nFROM users\nWHERE active",
                id="multiline_query",
            ),
            pytest.param(
                "```sql\nSELECT 1\n",
                "SELECT 1",
                id="missing_closing_fence",
            ),
            pytest.param(
                "```SELECT 1```",
                "SELECT 1",
                id="single_line_fence_no_language_tag",
            ),
            pytest.param(
                "```SELECT * FROM users LIMIT 10```",
                "SELECT * FROM users LIMIT 10",
                id="single_line_fence_with_query",
            ),
            pytest.param(
                "```sql SELECT 1```",
                "SELECT 1",
                id="single_line_fence_with_language_tag",
            ),
            pytest.param(
                "```SQL SELECT 1```",
                "SELECT 1",
                id="single_line_fence_with_uppercase_language_tag",
            ),
        ),
    )
    def test_strip_llm_output(self, raw, expected):
        assert LLMSQLQueryOperator._strip_llm_output(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "dialect", "expected"),
        (
            pytest.param("```postgres SELECT 1```", "postgres", "SELECT 1", id="dialect_tag_matches"),
            pytest.param(
                "```POSTGRES SELECT 1```", "postgres", "SELECT 1", id="dialect_tag_case_insensitive"
            ),
            pytest.param(
                "```mysql SELECT 1```",
                "postgres",
                "mysql SELECT 1",
                id="dialect_tag_mismatch_left_alone",
            ),
        ),
    )
    def test_strip_llm_output_with_dialect(self, raw, dialect, expected):
        assert LLMSQLQueryOperator._strip_llm_output(raw, dialect=dialect) == expected


class TestLLMSQLQueryOperator:
    def test_inherits_from_llm_operator(self):
        from airflow.providers.common.ai.operators.llm import LLMOperator

        assert issubclass(LLMSQLQueryOperator, LLMOperator)

    def test_output_type_rejected(self):
        with pytest.raises(TypeError, match="LLMSQLQueryOperator does not accept 'output_type'"):
            LLMSQLQueryOperator(task_id="test", prompt="get users", llm_conn_id="my_llm", output_type=int)

    @pytest.mark.parametrize(
        "extra_kwargs",
        [
            pytest.param({}, id="table_names_only"),
            pytest.param(
                {
                    "datasource_config": DataSourceConfig(
                        conn_id="aws_default",
                        table_name="events",
                        uri="s3://bucket/events/",
                        format="parquet",
                    )
                },
                id="with_datasource_config",
            ),
        ],
    )
    @pytest.mark.parametrize("db_conn_id", [None, "{{ params.db_conn_id }}"])
    @pytest.mark.parametrize("schema_context", [None, "{{ params.schema_context }}"])
    @patch.object(LLMSQLQueryOperator, "_create_agent", autospec=True)
    @patch.object(LLMSQLQueryOperator, "_introspect_schemas", autospec=True)
    def test_table_names_without_db_conn_id_fails_before_introspection(
        self, mock_introspect, mock_create_agent, schema_context, db_conn_id, extra_kwargs
    ):
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="get users",
            llm_conn_id="my_llm",
            db_conn_id=db_conn_id,
            table_names=["users"],
            schema_context=schema_context,
            **extra_kwargs,
        )
        op.render_template_fields({"params": {"db_conn_id": "", "schema_context": ""}})

        with pytest.raises(ValueError, match="'db_conn_id' is required when using 'table_names'"):
            op.execute(context={})

        mock_introspect.assert_not_called()
        mock_create_agent.assert_not_called()

    @pytest.mark.parametrize("use_default_args", [False, True], ids=["explicit", "dag_default_args"])
    @pytest.mark.parametrize(
        "schema_context",
        ["Table: users\nColumns: id INTEGER", "{{ params.schema_context }}"],
        ids=["literal_schema", "templated_schema"],
    )
    @patch.object(LLMSQLQueryOperator, "_introspect_schemas", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_manual_schema_overrides_table_names_without_db_conn_id(
        self, mock_hook_cls, mock_introspect, make_mock_run_result, schema_context, use_default_args
    ):
        schema = "Table: users\nColumns: id INTEGER"
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT id FROM users", make_mock_run_result
        )
        table_kwargs = {"table_names": ["users"]}
        with DAG(dag_id="manual_schema", default_args=table_kwargs if use_default_args else {}):
            op = LLMSQLQueryOperator(
                task_id="test",
                prompt="get users",
                llm_conn_id="my_llm",
                schema_context=schema_context,
                **({} if use_default_args else table_kwargs),
            )
        op.render_template_fields({"params": {"schema_context": schema}})

        assert op.table_names == ["users"]
        assert op._get_schema_context() == schema
        assert op.execute(context={}) == "SELECT id FROM users"
        instructions = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs["instructions"]
        assert schema in instructions
        mock_introspect.assert_not_called()

    @patch.object(LLMSQLQueryOperator, "_introspect_schemas", autospec=True)
    def test_empty_rendered_table_names_do_not_require_db_conn_id(self, mock_introspect):
        with DAG(dag_id="empty_tables", render_template_as_native_obj=True):
            op = LLMSQLQueryOperator(
                task_id="test",
                prompt="get users",
                llm_conn_id="my_llm",
                table_names="{{ params.table_names }}",
            )
        op.render_template_fields({"params": {"table_names": []}})

        assert op.table_names == []
        assert op._get_schema_context() == ""
        mock_introspect.assert_not_called()

    @patch.object(LLMSQLQueryOperator, "_introspect_schemas", autospec=True)
    def test_stringified_empty_table_names_require_db_conn_id(self, mock_introspect):
        with DAG(dag_id="stringified_empty_tables"):
            op = LLMSQLQueryOperator(
                task_id="test",
                prompt="get users",
                llm_conn_id="my_llm",
                table_names="{{ params.table_names }}",
            )
        op.render_template_fields({"params": {"table_names": []}})

        assert op.table_names == "[]"
        with pytest.raises(ValueError, match="'db_conn_id' is required when using 'table_names'"):
            op._get_schema_context()
        mock_introspect.assert_not_called()

    def test_template_fields_include_parent_and_sql_specific(self):
        expected = {
            "prompt",
            "llm_conn_id",
            "model_id",
            "fallback_conn_ids",
            "system_prompt",
            "model_settings",
            "usage_limits",
            "db_conn_id",
            "table_names",
            "schema_context",
        }
        assert set(LLMSQLQueryOperator.template_fields) == expected

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_forwards_fallback_conn_ids_to_hook(self, mock_hook_cls, make_mock_run_result):
        """``fallback_conn_ids`` is accepted without a per-subclass code change and reaches the hook."""
        mock_agent = _make_mock_agent("SELECT id FROM users", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Get users",
            llm_conn_id="my_llm",
            schema_context="Table: users\nColumns: id INT",
            fallback_conn_ids=["conn_a", "conn_b"],
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": ["conn_a", "conn_b"]}
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_schema_context(self, mock_hook_cls, make_mock_run_result):
        """Operator uses schema_context and returns generated SQL."""
        mock_agent = _make_mock_agent("SELECT id, name FROM users WHERE active = true", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Get active users",
            llm_conn_id="my_llm",
            schema_context="Table: users\nColumns: id INT, name TEXT, active BOOLEAN",
        )
        result = op.execute(context=_make_context())

        assert result == "SELECT id, name FROM users WHERE active = true"
        mock_agent.run_sync.assert_called_once_with(
            "Get active users", usage=ANY, usage_limits=None, run_id=ANY, cancellation_token=ANY
        )

    @pytest.mark.parametrize("model_name", ["gpt-5", None])
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_run_usage_run_id_and_model_name_pushed_to_xcom(
        self, mock_hook_cls, make_reporting_agent, reporting_task_instance, model_name
    ):
        mock_agent, expected_pushes = make_reporting_agent("SELECT 1", model_name=model_name)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMSQLQueryOperator(task_id="test", prompt="Get one", llm_conn_id="my_llm")
        ti = reporting_task_instance

        op.execute(context={"task_instance": ti})

        assert {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list} == expected_pushes

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_coerces_usage_limits_dict_before_run_sync(
        self, mock_hook_cls, make_mock_run_result, usage_budget_context
    ):
        """A dict ``usage_limits`` is coerced into a real ``UsageLimits`` before ``run_sync``."""
        mock_agent = _make_mock_agent("SELECT id, name FROM users WHERE active = true", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Get active users",
            llm_conn_id="my_llm",
            schema_context="Table: users\nColumns: id INT, name TEXT, active BOOLEAN",
            usage_limits={"cost_limit": "0.5"},
        )
        op.execute(context=usage_budget_context)

        _, kwargs = mock_agent.run_sync.call_args
        assert kwargs["usage_limits"].cost_limit == Decimal("0.5")

    @patch.object(LLMSQLQueryOperator, "_get_schema_context", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unparsable_usage_limits_fails_before_schema_introspection(
        self, mock_hook_cls, mock_schema_context
    ):
        """``_get_schema_context`` queries every configured connection, so a
        ``usage_limits`` value that cannot be coerced has to fail ahead of it
        rather than after the expensive part has already run."""
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Get active users",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": ""},
        )

        with pytest.raises(ValueError, match=r"usage_limits\['cost_limit'\]"):
            op.execute(context={})

        mock_schema_context.assert_not_called()
        mock_hook_cls.get_hook.return_value.create_agent.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_validation_blocks_unsafe_sql(self, mock_hook_cls, make_mock_run_result):
        """Validation catches unsafe SQL generated by the LLM."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "DROP TABLE users", make_mock_run_result
        )

        op = LLMSQLQueryOperator(task_id="test", prompt="Delete everything", llm_conn_id="my_llm")

        with pytest.raises(SQLSafetyError, match="not allowed"):
            op.execute(context=_make_context())

    @pytest.mark.parametrize(
        ("allowed_functions", "passes"),
        [
            pytest.param(None, False, id="not-allowed"),
            pytest.param(["READ_PARQUET"], True, id="allowed-case-insensitive"),
            pytest.param(["read_csv"], False, id="other-function-allowed"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_allowed_functions_let_listed_engine_function_through(
        self, mock_hook_cls, make_mock_run_result, allowed_functions, passes
    ):
        sql = "SELECT * FROM read_parquet('x.parquet')"
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            sql, make_mock_run_result
        )
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Read the file",
            llm_conn_id="my_llm",
            schema_context="Table: t\nColumns: id INT",
            dialect="duckdb",
            allowed_functions=allowed_functions,
        )

        if passes:
            assert op.execute(context=_make_context()) == sql
        else:
            with pytest.raises(
                SQLSafetyError, match="READ_PARQUET.* is not allowed in read-only mode on duckdb"
            ):
                op.execute(context=_make_context())

    @pytest.mark.parametrize(
        ("allowed_functions", "passes"),
        [
            pytest.param(None, False, id="not-allowed"),
            pytest.param(["read_parquet"], True, id="allowed"),
        ],
    )
    @patch.object(LLMSQLQueryOperator, "_clear_usage_budget", autospec=True)
    @patch.object(LLMSQLQueryOperator, "_complete_review", autospec=True)
    def test_execute_complete_allowed_functions_apply_to_reviewed_sql(
        self, mock_complete_review, _mock_clear_budget, allowed_functions, passes
    ):
        reviewed = "SELECT * FROM read_parquet('x.parquet')"
        mock_complete_review.return_value = reviewed
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Read the file",
            llm_conn_id="my_llm",
            dialect="duckdb",
            allowed_functions=allowed_functions,
        )

        if passes:
            assert op.execute_complete({}, generated_output="SELECT 1", event={}) == reviewed
        else:
            with pytest.raises(
                SQLSafetyError, match="READ_PARQUET.* is not allowed in read-only mode on duckdb"
            ):
                op.execute_complete({}, generated_output="SELECT 1", event={})

    @patch.object(
        LLMSQLQueryOperator,
        "_introspect_object_storage_schema",
        autospec=True,
        return_value=[{"name": "path", "type": "string"}],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_datasource_config_reads_sql_as_datafusion(
        self, mock_hook_cls, mock_introspect, make_mock_run_result
    ):
        """DataFusion runs the SQL, so a string ending in a backslash is not read the MySQL way."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 'C:\\' AS p", make_mock_run_result
        )
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            datasource_config=DataSourceConfig(
                conn_id="aws_default", table_name="files", uri="s3://bucket/files/", format="parquet"
            ),
        )

        assert op.execute(context=_make_context()) == "SELECT 'C:\\' AS p"

    @pytest.mark.parametrize(
        ("db_conn_id", "expected"),
        [
            pytest.param(None, DATAFUSION_DIALECT_READINGS, id="datasource-only"),
            pytest.param("postgres_default", None, id="with-db-connection"),
        ],
    )
    def test_dialect_readings_follow_where_the_sql_runs(self, db_conn_id, expected):
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            db_conn_id=db_conn_id,
            datasource_config=DataSourceConfig(
                conn_id="aws_default", table_name="files", uri="s3://bucket/files/", format="parquet"
            ),
        )

        assert op._dialect_readings == expected

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_validation_disabled(self, mock_hook_cls, make_mock_run_result):
        """When validate_sql=False, unsafe SQL is returned without checks."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "DROP TABLE users", make_mock_run_result
        )

        op = LLMSQLQueryOperator(task_id="test", prompt="Drop it", llm_conn_id="my_llm", validate_sql=False)
        result = op.execute(context=_make_context())

        assert result == "DROP TABLE users"

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_passes_model_settings_and_output_retries(self, mock_hook_cls, make_mock_run_result):
        """model_settings and output_retries inherited from LLMOperator reach create_agent."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            model_settings={"temperature": 0},
            output_retries=3,
        )
        op.execute(context=_make_context())

        create_agent_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_agent_call.kwargs["retries"] == 3
        assert create_agent_call.kwargs["model_settings"] == {"temperature": 0}

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_system_prompt_appended_to_sql_instructions(self, mock_hook_cls, make_mock_run_result):
        """User-provided system_prompt is appended to built-in SQL safety prompt."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            system_prompt="Always use LEFT JOINs.",
        )
        op.execute(context=_make_context())

        instructions = mock_hook_cls.get_hook.return_value.create_agent.call_args[1]["instructions"]
        assert "Always use LEFT JOINs." in instructions
        # Built-in SQL safety prompt should still be present
        assert "Generate only SELECT queries" in instructions
        assert "Never generate data modification" in instructions
        assert "Do not include SQL comments" in instructions


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
class TestLLMSQLQueryOperatorUsageBudget:
    @staticmethod
    def _make_operator(**kwargs):
        return LLMSQLQueryOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            schema_context="Table: users\nColumns: id INT",
            usage_limits=UsageLimits(request_limit=2),
            **kwargs,
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_earlier_attempts_usage_counts_against_the_limit(
        self, mock_hook_cls, task_state_store_accessor, seed_usage_budget, usage_budget_context
    ):
        seed_usage_budget(task_state_store_accessor, requests=2)
        calls = []

        def respond(messages, info):
            calls.append(messages)
            return ModelResponse(parts=[TextPart(content="SELECT 1")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            self._make_operator().execute(usage_budget_context)

        assert calls == []

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unsafe_generated_sql_keeps_the_budget(
        self,
        mock_hook_cls,
        make_mock_run_result,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "DROP TABLE users", make_mock_run_result
        )

        with pytest.raises(SQLSafetyError, match="not allowed"):
            self._make_operator().execute(usage_budget_context)

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is not None

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_successful_run_clears_the_budget(
        self,
        mock_hook_cls,
        make_mock_run_result,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )

        assert self._make_operator().execute(usage_budget_context) == "SELECT 1"

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is None

    @staticmethod
    def _make_reviewed_event(sql):
        return {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "dba"},
            "params_input": {"output": sql},
        }

    def test_execute_complete_keeps_the_budget_when_revalidation_fails(
        self, task_state_store_accessor, seed_usage_budget, usage_budget_context
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        op = self._make_operator(allow_modifications=True)

        with pytest.raises(SQLSafetyError, match="not allowed"):
            op.execute_complete(
                usage_budget_context,
                generated_output="SELECT 1",
                event=self._make_reviewed_event("DROP TABLE users"),
            )

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is not None

    def test_execute_complete_clears_the_budget_once_the_reviewed_sql_is_valid(
        self, task_state_store_accessor, seed_usage_budget, usage_budget_context
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        op = self._make_operator(allow_modifications=True)

        result = op.execute_complete(
            usage_budget_context,
            generated_output="SELECT 1",
            event=self._make_reviewed_event("SELECT id FROM users"),
        )

        assert result == "SELECT id FROM users"
        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is None


class TestLLMSQLQueryOperatorSchemaIntrospection:
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_introspect_schemas_via_db_hook(self, mock_hook_cls, make_mock_run_result):
        """db_conn_id + table_names triggers schema introspection."""
        mock_agent = _make_mock_agent("SELECT id FROM users", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.return_value = [
            {"name": "id", "type": "INTEGER"},
            {"name": "name", "type": "VARCHAR"},
        ]
        mock_db_hook.dialect_name = "postgresql"

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Get user IDs",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["users"],
        )

        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            result = op.execute(context=_make_context())

        assert result == "SELECT id FROM users"
        mock_db_hook.get_table_schema.assert_called_once_with("users")

        # Verify the system prompt contains the schema info
        instructions = mock_hook_cls.get_hook.return_value.create_agent.call_args[1]["instructions"]
        assert "users" in instructions
        assert "id INTEGER" in instructions

    def test_introspect_raises_when_no_tables_found(self):
        """Raise ValueError when all requested tables return empty columns."""
        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.return_value = []

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["nonexistent_table"],
        )

        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            with pytest.raises(ValueError, match="None of the requested tables"):
                op._introspect_schemas()

    def test_schema_context_overrides_introspection(self):
        """schema_context takes priority over db_conn_id introspection."""
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["users"],
            schema_context="My custom schema info",
        )
        assert op._get_schema_context() == "My custom schema info"

    @patch(
        "airflow.providers.common.sql.datafusion.engine.DataFusionEngine",
        autospec=True,
    )
    def test_introspect_object_storage_schema(self, mock_engine_cls):
        """_introspect_object_storage_schema registers datasource and returns schema."""
        mock_engine = mock_engine_cls.return_value
        mock_schema = [
            {"name": "cust_id", "type": "int64"},
            {"name": "name", "type": "string"},
            {"name": "amount", "type": "float64"},
        ]
        mock_engine.get_table_schema.return_value = mock_schema

        ds_config = DataSourceConfig(
            conn_id="aws_default",
            table_name="sales",
            uri="s3://bucket/data/",
            format="parquet",
        )
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            datasource_config=ds_config,
        )
        result = op._introspect_object_storage_schema(ds_config)

        mock_engine.register_datasource.assert_called_once_with(ds_config)
        mock_engine.get_table_schema.assert_called_once_with("sales")
        assert result == mock_schema

    @patch(
        "airflow.providers.common.sql.datafusion.engine.DataFusionEngine",
        autospec=True,
    )
    def test_introspect_schemas_with_db_and_datasource_config(self, mock_engine_cls):
        """_introspect_schemas includes both db table and object storage schema."""
        mock_engine = mock_engine_cls.return_value
        mock_schema = [{"name": "col_a", "type": "int64"}, {"name": "col_b", "type": "string"}]
        mock_engine.get_table_schema.return_value = mock_schema

        ds_config = DataSourceConfig(
            conn_id="aws_default",
            table_name="remote_table",
            uri="s3://bucket/path/",
            format="csv",
        )
        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.return_value = [
            {"name": "id", "type": "INTEGER"},
        ]

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["local_table"],
            datasource_config=ds_config,
        )

        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            result = op._introspect_schemas()

        assert "Table: local_table" in result
        assert "id INTEGER" in result
        assert "Table: remote_table" in result
        assert "col_a int64, col_b string" in result

    @patch(
        "airflow.providers.common.sql.datafusion.engine.DataFusionEngine",
        autospec=True,
    )
    def test_introspect_schemas_datasource_config_without_db_tables(self, mock_engine_cls):
        """Object-storage schema context does not require a database connection."""
        mock_engine = mock_engine_cls.return_value
        mock_schema = [{"name": "ts", "type": "TIMESTAMP"}, {"name": "value", "type": "DOUBLE"}]
        mock_engine.get_table_schema.return_value = mock_schema

        ds_config = DataSourceConfig(
            conn_id="aws_default",
            table_name="s3_data",
            uri="s3://bucket/metrics/",
            format="parquet",
        )
        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            table_names=[],
            datasource_config=ds_config,
        )
        result = op._get_schema_context()

        assert "Table: s3_data" in result
        assert "ts TIMESTAMP, value DOUBLE" in result

    def test_introspect_schemas_raises_when_no_tables_and_no_datasource(self):
        """ValueError is raised when no db tables return schema and no datasource_config is set."""
        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.return_value = []

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["missing_table"],
        )

        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            with pytest.raises(ValueError, match="None of the requested tables"):
                op._introspect_schemas()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.sql.datafusion.engine.DataFusionEngine",
        autospec=True,
    )
    def test_execute_with_datasource_config_and_db_tables(
        self, mock_engine_cls, mock_hook_cls, make_mock_run_result
    ):
        """Full execute flow with both db tables and object storage datasource."""
        mock_engine = mock_engine_cls.return_value
        mock_schema = [{"name": "event", "type": "TEXT"}, {"name": "ts", "type": "TIMESTAMP"}]
        mock_engine.get_table_schema.return_value = mock_schema

        mock_agent = _make_mock_agent(
            "SELECT u.id, e.event FROM users u JOIN events e ON u.id = e.user_id", make_mock_run_result
        )
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        ds_config = DataSourceConfig(
            conn_id="aws_default",
            table_name="events",
            uri="s3://bucket/events/",
            format="parquet",
        )
        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.return_value = [
            {"name": "id", "type": "INTEGER"},
            {"name": "name", "type": "VARCHAR"},
        ]
        mock_db_hook.dialect_name = "postgresql"

        op = LLMSQLQueryOperator(
            task_id="test",
            prompt="Join users with events",
            llm_conn_id="my_llm",
            db_conn_id="pg_default",
            table_names=["users"],
            datasource_config=ds_config,
        )

        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            result = op.execute(context=_make_context())

        assert "SELECT" in result
        instructions = mock_hook_cls.get_hook.return_value.create_agent.call_args[1]["instructions"]
        assert "users" in instructions
        assert "events" in instructions
        assert "event TEXT, ts TIMESTAMP" in instructions


_OUTSIDE = "references tables that are not in table_names or datasource_config: "
_UNVERIFIABLE = "cannot be checked against table_names and datasource_config"
_UNQUOTED_HINT = " If a table name does not need quotes, ask for unquoted table names in system_prompt."
_ADD_TO_TABLE_NAMES = "add them to table_names."
_ADD_WITH_SCHEMA_CONTEXT = "add them to table_names and describe the tables in schema_context."
_TABLE_WARNINGS_LINK = (
    "See https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm_sql.html"
    "#howto-operator-llm-sql-table-warnings"
)


def _datasource(table_name: str) -> DataSourceConfig:
    return DataSourceConfig(
        conn_id="aws_default", table_name=table_name, uri=f"s3://bucket/{table_name}/", format="parquet"
    )


def _make_scoped_operator(**overrides) -> LLMSQLQueryOperator:
    kwargs = {
        "task_id": "t",
        "prompt": "p",
        "llm_conn_id": "c",
        "dialect": "postgres",
        "schema_context": "Table: orders",
        **overrides,
    }
    return LLMSQLQueryOperator(**kwargs)


def _get_scope_warnings(caplog) -> list[str]:
    """Every message the table check logs names table_names."""
    return [message for message in caplog.messages if "table_names" in message]


class TestLLMSQLQueryOperatorTableScope:
    """SQL reaching past table_names and datasource_config.table_name is logged, not refused."""

    @staticmethod
    def _execute(mock_hook_cls, make_mock_run_result, sql, **kwargs):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            sql, make_mock_run_result
        )
        return _make_scoped_operator(**kwargs).execute(context={})

    @pytest.mark.parametrize(
        ("sql", "warning"),
        [
            pytest.param("SELECT * FROM salaries", f"{_OUTSIDE}salaries.", id="other-table"),
            pytest.param(
                "SELECT * FROM orders o JOIN salaries s ON o.id = s.id", f"{_OUTSIDE}salaries.", id="join"
            ),
            pytest.param(
                "SELECT * FROM orders WHERE id IN (SELECT id FROM salaries)",
                f"{_OUTSIDE}salaries.",
                id="subquery",
            ),
            pytest.param(
                "SELECT id FROM orders UNION SELECT id FROM salaries", f"{_OUTSIDE}salaries.", id="union"
            ),
            pytest.param("SELECT * FROM sales.orders", f"{_OUTSIDE}sales.orders.", id="other-schema"),
            pytest.param(
                "SELECT * FROM otherdb.public.orders", f"{_OUTSIDE}otherdb.public.orders.", id="catalog"
            ),
            pytest.param(
                "SELECT table_name FROM information_schema.tables",
                f"{_OUTSIDE}information_schema.tables.",
                id="information-schema",
            ),
            pytest.param("SELECT * FROM pg_catalog.pg_tables", f"{_OUTSIDE}pg_catalog", id="pg-catalog"),
            pytest.param('SELECT * FROM "orders"', _UNVERIFIABLE, id="quoted-table"),
            pytest.param("SELECT age(created_at) FROM orders", _UNVERIFIABLE, id="unrecognized-function"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_sql_outside_table_names_is_returned_with_a_warning(
        self, mock_hook_cls, make_mock_run_result, caplog, sql, warning
    ):
        assert self._execute(mock_hook_cls, make_mock_run_result, sql, table_names=["orders"]) == sql

        assert any(warning in message for message in _get_scope_warnings(caplog))
        # A warning is not sent back to the model, so it costs no extra call.
        agent = mock_hook_cls.get_hook.return_value.create_agent.return_value
        agent.run_sync.assert_called_once()
        agent.output_validator.assert_not_called()

    @pytest.mark.parametrize(
        ("dialect", "sql"),
        [
            pytest.param("postgres", "SELECT age(created_at) FROM salaries", id="unrecognized-function"),
            pytest.param(
                "snowflake",
                "SELECT * FROM salaries, TABLE(FLATTEN(input => salaries.tags))",
                id="table-row-source",
            ),
            pytest.param("sqlite", "SELECT * FROM salaries WHERE id IN payroll", id="in-table-name"),
        ],
    )
    def test_uncheckable_construct_does_not_hide_an_outside_table(self, caplog, dialect, sql):
        op = _make_scoped_operator(table_names=["orders"], dialect=dialect)

        op._check_sql(sql)

        warnings = _get_scope_warnings(caplog)
        assert any(_UNVERIFIABLE in message for message in warnings)
        assert any(f"{_OUTSIDE}salaries." in message for message in warnings)

    @pytest.mark.parametrize(
        ("dialect", "sql", "named", "hint"),
        [
            pytest.param(
                "postgres",
                'SELECT * FROM "salaries"',
                'a quoted identifier ("salaries")',
                _UNQUOTED_HINT,
                id="quoted",
            ),
            pytest.param(
                "mysql",
                "SELECT * FROM `orders`",
                "a quoted identifier (`orders`)",
                _UNQUOTED_HINT,
                id="quoted-declared-table",
            ),
            pytest.param(
                "sqlite",
                "SELECT * FROM orders WHERE id IN payroll",
                "an IN <table name> form (payroll)",
                "",
                id="in-table-name",
            ),
        ],
    )
    def test_uncheckable_source_is_named_in_the_warning(self, caplog, dialect, sql, named, hint):
        op = _make_scoped_operator(table_names=["orders"], dialect=dialect)

        op._check_sql(sql)

        [message] = _get_scope_warnings(caplog)
        assert named in message
        assert message.endswith(f"Set allowed_tables to reject such SQL.{hint}")

    @pytest.mark.parametrize(
        ("table", "is_catalog_qualified"),
        [("proj.ds.salaries", True), ("ds.salaries", False)],
    )
    def test_catalog_qualified_name_is_not_suggested_for_table_names(
        self, caplog, table, is_catalog_qualified
    ):
        op = _make_scoped_operator(table_names=["orders"], dialect="bigquery")

        op._check_sql(f"SELECT * FROM {table}")

        [message] = _get_scope_warnings(caplog)
        assert f"{_OUTSIDE}{table}." in message
        assert ("ask for names without one in system_prompt." in message) is is_catalog_qualified
        assert ("add them to table_names" in message) is not is_catalog_qualified

    def test_unprintable_table_name_is_escaped_in_the_warning(self, caplog):
        op = _make_scoped_operator(table_names=["orders"])

        op._check_sql("WITH Sal\u202eary AS (SELECT * FROM orders) SELECT * FROM sal\u202eary")

        [message] = _get_scope_warnings(caplog)
        assert f"{_OUTSIDE}sal\\u202eary." in message
        assert "write Sal\\u202eary." in message
        assert "\u202e" not in message

    @pytest.mark.parametrize(
        ("sql", "names", "fix"),
        [
            pytest.param(
                "WITH Recent AS (SELECT * FROM orders) SELECT * FROM recent",
                "recent",
                "To read the CTE, write Recent.",
                id="cte-only",
            ),
            pytest.param(
                "WITH Recent AS (SELECT * FROM orders) SELECT * FROM recent, salaries",
                "recent, salaries",
                "To read the CTE, write Recent.",
                id="cte-and-table",
            ),
        ],
    )
    def test_outside_table_warning_explains_a_cte_spelled_in_another_case(self, caplog, sql, names, fix):
        op = _make_scoped_operator(table_names=["orders"])

        op._check_sql(sql)

        [message] = _get_scope_warnings(caplog)
        assert f"{_OUTSIDE}{names}." in message
        assert f"{fix} {_TABLE_WARNINGS_LINK}" in message

    @pytest.mark.parametrize(
        ("sql", "match"),
        [
            pytest.param("SELECT * FROM salaries", "not in allowed_tables: salaries\\.", id="other-table"),
            pytest.param('SELECT * FROM "orders"', "cannot be checked against allowed_tables", id="quoted"),
            pytest.param(
                "SELECT age(created_at) FROM orders",
                "cannot be checked against allowed_tables",
                id="unrecognized-function",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_allowed_tables_refuses_what_table_names_only_logs(
        self, mock_hook_cls, make_mock_run_result, sql, match
    ):
        with pytest.raises(SQLSafetyError, match=match):
            self._execute(
                mock_hook_cls, make_mock_run_result, sql, table_names=["orders"], allowed_tables=["orders"]
            )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_statement_checks_still_fail_with_only_table_names(self, mock_hook_cls, make_mock_run_result):
        with pytest.raises(SQLSafetyError, match="SQL comments"):
            self._execute(
                mock_hook_cls, make_mock_run_result, "SELECT * FROM orders -- note", table_names=["orders"]
            )

    @pytest.mark.parametrize(
        ("kwargs", "sql"),
        [
            pytest.param({}, "SELECT * FROM salaries", id="no-scope"),
            pytest.param(
                {"table_names": ["orders"], "validate_sql": False},
                "SELECT * FROM salaries",
                id="not-validated",
            ),
            pytest.param({"table_names": ["orders"]}, "SELECT * FROM ORDERS", id="case-insensitive"),
            pytest.param({"table_names": ["ORDERS"]}, "SELECT * FROM orders", id="case-insensitive-entry"),
            pytest.param(
                {"table_names": ["sales.orders"]}, "SELECT * FROM sales.orders", id="schema-qualified"
            ),
            pytest.param({"table_names": ("orders",)}, "SELECT * FROM orders", id="tuple"),
            pytest.param(
                {"table_names": ["orders"]},
                "WITH salaries AS (SELECT * FROM orders) SELECT * FROM salaries",
                id="cte-named-like-another-table",
            ),
            pytest.param(
                {"table_names": ["orders"], "allowed_functions": ["AGE"]},
                "SELECT age(created_at) FROM orders",
                id="allowed-function",
            ),
            pytest.param(
                {"table_names": ["orders"], "default_schema": "public"},
                "SELECT * FROM public.orders",
                id="default-schema-qualified-reference",
            ),
            pytest.param(
                {"table_names": ["public.orders"], "default_schema": "public"},
                "SELECT * FROM orders",
                id="default-schema-qualified-entry",
            ),
            pytest.param(
                {"table_names": ["users"], "datasource_config": _datasource("events")},
                "SELECT u.id FROM users u JOIN events e ON u.id = e.user_id",
                id="both-sources",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_sql_inside_or_without_a_scope_is_returned_without_a_warning(
        self, mock_hook_cls, make_mock_run_result, caplog, kwargs, sql
    ):
        assert self._execute(mock_hook_cls, make_mock_run_result, sql, **kwargs) == sql
        assert _get_scope_warnings(caplog) == []

    @pytest.mark.parametrize("dialect", [None, "postgres"])
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_datasource_config_sets_the_scope(self, mock_hook_cls, make_mock_run_result, caplog, dialect):
        kwargs = {"datasource_config": _datasource("survey"), "dialect": dialect}
        sql = 'SELECT "How old are you?" FROM survey'

        assert self._execute(mock_hook_cls, make_mock_run_result, sql, **kwargs) == sql
        assert _get_scope_warnings(caplog) == []

        self._execute(mock_hook_cls, make_mock_run_result, "SELECT * FROM secrets", **kwargs)
        assert any(f"{_OUTSIDE}secrets." in message for message in _get_scope_warnings(caplog))

    @pytest.mark.parametrize(
        "call", ["now()", "date_part('year', ts)", "to_timestamp(ts)", "to_date(ts, 'YYYY')"]
    )
    def test_datasource_without_a_dialect_recognizes_datafusion_functions(self, caplog, call):
        op = _make_scoped_operator(datasource_config=_datasource("survey"), dialect=None)

        op._check_sql(f"SELECT {call} FROM survey")
        assert _get_scope_warnings(caplog) == []

        op._check_sql(f"SELECT {call} FROM secrets")
        assert any(f"{_OUTSIDE}secrets." in message for message in _get_scope_warnings(caplog))

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM dblink('h', 'SELECT 1') AS t(x int)",
            "SELECT pg_read_file('/etc/passwd') FROM orders",
            "SELECT query_to_xml('SELECT * FROM salaries', true, false, '') FROM orders",
        ],
    )
    def test_table_names_do_not_relax_read_only_checks(self, sql):
        op = _make_scoped_operator(table_names=["orders"])
        with pytest.raises(SQLSafetyError, match="not allowed in read-only mode"):
            op._check_sql(sql)

    def test_unrecognized_function_warning_does_not_name_allowed_tables_as_the_list(self, caplog):
        op = _make_scoped_operator(table_names=["orders"])

        op._check_sql("SELECT age(created_at) FROM orders")

        [message] = _get_scope_warnings(caplog)
        assert "function(s) the parser cannot verify (age)" in message

    @pytest.mark.parametrize("scope", ["allowed_tables", "table_names"])
    def test_allowed_functions_generator_is_kept(self, caplog, scope):
        op = _make_scoped_operator(**{scope: ["orders"]}, allowed_functions=(name for name in ["age"]))

        # Twice, since the names are read again on every check.
        op._check_sql("SELECT age(created_at) FROM orders")
        op._check_sql("SELECT age(created_at) FROM orders")

        assert _get_scope_warnings(caplog) == []

    def test_generator_passes_allowed_tables_on_a_dialect_that_has_it(self):
        op = _make_scoped_operator(
            allowed_tables=["orders"], allowed_functions=["split_to_table"], dialect="snowflake"
        )

        op._check_sql("SELECT * FROM orders o, LATERAL split_to_table(o.a, ',') s")

    def test_generator_is_refused_by_allowed_tables_on_a_dialect_without_it(self):
        op = _make_scoped_operator(
            allowed_tables=["orders"], allowed_functions=["split_to_table"], dialect="postgres"
        )

        with pytest.raises(SQLSafetyError, match="a LATERAL or APPLY source"):
            op._check_sql("SELECT * FROM orders o, LATERAL split_to_table(o.a, ',') s")

    @pytest.mark.parametrize(("dialect", "warns"), [("snowflake", False), ("postgres", True)])
    def test_generator_warning_follows_the_dialect(self, caplog, dialect, warns):
        op = _make_scoped_operator(
            table_names=["orders"], allowed_functions=["split_to_table"], dialect=dialect
        )

        op._check_sql("SELECT * FROM orders o, LATERAL split_to_table(o.a, ',') s")

        assert any(_UNVERIFIABLE in message for message in _get_scope_warnings(caplog)) is warns

    def test_default_schema_does_not_cover_other_schemas(self, caplog):
        op = _make_scoped_operator(table_names=["orders"], default_schema="public")

        op._check_sql("SELECT * FROM sales.orders")

        [message] = _get_scope_warnings(caplog)
        assert f"{_OUTSIDE}sales.orders." in message
        assert message.endswith(f"{_ADD_WITH_SCHEMA_CONTEXT} {_TABLE_WARNINGS_LINK}")

    @pytest.mark.parametrize(
        ("db_conn_id", "table", "fix"),
        [
            pytest.param("db", "salaries", _ADD_TO_TABLE_NAMES, id="introspectable"),
            pytest.param(None, "salaries", _ADD_WITH_SCHEMA_CONTEXT, id="no-db-conn-id"),
            pytest.param("db", "sales.salaries", _ADD_WITH_SCHEMA_CONTEXT, id="schema-qualified"),
        ],
    )
    def test_add_to_table_names_fix_names_schema_context_when_needed(self, caplog, db_conn_id, table, fix):
        op = _make_scoped_operator(table_names=["orders"], db_conn_id=db_conn_id)

        op._check_sql(f"SELECT * FROM {table}")

        [message] = _get_scope_warnings(caplog)
        assert message.endswith(f"{fix} {_TABLE_WARNINGS_LINK}")

    def test_default_schema_is_stripped(self):
        op = _make_scoped_operator(allowed_tables=["orders"], default_schema=" public ")

        op._check_sql("SELECT * FROM public.orders")

    @pytest.mark.parametrize(
        ("kwargs", "warning"),
        [
            pytest.param({"table_names": ""}, "table_names is empty ('')", id="empty-string"),
            pytest.param({"table_names": "  "}, "table_names is empty ('  ')", id="whitespace"),
            pytest.param({"table_names": []}, "table_names is empty ([])", id="empty-list"),
            pytest.param({"table_names": "orders"}, "got the string 'orders'", id="string"),
            pytest.param(
                {"table_names": "orders", "datasource_config": _datasource("orders")},
                "not checked against table_names and datasource_config.",
                id="string-with-datasource",
            ),
            pytest.param({"table_names": [1]}, "entries must be strings, got 1.", id="not-a-string"),
            pytest.param({"table_names": [None]}, "entries must be strings, got None.", id="none-entry"),
            pytest.param({"table_names": ["orders", 1]}, "entries must be strings, got 1.", id="mixed"),
            pytest.param(
                {"table_names": ["db.sales.orders"]},
                "Only 'table' or 'schema.table' names can be compared, got 'db.sales.orders'.",
                id="three-parts",
            ),
            pytest.param({"table_names": [".orders"]}, "got '.orders'.", id="empty-schema"),
            pytest.param(
                {"table_names": ["orders"], "dialect": None},
                "No SQL dialect could be resolved",
                id="no-dialect",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unusable_scope_is_logged_and_the_sql_returned(
        self, mock_hook_cls, make_mock_run_result, caplog, kwargs, warning
    ):
        sql = "SELECT * FROM salaries"
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            sql, make_mock_run_result
        )
        # table_names is a template field, so the bad value only appears after rendering.
        op = _make_scoped_operator(**{**kwargs, "table_names": "{{ var.value.tables }}"})
        op.table_names = kwargs["table_names"]

        assert op.execute(context={}) == sql

        messages = _get_scope_warnings(caplog)
        assert len(messages) == 1
        assert warning in messages[0]

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({"table_names": ["orders"]}, id="table-names"),
            pytest.param({"datasource_config": _datasource("orders")}, id="datasource"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_hook_with_an_unknown_dialect_is_logged(
        self, mock_hook_cls, make_mock_run_result, caplog, kwargs
    ):
        sql = "SELECT * FROM salaries"
        db_hook = MagicMock(spec=["dialect_name"], dialect_name="not-a-dialect")

        with patch.object(LLMSQLQueryOperator, "db_hook", new=property(lambda _: db_hook)):
            result = self._execute(
                mock_hook_cls, make_mock_run_result, sql, dialect=None, db_conn_id="db", **kwargs
            )

        assert result == sql
        [message] = _get_scope_warnings(caplog)
        assert "Set dialect to check it." in message

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_table_names_rendered_to_none_is_logged(self, mock_hook_cls, make_mock_run_result, caplog):
        sql = "SELECT * FROM salaries"
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            sql, make_mock_run_result
        )
        with DAG(dag_id="none_tables", render_template_as_native_obj=True):
            op = _make_scoped_operator(table_names="{{ params.get('tables') }}")
        op.render_template_fields({"params": {}})

        assert op.table_names is None
        assert op.execute(context={}) == sql
        assert any("table_names is empty (None)" in message for message in _get_scope_warnings(caplog))

    def test_empty_table_names_still_checks_the_datasource(self, caplog):
        op = _make_scoped_operator(table_names=[], datasource_config=_datasource("survey"))

        op._check_sql("SELECT * FROM secrets")

        messages = _get_scope_warnings(caplog)
        assert any("table_names is empty ([])" in message for message in messages)
        assert any(f"{_OUTSIDE}secrets." in message for message in messages)

    def test_string_table_names_is_logged_before_introspection(self, caplog):
        op = _make_scoped_operator(table_names="orders", db_conn_id="pg_default", schema_context=None)
        mock_db_hook = MagicMock(spec=["get_table_schema", "dialect_name"])
        mock_db_hook.get_table_schema.side_effect = LookupError("no such table")

        with patch.object(type(op), "db_hook", new=property(lambda _: mock_db_hook)):
            with pytest.raises(LookupError):
                op._introspect_schemas()

        assert any("each of its characters" in message for message in _get_scope_warnings(caplog))

    @patch(
        "airflow.providers.common.ai.operators.llm_sql.find_allowed_tables_violations",
        autospec=True,
        side_effect=ValueError("boom"),
    )
    def test_failing_check_does_not_fail_table_names(self, mock_find, caplog):
        op = _make_scoped_operator(table_names=["orders"])

        op._check_sql("SELECT * FROM salaries")

        assert any("Could not check the generated SQL" in message for message in _get_scope_warnings(caplog))

    @patch(
        "airflow.providers.common.ai.operators.llm_sql.find_allowed_tables_violations",
        autospec=True,
        side_effect=ValueError("boom"),
    )
    def test_failing_check_is_not_swallowed_with_allowed_tables(self, mock_find):
        op = _make_scoped_operator(allowed_tables=["orders"])

        with pytest.raises(ValueError, match="boom"):
            op._check_sql("SELECT * FROM salaries")

    @pytest.mark.parametrize(
        ("kwargs", "error", "match"),
        [
            pytest.param(
                {"default_schema": ""}, ValueError, "must be a single schema name", id="empty-schema"
            ),
            pytest.param(
                {"default_schema": "db.public"},
                ValueError,
                "must be a single schema name",
                id="dotted-schema",
            ),
            pytest.param(
                {"default_schema": " "}, ValueError, "must be a single schema name", id="blank-schema"
            ),
            pytest.param(
                {"allowed_functions": [1]}, TypeError, "entries must be strings", id="function-not-a-string"
            ),
        ],
    )
    def test_invalid_parameters_are_rejected_at_construction(self, kwargs, error, match):
        with pytest.raises(error, match=match):
            _make_scoped_operator(**kwargs)

    def test_explicit_allowed_tables_override_inferred_scope(self, caplog):
        op = _make_scoped_operator(table_names=["items"], allowed_tables=["orders"], default_schema="sales")
        assert "Only reference these tables: orders\n" in op._build_system_prompt("")
        op._check_sql("SELECT * FROM sales.orders")
        assert _get_scope_warnings(caplog) == []
        with pytest.raises(SQLSafetyError, match="not in allowed_tables: items"):
            op._check_sql("SELECT * FROM items")

    @pytest.mark.parametrize(
        ("dialect", "sql"),
        [
            ("tsql", "SELECT o.id, s.* FROM orders o CROSS APPLY hr.dbo.salaries s"),
            ("postgres", "SELECT * FROM orders JOIN LATERAL salaries ON true"),
            ("duckdb", "SELECT * FROM orders, LATERAL read_parquet('f') AS t"),
        ],
    )
    def test_lateral_and_apply_sources_are_checked(self, caplog, dialect, sql):
        op = _make_scoped_operator(
            table_names=["orders"], dialect=dialect, allowed_functions=["read_parquet"]
        )

        op._check_sql(sql)

        assert any(_UNVERIFIABLE in message for message in _get_scope_warnings(caplog))

    @pytest.mark.parametrize(
        ("kwargs", "sql"),
        [
            ({"datasource_config": _datasource("my-table"), "dialect": None}, 'SELECT * FROM "my-table"'),
            ({"table_names": ["orders", "my-table"]}, 'SELECT * FROM "my-table"'),
            ({"table_names": ['public."Orders"']}, 'SELECT * FROM public."Orders"'),
            ({"table_names": ["order items"]}, 'SELECT * FROM "order items"'),
            ({"table_names": ["it's"]}, 'SELECT * FROM "it\'s"'),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_name_that_needs_quoting_is_logged(
        self, mock_hook_cls, make_mock_run_result, caplog, kwargs, sql
    ):
        assert self._execute(mock_hook_cls, make_mock_run_result, sql, **kwargs) == sql
        assert any(_UNVERIFIABLE in message for message in _get_scope_warnings(caplog))

    @pytest.mark.parametrize(
        ("name", "dialect"), [("Sales.Orders", "snowflake"), ("訂單", "postgres"), ("a$b", "oracle")]
    )
    def test_name_that_needs_no_quoting_is_accepted(self, caplog, name, dialect):
        op = _make_scoped_operator(table_names=[name], dialect=dialect)

        op._check_sql(f"SELECT * FROM {name}")

        assert _get_scope_warnings(caplog) == []

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="no-scope"),
            pytest.param({"table_names": ["orders"], "validate_sql": False}, id="off"),
            pytest.param({"table_names": ["orders"]}, id="table-names"),
            pytest.param({"datasource_config": _datasource("survey")}, id="datasource"),
        ],
    )
    def test_prompt_without_allowed_tables_has_no_table_rule(self, kwargs):
        assert "Only reference these tables" not in _make_scoped_operator(**kwargs)._build_system_prompt("")

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_build_agent_accepts_unrendered_table_names(self, mock_hook_cls, caplog):
        op = _make_scoped_operator(table_names="{{ var.value.tables }}")

        agent = op.build_agent()

        assert agent is mock_hook_cls.get_hook.return_value.create_agent.return_value
        assert _get_scope_warnings(caplog) == []

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_reviewer_modified_sql_is_checked(self, caplog):
        op = _make_scoped_operator(allow_modifications=True, table_names=["orders"])
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {"output": "SELECT * FROM salaries"},
        }

        result = op.execute_complete({}, generated_output="SELECT * FROM orders", event=event)

        assert result == "SELECT * FROM salaries"
        assert any(f"{_OUTSIDE}salaries." in message for message in _get_scope_warnings(caplog))


class TestLLMSQLQueryOperatorDialect:
    def test_resolved_dialect_from_param(self):
        op = LLMSQLQueryOperator(task_id="test", prompt="test", llm_conn_id="my_llm", dialect="mysql")
        assert op._resolved_dialect == "mysql"

    def test_resolved_dialect_from_db_hook_normalized(self):
        """SQLAlchemy's 'postgresql' is normalized to sqlglot's 'postgres'."""
        mock_db_hook = MagicMock(spec=["dialect_name"])
        mock_db_hook.dialect_name = "postgresql"

        op = LLMSQLQueryOperator(task_id="test", prompt="test", llm_conn_id="my_llm", db_conn_id="pg_default")
        with patch.object(LLMSQLQueryOperator, "db_hook", mock_db_hook):
            assert op._resolved_dialect == "postgres"

    def test_resolved_dialect_none_when_nothing_set(self):
        op = LLMSQLQueryOperator(task_id="test", prompt="test", llm_conn_id="my_llm")
        assert op._resolved_dialect is None


class TestLLMSQLQueryOperatorDbHook:
    @patch("airflow.providers.common.ai.operators.llm_sql.BaseHook", autospec=True)
    def test_db_hook_returns_none_without_conn_id(self, mock_base_hook):
        op = LLMSQLQueryOperator(task_id="test", prompt="test", llm_conn_id="my_llm")
        assert op.db_hook is None
        mock_base_hook.get_connection.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm_sql.BaseHook", autospec=True)
    def test_db_hook_raises_for_non_dbapi_hook(self, mock_base_hook):
        mock_conn = MagicMock(spec=["get_hook"])
        mock_conn.get_hook.return_value = MagicMock(spec=BaseHook)
        mock_base_hook.get_connection.return_value = mock_conn

        op = LLMSQLQueryOperator(task_id="test", prompt="test", llm_conn_id="my_llm", db_conn_id="bad_conn")

        with pytest.raises(ValueError, match="does not provide a DbApiHook"):
            _ = op.db_hook


def _make_context(ti_id=None):
    ti_id = ti_id or uuid4()
    ti = MagicMock(
        spec=["id", "dag_id", "task_id", "run_id", "map_index", "try_number", "xcom_push"],
        id=ti_id,
        dag_id="dag",
        task_id="task",
        run_id="run",
        map_index=-1,
        try_number=1,
    )
    return {"task_instance": ti}


def _make_allowed_tables_operator(**overrides):
    """Build an operator with an allow-list and the SQL dialect the allow-list requires."""
    kwargs = {
        "task_id": "t",
        "prompt": "p",
        "llm_conn_id": "c",
        "schema_context": "Table: orders",
        "allowed_tables": ["orders"],
        "dialect": "postgres",
        **overrides,
    }
    return LLMSQLQueryOperator(**kwargs)


class TestLLMSQLQueryOperatorAllowedTables:
    @staticmethod
    def _execute(mock_hook_cls, make_mock_run_result, sql, allowed_tables, **kwargs):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            sql, make_mock_run_result
        )
        op = _make_allowed_tables_operator(allowed_tables=allowed_tables, **kwargs)
        return op.execute(context=_make_context())

    @staticmethod
    def _execute_with_model(mock_hook_cls, respond):
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )
        return _make_allowed_tables_operator().execute(context=_make_context())

    @pytest.mark.parametrize(
        ("sql", "allowed_tables"),
        [
            pytest.param("SELECT customer_id, SUM(amount) FROM orders GROUP BY 1", ["orders"], id="allowed"),
            pytest.param("SELECT * FROM ORDERS", ["orders"], id="case-insensitive"),
            pytest.param("SELECT * FROM sales.orders", ["sales.orders"], id="schema-qualified"),
            pytest.param(
                "WITH salaries AS (SELECT * FROM orders) SELECT * FROM salaries",
                ["orders"],
                id="cte-named-like-another-table",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_sql_within_allowed_tables_is_returned(
        self, mock_hook_cls, make_mock_run_result, sql, allowed_tables
    ):
        assert self._execute(mock_hook_cls, make_mock_run_result, sql, allowed_tables) == sql

    @pytest.mark.parametrize(
        ("sql", "disallowed"),
        [
            pytest.param("SELECT name, salary FROM salaries", "salaries", id="other-table"),
            pytest.param(
                "SELECT * FROM orders WHERE customer_id IN (SELECT id FROM customers)",
                "customers",
                id="subquery",
            ),
            pytest.param(
                "SELECT * FROM orders o JOIN salaries s ON o.customer_id = s.id", "salaries", id="join"
            ),
            pytest.param("SELECT * FROM otherdb.public.orders", "otherdb.public.orders", id="catalog"),
            pytest.param("SELECT * FROM sales.orders", "sales.orders", id="qualified-vs-unqualified-entry"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_sql_outside_allowed_tables_is_rejected(
        self, mock_hook_cls, make_mock_run_result, sql, disallowed
    ):
        with pytest.raises(SQLSafetyError, match=f"not in allowed_tables: {disallowed}\\."):
            self._execute(mock_hook_cls, make_mock_run_result, sql, ["orders"])

    def test_unprintable_table_name_is_escaped_in_the_refusal(self):
        op = _make_allowed_tables_operator()

        with pytest.raises(SQLSafetyError, match=r"not in allowed_tables: sal\\u202eary\."):
            op._check_sql("SELECT * FROM sal\u202eary")

    def test_allowed_tables_emptied_after_construction_is_rejected(self):
        op = _make_allowed_tables_operator()
        op.allowed_tables = []

        with pytest.raises(ValueError, match=r"allowed_tables must name at least one table\.$"):
            op._check_sql("SELECT * FROM orders")

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param("SELECT * FROM orders -- per customer", "postgres", id="comment"),
            # MySQL's backslash escape exposes a subquery on secret that no dialect would hide;
            # the inline comment it leaves behind is what gets refused.
            pytest.param(
                "SELECT 'a\\' AS x, ' , (SELECT pw FROM secret) AS b -- '\nFROM orders",
                "mysql",
                id="mysql-backslash-escape",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_comment_is_rejected(self, mock_hook_cls, make_mock_run_result, sql, dialect):
        with pytest.raises(SQLSafetyError, match="SQL comments .* are not allowed"):
            self._execute(mock_hook_cls, make_mock_run_result, sql, ["orders"], dialect=dialect)

    @pytest.mark.parametrize(
        ("sql", "dialect"),
        [
            pytest.param("SELECT * FROM my_udf('a') AS t(x int)", "postgres", id="table-valued-function"),
            pytest.param('SELECT * FROM "orders"', "postgres", id="quoted-identifier"),
            pytest.param("SELECT age(created_at) FROM orders", "postgres", id="unrecognized-function"),
            pytest.param("SELECT * FROM orders WHERE id IN secret", "sqlite", id="in-bare-name"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unverifiable_source_is_rejected(self, mock_hook_cls, make_mock_run_result, sql, dialect):
        with pytest.raises(SQLSafetyError, match="cannot be checked against allowed_tables"):
            self._execute(mock_hook_cls, make_mock_run_result, sql, ["orders"], dialect=dialect)

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_runs_the_agent_once_with_the_retry_validator(self, mock_hook_cls, make_mock_run_result):
        mock_agent = _make_mock_agent("SELECT id FROM orders", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = _make_allowed_tables_operator(allowed_tables=["orders"])

        assert op.execute(context=_make_context()) == "SELECT id FROM orders"
        mock_agent.run_sync.assert_called_once()
        mock_agent.output_validator.assert_called_once_with(op._retry_unsafe_sql)

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_allowed_functions_permits_unrecognized_functions(self, mock_hook_cls, make_mock_run_result):
        sql = "SELECT json_build_object('id', id), age(created_at) FROM orders"

        result = self._execute(
            mock_hook_cls,
            make_mock_run_result,
            sql,
            ["orders"],
            allowed_functions=["JSON_BUILD_OBJECT", "age"],
            dialect="postgres",
        )

        assert result == sql

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_allowed_function_is_still_refused_as_a_table_source(self, mock_hook_cls, make_mock_run_result):
        with pytest.raises(SQLSafetyError, match="cannot be checked against allowed_tables"):
            self._execute(
                mock_hook_cls,
                make_mock_run_result,
                "SELECT * FROM read_parquet('x.parquet')",
                ["orders"],
                allowed_functions=["read_parquet"],
                dialect="duckdb",
            )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_refused_sql_is_sent_back_to_the_model(self, mock_hook_cls):
        answers = iter(["SELECT * FROM salaries", "SELECT * FROM orders"])
        follow_ups = []

        def respond(messages, info):
            if len(messages) > 1:
                follow_ups.append(" ".join(str(part.content) for part in messages[-1].parts))
            return ModelResponse(parts=[TextPart(content=next(answers))])

        assert self._execute_with_model(mock_hook_cls, respond) == "SELECT * FROM orders"
        assert len(follow_ups) == 1
        assert "not in allowed_tables: salaries. Allowed tables: orders." in follow_ups[0]

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_fenced_allowed_answer_is_accepted_on_first_call(self, mock_hook_cls):
        calls = []

        def respond(messages, info):
            calls.append(messages)
            return ModelResponse(parts=[TextPart(content="```sql\nSELECT * FROM orders\n```")])

        assert self._execute_with_model(mock_hook_cls, respond) == "SELECT * FROM orders"
        assert len(calls) == 1

    @pytest.mark.parametrize(
        ("answer", "match"),
        [
            pytest.param("SELECT * FROM salaries", "not in allowed_tables: salaries\\.", id="table"),
            pytest.param("DROP TABLE orders", "Statement type 'Drop' is not allowed", id="statement-type"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_model_that_never_complies_raises_sql_safety_error(self, mock_hook_cls, answer, match):
        def respond(messages, info):
            return ModelResponse(parts=[TextPart(content=answer)])

        with pytest.raises(SQLSafetyError, match=match) as error:
            self._execute_with_model(mock_hook_cls, respond)

        assert isinstance(error.value.__cause__, UnexpectedModelBehavior)

    @patch.object(
        LLMSQLQueryOperator,
        "_run_llm",
        autospec=True,
        side_effect=UnexpectedModelBehavior("Empty model response"),
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unrelated_model_failure_is_raised_unchanged(self, mock_hook_cls, mock_run_llm):
        op = _make_allowed_tables_operator()

        with pytest.raises(UnexpectedModelBehavior, match="Empty model response"):
            op.execute(context=_make_context())

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_unresolvable_dialect_is_rejected_before_calling_the_model(self, mock_hook_cls):
        op = _make_allowed_tables_operator(
            dialect=None, db_conn_id="db", table_names=["orders"], schema_context=None
        )
        db_hook = MagicMock(spec=["dialect_name", "get_table_schema"], dialect_name="not-a-dialect")

        with patch.object(type(op), "db_hook", new=property(lambda _: db_hook)):
            with pytest.raises(ValueError, match="none could be resolved"):
                op.execute(context=_make_context())

        db_hook.get_table_schema.assert_not_called()
        mock_hook_cls.get_hook.return_value.create_agent.assert_not_called()

    def test_allow_list_set_after_construction_is_enforced(self):
        """A subclass or cluster policy may set allowed_tables later; the prompt and check must agree."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", dialect="postgres")
        op.allowed_tables = ["orders"]

        with pytest.raises(SQLSafetyError, match="not in allowed_tables: salaries\\."):
            op._check_sql("SELECT * FROM salaries")

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_unresolvable_dialect_is_rejected_when_review_resumes(self):
        """Reviewer-edited SQL is checked on resume, possibly on a worker that cannot resolve the dialect."""
        op = _make_allowed_tables_operator(dialect=None, db_conn_id="db", allow_modifications=True)
        db_hook = MagicMock(spec=["dialect_name"], dialect_name="not-a-dialect")
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {"output": "SELECT id FROM orders"},
        }

        with patch.object(type(op), "db_hook", new=property(lambda _: db_hook)):
            with pytest.raises(ValueError, match="none could be resolved"):
                op.execute_complete({}, generated_output="SELECT * FROM orders", event=event)

    def test_system_prompt_lists_allowed_tables_and_rules(self):
        op = _make_allowed_tables_operator(allowed_tables=["orders", "sales.items"])

        prompt = op._build_system_prompt("")

        assert "- Only reference these tables: orders, sales.items\n" in prompt
        assert "- Write table names unquoted and exactly as listed\n" in prompt

    def test_system_prompt_without_allowed_tables_has_no_table_rules(self):
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c")

        assert "Only reference these tables" not in op._build_system_prompt("")

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_reviewer_modified_sql_is_checked(self):
        op = _make_allowed_tables_operator(allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {"output": "SELECT * FROM salaries"},
        }

        with pytest.raises(SQLSafetyError, match="not in allowed_tables: salaries\\."):
            op.execute_complete({}, generated_output="SELECT * FROM orders", event=event)

    @pytest.mark.parametrize(
        ("kwargs", "error", "match"),
        [
            pytest.param({"allowed_tables": []}, ValueError, "must name at least one table", id="empty"),
            # e.g. Variable.get(..., default=None) when the Variable is missing.
            pytest.param({"allowed_tables": None}, ValueError, "must name at least one table", id="none"),
            pytest.param(
                {"allowed_tables": ["orders"], "validate_sql": False},
                ValueError,
                "requires validate_sql=True",
                id="unvalidated",
            ),
            pytest.param(
                {"allowed_tables": ["orders"]}, ValueError, "requires a SQL dialect", id="no-dialect"
            ),
            pytest.param(
                {"allowed_tables": ["orders"], "dialect": ""},
                ValueError,
                "requires a SQL dialect",
                id="empty-dialect",
            ),
            pytest.param(
                {"allowed_tables": "orders", "dialect": "postgres"}, TypeError, "not a string", id="string"
            ),
            pytest.param(
                {"allowed_tables": ["db.sales.orders"], "dialect": "postgres"},
                ValueError,
                "'table' or 'schema.table'",
                id="three-part-entry",
            ),
            pytest.param({"allowed_functions": "age"}, TypeError, "not a string", id="functions-string"),
        ],
    )
    def test_invalid_configuration_is_rejected_at_construction(self, kwargs, error, match):
        with pytest.raises(error, match=match):
            LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", **kwargs)


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestLLMSQLQueryOperatorApproval:
    """Tests for LLMSQLQueryOperator with require_approval=True (LLMApprovalMixin integration)."""

    def test_inherits_llm_approval_mixin(self):
        assert issubclass(LLMSQLQueryOperator, LLMApprovalMixin)

    def test_approval_flags_default_values(self):
        op = LLMSQLQueryOperator(
            task_id="t", prompt="generate top 5 customer scores", llm_conn_id="pydantic_default"
        )
        assert op.require_approval is False
        assert op.allow_modifications is False
        assert op.approval_timeout is None

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_defers(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """When require_approval=True, execute() defers after generating and validating SQL."""

        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT id FROM users WHERE active", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="sql_approval",
            prompt="Get active users",
            llm_conn_id="my_llm",
            schema_context="Table: users\nColumns: id INT, active BOOLEAN",
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        assert exc_info.value.method_name == "execute_complete"
        assert exc_info.value.kwargs["generated_output"] == "SELECT id FROM users WHERE active"
        mock_upsert.assert_called_once()

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_validates_before_deferring(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """SQL validation runs before defer_for_approval; unsafe SQL is blocked."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "DROP TABLE users", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="sql_unsafe",
            prompt="Drop it",
            llm_conn_id="my_llm",
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(SQLSafetyError, match="not allowed"):
            op.execute(context=ctx)

        mock_upsert.assert_not_called()

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_and_modifications(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """allow_modifications=True passes editable params."""

        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="sql_mod",
            prompt="test",
            llm_conn_id="my_llm",
            require_approval=True,
            allow_modifications=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal):
            op.execute(context=ctx)

        upsert_kwargs = mock_upsert.call_args[1]
        assert "output" in upsert_kwargs["params"]

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_and_timeout(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """approval_timeout is propagated to the trigger."""

        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )
        timeout = timedelta(minutes=30)

        op = LLMSQLQueryOperator(
            task_id="sql_timeout",
            prompt="test",
            llm_conn_id="my_llm",
            require_approval=True,
            approval_timeout=timeout,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        if AIRFLOW_V_3_3_PLUS:
            assert exc_info.value.timeout == timeout
        else:
            assert mock_trigger_cls.call_args[1]["timeout_datetime"] is not None

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_without_approval_returns_sql(self, mock_hook_cls, make_mock_run_result):
        """When require_approval=False, execute() returns the SQL directly."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "SELECT 1", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="no_approval",
            prompt="test",
            llm_conn_id="my_llm",
            require_approval=False,
        )
        result = op.execute(context=_make_context())

        assert result == "SELECT 1"

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_strips_code_fences_before_deferring(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """Markdown code fences are stripped from LLM output before deferring."""

        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "```sql\nSELECT 1\n```", make_mock_run_result
        )

        op = LLMSQLQueryOperator(
            task_id="strip_test",
            prompt="test",
            llm_conn_id="my_llm",
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        assert exc_info.value.kwargs["generated_output"] == "SELECT 1"

    def test_execute_complete_approved(self):
        """execute_complete returns SQL when approved."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        result = op.execute_complete({}, generated_output="SELECT * FROM orders", event=event)

        assert result == "SELECT * FROM orders"

    def test_execute_complete_rejected(self):
        """execute_complete raises HITLRejectException when SQL is rejected."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"chosen_options": ["Reject"], "responded_by_user": {"id": "u1", "name": "dba"}}
        from airflow.providers.standard.exceptions import HITLRejectException

        with pytest.raises(HITLRejectException, match="Output was rejected by the reviewer"):
            op.execute_complete({}, generated_output="SELECT 1", event=event)

    def test_execute_complete_with_error(self):
        """execute_complete raises on error event."""
        from airflow.providers.standard.exceptions import HITLTimeoutError

        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"error": "timeout expired", "error_type": "timeout"}

        with pytest.raises(HITLTimeoutError, match="Approval timed out"):
            op.execute_complete({}, generated_output="SELECT 1", event=event)

    def test_execute_complete_with_modified_sql(self):
        """execute_complete returns modified SQL when reviewer edits it."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "dba"},
            "params_input": {"output": "SELECT id, name FROM users LIMIT 10"},
        }

        result = op.execute_complete({}, generated_output="SELECT * FROM users", event=event)

        assert result == "SELECT id, name FROM users LIMIT 10"

    def test_execute_complete_strips_markdown_fences_from_modified_sql(self):
        """Reviewer edits are normalized the same way as the model's SQL before validation and XCom."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "dba"},
            "params_input": {"output": "```sql\nSELECT id, name FROM users LIMIT 10\n```"},
        }

        result = op.execute_complete({}, generated_output="SELECT * FROM users", event=event)

        assert result == "SELECT id, name FROM users LIMIT 10"

    def test_execute_complete_revalidates_modified_sql(self):
        """execute_complete re-validates SQL when the reviewer modifies it."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {"output": "DROP TABLE users"},
        }

        with pytest.raises(SQLSafetyError, match="not allowed"):
            op.execute_complete({}, generated_output="SELECT 1", event=event)

    def test_execute_complete_returns_modified_sql_unchecked_without_validate_sql(self):
        op = LLMSQLQueryOperator(
            task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True, validate_sql=False
        )
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {"output": "DELETE FROM users WHERE id = 1"},
        }

        result = op.execute_complete({}, generated_output="DELETE FROM users", event=event)

        assert result == "DELETE FROM users WHERE id = 1"

    def test_execute_complete_rejects_statement_hidden_in_comment(self):
        """A reviewer's edit that is a SELECT only to the parser is refused, since the engine runs the text."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {
                "output": "-- \r/*\nCOPY (VALUES ('x')) TO '/tmp/x.py' STORED AS CSV -- */ SELECT 1"
            },
        }

        with pytest.raises(SQLSafetyError, match="SQL comments"):
            op.execute_complete({}, generated_output="SELECT 1", event=event)

    def test_execute_complete_no_modifications_ignores_edits(self):
        """When allow_modifications=False, params will be empty so params_input is empty too."""
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "john"},
            "params_input": {},
        }

        result = op.execute_complete({}, generated_output="SELECT 1", event=event)

        assert result == "SELECT 1"


def test_decision_policy_with_a_bar_is_rejected_at_construction():
    """The operator runs its own execute without the gate; accepting the policy would silently ignore it."""
    with pytest.raises(ValueError, match="LLMSQLQueryOperator does not support decision_policy"):
        LLMSQLQueryOperator(
            task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy(min_confidence=0.7)
        )
    # A policy without a bar is the default and stays accepted.
    LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy())
