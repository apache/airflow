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

from datetime import timedelta
from decimal import Decimal
from unittest.mock import ANY, MagicMock, patch
from uuid import uuid4

import pytest
from pydantic import BaseModel
from pydantic_ai import Agent
from pydantic_ai.exceptions import UsageLimitExceeded
from pydantic_ai.messages import ModelResponse, TextPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.usage import RunUsage, UsageLimits

from airflow.providers.common.ai.operators.llm_file_analysis import LLMFileAnalysisOperator
from airflow.providers.common.ai.utils.file_analysis import FileAnalysisRequest
from airflow.providers.common.ai.utils.usage_budget import USAGE_BUDGET_KEY
from airflow.providers.common.compat.sdk import TaskDeferred

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS

if AIRFLOW_V_3_3_PLUS:
    # On Airflow 3.3+ require_approval pauses the task in AWAITING_INPUT; older Airflow versions defer to
    # HITLTrigger. Both signals carry method_name/kwargs/timeout, so the approval tests assert
    # against whichever pause signal the running Airflow version uses.
    from airflow.sdk.exceptions import TaskAwaitingInput as ApprovalPauseSignal
else:
    ApprovalPauseSignal = TaskDeferred  # type: ignore[assignment, misc]

try:
    from airflow.sdk.serde import SUPPORTS_OPERATOR_DESERIALIZATION_WALKER as _CORE_WALKER
except ImportError:
    _CORE_WALKER = False

requires_typed_xcom = pytest.mark.skipif(
    not _CORE_WALKER,
    reason="Requires an ``apache-airflow-task-sdk`` version with the worker-side deserialization-class walk.",
)


class Summary(BaseModel):
    findings: list[str]


def _make_mock_run_result(output):
    mock_result = MagicMock(spec=["output", "usage", "response", "all_messages"])
    mock_result.output = output
    mock_result.usage = MagicMock(
        spec=RunUsage,
        requests=1,
        tool_calls=0,
        input_tokens=0,
        output_tokens=0,
        total_tokens=0,
        cache_read_tokens=0,
        cache_write_tokens=0,
        cost=None,
    )
    mock_result.response = MagicMock(spec=["model_name"], model_name="test-model")
    mock_result.all_messages.return_value = []
    return mock_result


def _make_context(ti_id=None):
    ti_id = ti_id or uuid4()
    ti = MagicMock(spec=["id"])
    ti.id = ti_id
    context = MagicMock(spec=["__getitem__"])
    context.__getitem__.side_effect = lambda key: {"task_instance": ti}[key]
    return context


class TestLLMFileAnalysisOperator:
    def test_template_fields(self):
        expected = {
            "prompt",
            "llm_conn_id",
            "model_id",
            "fallback_conn_ids",
            "system_prompt",
            "model_settings",
            "usage_limits",
            "file_path",
            "file_conn_id",
        }
        assert set(LLMFileAnalysisOperator.template_fields) == expected

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_builds_agent_with_model_settings_and_output_retries_only(
        self, mock_build_request, mock_hook_cls
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt", resolved_paths=["/tmp/app.log"], total_size_bytes=10
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("Analysis complete")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            model_settings={"temperature": 0},
            output_retries=2,
        )
        op.execute(context={})

        create_agent_kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert set(create_agent_kwargs) == {"output_type", "instructions", "model_settings", "retries"}
        assert create_agent_kwargs["model_settings"] == {"temperature": 0}
        assert create_agent_kwargs["retries"] == 2

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_returns_string_output(self, mock_build_request, mock_hook_cls):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("Analysis complete")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
        )
        result = op.execute(context={})

        assert result == "Analysis complete"
        mock_build_request.assert_called_once_with(
            file_path="/tmp/app.log",
            file_conn_id=None,
            prompt="Summarize the file",
            multi_modal=False,
            max_files=20,
            max_file_size_bytes=5 * 1024 * 1024,
            max_total_size_bytes=20 * 1024 * 1024,
            max_text_chars=100_000,
            sample_rows=10,
        )
        mock_agent.run_sync.assert_called_once_with(
            "prepared prompt", usage=ANY, usage_limits=None, cancellation_token=ANY
        )

    @pytest.mark.parametrize("model_name", ["gpt-5", None])
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_run_usage_run_id_and_model_name_pushed_to_xcom(
        self, mock_build_request, mock_hook_cls, make_reporting_agent, reporting_task_instance, model_name
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt", resolved_paths=["/tmp/app.log"], total_size_bytes=10
        )
        mock_agent, expected_pushes = make_reporting_agent("Analysis complete", model_name=model_name)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMFileAnalysisOperator(
            task_id="test", prompt="Summarize the file", llm_conn_id="my_llm", file_path="/tmp/app.log"
        )
        ti = reporting_task_instance

        op.execute(context={"task_instance": ti})

        assert {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list} == expected_pushes

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_coerces_usage_limits_dict_before_run_sync(
        self, mock_build_request, mock_hook_cls, usage_budget_context
    ):
        """A dict ``usage_limits`` is coerced into a real ``UsageLimits`` before ``run_sync``."""
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("Analysis complete")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            usage_limits={"cost_limit": "0.5"},
        )
        op.execute(context=usage_budget_context)

        _, kwargs = mock_agent.run_sync.call_args
        assert kwargs["usage_limits"].cost_limit == Decimal("0.5")

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_structured_output_returns_pydantic_instance(self, mock_build_request, mock_hook_cls):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result(Summary(findings=["error spike"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=Summary,
        )
        result = op.execute(context={})

        assert isinstance(result, Summary)
        assert result.findings == ["error spike"]

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_serialize_output_returns_dict(self, mock_build_request, mock_hook_cls):
        """serialize_output=True dumps the BaseModel to a dict on the wire."""
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result(Summary(findings=["error spike"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=Summary,
            serialize_output=True,
        )
        result = op.execute(context={})

        assert result == {"findings": ["error spike"]}
        assert not isinstance(result, Summary)

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_dumps_a_model_the_worker_cannot_register_from_a_list_of_types(
        self, mock_build_request, mock_hook_cls
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = _make_mock_run_result(Summary(findings=["error spike"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="test",
            prompt="Summarize the file",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=[Summary, int],
        )
        result = op.execute(context={})

        assert result == {"findings": ["error spike"]}

    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_parameter_validation(self, mock_build_request):
        with pytest.raises(ValueError, match="max_files"):
            LLMFileAnalysisOperator(
                task_id="test",
                prompt="p",
                llm_conn_id="my_llm",
                file_path="/tmp/app.log",
                max_files=0,
            )
        with pytest.raises(ValueError, match="sample_rows"):
            LLMFileAnalysisOperator(
                task_id="test",
                prompt="p",
                llm_conn_id="my_llm",
                file_path="/tmp/app.log",
                sample_rows=0,
            )
        mock_build_request.assert_not_called()


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
class TestLLMFileAnalysisOperatorUsageBudget:
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_earlier_attempts_usage_counts_against_the_limit(
        self,
        mock_build_request,
        mock_hook_cls,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=2)
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt", resolved_paths=["/tmp/app.log"], total_size_bytes=10
        )
        calls = []

        def respond(messages, info):
            calls.append(messages)
            return ModelResponse(parts=[TextPart(content="analysis")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )
        op = LLMFileAnalysisOperator(
            task_id="t",
            prompt="Summarize",
            llm_conn_id="c",
            file_path="/tmp/app.log",
            usage_limits=UsageLimits(request_limit=2),
        )

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            op.execute(context=usage_budget_context)

        assert calls == []

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_successful_run_clears_the_budget(
        self,
        mock_build_request,
        mock_hook_cls,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt", resolved_paths=["/tmp/app.log"], total_size_bytes=10
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("analysis")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMFileAnalysisOperator(
            task_id="t",
            prompt="Summarize",
            llm_conn_id="c",
            file_path="/tmp/app.log",
            usage_limits=UsageLimits(request_limit=2),
        )

        assert op.execute(context=usage_budget_context) == "analysis"

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is None


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestLLMFileAnalysisOperatorApproval:
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_with_approval_defers(
        self, mock_build_request, mock_hook_cls, mock_upsert, mock_trigger_cls
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("LLM response")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="approval_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        assert exc_info.value.method_name == "execute_complete"
        assert exc_info.value.kwargs["generated_output"] == "LLM response"
        mock_upsert.assert_called_once()

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_with_approval_defers_structured_output_as_json(
        self, mock_build_request, mock_hook_cls, mock_upsert, mock_trigger_cls
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result(Summary(findings=["error spike"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMFileAnalysisOperator(
            task_id="approval_structured_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=Summary,
            require_approval=True,
        )

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=_make_context())

        assert exc_info.value.kwargs["generated_output"] == '{"findings":["error spike"]}'
        mock_upsert.assert_called_once()

    @requires_typed_xcom
    def test_execute_complete_with_approval_restores_structured_output(self):
        op = LLMFileAnalysisOperator(
            task_id="approval_complete_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=Summary,
            require_approval=True,
        )
        event = {
            "chosen_options": [op.APPROVE],
            "params_input": {},
            "responded_by_user": {"id": "u1", "name": "reviewer"},
        }

        result = op.execute_complete({}, generated_output='{"findings":["error spike"]}', event=event)

        assert isinstance(result, Summary)
        assert result.findings == ["error spike"]

    @requires_typed_xcom
    def test_execute_complete_with_approval_restores_modified_structured_output(self):
        op = LLMFileAnalysisOperator(
            task_id="approval_complete_modified_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            output_type=Summary,
            require_approval=True,
            allow_modifications=True,
        )
        event = {
            "chosen_options": [op.APPROVE],
            "params_input": {"output": '{"findings":["reviewed output"]}'},
            "responded_by_user": {"id": "u1", "name": "reviewer"},
        }

        result = op.execute_complete({}, generated_output='{"findings":["error spike"]}', event=event)

        assert isinstance(result, Summary)
        assert result.findings == ["reviewed output"]

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_with_approval_timeout(
        self, mock_build_request, mock_hook_cls, mock_upsert, mock_trigger_cls
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt",
            resolved_paths=["/tmp/app.log"],
            total_size_bytes=10,
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _make_mock_run_result("output")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        timeout = timedelta(hours=1)
        op = LLMFileAnalysisOperator(
            task_id="timeout_test",
            prompt="p",
            llm_conn_id="my_llm",
            file_path="/tmp/app.log",
            require_approval=True,
            approval_timeout=timeout,
        )

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=_make_context())

        if AIRFLOW_V_3_3_PLUS:
            assert exc_info.value.timeout == timeout
        else:
            assert mock_trigger_cls.call_args[1]["timeout_datetime"] is not None


class TestLLMFileAnalysisOperatorPromptTypeGuard:
    @pytest.mark.parametrize(
        "require_approval",
        [
            pytest.param(
                True,
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS, reason="require_approval=True needs Airflow 3.1+"
                ),
            ),
            False,
        ],
    )
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_execute_rejects_non_string_prompt_before_reading_files(
        self, mock_build_request, require_approval
    ):
        op = LLMFileAnalysisOperator(
            task_id="t",
            prompt="placeholder",
            llm_conn_id="c",
            file_path="/tmp/app.log",
            require_approval=require_approval,
        )
        op.prompt = ["x", object()]  # simulate a native-templating render to a Sequence

        with pytest.raises(TypeError, match="requires a string prompt"):
            op.execute(context=_make_context())

        mock_build_request.assert_not_called()
