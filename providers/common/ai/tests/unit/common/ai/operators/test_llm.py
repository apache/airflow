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

import contextlib
import json
import logging
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import ANY, MagicMock, call, patch, sentinel
from uuid import uuid4

import pytest
from jinja2 import TemplateError
from pydantic import BaseModel, HttpUrl, TypeAdapter
from pydantic_ai import Agent
from pydantic_ai.exceptions import (
    ModelAPIError,
    ModelHTTPError,
    UnexpectedModelBehavior,
    UsageLimitExceeded,
)
from pydantic_ai.messages import BinaryContent, ModelMessage, ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.fallback import FallbackModel
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.usage import RequestUsage, RunUsage, UsageLimits

from airflow.providers.common.ai.durable.member_stamp import MemberStampingModel
from airflow.providers.common.ai.exceptions import LowConfidenceError, ReviewedOutputValidationError
from airflow.providers.common.ai.fallback_exceptions import FallbackChainExhaustedError
from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from airflow.providers.common.ai.mixins.approval import (
    LLMApprovalMixin,
)
from airflow.providers.common.ai.operators import llm as llm_module
from airflow.providers.common.ai.operators.llm import DecisionPolicy, LLMOperator
from airflow.providers.common.ai.operators.llm_branch import LLMBranchOperator
from airflow.providers.common.ai.operators.llm_file_analysis import LLMFileAnalysisOperator
from airflow.providers.common.ai.operators.llm_schema_compare import (
    LLMSchemaCompareOperator,
    SchemaCompareResult,
)
from airflow.providers.common.ai.operators.llm_sql import LLMSQLQueryOperator
from airflow.providers.common.ai.utils.file_analysis import FileAnalysisRequest
from airflow.providers.common.ai.utils.logging import MODEL_NAME_XCOM_KEY
from airflow.providers.common.ai.utils.usage_budget import USAGE_BUDGET_KEY

from tests_common.test_utils.compat import OperatorSerialization
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS
from unit.common.ai.notifiers import RecordingNotifier

try:
    from airflow.sdk.serde import (
        SUPPORTS_OPERATOR_DESERIALIZATION_WALKER as _CORE_WALKER,
        deserialize,
        serialize,
    )
except ImportError:
    _CORE_WALKER = False

from airflow.providers.common.compat.notifier import BaseNotifier
from airflow.providers.common.compat.sdk import (
    DAG,
    AirflowException,
    AirflowOptionalProviderFeatureException,
    BaseOperator,
    Connection,
    TaskDeferred,
    task,
)
from airflow.providers.standard.exceptions import HITLRejectException, HITLTimeoutError

if AIRFLOW_V_3_3_PLUS:
    # On Airflow 3.3+ require_approval pauses the task in AWAITING_INPUT; older Airflow versions defer
    # to HITLTrigger. Both exceptions carry method_name/kwargs/timeout, so the approval
    # tests assert against whichever pause signal the running Airflow version uses.
    from airflow.sdk.exceptions import TaskAwaitingInput as ApprovalPauseSignal
else:
    ApprovalPauseSignal = TaskDeferred  # type: ignore[assignment, misc]

AWAIT_INPUT_FLAG_PATH = "airflow.providers.common.ai.mixins.approval.AIRFLOW_V_3_3_PLUS"

# Returning the Pydantic instance through XCom (rather than a dict) only happens
# on ``apache-airflow-task-sdk`` versions that register declared ``output_type`` classes from the worker-side
# DAG walk. On older ``apache-airflow-task-sdk`` versions the operator dumps to a dict, so these tests skip.
requires_typed_xcom = pytest.mark.skipif(
    not _CORE_WALKER,
    reason="Requires an ``apache-airflow-task-sdk`` version with the worker-side deserialization-class walk.",
)


class Entities(BaseModel):
    names: list[str]


class Dated(BaseModel):
    d: date


class Link(BaseModel):
    url: HttpUrl


class Summary(BaseModel):
    text: str


class Assessment(BaseModel):
    category: str
    score: float


PRICED_COST = Decimal("0.10")


def _build_priced_response(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
    return ModelResponse(
        parts=[TextPart(content="the answer")],
        usage=RequestUsage(input_tokens=100, output_tokens=50, cost=PRICED_COST),
    )


class TestLLMOperator:
    def test_template_fields(self):
        expected = {
            "prompt",
            "llm_conn_id",
            "model_id",
            "fallback_conn_ids",
            "system_prompt",
            "model_settings",
            "usage_limits",
        }
        assert set(LLMOperator.template_fields) == expected

    @pytest.mark.parametrize(
        ("operator_cls", "operator_kwargs"),
        [
            pytest.param(LLMOperator, {}, id="llm"),
            pytest.param(LLMBranchOperator, {}, id="llm_branch"),
            pytest.param(LLMSQLQueryOperator, {}, id="llm_sql"),
            pytest.param(LLMFileAnalysisOperator, {"file_path": "/tmp/app.log"}, id="llm_file_analysis"),
            pytest.param(
                LLMSchemaCompareOperator,
                {"db_conn_ids": ["db_a", "db_b"], "table_names": ["orders"]},
                id="llm_schema_compare",
            ),
        ],
    )
    def test_llm_operators_reject_agent_params(self, operator_cls, operator_kwargs):
        """No LLM operator accepts agent_params, the one argument that reached Agent(tools=...)."""
        # Airflow 2's BaseOperator reports an unexpected argument as AirflowException.
        with pytest.raises(TypeError if AIRFLOW_V_3_0_PLUS else AirflowException, match="agent_params"):
            operator_cls(
                task_id="test",
                prompt="p",
                llm_conn_id="my_llm",
                agent_params={"tools": []},
                **operator_kwargs,
            )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_output_retries_bound_how_often_invalid_output_is_retried(self, mock_hook_cls):
        calls = []

        def respond(messages, info: AgentInfo):
            calls.append(messages)
            return ModelResponse(parts=[TextPart(content="not a number")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )
        op = LLMOperator(task_id="test", prompt="p", llm_conn_id="my_llm", output_type=int, output_retries=2)

        with pytest.raises(UnexpectedModelBehavior):
            op.execute(context=_make_context())
        assert len(calls) == 3

    @pytest.mark.parametrize(
        "bad",
        [pytest.param([], id="list"), pytest.param("0.5", id="str"), pytest.param(5, id="int")],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_rejects_non_container_usage_limits(self, mock_hook_cls, bad):
        """A non-UsageLimits/dict/None value (e.g. a str migrated from ``max_cost``,
        or the whole field written as a single un-rendered Jinja expression) is
        rejected by ``coerce_usage_limits`` at execute time, not at ``__init__`` --
        checking it at ``__init__`` would raise on a still-templated string before
        it is ever rendered (the ``validate-operators-init`` hook forbids exactly
        that: value-dependent validation of a template field before render)."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", usage_limits=bad)
        with pytest.raises(TypeError, match="usage_limits must be a UsageLimits, a dict, or None"):
            op.execute(context=_make_context())
        mock_agent.run_sync.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_returns_string_output(self, mock_hook_cls, make_mock_run_result):
        """Default output_type=str returns the LLM string directly."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("Paris is the capital of France.")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="test", prompt="What is the capital of France?", llm_conn_id="my_llm")
        result = op.execute(context=_make_context(ti_id="ti-1"))

        assert result == "Paris is the capital of France."
        mock_agent.run_sync.assert_called_once_with(
            "What is the capital of France?",
            usage=ANY,
            usage_limits=None,
            run_id="ti-1",
            cancellation_token=ANY,
        )
        mock_hook_cls.get_hook.return_value.create_agent.assert_called_once_with(
            output_type=str, instructions="", model_settings=None, retries=None
        )
        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": None}
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_forwards_usage_limits_to_run_sync(
        self, mock_hook_cls, make_mock_run_result, usage_budget_context
    ):
        """``usage_limits`` is forwarded verbatim to ``agent.run_sync``."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        limits = UsageLimits(request_limit=2, output_tokens_limit=100)
        op = LLMOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            usage_limits=limits,
        )
        op.execute(context=usage_budget_context)

        mock_agent.run_sync.assert_called_once_with(
            "Summarize", usage=ANY, usage_limits=limits, cancellation_token=ANY
        )

    @patch("airflow.providers.common.ai.operators.llm.stamp_identity_on_agent_spans", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_stamps_identity_on_agent_spans(self, mock_hook_cls, mock_stamp, make_mock_run_result):
        """execute() derives the identity from the task instance and stamps it on the agent's spans."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="test", prompt="p", llm_conn_id="my_llm")
        op.execute(context=_make_context(ti_id="ti-9"))

        mock_stamp.assert_called_once()
        agent_arg, attrs = mock_stamp.call_args.args
        assert agent_arg is mock_agent
        assert attrs["airflow.task_instance.id"] == "ti-9"

    @patch("airflow.providers.common.ai.operators.llm.stamp_identity_on_agent_spans", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_without_task_instance_skips_identity_and_run_id(
        self, mock_hook_cls, mock_stamp, make_mock_run_result
    ):
        """A hand-built context with no task instance runs untracked: no identity stamp, no run_id."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="test", prompt="p", llm_conn_id="my_llm")
        result = op.execute(context={})

        assert result == "ok"
        mock_stamp.assert_not_called()
        mock_agent.run_sync.assert_called_once_with("p", usage=ANY, usage_limits=None, cancellation_token=ANY)

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failed_run_without_task_instance_reports_no_run_id(self, mock_hook_cls, caplog):
        """A failed run with no task instance has no run id to report, and still raises its own exception."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.side_effect = UsageLimitExceeded("boom")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="test", prompt="p", llm_conn_id="my_llm")
        with caplog.at_level(logging.WARNING), pytest.raises(UsageLimitExceeded):
            op.execute(context={})

        assert caplog.messages == ["No task instance in the context; 'usage' was not pushed to XCom."]

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_coerces_usage_limits_dict_before_run_sync(
        self, mock_hook_cls, make_mock_run_result, usage_budget_context
    ):
        """A dict ``usage_limits`` is coerced into a real ``UsageLimits`` before ``run_sync``."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": "0.5"},
        )
        op.execute(context=usage_budget_context)

        _, kwargs = mock_agent.run_sync.call_args
        assert kwargs["usage_limits"] == UsageLimits(cost_limit=Decimal("0.5"))

    @pytest.mark.parametrize(
        ("field", "rendered", "expected"),
        [
            pytest.param("cost_limit", "0.05", Decimal("0.05"), id="decimal"),
            pytest.param("request_limit", "7", 7, id="int"),
            pytest.param("count_tokens_before_request", "true", True, id="bool"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_renders_templated_usage_limits_dict_then_coerces(
        self, mock_hook_cls, field, rendered, expected, make_mock_run_result, usage_budget_context
    ):
        """The template chain end to end, for each ``_COERCERS`` type: Jinja renders
        the dict's string leaf (still a string -- Jinja never converts type), then
        ``execute`` coerces it to the field's real type. @amoghrajesh's review asked
        whether *every* field can be templated, not just ``cost_limit``."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            usage_limits={field: "{{ params.value }}"},
        )
        op.render_template_fields({"params": {"value": rendered}})
        assert op.usage_limits == {field: rendered}

        op.execute(context=usage_budget_context)

        _, kwargs = mock_agent.run_sync.call_args
        assert getattr(kwargs["usage_limits"], field) == expected

    def test_render_template_fields_leaves_usage_limits_object_unchanged(self):
        """A ``UsageLimits`` instance has no ``resolve``/``template_fields``, so Jinja's
        nested-template-field walk is a no-op and the exact same object comes back."""
        limits = UsageLimits(cost_limit=Decimal("1"))
        op = LLMOperator(task_id="test", prompt="Summarize", llm_conn_id="my_llm", usage_limits=limits)
        op.render_template_fields({})
        assert op.usage_limits is limits

    @pytest.mark.parametrize(
        "cap_kwargs",
        [
            pytest.param({"usage_limits": {"cost_limit": "0.05"}}, id="usage_limits_dict"),
            pytest.param({"usage_limits": UsageLimits(cost_limit=Decimal("0.05"))}, id="usage_limits_object"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_raises_when_cost_cap_exceeded(self, mock_hook_cls, cap_kwargs, usage_budget_context):
        """A real run whose cost exceeds the configured cap raises ``UsageLimitExceeded``."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )

        ti = MagicMock(
            spec=["id", "max_tries", "xcom_push", "dag_id", "task_id", "run_id", "try_number", "map_index"]
        )
        ti.id = uuid4()
        ti.max_tries = 0
        usage_budget_context["task_instance"] = ti

        op = LLMOperator(task_id="test", prompt="Summarize", llm_conn_id="my_llm", **cap_kwargs)
        with pytest.raises(UsageLimitExceeded, match=r"cost_limit.*0\.05"):
            op.execute(context=usage_budget_context)

        pushes = {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list}
        # Not `requests`: pydantic-ai >= 2.54 counts only responses the agent acted on, so the
        # capped response's request is no longer counted, though its tokens and cost still are.
        assert pushes["usage"]["input_tokens"] == 100
        assert pushes["usage"]["output_tokens"] == 50
        assert pushes["usage"]["cost"] == str(PRICED_COST)

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_completes_when_cost_stays_under_cap(self, mock_hook_cls, usage_budget_context):
        """A real run costing less than the configured ``cost_limit`` completes and returns the model output."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )

        op = LLMOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": str(PRICED_COST * 2)},
        )

        assert op.execute(context=usage_budget_context) == "the answer"

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_raises_valueerror_for_unparsable_usage_limits_value(self, mock_hook_cls):
        """An unparsable templated ``usage_limits`` value surfaces as ``ValueError`` before any model call."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test", prompt="Summarize", llm_conn_id="my_llm", usage_limits={"cost_limit": ""}
        )

        with pytest.raises(ValueError, match=r"usage_limits\['cost_limit'\]"):
            op.execute(context=_make_context())
        mock_agent.run_sync.assert_not_called()

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_structured_output_with_all_params(self, mock_hook_cls, make_mock_run_result):
        """Structured output returns the Pydantic instance unchanged so downstream tasks keep the type."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Entities(names=["Alice", "Bob"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test",
            prompt="Extract entities",
            llm_conn_id="my_llm",
            model_id="openai:gpt-5",
            system_prompt="You are an extractor.",
            output_type=Entities,
            model_settings={"temperature": 0.9},
            output_retries=3,
        )
        result = op.execute(context=_make_context())

        assert isinstance(result, Entities)
        assert result.names == ["Alice", "Bob"]
        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": "openai:gpt-5", "fallback_conn_ids": None}
        )
        mock_hook_cls.get_hook.return_value.create_agent.assert_called_once_with(
            output_type=Entities,
            instructions="You are an extractor.",
            model_settings={"temperature": 0.9},
            retries=3,
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_forwards_fallback_conn_ids_to_hook(self, mock_hook_cls, make_mock_run_result):
        """``fallback_conn_ids`` on the operator overrides the connection's own extra field."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test",
            prompt="p",
            llm_conn_id="my_llm",
            fallback_conn_ids=["conn_a", "conn_b"],
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": ["conn_a", "conn_b"]}
        )

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_forwards_empty_fallback_conn_ids_to_hook(self, mock_hook_cls, make_mock_run_result):
        """An explicit ``[]`` disables a chain configured on the connection, not just an override."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="test",
            prompt="p",
            llm_conn_id="my_llm",
            fallback_conn_ids=[],
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": []}
        )

    def test_declares_output_type_for_deserialization(self):
        """Declares ``output_type`` so the worker-side DAG walk registers it for deserialization.

        Registration happens in the worker-side walk over the loaded DAG (covered by the
        task-runner tests), not as an ``__init__`` side effect.
        """
        assert "output_type" in LLMOperator.deserialization_allowed_class_fields

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_serialize_output_returns_dict(self, mock_hook_cls, make_mock_run_result):
        """serialize_output=True dumps the BaseModel to a dict on the wire."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Entities(names=["A", "B"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Entities,
            serialize_output=True,
        )
        result = op.execute(context=_make_context())

        assert result == {"names": ["A", "B"]}
        assert not isinstance(result, Entities)

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_serialize_output_keeps_python_field_types(self, mock_hook_cls, make_mock_run_result):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Dated(d=date(2026, 1, 2)))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=Dated, serialize_output=True)
        result = op.execute(context=_make_context())

        assert type(result) is dict
        assert type(result["d"]) is date

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_dumps_a_model_the_worker_cannot_register_from_a_list_of_types(
        self, mock_hook_cls, make_mock_run_result
    ):
        """The worker registers no class from a list of types, so the model goes to XCom as a dict."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Entities(names=["A", "B"]))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=[Entities, int])
        result = op.execute(context=_make_context())

        assert result == {"names": ["A", "B"]}

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_dumps_models_inside_a_list_output_under_a_list_of_types(
        self, mock_hook_cls, make_mock_run_result
    ):
        """A list output of ``[list[Entities], str]`` is no model, yet its models need dumping for the worker."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result([Entities(names=["A"])])
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=[list[Entities], str])
        result = op.execute(context=_make_context())

        assert result == [{"names": ["A"]}]
        assert deserialize(serialize(result)) == [{"names": ["A"]}]

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_dumps_http_url_fields_so_xcom_can_serialize_them(
        self, mock_hook_cls, make_mock_run_result
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Link(url="https://example.com/a"))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=[Link, str])
        result = op.execute(context=_make_context())

        assert deserialize(serialize(result)) == {"url": "https://example.com/a"}


def _result(make_mock_run_result, output, details, *, cost=None):
    result = make_mock_run_result(output, cost=cost)
    result.response = ModelResponse(parts=[], model_name="jev-1.13.0", provider_details=details)
    return result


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


class TestLLMOperatorBuildAgent:
    """``build_agent()`` returns the agent ``execute`` runs, so an eval can run a task's own agent."""

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_runs_the_agent_build_agent_returns(self, mock_hook_cls, make_mock_run_result):
        create_agent = mock_hook_cls.get_hook.return_value.create_agent
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="my_llm",
            system_prompt="Be brief.",
            model_settings={"temperature": 0},
            output_retries=2,
        )
        expected = call(
            output_type=str, instructions="Be brief.", model_settings={"temperature": 0}, retries=2
        )

        assert op.build_agent() is mock_agent
        op.execute(context=_make_context(ti_id="ti-1"))

        assert create_agent.call_args_list == [expected, expected]
        mock_agent.run_sync.assert_called_once()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_build_agent_on_a_task_from_a_dag_passes_a_templated_system_prompt_as_written(
        self, mock_hook_cls
    ):
        with DAG("d", schedule=None) as dag:
            LLMOperator(
                task_id="summarize", prompt="p", llm_conn_id="my_llm", system_prompt="Summarize {{ ds }}."
            )

        dag.get_task("summarize").build_agent()

        create_agent = mock_hook_cls.get_hook.return_value.create_agent
        assert create_agent.call_args.kwargs["instructions"] == "Summarize {{ ds }}."

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_build_agent_on_a_decorated_task(self, mock_hook_cls):
        with DAG("d", schedule=None) as dag:

            @task.llm(llm_conn_id="my_llm", system_prompt="Be brief.", output_type=Summary)
            def summarize() -> str:
                return "p"

            summarize()

        dag.get_task("summarize").build_agent()

        kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert kwargs["output_type"] is Summary
        assert kwargs["instructions"] == "Be brief."

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_branch_operator_builds_an_agent_that_picks_a_downstream_task(self, mock_hook_cls):
        op = LLMBranchOperator(task_id="route", prompt="p", llm_conn_id="my_llm", system_prompt="Route it.")
        op.downstream_task_ids = {"billing", "support"}

        op.build_agent()

        kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert set(TypeAdapter(kwargs["output_type"]).json_schema()["enum"]) == {"billing", "support"}
        assert kwargs["instructions"] == "Route it."

    def test_branch_operator_without_downstream_tasks_cannot_build_an_agent(self):
        op = LLMBranchOperator(task_id="route", prompt="p", llm_conn_id="my_llm")

        with pytest.raises(ValueError, match="has no downstream tasks"):
            op.build_agent()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch(
        "airflow.providers.common.ai.operators.llm_file_analysis.build_file_analysis_request", autospec=True
    )
    def test_file_analysis_operator_runs_the_agent_build_agent_returns(
        self, mock_build_request, mock_hook_cls, make_mock_run_result
    ):
        mock_build_request.return_value = FileAnalysisRequest(
            user_content="prepared prompt", resolved_paths=["/tmp/app.log"], total_size_bytes=10
        )
        create_agent = mock_hook_cls.get_hook.return_value.create_agent
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("ok")
        create_agent.return_value = mock_agent
        op = LLMFileAnalysisOperator(
            task_id="t", prompt="p", llm_conn_id="my_llm", file_path="/tmp/app.log", system_prompt="Be brief."
        )

        assert op.build_agent() is mock_agent
        op.execute(context=_make_context(ti_id="ti-1"))

        built, executed = create_agent.call_args_list
        assert built == executed
        assert built.kwargs["instructions"] == op._build_system_prompt()
        assert "Be brief." in built.kwargs["instructions"]
        mock_agent.run_sync.assert_called_once()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_sql_operator_builds_an_agent_with_the_schema_in_its_system_prompt(self, mock_hook_cls):
        op = LLMSQLQueryOperator(task_id="t", prompt="p", llm_conn_id="my_llm")
        schema = "Table: orders\nColumns: id INTEGER"

        with patch.object(LLMSQLQueryOperator, "_get_schema_context", autospec=True, return_value=schema):
            op.build_agent()

        kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert kwargs["output_type"] is str
        assert kwargs["instructions"] == op._build_system_prompt(schema)
        assert schema in kwargs["instructions"]

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_schema_compare_operator_builds_an_agent_with_the_schemas_in_its_system_prompt(
        self, mock_hook_cls
    ):
        op = LLMSchemaCompareOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="my_llm",
            db_conn_ids=["db_a", "db_b"],
            table_names=["orders"],
        )
        schema_context = "db_a.orders: id INTEGER\ndb_b.orders: id BIGINT"

        with patch.object(
            LLMSchemaCompareOperator, "_build_schema_context", autospec=True, return_value=schema_context
        ):
            op.build_agent()

        kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert kwargs["output_type"] is SchemaCompareResult
        assert kwargs["instructions"] == op._build_system_prompt(schema_context)


class TestLLMOperatorUsageBudget:
    """``usage_limits`` bounds every attempt of a task instance, not each attempt separately."""

    @staticmethod
    def _make_operator(**kwargs):
        return LLMOperator(task_id="t", prompt="p", llm_conn_id="c", **kwargs)

    @staticmethod
    def _stub_agent(mock_hook_cls, make_mock_run_result, *, requests_used=0, error=None):
        def run_sync(prompt, **kwargs):
            if "usage" in kwargs:
                kwargs["usage"].incr(RunUsage(requests=requests_used, input_tokens=10 * requests_used))
            if error is not None:
                raise error
            return make_mock_run_result("ok")

        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.side_effect = run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        return mock_agent

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_no_usage_limits_leaves_the_task_state_store_alone(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor, usage_budget_context
    ):
        mock_agent = self._stub_agent(mock_hook_cls, make_mock_run_result)

        self._make_operator().execute(context=usage_budget_context)

        mock_agent.run_sync.assert_called_once_with("p", usage=ANY, usage_limits=None, cancellation_token=ANY)
        task_state_store_accessor.get.assert_not_called()
        task_state_store_accessor.set.assert_not_called()
        task_state_store_accessor.delete.assert_not_called()

    @patch("airflow.providers.common.ai.mixins.usage_budget.AIRFLOW_V_3_3_PLUS", False)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_below_airflow_3_3_does_not_touch_the_task_state_store(self, mock_hook_cls, make_mock_run_result):
        mock_agent = self._stub_agent(mock_hook_cls, make_mock_run_result)

        self._make_operator(usage_limits=UsageLimits(request_limit=5)).execute(context=_make_context())

        _, kwargs = mock_agent.run_sync.call_args
        # A fresh count for this attempt, not one loaded from the task state store.
        assert kwargs["usage"] == RunUsage()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_earlier_attempts_usage_counts_against_the_limit(
        self, mock_hook_cls, task_state_store_accessor, seed_usage_budget, usage_budget_context
    ):
        seed_usage_budget(task_state_store_accessor, requests=2)
        calls = []

        def respond(messages, info):
            calls.append(messages)
            return ModelResponse(parts=[TextPart(content="the answer")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )
        op = self._make_operator(usage_limits=UsageLimits(request_limit=2))

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            op.execute(context=usage_budget_context)

        assert calls == []

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failed_attempt_persists_its_usage(
        self,
        mock_hook_cls,
        make_mock_run_result,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=1)
        self._stub_agent(mock_hook_cls, make_mock_run_result, requests_used=1, error=RuntimeError("boom"))
        op = self._make_operator(usage_limits=UsageLimits(request_limit=10))

        with pytest.raises(RuntimeError, match="boom"):
            op.execute(context=usage_budget_context)

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY)["usage"]["requests"] == 2

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @pytest.mark.parametrize("error", [None, RuntimeError("boom")], ids=["success", "failure"])
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_usage_xcom_is_this_attempts_usage(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor, seed_usage_budget, error
    ):
        """The ``usage`` XCom holds what this attempt spent, not the cross-attempt total."""
        seed_usage_budget(task_state_store_accessor, requests=2, input_tokens=20)
        self._stub_agent(mock_hook_cls, make_mock_run_result, requests_used=1, error=error)
        ti = MagicMock(
            spec=["id", "max_tries", "xcom_push", "dag_id", "task_id", "run_id", "try_number", "map_index"]
        )
        ti.id = uuid4()
        ti.max_tries = 0
        context = {"task_instance": ti, "task_state_store": task_state_store_accessor}
        op = self._make_operator(usage_limits=UsageLimits(request_limit=10))

        with contextlib.nullcontext() if error is None else pytest.raises(RuntimeError, match="boom"):
            op.execute(context=context)

        pushes = {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list}
        assert pushes["usage"]["requests"] == 1
        assert pushes["usage"]["input_tokens"] == 10

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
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
        self._stub_agent(mock_hook_cls, make_mock_run_result, requests_used=1)
        op = self._make_operator(usage_limits=UsageLimits(request_limit=10))

        assert op.execute(context=usage_budget_context) == "ok"

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is None
        task_state_store_accessor.delete.assert_called_once_with(USAGE_BUDGET_KEY)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.llm.log_run_summary", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_run_summary_reports_this_attempts_usage_not_the_total(
        self,
        mock_hook_cls,
        mock_log_run_summary,
        make_mock_run_result,
        task_state_store_accessor,
        seed_usage_budget,
        usage_budget_context,
    ):
        seed_usage_budget(task_state_store_accessor, requests=3)
        self._stub_agent(mock_hook_cls, make_mock_run_result, requests_used=1)
        op = self._make_operator(usage_limits=UsageLimits(request_limit=10))

        op.execute(context=usage_budget_context)

        attempt_usage = mock_log_run_summary.call_args.kwargs["usage"]
        assert (attempt_usage.requests, attempt_usage.input_tokens) == (1, 10)


class TestLLMOperatorConfidenceGate:
    """decision_policy on a structured output, and the decision XCom."""

    @pytest.mark.parametrize(
        "context",
        [
            pytest.param({}, id="no-task-instance"),
            pytest.param({"task_instance": {"id": "not-a-ti"}}, id="task-instance-is-a-dict"),
            pytest.param({"task_instance": None}, id="task-instance-is-none"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_hand_built_context_skips_the_decision_push_with_a_warning(
        self, mock_hook_cls, make_mock_run_result, context, caplog
    ):
        """A dict-shaped or missing task instance (old tests, custom runners) must not fail the run."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = _result(make_mock_run_result, Summary(text="t"), None)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=Summary)

        with caplog.at_level(logging.WARNING):
            output = op.execute(context)

        assert Summary.model_validate(output).text == "t"
        assert "No task instance in the context; 'decision' was not pushed to XCom." in caplog.messages

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_resolved_model_name_and_usage_pushed_to_xcom(self, mock_hook_cls, make_mock_run_result):
        """The model that actually answered, the run id, and the run's usage/cost are exposed on XCom."""
        cost = Decimal("0.0042")
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        result = _result(make_mock_run_result, Summary(text="t"), None, cost=cost)
        result.run_id = "ti-9"

        def _run_sync(*args, **kwargs):
            # A real run updates the ``usage=`` object it is called with, which is what the
            # operator pushes, rather than the result's own ``.usage``.
            kwargs["usage"].incr(
                RunUsage(
                    requests=1,
                    input_tokens=120,
                    output_tokens=45,
                    tool_calls=2,
                    cache_read_tokens=5,
                    cache_write_tokens=3,
                    cost=cost,
                )
            )
            return result

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=Summary)
        context = _make_context(ti_id="ti-9")

        op.execute(context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes[MODEL_NAME_XCOM_KEY] == "jev-1.13.0"
        assert pushes["run_id"] == "ti-9"
        assert pushes["usage"] == {
            "requests": 1,
            "input_tokens": 120,
            "output_tokens": 45,
            "total_tokens": 165,
            "tool_calls": 2,
            "cache_read_tokens": 5,
            "cache_write_tokens": 3,
            "cost": str(cost),
        }

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failure_pushes_partial_usage_to_xcom(self, mock_hook_cls):
        """A run that raises before finishing (e.g. a cost_limit) still reports the run id and usage incurred."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, input_tokens=10, cost=Decimal("0.1")))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        context = _make_context(ti_id="ti-1")
        with pytest.raises(UsageLimitExceeded):
            op.execute(context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["run_id"] == "ti-1"
        assert pushes["usage"] == {
            "requests": 1,
            "input_tokens": 10,
            "output_tokens": 0,
            "total_tokens": 10,
            "tool_calls": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "cost": "0.1",
        }

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failure_logs_partial_usage_without_xcom(self, mock_hook_cls, caplog):
        """The failed run's usage reaches the task log even with ``do_xcom_push=False``."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, input_tokens=10, cost=Decimal("0.1")))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", do_xcom_push=False)
        context = _make_context(ti_id="ti-1")
        with caplog.at_level(logging.INFO), pytest.raises(UsageLimitExceeded):
            op.execute(context)

        assert (
            "LLM run failed: requests=1, tool_calls=0, input_tokens=10, output_tokens=0, total_tokens=10"
            in caplog.messages
        )
        assert "LLM run cost: $0.1 (USD, best-effort)" in caplog.messages
        context["task_instance"].xcom_push.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm.log_run_usage", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failed_usage_log_while_reporting_does_not_mask_the_original_exception(
        self, mock_hook_cls, mock_log_run_usage
    ):
        """A failure logging the failed run's usage must not replace the run's own exception."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.side_effect = UsageLimitExceeded("boom")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_log_run_usage.side_effect = RuntimeError("log down")

        context = _make_context(ti_id="ti-1")
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        with pytest.raises(UsageLimitExceeded):
            op.execute(context)

        mock_log_run_usage.assert_called_once()
        assert {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list} == {
            "usage",
            "run_id",
        }

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_failed_xcom_push_while_reporting_does_not_mask_the_original_exception(self, mock_hook_cls):
        """A failing XCom push while reporting the failed run must not replace the run's own exception."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        context = _make_context(ti_id="ti-1")
        context["task_instance"].xcom_push.side_effect = RuntimeError("xcom down")

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        with pytest.raises(UsageLimitExceeded):
            op.execute(context)
        assert {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list} == {
            "usage",
            "run_id",
        }

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_confident_output_returns_and_records_per_field_confidence(
        self, mock_hook_cls, make_mock_run_result
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _result(
            make_mock_run_result,
            Summary(text="t"),
            {"confidence": {"text": 0.9}, "probabilities": {}, "scores": {}},
        )
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Summary,
            decision_policy=DecisionPolicy(min_confidence=0.7),
        )
        context = MagicMock(spec=dict)

        output = op.execute(context)

        assert isinstance(output, (Summary, dict))
        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["decision"]["confidence"] == {"text": 0.9}
        assert pushes["decision"]["min_confidence"] == 0.7
        assert pushes["decision"]["review"] is None
        assert pushes["decision"]["decided_by"] == "model"
        assert pushes["decision"]["proposed"] is None

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_one_weak_field_sends_the_output_to_review(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """The least confident of the fields that reported a confidence is what the bar is compared against."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _result(
            make_mock_run_result,
            Assessment(category="billing", score=0.3),
            {"confidence": {"category": 0.9, "score": 0.4}, "probabilities": {}, "scores": {}},
        )
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Assessment,
            decision_policy=DecisionPolicy(min_confidence=0.7),
        )
        context = MagicMock(spec=dict)
        context["task_instance"].id = uuid4()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context)

        body = mock_upsert.call_args.kwargs["body"]
        assert "Confidence: 0.40 (minimum 0.70)" in body
        # The JSON a reviewer can paste into the edit field, not the model's repr.
        assert '{"category":"billing","score":0.3}' in body
        assert "category='billing'" not in body
        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["decision"]["review"] == "below_threshold"
        assert pushes["decision"]["decided_by"] is None
        assert pushes["decision"]["policy"] == {
            "min_confidence": 0.7,
            "on_uncertain": "review",
            "branches": None,
        }
        assert exc_info.value.kwargs["decision"] == pushes["decision"]

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    @pytest.mark.parametrize(
        ("message", "upsert_error", "expected_error"),
        [
            pytest.param("{{ 1 // 0 }}", None, ZeroDivisionError, id="notifier-cannot-render"),
            pytest.param("Approve?", RuntimeError("api down"), RuntimeError, id="review-cannot-be-written"),
        ],
    )
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_a_review_that_cannot_open_finalises_the_record_before_raising(
        self, mock_hook_cls, mock_upsert, make_mock_run_result, message, upsert_error, expected_error
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _result(make_mock_run_result, "answer", None)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_upsert.side_effect = upsert_error
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            require_approval=True,
            approval_notifiers=RecordingNotifier(message=message),
        )
        ti = _make_context()["task_instance"]

        with pytest.raises(expected_error):
            op.execute({"task_instance": ti, "dag": DAG("d")})

        first, last = [
            c.kwargs["value"] for c in ti.xcom_push.call_args_list if c.kwargs["key"] == "decision"
        ]
        assert first["decided_by"] is None
        assert last == {**first, "decided_by": "error"}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_a_field_that_reports_no_confidence_is_not_gated(self, mock_hook_cls, make_mock_run_result):
        """A bounded float field reports no confidence (the probability is the answer); only reported fields count."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _result(
            make_mock_run_result,
            Assessment(category="billing", score=0.3),
            {"confidence": {"category": 0.9}, "probabilities": {}, "scores": {"score": 0.3}},
        )
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Assessment,
            decision_policy=DecisionPolicy(min_confidence=0.7),
        )
        context = MagicMock(spec=dict)

        op.execute(context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["decision"]["review"] is None
        assert pushes["decision"]["confidence"] == {"category": 0.9}

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_nan_confidence_counts_as_not_reported(self, mock_hook_cls, make_mock_run_result):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = _result(
            make_mock_run_result,
            Summary(text="t"),
            {"confidence": {"text": float("nan")}, "probabilities": {}, "scores": {}},
        )
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Summary,
            decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fail"),
        )

        with pytest.raises(ValueError, match="reported no confidence"):
            op.execute(MagicMock(spec=dict))

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    def test_a_rejected_review_finalises_the_record_before_raising(self):
        """The mixin raises on rejection; the record must still say a human decided, not stay pending."""
        op = LLMOperator(
            task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy(min_confidence=0.7)
        )
        ti = MagicMock(spec=["id", "xcom_push"])
        context = MagicMock(spec=dict, **{"__getitem__": lambda self, key: {"task_instance": ti}[key]})
        context.get.side_effect = lambda key, default=None: {"task_instance": ti}.get(key, default)
        pending = {"proposed": None, "action": None, "review": "below_threshold", "decided_by": None}
        event = {"chosen_options": ["Reject"], "responded_by_user": {"id": "u1", "name": "Sam"}}

        with pytest.raises(HITLRejectException):
            op.execute_complete(context, generated_output="the output", event=event, decision=pending)

        assert ti.xcom_push.call_args.kwargs["value"] == {**pending, "decided_by": "human"}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    def test_a_timed_out_review_with_no_default_finalises_the_record_before_raising(self):
        op = LLMOperator(
            task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy(min_confidence=0.7)
        )
        ti = MagicMock(spec=["id", "xcom_push"])
        context = MagicMock(spec=dict, **{"__getitem__": lambda self, key: {"task_instance": ti}[key]})
        context.get.side_effect = lambda key, default=None: {"task_instance": ti}.get(key, default)
        pending = {"proposed": None, "action": None, "review": "below_threshold", "decided_by": None}
        event = {"error": "approval_timeout expired", "error_type": "timeout"}

        with pytest.raises(HITLTimeoutError):
            op.execute_complete(context, generated_output="the output", event=event, decision=pending)

        assert ti.xcom_push.call_args.kwargs["value"] == {**pending, "action": None, "decided_by": "timeout"}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    def test_policy_review_can_take_a_timeout_default_without_require_approval(self):
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            decision_policy=DecisionPolicy(min_confidence=0.7),
            approval_timeout=timedelta(hours=1),
            on_approval_timeout="approve",
        )
        assert op.on_approval_timeout == "approve"

    def test_policy_fail_does_not_open_the_review_path(self):
        with pytest.raises(ValueError, match="needs a review path"):
            LLMOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fail"),
                approval_timeout=timedelta(hours=1),
                on_approval_timeout="approve",
            )

    @patch("airflow.providers.common.ai.operators.llm.AIRFLOW_V_3_1_PLUS", False)
    def test_policy_review_is_rejected_on_an_old_core_at_construction(self):
        with pytest.raises(
            AirflowOptionalProviderFeatureException, match="on_uncertain='review'.*Airflow 3.1"
        ):
            LLMOperator(
                task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy(min_confidence=0.7)
            )
        # "fail" never opens a review, so it builds on any Airflow version.
        LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fail"),
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    def test_execute_complete_finalizes_the_carried_decision(self):
        op = LLMOperator(
            task_id="t", prompt="p", llm_conn_id="c", decision_policy=DecisionPolicy(min_confidence=0.7)
        )
        ti = MagicMock(spec=["id", "xcom_push"])
        context = MagicMock(spec=dict, **{"__getitem__": lambda self, key: {"task_instance": ti}[key]})
        pending = {"proposed": None, "action": None, "review": "below_threshold", "decided_by": None}
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "Sam"}}

        result = op.execute_complete(context, generated_output="the output", event=event, decision=pending)

        assert result == "the output"
        assert ti.xcom_push.call_args.kwargs == {
            "key": "decision",
            "value": {**pending, "decided_by": "human"},
        }

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_no_bar_keeps_todays_behaviour_and_still_records(self, mock_hook_cls, make_mock_run_result):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("plain text")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        context = MagicMock(spec=dict)

        assert op.execute(context) == "plain text"

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["decision"] == {
            "model": "test-model",
            "proposed": None,
            "action": None,
            "confidence": {},
            "probabilities": {},
            "min_confidence": None,
            "review": None,
            "decided_by": "model",
            "policy": {"min_confidence": None, "on_uncertain": "review", "branches": None},
        }

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_text_model_with_a_bar_can_fail(self, mock_hook_cls, make_mock_run_result):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("plain text")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fail"),
        )
        context = MagicMock(spec=dict)

        with pytest.raises(ValueError, match="reported no confidence"):
            op.execute(context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["decision"]["review"] == "missing_confidence"
        assert pushes["decision"]["decided_by"] == "policy"

    def test_policy_must_be_a_decision_policy(self):
        with pytest.raises(TypeError, match="decision_policy must be a DecisionPolicy"):
            LLMOperator(task_id="t", prompt="p", llm_conn_id="c", decision_policy={"min_confidence": 0.7})

    def test_public_import_path(self):
        assert llm_module.DecisionPolicy is DecisionPolicy
        assert "DecisionPolicy" in llm_module.__all__


def _member(*answers):
    """
    A chain member that gives ``answers`` in order, repeating the last one.

    Each answer is ``(output, confidence)``, or an exception to raise. A ``str`` output is sent as
    text and a ``dict`` as the arguments of the output tool. ``calls`` on the returned function
    holds what it was sent.
    """

    calls: list[list[ModelMessage]] = []

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        calls.append(messages)
        answer = answers[min(len(calls), len(answers)) - 1]
        if isinstance(answer, BaseException):
            raise answer
        output, confidence = answer
        part = (
            TextPart(content=output)
            if isinstance(output, str)
            else ToolCallPart(tool_name=info.output_tools[0].name, args=output)
        )
        details = None
        if confidence is not None:
            details = {"confidence": {"response": confidence}, "probabilities": {"response": {}}}
        return ModelResponse(
            parts=[part], usage=RequestUsage(input_tokens=10, output_tokens=1), provider_details=details
        )

    respond.calls = calls
    return respond


def _use_chain(mock_hook_cls, *members):
    """Make the mocked hook run real agents on a chain of ``(conn_id, function)`` members."""
    chain = FallbackModel(
        *(
            MemberStampingModel(FunctionModel(function, model_name=f"{conn_id}-model"), conn_id=conn_id)
            for conn_id, function in members
        ),
        fallback_on=(ModelAPIError,),
    )
    real_hook = MagicMock(spec=PydanticAIHook)
    real_hook.get_conn.return_value = chain
    hook = mock_hook_cls.get_hook.return_value
    hook.get_fallback_model.side_effect = lambda after: PydanticAIHook.get_fallback_model(real_hook, after)
    hook.create_agent.side_effect = lambda **kwargs: Agent(
        chain, **{key: value for key, value in kwargs.items() if value is not None}
    )


def _pushes(context):
    return {c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list}


def _fallback_operator(**kwargs):
    kwargs.setdefault("decision_policy", DecisionPolicy(min_confidence=0.7, on_uncertain="fallback"))
    return LLMOperator(task_id="t", prompt="p", llm_conn_id="first", **kwargs)


@patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
class TestLLMOperatorConfidenceFallback:
    """``on_uncertain="fallback"`` asks the next connection, on real agents so usage is real."""

    def test_confident_answer_makes_one_call(self, mock_hook_cls):
        first, second = _member(("yes", 0.9)), _member(("no", None))
        _use_chain(mock_hook_cls, ("first", first), ("second", second))
        context = _make_context()

        assert _fallback_operator().execute(context) == "yes"

        assert second.calls == []
        record = _pushes(context)["decision"]
        assert record["connection"] == "first"
        assert record["rejected"] == []

    def test_unsure_answer_is_replaced_by_the_next_connection(self, mock_hook_cls):
        _use_chain(mock_hook_cls, ("first", _member(("rerun", 0.52))), ("second", _member(("page", None))))
        context = _make_context()

        assert _fallback_operator().execute(context) == "page"

        assert _pushes(context)["decision"] == {
            "model": "second-model",
            "proposed": None,
            "action": None,
            "confidence": {},
            "probabilities": {},
            "min_confidence": 0.7,
            "review": None,
            "decided_by": "model",
            "policy": {"min_confidence": 0.7, "on_uncertain": "fallback", "branches": None},
            "connection": "second",
            "rejected": [
                {
                    "connection": "first",
                    "model": "first-model",
                    "proposed": None,
                    "reason": "below_threshold",
                    "confidence": {"response": 0.52},
                    "probabilities": {"response": {}},
                    "min_confidence": 0.7,
                }
            ],
        }

    def test_first_answer_without_confidence_falls_back(self, mock_hook_cls):
        _use_chain(mock_hook_cls, ("first", _member(("a", None))), ("second", _member(("b", None))))
        context = _make_context()

        assert _fallback_operator().execute(context) == "b"

        assert _pushes(context)["decision"]["rejected"][0]["reason"] == "missing_confidence"

    def test_later_low_confidence_moves_on(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(("a", 0.1))),
            ("second", _member(("b", 0.2))),
            ("third", _member(("c", 0.8))),
        )
        context = _make_context()

        assert _fallback_operator().execute(context) == "c"

        record = _pushes(context)["decision"]
        assert record["connection"] == "third"
        assert [entry["connection"] for entry in record["rejected"]] == ["first", "second"]

    def test_last_low_confidence_fails(self, mock_hook_cls):
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", _member(("b", 0.2))))
        context = _make_context()

        with pytest.raises(LowConfidenceError, match="No connection is left"):
            _fallback_operator().execute(context)

        record = _pushes(context)["decision"]
        assert record["decided_by"] == "policy"
        assert [entry["connection"] for entry in record["rejected"]] == ["first"]

    def test_outage_of_the_first_connection_is_not_a_rejection(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(ModelHTTPError(503, "first-model"))),
            ("second", _member(("b", None))),
        )
        context = _make_context()

        assert _fallback_operator().execute(context) == "b"

        record = _pushes(context)["decision"]
        assert record["connection"] == "second"
        assert record["rejected"] == []

    def test_low_confidence_after_an_outage_skips_only_the_connection_that_answered(self, mock_hook_cls):
        second = _member(("b", 0.2))
        _use_chain(
            mock_hook_cls,
            ("first", _member(ModelHTTPError(503, "first-model"))),
            ("second", second),
            ("third", _member(("c", None))),
        )
        context = _make_context()

        assert _fallback_operator().execute(context) == "c"

        record = _pushes(context)["decision"]
        assert len(second.calls) == 1
        assert [entry["connection"] for entry in record["rejected"]] == ["second"]
        assert record["connection"] == "third"

    def test_validation_retry_stays_on_the_fallback(self, mock_hook_cls):
        first = _member(({"text": "a"}, 0.1))
        second = _member(({"wrong": 1}, None), ({"text": "b"}, None))
        _use_chain(mock_hook_cls, ("first", first), ("second", second))

        output = _fallback_operator(output_type=Summary).execute(_make_context())

        assert Summary.model_validate(output).text == "b"
        assert len(first.calls) == 1
        assert len(second.calls) == 2

    def test_usage_includes_the_rejected_request(self, mock_hook_cls):
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", _member(("b", None))))
        context = _make_context()

        _fallback_operator().execute(context)

        pushes = _pushes(context)
        usage = pushes["usage"]
        assert (usage["requests"], usage["input_tokens"], usage["output_tokens"]) == (2, 20, 2)
        assert pushes["run_id"] == str(context["task_instance"].id)

    def test_usage_is_reported_when_the_fallback_call_fails(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(("a", 0.1))),
            ("second", _member(ModelHTTPError(503, "second-model"))),
        )
        context = _make_context()

        with pytest.raises(FallbackChainExhaustedError):
            _fallback_operator().execute(context)

        pushes = _pushes(context)
        assert (pushes["usage"]["requests"], pushes["usage"]["input_tokens"]) == (1, 10)
        assert pushes["decision"] == {
            "model": None,
            "proposed": None,
            "action": None,
            "confidence": {},
            "probabilities": {},
            "min_confidence": None,
            "review": None,
            "decided_by": "error",
            "policy": {"min_confidence": 0.7, "on_uncertain": "fallback", "branches": None},
            "connection": None,
            "rejected": [
                {
                    "connection": "first",
                    "model": "first-model",
                    "proposed": None,
                    "reason": "below_threshold",
                    "confidence": {"response": 0.1},
                    "probabilities": {"response": {}},
                    "min_confidence": 0.7,
                }
            ],
        }

    def test_failure_before_any_rejection_records_no_decision(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(ModelHTTPError(503, "first-model"))),
            ("second", _member(ModelHTTPError(503, "second-model"))),
        )
        context = _make_context()

        with pytest.raises(FallbackChainExhaustedError):
            _fallback_operator().execute(context)

        assert "decision" not in _pushes(context)

    def test_failed_decision_push_keeps_the_original_error(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(("a", 0.1))),
            ("second", _member(ModelHTTPError(503, "second-model"))),
        )
        context = _make_context()

        def push(*, key, value):
            if key == "decision":
                raise RuntimeError("XCom backend is down")

        context["task_instance"].xcom_push.side_effect = push

        with pytest.raises(FallbackChainExhaustedError):
            _fallback_operator().execute(context)

    def test_request_limit_stops_before_the_fallback_call(self, mock_hook_cls, usage_budget_context):
        second = _member(("b", None))
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", second))

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            _fallback_operator(usage_limits=UsageLimits(request_limit=1)).execute(usage_budget_context)

        assert second.calls == []

    def test_request_limit_on_the_fallback_call_records_the_rejection(
        self, mock_hook_cls, task_state_store_accessor
    ):
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", _member(("b", None))))
        context = _make_context()
        context["task_instance"].max_tries = 0
        context["task_state_store"] = task_state_store_accessor

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            _fallback_operator(usage_limits=UsageLimits(request_limit=1)).execute(context)

        record = _pushes(context)["decision"]
        assert record["decided_by"] == "error"
        assert [entry["connection"] for entry in record["rejected"]] == ["first"]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    def test_failed_budget_write_does_not_reset_the_request_limit(
        self, mock_hook_cls, usage_budget_context, task_state_store_accessor
    ):
        second = _member(("b", None))
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", second))
        task_state_store_accessor.set.side_effect = RuntimeError("task state store is down")

        with pytest.raises(UsageLimitExceeded, match="request_limit"):
            _fallback_operator(usage_limits=UsageLimits(request_limit=1)).execute(usage_budget_context)

        assert second.calls == []

    @patch("airflow.providers.common.ai.operators.llm.log_run_summary", autospec=True)
    def test_run_summary_reports_each_call_on_its_own(self, mock_log_summary, mock_hook_cls):
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.1))), ("second", _member(("b", None))))

        _fallback_operator().execute(_make_context())

        usages = [c.kwargs["usage"] for c in mock_log_summary.call_args_list]
        assert [usage.requests for usage in usages] == [1, 1]
        assert [usage.input_tokens for usage in usages] == [10, 10]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    def test_budget_stores_both_requests(
        self, mock_hook_cls, usage_budget_context, task_state_store_accessor
    ):
        # A bounded output retry: the second member never gives a valid answer, so the run fails.
        _use_chain(
            mock_hook_cls,
            ("first", _member(({"text": "a"}, 0.1))),
            ("second", _member(({"wrong": 1}, None))),
        )
        op = _fallback_operator(
            output_type=Summary, output_retries=0, usage_limits=UsageLimits(request_limit=5)
        )

        with pytest.raises(UnexpectedModelBehavior):
            op.execute(usage_budget_context)

        assert task_state_store_accessor.data[USAGE_BUDGET_KEY]["usage"]["requests"] == 2

    @pytest.mark.parametrize(
        ("fallback_conn_ids", "extra"),
        [
            pytest.param(None, {}, id="no-chain-anywhere"),
            pytest.param([], {"fallback_conn_ids": ["second"]}, id="disabled-on-the-operator"),
            pytest.param(["  "], {}, id="only-blanks"),
        ],
    )
    def test_no_chain_fails_before_a_model_call(self, mock_hook_cls, fallback_conn_ids, extra):
        conn = Connection(
            conn_id="first", conn_type="pydanticai", extra=json.dumps({"model": "test", **extra})
        )
        mock_hook_cls.get_hook.return_value = hook = PydanticAIHook(
            llm_conn_id="first", fallback_conn_ids=fallback_conn_ids
        )

        with (
            patch.object(hook, "get_connection", autospec=True, return_value=conn),
            patch.object(hook, "create_agent", autospec=True) as create_agent,
            pytest.raises(ValueError, match=r"Task 't' .* connection 'first' has no other connection"),
        ):
            _fallback_operator(fallback_conn_ids=fallback_conn_ids).execute(_make_context())

        create_agent.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    @pytest.mark.parametrize(
        "second_confidence", [pytest.param(None, id="accepted"), pytest.param(0.2, id="exhausted")]
    )
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    def test_require_approval_reviews_the_fallback_answer(
        self, mock_upsert, mock_trigger_cls, mock_hook_cls, second_confidence
    ):
        _use_chain(
            mock_hook_cls,
            ("first", _member(("a", 0.1))),
            ("second", _member(("b", second_confidence))),
        )
        context = MagicMock(spec=dict)
        context["task_instance"].id = uuid4()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            _fallback_operator(require_approval=True).execute(context)

        record = exc_info.value.kwargs["decision"]
        assert record["review"] == "require_approval"
        assert record["connection"] == "second"
        assert [entry["connection"] for entry in record["rejected"]] == ["first"]

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs the HITL flow, Airflow >= 3.1")
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    def test_require_approval_does_not_reject_a_confident_answer(
        self, mock_upsert, mock_trigger_cls, mock_hook_cls
    ):
        second = _member(("b", None))
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.9))), ("second", second))
        context = MagicMock(spec=dict)
        context["task_instance"].id = uuid4()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            _fallback_operator(require_approval=True).execute(context)

        record = exc_info.value.kwargs["decision"]
        assert record["connection"] == "first"
        assert record["rejected"] == []
        assert second.calls == []

    @pytest.mark.parametrize(
        "policy",
        [
            pytest.param(
                DecisionPolicy(min_confidence=0.7),
                marks=pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="review needs Airflow >= 3.1"),
                id="review",
            ),
            pytest.param(DecisionPolicy(min_confidence=0.7, on_uncertain="fail"), id="fail"),
        ],
    )
    def test_other_policies_do_not_gain_record_keys(self, mock_hook_cls, policy):
        second = _member(("b", None))
        _use_chain(mock_hook_cls, ("first", _member(("a", 0.9))), ("second", second))
        context = _make_context()

        _fallback_operator(decision_policy=policy).execute(context)

        assert not {"connection", "rejected"} & _pushes(context)["decision"].keys()
        assert second.calls == []

    def test_missing_confidence_after_an_outage_still_fails_the_fail_policy(self, mock_hook_cls):
        _use_chain(
            mock_hook_cls,
            ("first", _member(ModelHTTPError(503, "first-model"))),
            ("second", _member(("b", None))),
        )
        op = _fallback_operator(decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fail"))

        with pytest.raises(LowConfidenceError, match="reported no confidence"):
            op.execute(_make_context())

    @pytest.mark.parametrize(
        ("operator_cls", "operator_kwargs"),
        [
            pytest.param(LLMSQLQueryOperator, {}, id="llm_sql"),
            pytest.param(LLMFileAnalysisOperator, {"file_path": "/tmp/app.log"}, id="llm_file_analysis"),
            pytest.param(
                LLMSchemaCompareOperator,
                {"db_conn_ids": ["db_a", "db_b"], "table_names": ["orders"]},
                id="llm_schema_compare",
            ),
        ],
    )
    def test_subclasses_refuse_fallback(self, mock_hook_cls, operator_cls, operator_kwargs):
        with pytest.raises(ValueError, match="does not support decision_policy"):
            operator_cls(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                decision_policy=DecisionPolicy(min_confidence=0.7, on_uncertain="fallback"),
                **operator_kwargs,
            )


class TestLLMOperatorApprovalVersionGate:
    """__init__ rejects require_approval on Airflow versions without human-in-the-loop support.

    Deliberately carries no class-level 3.1 skipif. These tests simulate an older Airflow version by
    patching the flag, so they must not inherit the sibling class's skip -- and on a
    genuine pre-3.1 Airflow version, such as the 3.0.6 providers-compatibility job, they are the
    only tests that exercise the gate natively.
    """

    @pytest.mark.parametrize(
        ("kwargs", "expected_exception", "match"),
        [
            pytest.param(
                {"require_approval": True},
                AirflowOptionalProviderFeatureException,
                "Airflow 3.1",
                id="require-approval-rejected",
            ),
            pytest.param(
                {"require_approval": True, "on_approval_timeout": "approve"},
                AirflowOptionalProviderFeatureException,
                "Airflow 3.1",
                id="version-beats-combination-rule",
            ),
            pytest.param(
                {"require_approval": True, "on_approval_timeout": "nope"},
                ValueError,
                "on_approval_timeout must be",
                id="literal-check-keeps-precedence",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.AIRFLOW_V_3_1_PLUS", False)
    def test_old_core_reports_the_blocking_argument(self, kwargs, expected_exception, match):
        """Which of two applicable errors __init__ reports, and in which order.

        Dropping on_approval_timeout would not make the operator work on an older Airflow version,
        so the version has to beat the combination rule. A bad literal is wrong on every
        core, so it keeps its own precise message -- which also pins the guard below the
        literal check, since hoisting it would swap that message for the version one.
        """
        with pytest.raises(expected_exception, match=match):
            LLMOperator(task_id="t", prompt="p", llm_conn_id="c", **kwargs)

    @patch("airflow.providers.common.ai.operators.llm.AIRFLOW_V_3_1_PLUS", False)
    def test_operator_without_approval_builds_on_old_core(self):
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        assert op.require_approval is False

    @patch("airflow.providers.common.ai.operators.llm.AIRFLOW_V_3_1_PLUS", False)
    def test_approval_assigned_users_rejected_on_old_core(self):
        with pytest.raises(AirflowOptionalProviderFeatureException, match="needs Airflow 3.1"):
            LLMOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                approval_assigned_users={"id": "u1", "name": "alice"},
            )


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestLLMOperatorApproval:
    """Tests for LLMOperator with require_approval=True (LLMApprovalMixin integration)."""

    def test_inherits_llm_approval_mixin(self):
        assert issubclass(LLMOperator, LLMApprovalMixin)

    def test_default_approval_flags(self):
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        assert op.require_approval is False
        assert op.allow_modifications is False
        assert op.approval_timeout is None
        assert op.on_approval_timeout == "fail"
        assert op.approval_notifiers == []
        assert op.approval_assigned_users == []

    def test_unknown_on_approval_timeout_raises(self):
        with pytest.raises(ValueError, match="on_approval_timeout must be"):
            LLMOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                approval_timeout=timedelta(hours=1),
                on_approval_timeout="skip",
            )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"require_approval": True},
            {"require_approval": True, "approval_timeout": timedelta(0)},
            {"require_approval": True, "approval_timeout": timedelta(hours=-1)},
            {"approval_timeout": timedelta(hours=1)},
        ],
        ids=[
            "no_approval_timeout",
            "zero_approval_timeout",
            "negative_approval_timeout",
            "no_require_approval",
        ],
    )
    def test_on_approval_timeout_without_prerequisites_raises(self, kwargs):
        with pytest.raises(
            ValueError, match="needs a review path .* and a positive approval_timeout to fire"
        ):
            LLMOperator(task_id="t", prompt="p", llm_conn_id="c", on_approval_timeout="approve", **kwargs)

    def test_single_approval_notifier_normalized_to_list(self):
        notifier = MagicMock(spec=BaseNotifier)
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", approval_notifiers=notifier)
        assert op.approval_notifiers == [notifier]

    @pytest.mark.parametrize(
        ("notifiers", "match"),
        [
            (print, r"iterable of BaseNotifier instances, got <built-in function print>"),
            (5, r"iterable of BaseNotifier instances, got 5"),
            ("not-a-notifier", r"iterable of BaseNotifier instances, got 'not-a-notifier'"),
            ({"a": 1}, r"must contain BaseNotifier instances, got 'a'"),
            ([object()], r"must contain BaseNotifier instances, got <object object"),
        ],
        ids=["callable", "int", "str", "dict", "list_of_object"],
    )
    def test_rejects_non_notifier_approval_notifiers(self, notifiers, match):
        with pytest.raises(TypeError, match=match):
            LLMOperator(task_id="t", prompt="p", llm_conn_id="c", approval_notifiers=notifiers)

    def test_accepts_generator_of_approval_notifiers(self):
        notifiers = [MagicMock(spec=BaseNotifier), MagicMock(spec=BaseNotifier)]
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", approval_notifiers=iter(notifiers))
        assert op.approval_notifiers == notifiers

    @pytest.mark.parametrize(
        "assigned_users",
        [
            {"id": "u1", "name": "alice"},
            [{"id": "u1", "name": "alice"}],
            iter([{"id": "u1", "name": "alice"}]),
        ],
        ids=["single", "list", "generator"],
    )
    def test_approval_assigned_users_normalized_to_list(self, assigned_users):
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", approval_assigned_users=assigned_users)
        assert op.approval_assigned_users == [{"id": "u1", "name": "alice"}]

    @pytest.mark.parametrize(
        ("assigned_users", "match"),
        [
            ("alice", r"dict or an iterable of them, got 'alice'"),
            (5, r"dict or an iterable of them, got 5"),
            ({}, r"entries must be \{'id': str, 'name': str\} dicts, got \{\}"),
            ([{"id": "u1"}], r"entries must be .* got \{'id': 'u1'\}"),
            ([{"id": 1, "name": "alice"}], r"entries must be .* got \{'id': 1, 'name': 'alice'\}"),
            (["alice"], r"entries must be .* got 'alice'"),
        ],
        ids=["str", "int", "empty_dict", "missing_name", "non_str_id", "list_of_str"],
    )
    def test_rejects_malformed_approval_assigned_users(self, assigned_users, match):
        with pytest.raises(TypeError, match=match):
            LLMOperator(task_id="t", prompt="p", llm_conn_id="c", approval_assigned_users=assigned_users)

    @pytest.mark.parametrize(
        "review_kwargs",
        [{"require_approval": True}, {"decision_policy": DecisionPolicy(min_confidence=0.7)}],
        ids=["require_approval", "reviewing_decision_policy"],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_notifier_template_that_cannot_compile_fails_before_the_model_call(
        self, mock_hook_cls, review_kwargs
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            approval_notifiers=RecordingNotifier(message="{{ task.subject | no_such_filter }}"),
            **review_kwargs,
        )

        with pytest.raises(TemplateError):
            op.execute(_make_context())

        mock_agent.run_sync.assert_not_called()

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_notifier_templates_are_not_compiled_when_no_review_can_open(
        self, mock_hook_cls, make_mock_run_result
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("answer")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            approval_notifiers=RecordingNotifier(message="{{ task.subject | no_such_filter }}"),
        )

        assert op.execute(_make_context()) == "answer"

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_defers(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """When require_approval=True, execute() defers instead of returning output."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("LLM response")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="approval_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        assert exc_info.value.method_name == "execute_complete"
        assert exc_info.value.kwargs["generated_output"] == "LLM response"
        mock_upsert.assert_called_once()

    @patch(AWAIT_INPUT_FLAG_PATH, False)
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_defers_on_legacy_core(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """On Airflow versions < 3.3 (flag pinned), execute() falls back to deferring to HITLTrigger."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("LLM response")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="legacy_approval_test",
            prompt="Summarize this",
            llm_conn_id="my_llm",
            require_approval=True,
        )

        with pytest.raises(TaskDeferred) as exc_info:
            op.execute(context=_make_context())

        assert exc_info.value.method_name == "execute_complete"
        assert exc_info.value.kwargs["generated_output"] == "LLM response"
        mock_trigger_cls.assert_called_once()
        mock_upsert.assert_called_once()

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_and_modifications(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """allow_modifications=True passes an editable 'output' param."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("draft output")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="mod_test",
            prompt="Write a draft",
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
        """approval_timeout is passed to the trigger."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("output")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        timeout = timedelta(hours=1)
        op = LLMOperator(
            task_id="timeout_test",
            prompt="p",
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

    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_structured_output(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result
    ):
        """Structured (BaseModel) output is serialized before deferring."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Summary(text="hello"))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="struct_test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=Summary,
            require_approval=True,
        )
        ctx = _make_context()

        with pytest.raises(ApprovalPauseSignal) as exc_info:
            op.execute(context=ctx)

        assert exc_info.value.kwargs["generated_output"] == '{"text":"hello"}'

    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_without_approval_returns_normally(self, mock_hook_cls, make_mock_run_result):
        """When require_approval=False, execute() returns output directly."""
        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.return_value = make_mock_run_result("plain output")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(task_id="no_approval", prompt="p", llm_conn_id="my_llm", require_approval=False)
        result = op.execute(context={})

        assert result == "plain output"

    def test_execute_complete_approved(self):
        """execute_complete returns output when approved."""
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        result = op.execute_complete({}, generated_output="the output", event=event)

        assert result == "the output"

    def test_execute_complete_rejected(self):
        """execute_complete raises HITLRejectException when rejected."""
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"chosen_options": ["Reject"], "responded_by_user": {"id": "u1", "name": "admin"}}

        with pytest.raises(HITLRejectException):
            op.execute_complete({}, generated_output="output", event=event)

    @staticmethod
    def _make_budget_operator():
        return LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            require_approval=True,
            usage_limits=UsageLimits(request_limit=10),
        )

    @staticmethod
    def _pause_for_approval(mock_hook_cls, make_mock_run_result, context):
        """Run the first attempt up to the approval pause, one request spent."""

        def run_sync(prompt, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1))
            return make_mock_run_result("draft")

        mock_agent = MagicMock(spec=["run_sync"])
        mock_agent.run_sync.side_effect = run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        with pytest.raises(ApprovalPauseSignal):
            TestLLMOperatorApproval._make_budget_operator().execute(context=context)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_approval_clears_the_usage_budget_kept_through_the_pause(
        self,
        mock_hook_cls,
        mock_upsert,
        make_mock_run_result,
        task_state_store_accessor,
        usage_budget_context,
    ):
        self._pause_for_approval(mock_hook_cls, make_mock_run_result, usage_budget_context)
        assert task_state_store_accessor.get(USAGE_BUDGET_KEY)["usage"]["requests"] == 1
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        resumed = self._make_budget_operator().execute_complete(
            usage_budget_context, generated_output="draft", event=event
        )

        assert resumed == "draft"
        assert task_state_store_accessor.get(USAGE_BUDGET_KEY) is None

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_rejection_keeps_the_usage_budget_for_the_retry(
        self,
        mock_hook_cls,
        mock_upsert,
        make_mock_run_result,
        task_state_store_accessor,
        usage_budget_context,
    ):
        self._pause_for_approval(mock_hook_cls, make_mock_run_result, usage_budget_context)
        event = {"chosen_options": ["Reject"], "responded_by_user": {"id": "u1", "name": "admin"}}

        with pytest.raises(HITLRejectException):
            self._make_budget_operator().execute_complete(
                usage_budget_context, generated_output="draft", event=event
            )

        assert task_state_store_accessor.get(USAGE_BUDGET_KEY)["usage"]["requests"] == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    def test_approval_resume_survives_unparsable_usage_limits(self, mock_upsert, task_state_store_accessor):
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            require_approval=True,
            usage_limits={"request_limit": ""},
        )
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        resumed = op.execute_complete(
            {"task_state_store": task_state_store_accessor}, generated_output="draft", event=event
        )

        assert resumed == "draft"
        task_state_store_accessor.delete.assert_called_once_with(USAGE_BUDGET_KEY)

    @pytest.mark.parametrize(
        ("operator_cls", "operator_kwargs"),
        [
            pytest.param(LLMOperator, {}, id="llm"),
            pytest.param(LLMFileAnalysisOperator, {"file_path": "/tmp/app.log"}, id="llm_file_analysis"),
            pytest.param(
                LLMSchemaCompareOperator,
                {"db_conn_ids": ["db_a", "db_b"], "table_names": ["orders"]},
                id="llm_schema_compare",
            ),
            pytest.param(LLMSQLQueryOperator, {}, id="llm_sql"),
        ],
    )
    @patch.object(LLMOperator, "skip", autospec=True)
    def test_execute_complete_reject_skips_downstream_without_fail_on_reject(
        self, mock_skip, operator_cls, operator_kwargs
    ):
        op = operator_cls(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            require_approval=True,
            fail_on_reject=False,
            **operator_kwargs,
        )
        downstream = MagicMock(spec=BaseOperator, is_teardown=False)
        task = MagicMock(spec=BaseOperator)
        task.get_direct_relatives.return_value = [downstream, MagicMock(spec=BaseOperator, is_teardown=True)]
        ctx = {"task": task, "ti": sentinel.ti}

        result = op.execute_complete(
            ctx,
            generated_output="output",
            event={"chosen_options": ["Reject"], "responded_by_user": {"id": "u1", "name": "admin"}},
        )

        assert result is None
        assert mock_skip.call_args.kwargs["ti"] is sentinel.ti
        assert list(mock_skip.call_args.kwargs["tasks"]) == [downstream]

    @pytest.mark.parametrize(
        ("review_kwargs", "fail_on_reject", "expected"),
        [
            pytest.param({"require_approval": True}, False, True, id="require-approval"),
            pytest.param({"require_approval": True}, True, False, id="require-approval-fail-on-reject"),
            pytest.param({}, False, False, id="no-review"),
            pytest.param(
                {"decision_policy": DecisionPolicy(min_confidence=0.7)}, False, True, id="decision-policy"
            ),
            pytest.param(
                {"decision_policy": DecisionPolicy(min_confidence=0.7)},
                True,
                False,
                id="decision-policy-fail-on-reject",
            ),
        ],
    )
    def test_inherits_from_skipmixin_only_when_a_rejection_skips(
        self, review_kwargs, fail_on_reject, expected
    ):
        op = LLMOperator(
            task_id="t", prompt="p", llm_conn_id="c", fail_on_reject=fail_on_reject, **review_kwargs
        )

        assert op.inherits_from_skipmixin is expected

    @pytest.mark.parametrize("form", ["operator", "decorator"])
    def test_mapped_task_serializes_as_able_to_skip_downstream(self, form):
        with DAG("d", schedule=None):
            if form == "operator":
                mapped = LLMOperator.partial(
                    task_id="m", llm_conn_id="c", require_approval=True, fail_on_reject=False
                ).expand(prompt=["a", "b"])
            else:

                @task.llm(llm_conn_id="c", require_approval=True, fail_on_reject=False)
                def summarize(text: str) -> str:
                    return text

                mapped = summarize.expand(text=["a", "b"]).operator

        assert OperatorSerialization.serialize_mapped_operator(mapped)["_can_skip_downstream"] is True

    def test_execute_complete_with_error(self):
        """execute_complete raises HITLTriggerEventError on error event."""
        from airflow.providers.standard.exceptions import HITLTriggerEventError

        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c")
        event = {"error": "oops", "error_type": "unknown"}

        with pytest.raises(HITLTriggerEventError, match="oops"):
            op.execute_complete({}, generated_output="output", event=event)

    def test_execute_complete_with_modified_output(self):
        """execute_complete returns modified output when reviewer edits it."""
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", allow_modifications=True)
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "editor"},
            "params_input": {"output": "edited"},
        }

        result = op.execute_complete({}, generated_output="original", event=event)

        assert result == "edited"

    @requires_typed_xcom
    def test_execute_complete_rehydrates_pydantic_for_structured_output(self):
        """When output_type is a BaseModel, execute_complete returns the model, not the JSON string."""
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=Summary)
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        result = op.execute_complete({}, generated_output='{"text":"hello"}', event=event)

        assert isinstance(result, Summary)
        assert result.text == "hello"

    @pytest.mark.parametrize(
        ("output_type", "generated_output", "expected"),
        [
            (int, "5", 5),
            (list[str], '["a","b"]', ["a", "b"]),
            pytest.param(Summary, '{"text":"hello"}', Summary(text="hello"), marks=requires_typed_xcom),
            pytest.param([Summary, int], '{"text":"hello"}', {"text": "hello"}, marks=requires_typed_xcom),
        ],
        ids=["int", "list", "basemodel", "basemodel-in-a-list-of-types"],
    )
    def test_execute_complete_restores_non_str_output_type(self, output_type, generated_output, expected):
        op = LLMOperator(
            task_id="t", prompt="p", llm_conn_id="c", output_type=output_type, require_approval=True
        )
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        result = op.execute_complete({}, generated_output=generated_output, event=event)

        assert result == expected

    def test_execute_complete_fails_on_edit_invalid_for_output_type(self):
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=int,
            require_approval=True,
            allow_modifications=True,
        )
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "admin"},
            "params_input": {"output": "thirty-one"},
        }

        with pytest.raises(ReviewedOutputValidationError, match="'thirty-one'"):
            op.execute_complete({}, generated_output="5", event=event)

    @requires_typed_xcom
    def test_execute_complete_restores_a_model_the_form_sent_back_as_an_object(self):
        # The HITL form parses a JSON-object value into an object, so an untouched model comes back as a dict.
        op = LLMOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            output_type=Summary,
            require_approval=True,
            allow_modifications=True,
        )
        event = {
            "chosen_options": ["Approve"],
            "responded_by_user": {"id": "u1", "name": "admin"},
            "params_input": {"output": {"text": "hello"}},
        }

        result = op.execute_complete({}, generated_output='{"text":"hello"}', event=event)

        assert result == Summary(text="hello")

    def test_execute_complete_returns_an_unedited_output_that_does_not_validate_back(self):
        op = LLMOperator(task_id="t", prompt="p", llm_conn_id="c", output_type=int, require_approval=True)
        event = {"chosen_options": ["Approve"], "responded_by_user": {"id": "u1", "name": "admin"}}

        assert op.execute_complete({}, generated_output="null", event=event) == "null"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="a reviewing decision_policy needs the HITL flow, Airflow >= 3.1"
    )
    @pytest.mark.parametrize(
        "review_kwargs",
        [
            pytest.param({"require_approval": True}, id="require-approval"),
            pytest.param({"decision_policy": DecisionPolicy(min_confidence=0.7)}, id="below-threshold"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_validate_approval_prompt_override_runs_before_the_model_call(self, mock_hook_cls, review_kwargs):
        class StrictOperator(LLMOperator):
            def validate_approval_prompt(self):
                raise TypeError("custom prompt check")

        op = StrictOperator(task_id="t", prompt="p", llm_conn_id="c", **review_kwargs)

        with pytest.raises(TypeError, match="custom prompt check"):
            op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_not_called()


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestLLMOperatorMultimodalPromptApproval:
    @pytest.mark.parametrize(
        "review_kwargs",
        [
            pytest.param({"require_approval": True}, id="require-approval"),
            pytest.param({"decision_policy": DecisionPolicy(min_confidence=0.7)}, id="below-threshold"),
        ],
    )
    @patch("airflow.providers.standard.triggers.hitl.HITLTrigger", autospec=True)
    @patch("airflow.sdk.execution_time.hitl.upsert_hitl_detail", autospec=True)
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    def test_execute_with_approval_reviews_a_sequence_prompt(
        self, mock_hook_cls, mock_upsert, mock_trigger_cls, make_mock_run_result, review_kwargs
    ):
        result = _result(
            make_mock_run_result,
            Assessment(category="billing", score=0.3),
            {"confidence": {"category": 0.9, "score": 0.4}, "probabilities": {}, "scores": {}},
        )
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = LLMOperator(
            task_id="t",
            prompt=["Describe this:", BinaryContent(data=b"\x89PNG", media_type="image/png")],
            llm_conn_id="c",
            output_type=Assessment,
            **review_kwargs,
        )

        with pytest.raises(ApprovalPauseSignal):
            op.execute(context=_make_context())

        mock_agent.run_sync.assert_called_once()
        assert "Prompt: Describe this:\n[image/png, 4 bytes]" in mock_upsert.call_args.kwargs["body"]
