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

import asyncio
import dataclasses
import functools
import inspect
import json
import logging
import os
import sys
from collections import OrderedDict
from contextlib import nullcontext
from datetime import date, timedelta
from decimal import Decimal
from enum import Enum
from types import ModuleType, SimpleNamespace
from typing import Any, NamedTuple, NewType
from unittest.mock import ANY, MagicMock, call, patch
from uuid import UUID

import jinja2.nativetypes
import pytest
from jinja2 import TemplateError
from pydantic import BaseModel, ConfigDict, Field, HttpUrl
from pydantic_ai import Agent, DeferredToolRequests, RunContext, Tool, ToolOutput
from pydantic_ai.capabilities import (
    AbstractCapability,
    Capability,
    CapabilityOrdering,
    CombinedCapability,
    HandleDeferredToolCalls,
    LocalWorkspace,
    ModelFallback,
    PrefixTools,
    SelectModel,
    Thinking,
    Toolset,
    WebSearch,
    WrapperCapability,
)
from pydantic_ai.exceptions import (
    ApprovalRequired,
    ModelHTTPError,
    ModelRetry,
    ToolFailed,
    UsageLimitExceeded,
    UserError,
)
from pydantic_ai.mcp import MCPToolset as PydanticAIMCPToolset
from pydantic_ai.messages import (
    BinaryContent,
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    RetryPromptPart,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.tools import DeferredToolResults
from pydantic_ai.toolsets import DynamicToolset
from pydantic_ai.toolsets.abstract import AbstractToolset
from pydantic_ai.toolsets.combined import CombinedToolset
from pydantic_ai.toolsets.function import FunctionToolset
from pydantic_ai.toolsets.wrapper import WrapperToolset
from pydantic_ai.usage import RequestUsage, RunUsage, UsageLimits
from pydantic_ai.workspaces import WorkspaceBackend, WorkspaceRef
from pydantic_ai_harness.code_mode import CodeMode
from pydantic_ai_harness.opensandbox_sandbox import OpenSandbox
from typing_extensions import TypeAliasType

from airflow.providers.common.ai.durable import AirflowDurability
from airflow.providers.common.ai.durable.base import DURABLE_KEY_PREFIX, RUN_ID_KEY, build_step_key
from airflow.providers.common.ai.durable.journal import DurableJournal, DurableRun, journal_scope
from airflow.providers.common.ai.durable.storage import DurableStorage
from airflow.providers.common.ai.exceptions import (
    DurableJournalError,
    SkillsConfigurationError,
    SQLToolsetConnectionError,
    UnsupportedToolDeferralError,
)
from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from airflow.providers.common.ai.operators.agent import (
    AgentOperator,
    HITLReviewLink,
    _raised_by_durable_execution,
)
from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.sandbox.base import (
    HOLDER_TAG,
    OWNER_TAG,
    AttachableSandboxBackend,
    SandboxBackend,
    SandboxExecResult,
    SandboxSpec,
    SandboxTerminalError,
)
from airflow.providers.common.ai.skills import AgentSkills
from airflow.providers.common.ai.toolsets.hook import HookToolset
from airflow.providers.common.ai.toolsets.http import HttpToolset
from airflow.providers.common.ai.toolsets.logging import ToolLoggingCapability
from airflow.providers.common.ai.toolsets.mcp import MCPToolset
from airflow.providers.common.ai.toolsets.sandbox import SandboxToolset, _SpecFactory
from airflow.providers.common.ai.toolsets.sql import SQLToolset
from airflow.providers.common.ai.utils.attempt_failure import mark_attempt_failing
from airflow.providers.common.ai.utils.logging import MODEL_NAME_XCOM_KEY, SKILLS_XCOM_KEY
from airflow.providers.common.ai.utils.prompt_cache import PromptCaching
from airflow.providers.common.ai.utils.toolset_base import MaskingToolset
from airflow.providers.common.ai.utils.toolsets import find_toolset
from airflow.providers.common.ai.utils.usage_budget import (
    USAGE_BUDGET_KEY,
    TaskStateStoreUsageBudget,
    copy_run_usage,
    dump_run_usage,
)
from airflow.providers.common.compat.sdk import (
    DAG,
    AirflowException,
    AirflowFailException,
    AirflowOptionalProviderFeatureException,
    BaseHook,
    TaskInstanceKey,
    task,
)

from tests_common.test_utils.compat import OperatorSerialization
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from unit.common.ai.durable.capabilities import (
    BuiltForRun,
    IdlessLedger,
    LedgerRenamedForRun,
    PicksModel,
    RouterThatActs,
    ToolsetRebuiltForRun,
)
from unit.common.ai.durable.memory_storage import MemoryStorage
from unit.common.ai.durable.skill_scripts import load_run_then_answer, write_counting_skill
from unit.common.ai.durable.test_capability import Calls
from unit.common.ai.notifiers import RecordingNotifier
from unit.common.ai.recording_toolset import RecordFromToolsetWrapper
from unit.common.ai.sandbox.fake_network import refuse_open_network
from unit.common.ai.sandbox.fake_tags import TaggedBackend
from unit.common.ai.skills_xcom_parts import GET_CONTEXT, FakeTaskInstance
from unit.common.ai.sqlite_connection import create_orders_table, sqlite_connection
from unit.common.ai.tool_parts import is_tool_retry

if AIRFLOW_V_3_3_PLUS:
    from airflow.sdk import ExceptionRetryPolicy

try:
    from airflow.sdk.serde import (
        SUPPORTS_OPERATOR_DESERIALIZATION_WALKER as _CORE_WALKER,
        deserialize,
        serialize,
    )
except ImportError:
    _CORE_WALKER = False

requires_typed_xcom = pytest.mark.skipif(
    not _CORE_WALKER,
    reason="Requires an ``apache-airflow-task-sdk`` version with the worker-side deserialization-class walk.",
)


class Summary(BaseModel):
    text: str
    score: float = 0.0


def _summarize(text: str) -> Summary:
    return Summary(text=text)


SummaryAlias = TypeAliasType("SummaryAlias", Summary)
SummaryNewType = NewType("SummaryNewType", Summary)


class SummaryKind(Enum):
    SHORT = "short"


class SerializedByAlias(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True)
    full_name: str = Field(serialization_alias="fullName")


class LinkedSummary(BaseModel):
    kind: SummaryKind
    url: HttpUrl


class DetailedSummary(Summary):
    detail: str = "more"


class SummaryPair(NamedTuple):
    summary: Summary
    total: int


class SummaryList(list):
    pass


class Unserializable:
    pass


class UnserializableSummary(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    value: Unserializable


class BytesSummary(BaseModel):
    data: bytes


def _make_mock_agent(output, make_mock_run_result, *, cost=None):
    """Create a mock agent that returns the given output.

    ``run_sync``'s side effect also increments the ``usage=`` object it was called
    with, mirroring what a real pydantic-ai run does to the ``RunUsage`` the operator
    seeds in -- so a test reading the XCom/log usage the operator reports (computed
    from that object, not from the mock's own ``.usage`` attribute) sees the value
    configured here via ``cost=`` instead of an untouched, all-zero ``RunUsage()``.
    """
    mock_agent = MagicMock(spec=["run_sync", "instrument"])
    mock_agent.run_sync.return_value = make_mock_run_result(output, cost=cost)

    def _increment_seeded_usage(*args, **kwargs):
        # Reads .return_value late (not a captured value) so a test that customizes it
        # after this call (e.g. ``mock_agent.run_sync.return_value.run_id = ...``) still
        # gets what it configured.
        if (seeded := kwargs.get("usage")) is not None:
            seeded.incr(RunUsage(requests=1, cost=cost))
        return mock_agent.run_sync.return_value

    mock_agent.run_sync.side_effect = _increment_seeded_usage
    return mock_agent


def _make_ti(
    *, id="ti-1", dag_id="dag", task_id="task", run_id="run", map_index=-1, try_number=1, max_tries=0
):
    """Return a task-instance double carrying the identity fields execute() reads."""
    ti = MagicMock(
        spec=[
            "id",
            "dag_id",
            "task_id",
            "run_id",
            "map_index",
            "try_number",
            "max_tries",
            "xcom_push",
            "xcom_pull",
        ]
    )
    ti.configure_mock(
        id=id,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        map_index=map_index,
        try_number=try_number,
        max_tries=max_tries,
    )
    return ti


def _make_context(ti=None, task_state_store=None):
    """A context whose ``task_instance`` is a configured ti. Other keys stay generic mocks.

    :param task_state_store: Backs ``context["task_state_store"]`` when given -- pass
        the ``task_state_store_accessor`` fixture for a test that sets ``usage_limits``
        on Airflow >= 3.3 (see that fixture's docstring for why the default won't do).
    """
    ti = ti if ti is not None else _make_ti()

    def _getitem(key):
        if key == "task_instance":
            return ti
        if key == "task_state_store" and task_state_store is not None:
            return task_state_store
        return MagicMock(spec=[])

    ctx = MagicMock(spec=dict)
    ctx.__getitem__.side_effect = _getitem
    return ctx


PRICED_COST = Decimal("0.10")


def _build_priced_response(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
    return ModelResponse(
        parts=[TextPart(content="the answer")],
        usage=RequestUsage(input_tokens=100, output_tokens=50, cost=PRICED_COST),
    )


class TestAgentOperatorValidation:
    def test_requires_llm_conn_id(self):
        # Airflow 2's BaseOperator reports a missing required argument as AirflowException.
        with pytest.raises(TypeError if AIRFLOW_V_3_0_PLUS else AirflowException):
            AgentOperator(task_id="test", prompt="hello")

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_hitl_params_stored(self):
        """HITL parameters are stored on the operator."""
        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            enable_hitl_review=True,
            max_hitl_iterations=3,
            hitl_timeout=timedelta(minutes=15),
            hitl_poll_interval=5.0,
        )
        assert op.enable_hitl_review is True
        assert op.max_hitl_iterations == 3
        assert op.hitl_timeout == timedelta(minutes=15)
        assert op.hitl_poll_interval == 5.0


class TestAgentOperatorCoercionOrder:
    @patch.object(AgentOperator, "_build_agent", autospec=True)
    def test_unparsable_usage_limits_fails_before_agent_is_built(self, mock_build_agent):
        """Building the agent resolves the connection and every toolset, so an
        uncoercible ``usage_limits`` has to fail ahead of it."""
        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits={"request_limit": "not-a-number"},
        )

        with pytest.raises(ValueError, match=r"usage_limits\['request_limit'\]"):
            op.execute(context={})

        mock_build_agent.assert_not_called()


class TestAgentOperatorTemplateFields:
    def test_template_fields(self):
        expected = {
            "prompt",
            "llm_conn_id",
            "model_id",
            "fallback_conn_ids",
            "system_prompt",
            "agent_params",
            "message_history",
            "usage_limits",
        }
        assert set(AgentOperator.template_fields) == expected


class _TenantHook(BaseHook):
    conn_name_attr = "tenant_conn_id"

    def __init__(self, tenant_conn_id: str):
        super().__init__()
        self.tenant_conn_id = tenant_conn_id

    def get_records(self, sql: str) -> list:
        """Run a query."""
        return []


class TestAgentOperatorToolsetTemplating:
    """Connection IDs on SQLToolset / MCPToolset / HookToolset render per task instance, on a copy."""

    CONTEXT = {"params": {"customer": "acme"}}

    def test_sql_toolset_conn_id_is_rendered_on_a_copy(self):
        toolset = SQLToolset(db_conn_id="tenant_{{ params.customer }}")
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._db_conn_id == "tenant_acme"
        assert rendered.id == "sql-tenant_acme"
        assert rendered is not toolset
        assert toolset._db_conn_id == "tenant_{{ params.customer }}"

    def test_sql_toolset_hook_params_are_rendered_on_a_copy(self):
        toolset = SQLToolset(db_conn_id="warehouse", hook_params={"database": "{{ params.customer }}"})
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._hook_params == {"database": "acme"}
        assert rendered.id != toolset.id
        assert toolset._hook_params == {"database": "{{ params.customer }}"}

    def test_shared_toolset_renders_independently_per_task(self):
        """Mapped task instances and dag.test() share one toolset object in a process;
        rendering it in place would hand the first customer's connection to the next."""
        shared = SQLToolset(db_conn_id="tenant_{{ params.customer }}")
        first = AgentOperator(task_id="a", prompt="p", llm_conn_id="llm", toolsets=[shared])
        second = AgentOperator(task_id="b", prompt="p", llm_conn_id="llm", toolsets=[shared])

        first.render_template_fields({"params": {"customer": "acme"}})
        second.render_template_fields({"params": {"customer": "globex"}})

        assert first.toolsets[0]._db_conn_id == "tenant_acme"
        assert second.toolsets[0]._db_conn_id == "tenant_globex"

    def test_hook_toolset_conn_id_is_rendered_on_a_copy(self):
        hook = _TenantHook(tenant_conn_id="tenant_{{ params.customer }}")
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            toolsets=[HookToolset(hook, allowed_methods=["get_records"])],
        )

        op.render_template_fields(self.CONTEXT)

        assert op.toolsets[0].id == "hook-_TenantHook-tenant_acme"
        assert hook.tenant_conn_id == "tenant_{{ params.customer }}"

    def test_mcp_toolset_conn_id_is_rendered(self):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            toolsets=[MCPToolset(mcp_conn_id="mcp_{{ params.customer }}")],
        )

        op.render_template_fields(self.CONTEXT)

        assert op.toolsets[0].id == "mcp-mcp_acme"

    @pytest.mark.parametrize(
        "wrap",
        [
            pytest.param(lambda ts: ts.prefixed("crm"), id="prefixed"),
            pytest.param(lambda ts: ts.filtered(lambda ctx, tool: True), id="filtered"),
            pytest.param(lambda ts: CombinedToolset([FunctionToolset(), ts]), id="combined"),
        ],
    )
    def test_toolset_inside_wrapper_is_rendered(self, wrap):
        inner = SQLToolset(db_conn_id="tenant_{{ params.customer }}")
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[wrap(inner)])

        op.render_template_fields(self.CONTEXT)

        found = find_toolset(op.toolsets, SQLToolset)
        assert found is not None
        assert found._db_conn_id == "tenant_acme"
        assert inner._db_conn_id == "tenant_{{ params.customer }}"

    @pytest.mark.parametrize("passed_as", ["capabilities", "agent_params"])
    def test_toolset_capability_is_rendered(self, passed_as):
        capability = Toolset(SQLToolset(db_conn_id="tenant_{{ params.customer }}"))
        kwargs = (
            {"capabilities": [capability]}
            if passed_as == "capabilities"
            else {"agent_params": {"capabilities": [capability]}}
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", **kwargs)

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op._declared_capabilities
        assert rendered.toolset._db_conn_id == "tenant_acme"
        assert capability.toolset._db_conn_id == "tenant_{{ params.customer }}"

    def test_callable_toolset_capability_is_left_as_is(self):
        """A factory resolved per run has no toolset to render until the run starts."""
        capability = Toolset(lambda ctx: SQLToolset(db_conn_id="tenant_{{ params.customer }}"))
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[capability])

        op.render_template_fields(self.CONTEXT)

        assert op.capabilities[0] is capability

    def test_sandbox_export_destinations_are_rendered_on_a_copy(self):
        toolset = SandboxToolset(
            _NoopBackend(),
            exports={"out/report.csv": "s3://reports/{{ params.customer }}/report.csv"},
            export_conn_id="s3_{{ params.customer }}",
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._exports == {"out/report.csv": "s3://reports/acme/report.csv"}
        assert rendered._export_conn_id == "s3_acme"
        assert toolset._exports == {"out/report.csv": "s3://reports/{{ params.customer }}/report.csv"}

    def test_sandbox_spec_env_values_are_rendered_on_a_copy(self):
        toolset = SandboxToolset(
            _NoopBackend(),
            spec=SandboxSpec(
                env={"PREFIX": "{{ params.customer }}", "FIXED": "x", "{{ params.customer }}_KEY": "v"},
                block_network=False,
            ),
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._spec_env == {"PREFIX": "acme", "FIXED": "x", "{{ params.customer }}_KEY": "v"}
        assert rendered._effective_spec.env == rendered._spec_env
        assert rendered._effective_spec.block_network is False
        assert toolset._spec_env == {
            "PREFIX": "{{ params.customer }}",
            "FIXED": "x",
            "{{ params.customer }}_KEY": "v",
        }

    @staticmethod
    def _build_operator_in_dag(native, **kwargs):
        """Build the operator in a Dag, the one place every supported Airflow takes the native flag."""
        with DAG(dag_id="t", schedule=None, render_template_as_native_obj=native):
            return AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", **kwargs)

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    @pytest.mark.parametrize("literal", ["8080", "", "True", "${HOME}/bin"])
    def test_sandbox_spec_env_literals_are_passed_through_unrendered(self, native, literal):
        toolset = SandboxToolset(_NoopBackend(), spec=SandboxSpec(env={"K": literal}, block_network=False))
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": literal}

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    def test_sandbox_spec_env_raw_block_keeps_the_marker_text(self, native):
        toolset = SandboxToolset(
            _NoopBackend(),
            spec=SandboxSpec(env={"K": "{% raw %}{{ x }}{% endraw %}"}, block_network=False),
        )
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": "{{ x }}"}

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    def test_sandbox_spec_env_template_rendering_a_number_is_passed_as_a_string(self, native):
        toolset = SandboxToolset(
            _NoopBackend(), spec=SandboxSpec(env={"PORT": "{{ params.port }}"}, block_network=False)
        )
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        op.render_template_fields({"params": {"port": 8080}})

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"PORT": "8080"}

    @pytest.mark.parametrize(
        ("native", "template"),
        [
            pytest.param(False, "{{ params.password }}", id="default-whole-value"),
            pytest.param(False, "Bearer {{ params.password }}", id="default-inside-text"),
            pytest.param(True, "{{ params.password }}", id="native-whole-value"),
            pytest.param(True, "Bearer {{ params.password }}", id="native-inside-text"),
        ],
    )
    def test_sandbox_spec_env_template_rendering_none_is_refused_naming_only_the_key(self, native, template):
        secret = "hunter2-not-a-real-secret"
        toolset = SandboxToolset(
            _NoopBackend(),
            # OTHER renders first, so its value has been rendered by the time API_TOKEN fails.
            spec=SandboxSpec(env={"OTHER": "{{ params.other }}", "API_TOKEN": template}, block_network=False),
        )
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        with pytest.raises(SandboxTerminalError, match="API_TOKEN") as exc_info:
            op.render_template_fields({"params": {"password": None, "other": secret}})

        message = str(exc_info.value)
        assert secret not in message
        assert "params.other" not in message
        assert template not in message

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    @pytest.mark.parametrize(
        ("template", "expected"),
        [
            pytest.param("{% if false %}x{% endif %}", "", id="nothing-rendered"),
            pytest.param("{{ 'None' }}", "None", id="the-text-None"),
            pytest.param("{{ '0x1F' }}", "0x1F", id="hex-looking"),
            pytest.param("{{ '1_000' }}", "1_000", id="underscore-number"),
            pytest.param("{{ 'True' }}", "True", id="bool-looking"),
            pytest.param("{{ [1, 2] }}", "[1, 2]", id="list-looking"),
            pytest.param("{{ 1 }}", "1", id="whole-value-number"),
            pytest.param("{% raw %}{{ 1 }}{% endraw %}", "{{ 1 }}", id="raw-block-of-a-number"),
        ],
    )
    def test_sandbox_spec_env_template_result_reaches_the_sandbox_as_its_text(
        self, native, template, expected
    ):
        toolset = SandboxToolset(_NoopBackend(), spec=SandboxSpec(env={"K": template}, block_network=False))
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": expected}

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    @pytest.mark.parametrize(
        ("dag_kwargs", "template", "expected"),
        [
            pytest.param(
                {"user_defined_filters": {"shout": lambda value: f"{value.upper()}!"}},
                "{{ params.name | shout }}",
                "ACME!",
                id="filter",
            ),
            pytest.param(
                {"user_defined_macros": {"tag": lambda value: f"[{value}]"}},
                "{{ tag(params.name) }}",
                "[acme]",
                id="macro",
            ),
            pytest.param(
                {"jinja_environment_kwargs": {"trim_blocks": True}},
                "{% if true %}\nx{% endif %}",
                "x",
                id="jinja-environment-kwargs",
            ),
        ],
    )
    def test_sandbox_spec_env_template_uses_the_dags_jinja_settings(
        self, native, dag_kwargs, template, expected
    ):
        toolset = SandboxToolset(_NoopBackend(), spec=SandboxSpec(env={"K": template}, block_network=False))
        with DAG(dag_id="t", schedule=None, render_template_as_native_obj=native, **dag_kwargs):
            op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields({"params": {"name": "acme"}})

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": expected}

    def test_sandbox_spec_env_template_outside_a_dag_is_rendered_to_text(self):
        toolset = SandboxToolset(
            _NoopBackend(), spec=SandboxSpec(env={"K": "{{ '0x1F' }}"}, block_network=False)
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        # The caller's environment may be native; the env value must not follow it.
        op.render_template_fields(self.CONTEXT, jinja_env=jinja2.nativetypes.NativeEnvironment())

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": "0x1F"}

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    @pytest.mark.parametrize(
        ("template", "expected"),
        [
            pytest.param("{{ params.password or '' }}", "", id="or-empty"),
            pytest.param("{{ params.password | default('', true) }}", "", id="default-true"),
        ],
    )
    def test_sandbox_spec_env_none_can_be_replaced_inside_the_template(self, native, template, expected):
        toolset = SandboxToolset(_NoopBackend(), spec=SandboxSpec(env={"K": template}, block_network=False))
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        op.render_template_fields({"params": {"password": None}})

        (rendered,) = op.toolsets
        assert rendered._effective_spec.env == {"K": expected}

    @pytest.mark.parametrize("native", [False, True], ids=["default-rendering", "native-rendering"])
    @pytest.mark.parametrize(
        ("value", "fragment"),
        [
            pytest.param("${#arr[@]}", "arr", id="shell-length"),
            pytest.param("x{%hunter2", "hunter2", id="unknown-tag"),
            pytest.param("x{{ab cd", "cd", id="unclosed-expression"),
        ],
    )
    def test_sandbox_spec_env_template_that_does_not_parse_is_refused_naming_only_the_key(
        self, native, value, fragment
    ):
        toolset = SandboxToolset(_NoopBackend(), spec=SandboxSpec(env={"LEN": value}, block_network=False))
        op = self._build_operator_in_dag(native, toolsets=[toolset])

        with pytest.raises(SandboxTerminalError, match="LEN") as exc_info:
            op.render_template_fields(self.CONTEXT)

        assert fragment not in str(exc_info.value)

    @pytest.mark.parametrize(
        "spec",
        [
            pytest.param(
                SandboxSpec(env={"API_TOKEN": "{{ conn.my_api.password }}"}, block_network=False),
                id="env-template",
            ),
            pytest.param(lambda ctx: SandboxSpec(block_network=False), id="callable-spec"),
        ],
    )
    def test_templated_sandbox_inside_a_wrapper_capability_is_refused_when_the_dag_loads(self, spec):
        wrapped = PrefixTools(wrapped=Toolset(SandboxToolset(_NoopBackend(), spec=spec)), prefix="box")

        with pytest.raises(ValueError, match="contributed by a PrefixTools capability is not rendered"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[wrapped])

    def test_templated_sandbox_inside_a_combined_capability_is_refused_when_the_dag_loads(self):
        toolset = SandboxToolset(
            _NoopBackend(),
            spec=SandboxSpec(env={"API_TOKEN": "{{ conn.my_api.password }}"}, block_network=False),
        )
        combined = CombinedCapability([Thinking(), Toolset(toolset)])

        with pytest.raises(
            ValueError, match="contributed by a CombinedCapability capability is not rendered"
        ):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[combined])

    def test_the_load_error_names_the_env_keys_and_never_a_value(self):
        toolset = SandboxToolset(
            _NoopBackend(),
            spec=SandboxSpec(env={"API_TOKEN": "{{ conn.my_api.password }}", "PLAIN": "p4ss"}),
        )
        wrapped = PrefixTools(wrapped=Toolset(toolset), prefix="box")

        with pytest.raises(ValueError, match=r"\['API_TOKEN'\]") as exc_info:
            AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[wrapped])

        assert "PLAIN" not in str(exc_info.value)
        assert "p4ss" not in str(exc_info.value)

    def test_templated_sandbox_from_a_top_level_custom_capability_is_refused(self):
        class ContributesToolset(AbstractCapability):
            def get_toolset(self):
                return SandboxToolset(
                    _NoopBackend(), spec=SandboxSpec(env={"K": "{{ params.k }}"}, block_network=False)
                )

        with pytest.raises(ValueError, match="contributed by a ContributesToolset capability"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[ContributesToolset()])

    def test_a_capability_whose_get_toolset_fails_does_not_fail_the_dag_load(self, caplog):
        class NeedsWorkerKey(AbstractCapability):
            def get_toolset(self):
                raise RuntimeError("only a worker has the key")

        with caplog.at_level(logging.WARNING):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[NeedsWorkerKey()])

        (message,) = [m for m in caplog.messages if "NeedsWorkerKey" in m]
        assert "not rendered" in message
        assert "only a worker has the key" not in message

    @pytest.mark.parametrize("durable", [False, True], ids=["default", "durable"])
    @pytest.mark.parametrize("kind", ["template-string", "xcom-arg"])
    def test_agent_params_that_is_not_a_mapping_does_not_fail_the_dag_load(self, kind, durable):
        if kind == "template-string":
            agent_params = "{{ ti.xcom_pull('build_params') }}"
        else:
            with DAG(dag_id="up", schedule=None):
                agent_params = AgentOperator(task_id="up", prompt="p", llm_conn_id="llm").output

        AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", agent_params=agent_params, durable=durable)

    def test_literal_static_sandbox_inside_a_wrapper_capability_is_accepted(self):
        toolset = SandboxToolset(
            _NoopBackend(), spec=SandboxSpec(env={"PORT": "8080", "EMPTY": ""}, block_network=False)
        )
        wrapped = PrefixTools(wrapped=Toolset(toolset), prefix="box")

        AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[wrapped])

    @pytest.mark.parametrize(
        "kwargs_for",
        [
            pytest.param(lambda ts: {"toolsets": [ts]}, id="toolsets"),
            pytest.param(lambda ts: {"toolsets": [ts.prefixed("box")]}, id="prefixed-toolset"),
            pytest.param(lambda ts: {"capabilities": [Toolset(ts)]}, id="top-level-toolset-capability"),
        ],
    )
    def test_templated_sandbox_that_is_rendered_is_accepted(self, kwargs_for):
        toolset = SandboxToolset(
            _NoopBackend(),
            spec=SandboxSpec(env={"API_TOKEN": "{{ params.customer }}"}, block_network=False),
        )

        AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", **kwargs_for(toolset))

    def test_sandbox_callable_spec_is_called_with_the_context_on_a_copy(self):
        calls = []

        def build(context):
            calls.append(context)
            return SandboxSpec(block_network=context["params"]["offline"], env={"K": "{{ not_rendered }}"})

        toolset = SandboxToolset(_NoopBackend(), spec=build)
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])
        context = {"params": {"offline": False}}

        op.render_template_fields(context)
        op.render_template_fields(context)

        (rendered,) = op.toolsets
        assert len(calls) == 1
        assert calls[0] is context
        assert rendered._effective_spec.block_network is False
        assert rendered._effective_spec.env == {"K": "{{ not_rendered }}"}
        assert isinstance(toolset._spec_factory, _SpecFactory)

    @pytest.mark.parametrize(
        "wrap",
        [
            pytest.param(lambda ts: {"toolsets": [ts.prefixed("box")]}, id="prefixed"),
            pytest.param(lambda ts: {"capabilities": [Toolset(ts)]}, id="toolset-capability"),
            pytest.param(lambda ts: {"agent_params": {"toolsets": [ts]}}, id="agent-params"),
        ],
    )
    def test_sandbox_callable_spec_is_resolved_wherever_the_toolset_sits(self, wrap):
        toolset = SandboxToolset(_NoopBackend(), spec=lambda ctx: SandboxSpec(block_network=False))
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", **wrap(toolset))

        op.render_template_fields(self.CONTEXT)

        found = find_toolset(
            [
                *(op.toolsets or []),
                *(c.toolset for c in op._declared_capabilities if isinstance(c, Toolset)),
                *op.agent_params.get("toolsets", []),
            ],
            SandboxToolset,
        )
        assert found is not None
        assert found._effective_spec.block_network is False
        assert isinstance(toolset._spec_factory, _SpecFactory)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="Airflow 2's MappedOperator resolves expansions through the metadata database and a task session",
    )
    def test_each_map_index_gets_its_own_sandbox_spec(self):
        shared = SandboxToolset(
            _NoopBackend(), spec=lambda ctx: SandboxSpec(block_network=ctx["ti"].map_index == 0)
        )
        with DAG("d", schedule=None) as dag:
            mapped = AgentOperator.partial(task_id="m", llm_conn_id="llm", toolsets=[shared]).expand(
                prompt=["acme", "globex"]
            )

        policies = []
        for map_index in (0, 1):
            context: dict = {
                "ti": SimpleNamespace(map_index=map_index),
                "params": {},
                "dag": dag,
                "dag_run": SimpleNamespace(conf={}),
            }
            mapped.render_template_fields(context, dag.get_template_env())
            policies.append(context["task"].toolsets[0]._effective_spec.block_network)

        assert policies == [True, False]
        assert isinstance(shared._spec_factory, _SpecFactory)

    def test_sandbox_callable_spec_in_a_callable_capability_is_left_unresolved(self):
        toolset = SandboxToolset(_NoopBackend(), spec=lambda ctx: SandboxSpec(block_network=False))
        capability = Toolset(lambda ctx: toolset)
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[capability])

        op.render_template_fields(self.CONTEXT)

        assert op.capabilities[0] is capability
        assert isinstance(toolset._spec_factory, _SpecFactory)
        with pytest.raises(SandboxTerminalError, match="AgentOperator"):
            toolset._effective_spec

    def test_only_what_picks_the_connection_is_templated(self):
        """allowed_tables is validated and canonicalised in __init__, so rendering it later
        would bypass the fail-closed empty-list check."""
        assert SQLToolset.agent_template_fields == ("_db_conn_id", "_hook_params")
        assert MCPToolset.agent_template_fields == ("_mcp_conn_id",)
        assert HookToolset.agent_template_fields == ("conn_id",)
        assert HttpToolset.agent_template_fields == ("_http_conn_id",)

    @pytest.mark.parametrize(
        "toolset_cls", [SQLToolset, MCPToolset, HookToolset, HttpToolset, SandboxToolset]
    )
    def test_toolsets_do_not_opt_in_through_template_fields(self, toolset_cls):
        """Airflow's templater renders any object with ``template_fields`` in place wherever it is
        nested in a template field, which would leak one task instance's connection to the next."""
        assert not hasattr(toolset_cls, "template_fields")

    def test_toolsets_in_agent_params_render_on_a_copy_per_task(self):
        shared = SQLToolset(db_conn_id="tenant_{{ params.customer }}")
        first = AgentOperator(task_id="a", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [shared]})
        second = AgentOperator(
            task_id="b", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [shared]}
        )

        first.render_template_fields({"params": {"customer": "acme"}})
        second.render_template_fields({"params": {"customer": "globex"}})

        assert first.agent_params["toolsets"][0].id == "sql-tenant_acme"
        assert second.agent_params["toolsets"][0].id == "sql-tenant_globex"
        assert shared._db_conn_id == "tenant_{{ params.customer }}"

    def test_http_toolset_connection_id_renders_on_a_copy_per_task(self):
        shared = HttpToolset(
            http_conn_id="tenant_{{ params.customer }}",
            endpoint="api/v1/status",
            name="get_status",
            description="Get a status.",
        )
        first = AgentOperator(task_id="a", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [shared]})
        second = AgentOperator(
            task_id="b", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [shared]}
        )

        first.render_template_fields({"params": {"customer": "acme"}})
        second.render_template_fields({"params": {"customer": "globex"}})

        assert first.agent_params["toolsets"][0].id == "http-tenant_acme-get_status"
        assert second.agent_params["toolsets"][0].id == "http-tenant_globex-get_status"
        assert shared._http_conn_id == "tenant_{{ params.customer }}"

    def test_wrapped_toolset_inside_a_capability_is_rendered(self):
        capability = Toolset(SQLToolset(db_conn_id="tenant_{{ params.customer }}").prefixed("crm"))
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[capability])

        op.render_template_fields(self.CONTEXT)

        found = find_toolset([op.capabilities[0].toolset], SQLToolset)
        assert found is not None
        assert found.id == "sql-tenant_acme"

    def test_rendered_toolset_id_is_logged(self, caplog):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            toolsets=[SQLToolset(db_conn_id="tenant_{{ params.customer }}")],
        )

        with caplog.at_level("INFO"):
            op.render_template_fields(self.CONTEXT)

        assert "Rendered toolset sql-tenant_acme" in caplog.messages

    def test_rendering_twice_logs_once(self, caplog):
        """On a second render the id no longer changes."""
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            toolsets=[SQLToolset(db_conn_id="tenant_{{ params.customer }}")],
        )

        with caplog.at_level("INFO"):
            op.render_template_fields(self.CONTEXT)
            op.render_template_fields(self.CONTEXT)

        assert caplog.messages.count("Rendered toolset sql-tenant_acme") == 1

    def test_toolset_without_template_fields_is_left_as_is(self):
        toolset = FunctionToolset()
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        assert op.toolsets[0] is toolset

    def test_untemplated_wrapper_subclass_is_not_rebuilt(self):
        """visit_and_replace rebuilds wrappers with dataclasses.replace, which a subclass with its
        own __init__ does not survive; nothing to render means nothing to rebuild."""

        class Audited(WrapperToolset):
            def __init__(self, wrapped, *, audit_name):
                super().__init__(wrapped=wrapped)
                self.audit_name = audit_name

        toolset = Audited(FunctionToolset(), audit_name="x")
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", toolsets=[toolset])

        op.render_template_fields(self.CONTEXT)

        assert op.toolsets[0] is toolset

    @pytest.mark.parametrize(
        ("form", "template"),
        [
            pytest.param("operator", "tenant_{{ task.prompt }}", id="operator"),
            pytest.param("decorator", "tenant_{{ task.op_kwargs.customer }}", id="decorator"),
        ],
    )
    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="Airflow 2's MappedOperator resolves expansions through the metadata database and a task session",
    )
    def test_each_map_index_gets_its_own_connection(self, form, template):
        """Through the real MappedOperator render path, for both authoring forms."""
        shared = SQLToolset(db_conn_id=template)
        with DAG("d", schedule=None) as dag:
            if form == "operator":
                mapped = AgentOperator.partial(task_id="m", llm_conn_id="llm", toolsets=[shared]).expand(
                    prompt=["acme", "globex"]
                )
            else:

                @task.agent(llm_conn_id="llm", toolsets=[shared])
                def report(customer: str) -> str:
                    return customer

                mapped = report.expand(customer=["acme", "globex"]).operator

        ids = []
        for map_index in (0, 1):
            context: dict = {
                "ti": SimpleNamespace(map_index=map_index),
                "params": {},
                "dag": dag,
                "dag_run": SimpleNamespace(conf={}),
            }
            mapped.render_template_fields(context, dag.get_template_env())
            ids.append(context["task"].toolsets[0].id)

        assert ids == ["sql-tenant_acme", "sql-tenant_globex"]
        assert shared._db_conn_id == template


class TestAgentOperatorExecute:
    @pytest.mark.parametrize(
        "bad",
        [pytest.param([], id="list"), pytest.param("0.5", id="str"), pytest.param(5, id="int")],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_rejects_non_container_usage_limits(self, mock_hook_cls, bad, make_mock_run_result):
        """A non-UsageLimits/dict/None value (e.g. a str migrated from ``max_cost``,
        or the whole field written as a single un-rendered Jinja expression) is
        rejected by ``coerce_usage_limits`` at execute time, not at ``__init__`` --
        checking it at ``__init__`` would raise on a still-templated string before
        it is ever rendered (the ``validate-operators-init`` hook forbids exactly
        that: value-dependent validation of a template field before render)."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", usage_limits=bad)
        with pytest.raises(TypeError, match="usage_limits must be a UsageLimits, a dict, or None"):
            op.execute(context=_make_context())
        mock_agent.run_sync.assert_not_called()

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_forwards_usage_limits_to_run_sync(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """``usage_limits`` is forwarded to ``agent.run_sync`` on the non-durable path."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        limits = UsageLimits(request_limit=3, tool_calls_limit=5)
        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits=limits,
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        mock_agent.run_sync.assert_called_once_with(
            "run", usage_limits=limits, run_id="ti-1", cancellation_token=ANY, usage=ANY
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_coerces_usage_limits_dict_before_run_sync(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """A dict ``usage_limits`` is coerced into a real ``UsageLimits`` before ``run_sync``."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": "0.5"},
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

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
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_renders_templated_usage_limits_dict_then_coerces(
        self,
        mock_hook_cls,
        field,
        rendered,
        expected,
        make_mock_run_result,
        task_state_store_accessor,
    ):
        """The template chain end to end, for each ``_COERCERS`` type: Jinja renders
        the dict's string leaf (still a string -- Jinja never converts type), then
        ``execute`` coerces it to the field's real type. @amoghrajesh's review asked
        whether *every* field can be templated, not just ``cost_limit``."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits={field: "{{ params.value }}"},
        )
        op.render_template_fields({"params": {"value": rendered}})
        assert op.usage_limits == {field: rendered}

        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        _, kwargs = mock_agent.run_sync.call_args
        assert getattr(kwargs["usage_limits"], field) == expected

    def test_render_template_fields_leaves_usage_limits_object_unchanged(self):
        """A ``UsageLimits`` instance has no ``resolve``/``template_fields``, so Jinja's
        nested-template-field walk is a no-op and the exact same object comes back."""
        limits = UsageLimits(cost_limit=Decimal("1"))
        op = AgentOperator(task_id="test", prompt="run", llm_conn_id="my_llm", usage_limits=limits)
        op.render_template_fields({})
        assert op.usage_limits is limits

    @pytest.mark.parametrize(
        "cap_kwargs",
        [
            pytest.param({"usage_limits": {"cost_limit": "0.05"}}, id="usage_limits_dict"),
            pytest.param({"usage_limits": UsageLimits(cost_limit=Decimal("0.05"))}, id="usage_limits_object"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_raises_when_cost_cap_exceeded(
        self, mock_hook_cls, cap_kwargs, task_state_store_accessor
    ):
        """A real run whose cost exceeds the configured cap raises ``UsageLimitExceeded``."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )

        op = AgentOperator(task_id="test", prompt="run", llm_conn_id="my_llm", **cap_kwargs)

        with pytest.raises(UsageLimitExceeded, match=r"cost_limit.*0\.05"):
            op.execute(context=_make_context(task_state_store=task_state_store_accessor))

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_completes_when_cost_stays_under_cap(self, mock_hook_cls, task_state_store_accessor):
        """A real run costing less than the configured ``cost_limit`` completes and returns the model output."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )

        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": str(PRICED_COST * 2)},
        )

        assert op.execute(context=_make_context(task_state_store=task_state_store_accessor)) == "the answer"

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_raises_valueerror_for_unparsable_usage_limits_value(self, mock_hook_cls):
        """An unparsable templated ``usage_limits`` value surfaces as ``ValueError`` before any model call."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test", prompt="run", llm_conn_id="my_llm", usage_limits={"cost_limit": ""}
        )
        with pytest.raises(ValueError, match=r"usage_limits\['cost_limit'\]"):
            op.execute(context=_make_context())
        mock_agent.run_sync.assert_not_called()

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_forwards_usage_limits(self, mock_hook_cls, make_mock_run_result):
        """``usage_limits`` is also forwarded by ``regenerate_with_feedback``."""
        mock_agent = _make_mock_agent("revised", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        limits = UsageLimits(request_limit=1)
        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits=limits,
        )
        op.regenerate_with_feedback(feedback="Add detail", message_history=[])

        mock_agent.run_sync.assert_called_once_with(
            "Add detail",
            message_history=[],
            usage_limits=limits,
            cancellation_token=ANY,
            usage=ANY,
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_coerces_usage_limits_dict(self, mock_hook_cls, make_mock_run_result):
        """A dict ``usage_limits`` is also coerced by ``regenerate_with_feedback``."""
        mock_agent = _make_mock_agent("revised", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="run",
            llm_conn_id="my_llm",
            usage_limits={"cost_limit": "0.5"},
        )
        op.regenerate_with_feedback(feedback="Add detail", message_history=[])

        _, kwargs = mock_agent.run_sync.call_args
        assert kwargs["usage_limits"].cost_limit == Decimal("0.5")

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_creates_agent_from_hook(self, mock_hook_cls, make_mock_run_result):
        mock_agent = _make_mock_agent("The answer is 42.", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="What is the answer?",
            llm_conn_id="my_llm",
            system_prompt="You are helpful.",
        )
        result = op.execute(context=_make_context())

        assert result == "The answer is 42."
        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": None}
        )
        # On 3.3+ the agent may also end on a tool call awaiting approval.
        expected_output_type = [str, DeferredToolRequests] if AIRFLOW_V_3_3_PLUS else str
        create_agent_kwargs = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs
        assert create_agent_kwargs["output_type"] == expected_output_type
        assert create_agent_kwargs["instructions"] == "You are helpful."
        assert len(create_agent_kwargs["capabilities"]) == 2
        assert create_agent_kwargs["capabilities"][0] == PromptCaching()
        assert isinstance(create_agent_kwargs["capabilities"][1], ToolLoggingCapability)
        mock_agent.run_sync.assert_called_once_with(
            "What is the answer?", usage_limits=None, run_id="ti-1", cancellation_token=ANY, usage=ANY
        )

    def test_output_type_is_annotated_like_llm_operator(self):
        annotation = inspect.signature(AgentOperator.__init__).parameters["output_type"].annotation
        assert annotation == inspect.signature(LLMOperator.__init__).parameters["output_type"].annotation

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_passes_a_union_output_type_to_the_agent(self, mock_hook_cls, make_mock_run_result):
        mock_agent = _make_mock_agent(Summary(text="ok"), make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="test", prompt="run", llm_conn_id="my_llm", output_type=Summary | int)
        op.execute(context=_make_context())

        expected = [Summary | int, DeferredToolRequests] if AIRFLOW_V_3_3_PLUS else Summary | int
        assert mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs["output_type"] == expected

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_keys_the_run_by_attempt_without_a_task_instance_id(
        self, mock_hook_cls, make_mock_run_result
    ):
        """Airflow 2 task instances have no ``id``; the run key falls back to dag/run/task/map/try."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        op = AgentOperator(task_id="test", prompt="hello", llm_conn_id="my_llm")

        op.execute(context=_make_context(_make_ti(id=None, try_number=2)))

        _, kwargs = mock_agent.run_sync.call_args
        assert kwargs["run_id"] == "dag/run/task/-1/2"

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_passes_toolsets_in_agent_kwargs(self, mock_hook_cls, make_mock_run_result):
        """Toolsets reach the agent wrapped for masking, then for logging."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "done", make_mock_run_result
        )

        mock_toolset = MagicMock(spec=AbstractToolset)
        op = AgentOperator(
            task_id="test",
            prompt="Do something",
            llm_conn_id="my_llm",
            toolsets=[mock_toolset],
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_call[1]["toolsets"] == [MaskingToolset(wrapped=mock_toolset)]
        assert create_call[1]["capabilities"][0] == PromptCaching()
        assert isinstance(create_call[1]["capabilities"][1], ToolLoggingCapability)

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_enable_tool_logging_false_skips_wrapping(self, mock_hook_cls, make_mock_run_result):
        """enable_tool_logging=False skips the logging wrapper; masking still applies."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "done", make_mock_run_result
        )

        mock_toolset = MagicMock(spec=AbstractToolset)
        op = AgentOperator(
            task_id="test",
            prompt="Do something",
            llm_conn_id="my_llm",
            toolsets=[mock_toolset],
            enable_tool_logging=False,
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_call[1]["toolsets"] == [MaskingToolset(wrapped=mock_toolset)]
        assert create_call[1]["capabilities"] == [PromptCaching()]

    @pytest.mark.parametrize("tool_source", ["tools", "agent_params", "capabilities"])
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_tool_logging_wraps_tools_from_all_sources(self, mock_hook_cls, caplog, tool_source):
        """Tool logging wraps the complete toolset assembled by pydantic-ai."""

        def my_tool() -> str:
            return "tool-result"

        def model_fn(messages, info):
            saw_return = any(isinstance(p, ToolReturnPart) for m in messages for p in getattr(m, "parts", []))
            if saw_return:
                return ModelResponse(parts=[TextPart(content="done")])
            return ModelResponse(parts=[ToolCallPart(tool_name="my_tool", args={}, tool_call_id="c1")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(model_fn), **kw
        )
        if tool_source == "tools":
            kwargs = {"agent_params": {"tools": [my_tool]}}
        else:
            capability = Toolset(FunctionToolset([my_tool]))
            kwargs = (
                {"agent_params": {"capabilities": [capability]}}
                if tool_source == "agent_params"
                else {"capabilities": [capability]}
            )
        op = AgentOperator(
            task_id="test",
            prompt="Do something",
            llm_conn_id="my_llm",
            **kwargs,
        )

        with caplog.at_level(logging.INFO):
            result = op.execute(context=_make_context())

        assert result == "done"
        assert any(record.message == "::group::Tool call: my_tool" for record in caplog.records)

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_tool_logging_closes_groups_when_parallel_tool_fails(self, mock_hook_cls, caplog):
        slow_cancelled = False

        async def boom() -> str:
            await asyncio.sleep(0)
            raise RuntimeError("boom")

        async def slow() -> None:
            nonlocal slow_cancelled
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                slow_cancelled = True
                raise

        def model_fn(messages, info):
            return ModelResponse(
                parts=[
                    ToolCallPart(tool_name="boom", args={}, tool_call_id="c-boom"),
                    ToolCallPart(tool_name="slow", args={}, tool_call_id="c-slow"),
                ]
            )

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(model_fn), **kw
        )
        op = AgentOperator(
            task_id="test",
            prompt="Do something",
            llm_conn_id="my_llm",
            agent_params={"tools": [boom, slow]},
        )

        with caplog.at_level(logging.INFO):
            with pytest.raises(RuntimeError, match="boom"):
                op.execute(context=_make_context())

        assert slow_cancelled
        messages = [record.message for record in caplog.records]
        assert sum(message.startswith("::group::Tool call:") for message in messages) == 2
        assert messages.count("::endgroup::") == 2

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_tool_logging_handles_non_json_mapping_keys(self, mock_hook_cls, caplog):
        def my_tool(values: dict[UUID, int]) -> int:
            return sum(values.values())

        def model_fn(messages, info):
            saw_return = any(isinstance(p, ToolReturnPart) for m in messages for p in getattr(m, "parts", []))
            if saw_return:
                return ModelResponse(parts=[TextPart(content="done")])
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        tool_name="my_tool",
                        args={"values": {"12345678-1234-5678-1234-567812345678": 1}},
                        tool_call_id="c1",
                    )
                ]
            )

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(model_fn), **kw
        )
        op = AgentOperator(
            task_id="test",
            prompt="Do something",
            llm_conn_id="my_llm",
            agent_params={"tools": [my_tool]},
        )

        with caplog.at_level(logging.DEBUG, logger="airflow.task"):
            result = op.execute(context=_make_context())

        assert result == "done"
        assert any(
            "UUID('12345678-1234-5678-1234-567812345678')" in record.message for record in caplog.records
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_passes_agent_params(self, mock_hook_cls, make_mock_run_result):
        """agent_params are unpacked into create_agent."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            agent_params={"retries": 3, "model_settings": {"temperature": 0}},
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_call[1]["retries"] == 3
        assert create_call[1]["model_settings"] == {"temperature": 0}

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_no_capabilities_injected_with_cache_prompt_off(self, mock_hook_cls, make_mock_run_result):
        """With cache_prompt off and no capabilities passed, create_agent gets no capabilities."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="my_llm",
            toolsets=[MagicMock(spec=AbstractToolset)],
            cache_prompt=False,
            enable_tool_logging=False,
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert "capabilities" not in create_call[1]

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_cache_prompt_default_on_appends_capability_last(self, mock_hook_cls, make_mock_run_result):
        """cache_prompt defaults to True and adds PromptCaching after any user capability."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="my_llm",
            agent_params={"capabilities": ["existing"]},
            enable_tool_logging=False,
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_call[1]["capabilities"] == ["existing", PromptCaching()]
        assert op.agent_params["capabilities"] == ["existing"]

    @pytest.mark.parametrize(
        ("cache_prompt", "expected_anthropic_messages"),
        [pytest.param(True, True, id="on"), pytest.param(False, None, id="off")],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_cache_prompt_reaches_the_model_request(
        self,
        mock_hook_cls,
        cache_prompt,
        expected_anthropic_messages,
        task_state_store_accessor,
    ):
        """The cache settings arrive on the model request, alongside the caller's own settings."""
        seen: dict[str, Any] = {}

        def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            seen.update(info.model_settings or {})
            return ModelResponse(parts=[TextPart("ok")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(respond), **kw
        )

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="my_llm",
            cache_prompt=cache_prompt,
            agent_params={"model_settings": {"temperature": 0}},
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert seen["temperature"] == 0
        assert seen.get("anthropic_cache_messages") is expected_anthropic_messages

    @requires_typed_xcom
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_structured_output(self, mock_hook_cls, make_mock_run_result):
        """Structured output keeps the Pydantic instance so downstream tasks can type-hint it."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            Summary(text="Great", score=0.95), make_mock_run_result
        )

        op = AgentOperator(
            task_id="test",
            prompt="Analyze this",
            llm_conn_id="my_llm",
            output_type=Summary,
        )
        result = op.execute(context=_make_context())

        assert isinstance(result, Summary)
        assert result.text == "Great"
        assert result.score == 0.95

    @pytest.mark.parametrize(
        "output_type",
        [
            pytest.param([Summary, int], id="list-of-output-types"),
            pytest.param(ToolOutput(Summary), id="output-marker"),
            pytest.param(_summarize, id="output-function"),
            pytest.param(SummaryAlias, id="type-alias"),
            pytest.param(SummaryNewType, id="new-type"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_dumps_a_model_the_worker_does_not_register(
        self, mock_hook_cls, make_mock_run_result, output_type
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            Summary(text="ok"), make_mock_run_result
        )
        op = AgentOperator(
            task_id="test", prompt="Analyze this", llm_conn_id="my_llm", output_type=output_type
        )

        result = op.execute(context=_make_context())

        assert result == {"text": "ok", "score": 0.0}

    @requires_typed_xcom
    @pytest.mark.parametrize(
        ("output_type", "output", "expected", "serialize_output"),
        [
            pytest.param(
                ToolOutput(list[Summary]),
                [Summary(text="ok")],
                [{"text": "ok", "score": 0.0}],
                False,
                id="list-in-output-marker",
            ),
            pytest.param(
                [list[Summary], int],
                [Summary(text="ok")],
                [{"text": "ok", "score": 0.0}],
                False,
                id="list-in-list-of-output-types",
            ),
            pytest.param(
                ToolOutput(tuple[Summary, int]),
                (Summary(text="ok"), 1),
                [{"text": "ok", "score": 0.0}, 1],
                False,
                id="tuple-in-output-marker",
            ),
            pytest.param(
                ToolOutput(dict[str, Summary]),
                {"a": Summary(text="ok")},
                {"a": {"text": "ok", "score": 0.0}},
                False,
                id="dict-in-output-marker",
            ),
            pytest.param(
                ToolOutput(list[tuple[dict[str, list[Summary]], int]]),
                [({"a": [Summary(text="ok")]}, 1)],
                [[{"a": [{"text": "ok", "score": 0.0}]}, 1]],
                False,
                id="nested-containers-in-output-marker",
            ),
            pytest.param(
                ToolOutput(SummaryPair),
                SummaryPair(Summary(text="ok"), 1),
                [{"text": "ok", "score": 0.0}, 1],
                False,
                id="named-tuple-in-output-marker",
            ),
            pytest.param(
                ToolOutput(list[Summary]),
                SummaryList([Summary(text="ok")]),
                [{"text": "ok", "score": 0.0}],
                False,
                id="list-subclass-in-output-marker",
            ),
            pytest.param(
                ToolOutput(OrderedDict[str, Summary]),
                OrderedDict(a=Summary(text="ok")),
                {"a": {"text": "ok", "score": 0.0}},
                False,
                id="ordered-dict-in-output-marker",
            ),
            pytest.param(
                list[Summary],
                [DetailedSummary(text="ok")],
                [{"text": "ok", "score": 0.0, "detail": "more"}],
                False,
                id="subclass-of-a-registered-model",
            ),
            pytest.param(
                ToolOutput(list[Summary]),
                [Summary(text="ok")],
                [{"text": "ok", "score": 0.0}],
                True,
                id="list-in-output-marker-with-serialize-output",
            ),
            pytest.param(
                ToolOutput(LinkedSummary),
                LinkedSummary(kind=SummaryKind.SHORT, url=HttpUrl("https://example.com/a")),
                {"kind": "short", "url": "https://example.com/a"},
                False,
                id="enum-and-url-fields",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_pushes_each_model_the_worker_does_not_register_as_json(
        self, mock_hook_cls, make_mock_run_result, output_type, output, expected, serialize_output
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            output, make_mock_run_result
        )
        op = AgentOperator(
            task_id="test",
            prompt="Analyze this",
            llm_conn_id="my_llm",
            output_type=output_type,
            serialize_output=serialize_output,
        )

        result = op.execute(context=_make_context())

        assert result == expected
        assert deserialize(serialize(result)) == expected

    @requires_typed_xcom
    @pytest.mark.parametrize(
        ("output_type", "output", "key"),
        [
            pytest.param(list[Summary], [Summary(text="ok")], 0, id="list"),
            pytest.param(tuple[Summary, int], (Summary(text="ok"), 1), 0, id="tuple"),
            pytest.param(dict[str, Summary], {"a": Summary(text="ok")}, "a", id="dict"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_keeps_each_model_the_worker_registers(
        self, mock_hook_cls, make_mock_run_result, output_type, output, key
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            output, make_mock_run_result
        )
        op = AgentOperator(
            task_id="test", prompt="Analyze this", llm_conn_id="my_llm", output_type=output_type
        )

        result = op.execute(context=_make_context())

        assert result == output
        assert type(result[key]) is Summary

    @pytest.mark.parametrize(
        "output_type",
        [
            pytest.param(ToolOutput(list[Summary]), id="list-in-output-marker"),
            pytest.param(list[Summary], id="list"),
        ],
    )
    @patch("airflow.providers.common.ai.utils.output_type.iter_pydantic_models", None)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_pushes_nested_models_as_dicts_without_the_worker_walk(
        self, mock_hook_cls, make_mock_run_result, output_type
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            [Summary(text="ok")], make_mock_run_result
        )
        op = AgentOperator(
            task_id="test", prompt="Analyze this", llm_conn_id="my_llm", output_type=output_type
        )

        result = op.execute(context=_make_context())

        assert result == [{"text": "ok", "score": 0.0}]
        assert type(result[0]) is dict

    @pytest.mark.parametrize(
        ("output_type", "output", "serialize_output"),
        [
            pytest.param(
                [SerializedByAlias, int], SerializedByAlias(full_name="Ann"), False, id="serialize-by-alias"
            ),
            pytest.param(
                ToolOutput(tuple[Summary, date]),
                (Summary(text="ok"), date(2026, 1, 2)),
                False,
                id="date-next-to-model-in-tuple",
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.llm.PydanticAIHook", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_pushes_the_same_value_as_the_llm_operator(
        self,
        mock_agent_hook_cls,
        mock_llm_hook_cls,
        make_mock_run_result,
        output_type,
        output,
        serialize_output,
    ):
        mock_agent_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            output, make_mock_run_result
        )
        mock_llm_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            output, make_mock_run_result
        )
        kwargs = {
            "prompt": "Analyze this",
            "llm_conn_id": "my_llm",
            "output_type": output_type,
            "serialize_output": serialize_output,
        }

        agent_result = AgentOperator(task_id="agent", **kwargs).execute(context=_make_context())
        llm_result = LLMOperator(task_id="llm", **kwargs).execute(context=_make_context())

        assert agent_result == llm_result
        assert type(agent_result) is type(llm_result)

    @pytest.mark.parametrize(
        "output",
        [
            pytest.param(UnserializableSummary(value=Unserializable()), id="arbitrary-type-field"),
            pytest.param(BytesSummary(data=b"\xff"), id="non-utf-8-bytes"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_returns_the_output_unchanged_when_nothing_is_pushed(
        self, mock_hook_cls, make_mock_run_result, output
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            output, make_mock_run_result
        )
        op = AgentOperator(
            task_id="test",
            prompt="Analyze this",
            llm_conn_id="my_llm",
            output_type=[type(output), int],
            do_xcom_push=False,
        )

        assert op.execute(context=_make_context()) is output

    def test_declares_output_type_for_deserialization(self):
        """Declares ``output_type`` so the worker-side DAG walk registers it for deserialization."""
        assert "output_type" in AgentOperator.deserialization_allowed_class_fields

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_model_id(self, mock_hook_cls, make_mock_run_result):
        """model_id is passed to PydanticAIHook."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            model_id="openai:gpt-5",
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": "openai:gpt-5", "fallback_conn_ids": None}
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_forwards_fallback_conn_ids_to_hook(self, mock_hook_cls, make_mock_run_result):
        """``fallback_conn_ids`` on the operator overrides the connection's own extra field."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            fallback_conn_ids=["conn_a", "conn_b"],
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": ["conn_a", "conn_b"]}
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_forwards_empty_fallback_conn_ids_to_hook(self, mock_hook_cls, make_mock_run_result):
        """An explicit ``[]`` disables a chain configured on the connection, not just an override."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )

        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            fallback_conn_ids=[],
        )
        op.execute(context=_make_context())

        mock_hook_cls.get_hook.assert_called_once_with(
            "my_llm", hook_params={"model_id": None, "fallback_conn_ids": []}
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_enable_hitl_review_delegates_to_run_hitl_review(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        """execute returns the agent's output instead of run_hitl_review's text."""
        msg_history = _sample_history()
        mock_result = make_mock_run_result("Initial output")
        mock_result.all_messages.return_value = msg_history
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.return_value = "Approved output"

        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )
        context = _make_context()
        result = op.execute(context=context)

        assert result == "Initial output"
        mock_run_hitl.assert_called_once_with(op, context, "Initial output", message_history=msg_history)

    @requires_typed_xcom
    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_returns_the_model_instance(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        """execute returns the agent's model instance, not a model parsed from run_hitl_review's text."""
        mock_result = make_mock_run_result(Summary(text="Approved summary", score=0.9))
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.return_value = '{"text": "Edited"}'

        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=Summary,
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )
        context = _make_context()
        result = op.execute(context=context)

        assert isinstance(result, Summary)
        assert result.text == "Approved summary"
        assert result.score == 0.9

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_returns_string_unchanged(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        """When enable_hitl_review=True and output_type is str, execute returns string as-is."""
        mock_result = make_mock_run_result("Initial output")
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.return_value = "Initial output"

        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=str,
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )
        context = _make_context()
        result = op.execute(context=context)

        assert result == "Initial output"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @pytest.mark.parametrize(
        ("output_type", "agent_output", "expected"),
        [
            pytest.param(str, "42", "42", id="str-that-parses-as-a-number"),
            pytest.param(str, '{"total": 1}', '{"total": 1}', id="str-that-parses-as-an-object"),
            pytest.param(list[str], ["a", "b"], ["a", "b"], id="list"),
            pytest.param([str, int], "42", "42", id="str-from-a-list-of-output-types"),
            pytest.param(
                [Summary, int], Summary(text="ok"), {"text": "ok", "score": 0.0}, id="model-from-a-list"
            ),
            pytest.param(
                ToolOutput(Summary), Summary(text="ok"), {"text": "ok", "score": 0.0}, id="output-marker"
            ),
            pytest.param(_summarize, Summary(text="ok"), {"text": "ok", "score": 0.0}, id="output-function"),
            pytest.param(SummaryAlias, Summary(text="ok"), {"text": "ok", "score": 0.0}, id="type-alias"),
            pytest.param(SummaryNewType, Summary(text="ok"), {"text": "ok", "score": 0.0}, id="new-type"),
            pytest.param(
                ToolOutput(list[Summary]),
                [Summary(text="ok")],
                [{"text": "ok", "score": 0.0}],
                id="list-in-output-marker",
                marks=requires_typed_xcom,
            ),
            pytest.param(
                ToolOutput(LinkedSummary),
                LinkedSummary(kind=SummaryKind.SHORT, url=HttpUrl("https://example.com/a")),
                {"kind": "short", "url": "https://example.com/a"},
                id="enum-and-url-fields",
                marks=requires_typed_xcom,
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_returns_the_approved_output_as_output_type(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result, output_type, agent_output, expected
    ):
        """On approval, execute returns the agent's answer, not text parsed back from the review."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(agent_output)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.side_effect = lambda op, context, output, **kwargs: op._to_string(output)
        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=output_type,
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )

        result = op.execute(context=_make_context())

        assert result == expected
        assert type(result) is type(expected)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_dumps_the_approved_model_when_serialize_output_is_set(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result(Summary(text="ok"))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.side_effect = lambda op, context, output, **kwargs: op._to_string(output)
        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=Summary,
            serialize_output=True,
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )

        result = op.execute(context=_make_context())

        assert result == {"text": "ok", "score": 0.0}

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_returns_the_regenerated_output_once_it_is_approved(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.side_effect = [make_mock_run_result("42"), make_mock_run_result("7")]
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        def request_changes_then_approve(op, context, output, *, message_history):
            new_output, _ = op.regenerate_with_feedback(feedback="Answer 7", message_history=message_history)
            return new_output

        mock_run_hitl.side_effect = request_changes_then_approve
        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            output_type=[str, int],
            enable_hitl_review=True,
            hitl_timeout=timedelta(minutes=5),
        )

        result = op.execute(context=_make_context())

        assert result == "7"
        assert type(result) is str

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_propagates_hitl_max_iterations_error(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        """When run_hitl_review raises HITLMaxIterationsError, execute propagates it."""
        from airflow.providers.common.ai.exceptions import HITLMaxIterationsError

        mock_result = make_mock_run_result("Initial output")
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.side_effect = HITLMaxIterationsError("Task exceeded max iterations.")

        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
            enable_hitl_review=True,
            max_hitl_iterations=5,
            hitl_timeout=timedelta(minutes=5),
        )
        context = _make_context()

        with pytest.raises(HITLMaxIterationsError, match="Task exceeded max iterations"):
            op.execute(context=context)


@dataclasses.dataclass
class _FakeCodeMode(AbstractCapability):
    """Stands in for pydantic-ai-harness ``CodeMode``, which the ``code-mode`` extra installs."""


def _harness_root_without_code_mode_extra() -> ModuleType:
    """
    The pydantic_ai_harness package as installed without the ``code-mode`` extra.

    Like the real package, it exports CodeMode through a module ``__getattr__`` that imports
    ``pydantic_ai_harness.code_mode``, and that import fails because pydantic-monty is missing.
    """
    root = ModuleType("pydantic_ai_harness")

    def __getattr__(name: str) -> object:
        raise ImportError("pydantic-monty is required for CodeMode")

    root.__getattr__ = __getattr__  # type: ignore[method-assign]
    return root


@pytest.fixture
def fake_harness(monkeypatch):
    """The harness with CodeMode imported: its ``code_mode`` module is loaded."""
    monkeypatch.setitem(sys.modules, "pydantic_ai_harness", _harness_root_without_code_mode_extra())
    monkeypatch.setitem(sys.modules, "pydantic_ai_harness.code_mode", SimpleNamespace(CodeMode=_FakeCodeMode))


@pytest.fixture
def harness_without_code_mode_extra(monkeypatch):
    """The harness installed for other capabilities, with CodeMode never imported."""
    monkeypatch.setitem(sys.modules, "pydantic_ai_harness", _harness_root_without_code_mode_extra())
    monkeypatch.delitem(sys.modules, "pydantic_ai_harness.code_mode", raising=False)


class TestAgentOperatorBuildAgent:
    """``build_agent()`` returns the agent ``execute`` runs, so an eval can run a task's own agent."""

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_runs_an_agent_built_the_same_way(self, mock_hook_cls, make_mock_run_result):
        create_agent = mock_hook_cls.get_hook.return_value.create_agent
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        create_agent.return_value = mock_agent
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="my_llm",
            system_prompt="Be brief.",
            toolsets=[FunctionToolset(id="tools")],
            cache_prompt=False,
            enable_tool_logging=False,
        )

        assert op.build_agent() is mock_agent
        op.execute(context=_make_context())

        built, executed = create_agent.call_args_list
        assert built == executed
        assert built.kwargs["instructions"] == "Be brief."
        assert [ts.wrapped.id for ts in built.kwargs["toolsets"]] == ["tools"]
        mock_agent.run_sync.assert_called_once()

    @pytest.mark.parametrize("form", ["operator", "decorator"])
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_build_agent_on_a_task_from_a_dag_passes_a_templated_system_prompt_as_written(
        self, mock_hook_cls, form
    ):
        with DAG("d", schedule=None) as dag:
            if form == "operator":
                AgentOperator(
                    task_id="ask", prompt="p", llm_conn_id="my_llm", system_prompt="Answer for {{ ds }}."
                )
            else:

                @task.agent(llm_conn_id="my_llm", system_prompt="Answer for {{ ds }}.")
                def ask() -> str:
                    return "p"

                ask()

        dag.get_task("ask").build_agent()

        create_agent = mock_hook_cls.get_hook.return_value.create_agent
        assert create_agent.call_args.kwargs["instructions"] == "Answer for {{ ds }}."

    def test_build_agent_builds_without_an_approval_context(self):
        """Only ``execute`` passes the task context, so only a task run acts on tool approval."""
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="my_llm", durable=True)

        with patch.object(AgentOperator, "_build_agent", autospec=True) as mock_build_agent:
            assert op.build_agent() is mock_build_agent.return_value

        mock_build_agent.assert_called_once_with(op)


class TestAgentOperatorCapabilities:
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_capabilities_are_passed_to_the_agent_in_order(self, mock_hook_cls, make_mock_run_result):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )
        thinking, search = Thinking(effort="high"), WebSearch()

        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[thinking, search],
            enable_tool_logging=False,
        )
        op.execute(context=_make_context())

        create_call = mock_hook_cls.get_hook.return_value.create_agent.call_args
        assert create_call.kwargs["capabilities"] == [thinking, search, PromptCaching()]

    @pytest.mark.parametrize(
        "wrap",
        [
            pytest.param(lambda capability: capability, id="direct"),
            pytest.param(lambda capability: CombinedCapability([Thinking(), capability]), id="combined"),
            pytest.param(lambda capability: PrefixTools(wrapped=capability, prefix="custom"), id="wrapped"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_declared_tool_logging_capability_prevents_default(
        self, mock_hook_cls, make_mock_run_result, wrap
    ):
        mock_hook_cls.get_hook.return_value.create_agent.return_value = _make_mock_agent(
            "ok", make_mock_run_result
        )
        custom_logging = ToolLoggingCapability(logger=MagicMock(spec=logging.Logger))
        declared = wrap(custom_logging)
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[declared],
        )

        op.execute(context=_make_context())

        capabilities = mock_hook_cls.get_hook.return_value.create_agent.call_args.kwargs["capabilities"]
        assert capabilities[0] is declared
        assert not any(
            isinstance(capability, ToolLoggingCapability) and capability is not custom_logging
            for capability in capabilities
        )

    @pytest.mark.parametrize(
        ("database_reachable", "expected_error"),
        [
            pytest.param(False, SQLToolsetConnectionError, id="unreachable-database-fails-the-attempt"),
            pytest.param(True, None, id="reachable-database-succeeds"),
        ],
    )
    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(CodeMode(), id="code-mode"),
            pytest.param(lambda ctx: CodeMode(), id="built-by-a-capability-function"),
        ],
    )
    @patch.object(PydanticAIHook, "get_hook", autospec=True)
    @patch.object(PydanticAIHook, "get_conn", autospec=True)
    def test_code_mode_sql_toolset_failure_fails_the_attempt(
        self, mock_get_conn, mock_get_hook, tmp_path, capability, database_reachable, expected_error
    ):
        """The snippet catches the tool error, so the model never has to deal with it."""
        snippet = (
            "try:\n    rows = query(sql='SELECT count(*) FROM orders')\n"
            "except Exception as e:\n    rows = 'ignored: ' + str(e)\nrows"
        )

        def model_fn(messages, info):
            if any(isinstance(p, ToolReturnPart) for m in messages for p in getattr(m, "parts", [])):
                return ModelResponse(parts=[TextPart(content="done")])
            return ModelResponse(parts=[ToolCallPart(tool_name="run_code", args={"code": snippet})])

        mock_get_conn.return_value = FunctionModel(model_fn)
        mock_get_hook.return_value = PydanticAIHook(llm_conn_id="llm")
        path = tmp_path / "warehouse.db" if database_reachable else tmp_path / "missing" / "warehouse.db"
        if database_reachable:
            create_orders_table(path)
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            toolsets=[SQLToolset("warehouse")],
            capabilities=[capability],
            enable_tool_logging=False,
        )

        with sqlite_connection("warehouse", path):
            if expected_error is None:
                assert op.execute(context=_make_context()) == "done"
            else:
                with pytest.raises(expected_error):
                    op.execute(context=_make_context())

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_capabilities_in_both_places_are_refused(self, mock_hook_cls):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[Thinking()],
            agent_params={"capabilities": [WebSearch()]},
        )

        with pytest.raises(ValueError, match="not both"):
            op.execute(context=_make_context())
        mock_hook_cls.get_hook.return_value.create_agent.assert_not_called()

    def test_capabilities_are_left_out_of_the_serialized_dag(self):
        with DAG(dag_id="d", schedule=None):
            op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[Thinking()])

        serialized = OperatorSerialization.serialize_operator(op)

        assert "Thinking" not in json.dumps(serialized, default=str)

    def test_sandbox_callable_spec_does_not_reach_the_rendered_fields(self):
        """
        What the Airflow UI shows: ``agent_params`` is a template field, so a toolset in it is
        walked by the rendered-fields serializer, before and after the callable is resolved.
        """
        task_runner = pytest.importorskip("airflow.sdk.execution_time.task_runner")
        _serialize_template_field = getattr(task_runner, "_serialize_template_field", None)
        if _serialize_template_field is None:
            pytest.skip("task_runner._serialize_template_field is missing from this Airflow version")

        def build_secret_named_spec(context):
            return SandboxSpec(env={"TOKEN": "sekrit-value"}, allow_egress_to_cidrs=["203.0.113.7/32"])

        toolset = SandboxToolset(_NoopBackend(), spec=build_secret_named_spec)
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [toolset]})

        before = json.dumps(_serialize_template_field(op.agent_params, "agent_params"))
        op.render_template_fields({})
        (rendered,) = op.agent_params["toolsets"]
        after = json.dumps(_serialize_template_field(op.agent_params, "agent_params"))

        # The secrets now sit on the rendered copy; the view must still not show them.
        assert rendered._effective_spec.env == {"TOKEN": "sekrit-value"}
        for shown in (before, after, repr(rendered), repr(toolset)):
            assert "build_secret_named_spec" not in shown
            assert "sekrit-value" not in shown
            assert "203.0.113.7" not in shown

    def test_sandbox_spec_env_rendered_value_does_not_reach_the_rendered_fields(self):
        """The same view as the callable-spec test, for an ``env`` template on a spec given directly."""
        task_runner = pytest.importorskip("airflow.sdk.execution_time.task_runner")
        _serialize_template_field = getattr(task_runner, "_serialize_template_field", None)
        if _serialize_template_field is None:
            pytest.skip("task_runner._serialize_template_field is missing from this Airflow version")

        toolset = SandboxToolset(
            _NoopBackend(), spec=SandboxSpec(env={"TOKEN": "{{ params.token }}"}, block_network=False)
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", agent_params={"toolsets": [toolset]})

        before = json.dumps(_serialize_template_field(op.agent_params, "agent_params"))
        op.render_template_fields({"params": {"token": "sekrit-value"}})
        (rendered,) = op.agent_params["toolsets"]
        after = json.dumps(_serialize_template_field(op.agent_params, "agent_params"))

        # The value now sits on the rendered copy; the serialized view must still not show it.
        assert rendered._effective_spec.env == {"TOKEN": "sekrit-value"}
        for serialized in (before, after):
            assert "sekrit-value" not in serialized

    def test_durable_accepts_a_code_mode_capability(self, fake_harness):
        code_mode = _FakeCodeMode()

        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", durable=True, capabilities=[code_mode])

        assert op.capabilities == [code_mode]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Per-tool approval needs Airflow >= 3.3")
    @pytest.mark.parametrize(
        ("capability", "supported"),
        [
            pytest.param(Thinking(), True, id="thinking"),
            pytest.param(_FakeCodeMode(), False, id="code-mode"),
        ],
    )
    def test_code_mode_capability_turns_off_tool_approval(self, fake_harness, capability, supported):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[capability])

        assert op._supports_tool_approval() is supported

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Per-tool approval needs Airflow >= 3.3")
    def test_harness_without_the_code_mode_extra_does_not_break_other_agents(
        self, harness_without_code_mode_extra
    ):
        # The approval check at run time must not touch the harness root, whose CodeMode
        # export would raise ImportError here.
        op = AgentOperator(task_id="u", prompt="p", llm_conn_id="llm", capabilities=[Thinking()])

        assert op._supports_tool_approval() is True

    def test_capability_function_is_left_for_the_run_to_resolve(self, fake_harness):
        def build(ctx):
            raise AssertionError("resolved before the run started")

        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", durable=True, capabilities=[build])

        assert op.capabilities == [build]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Per-tool approval needs Airflow >= 3.3")
    def test_tool_approval_check_leaves_a_capability_function_for_the_run(self, fake_harness):
        def build(ctx):
            raise AssertionError("resolved before the run started")

        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="llm", capabilities=[build])

        assert op._supports_tool_approval() is True


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestHITLReviewLink:
    def test_get_link_returns_empty_when_hitl_disabled(self):
        """HITLReviewLink returns empty string when operator has enable_hitl_review=False."""
        op = AgentOperator(
            task_id="task",
            prompt="test",
            llm_conn_id="my_llm",
            enable_hitl_review=False,
        )
        ti_key = TaskInstanceKey(dag_id="my_dag", task_id="task", run_id="run_1", try_number=1, map_index=-1)

        link = HITLReviewLink()
        result = link.get_link(op, ti_key=ti_key)

        assert result == ""

    def test_get_link_returns_url_with_params_when_hitl_enabled(self):
        """HITLReviewLink returns plugin URL with dag_id, run_id, task_id, map_index when HITL enabled."""
        op = AgentOperator(
            task_id="my_task",
            prompt="test",
            llm_conn_id="my_llm",
            enable_hitl_review=True,
        )
        ti_key = TaskInstanceKey(
            dag_id="my_dag", task_id="my_task", run_id="run_1", try_number=1, map_index=2
        )

        link = HITLReviewLink()
        result = link.get_link(op, ti_key=ti_key)

        assert result == "/dags/my_dag/runs/run_1/tasks/my_task/mapped/2/plugin/hitl-review"


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestAgentOperatorRegenerateWithFeedback:
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_calls_agent_with_feedback_and_history(
        self, mock_hook_cls, make_mock_run_result
    ):
        """regenerate_with_feedback builds agent and calls run_sync with feedback and message_history."""
        msg_history = _sample_history()
        mock_result = make_mock_run_result("Revised output")
        mock_result.all_messages.return_value = msg_history + [
            ModelResponse(parts=[TextPart(content="Revised output")])
        ]
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="Summarize",
            llm_conn_id="my_llm",
        )
        output, new_history = op.regenerate_with_feedback(
            feedback="Add more detail",
            message_history=msg_history,
        )

        assert output == "Revised output"
        assert new_history == mock_result.all_messages.return_value
        mock_agent.run_sync.assert_called_once_with(
            "Add more detail",
            message_history=msg_history,
            usage_limits=None,
            cancellation_token=ANY,
            usage=ANY,
        )

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_serializes_list_output_as_json(
        self, mock_hook_cls, make_mock_run_result
    ):
        mock_result = make_mock_run_result(["a", "b"])
        mock_result.all_messages.return_value = []
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="test", prompt="test", llm_conn_id="my_llm", output_type=list[str])
        output, _ = op.regenerate_with_feedback(feedback="Expand", message_history=[])

        assert output == '["a","b"]'

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_serializes_base_model_output(self, mock_hook_cls, make_mock_run_result):
        """regenerate_with_feedback returns JSON string for BaseModel output."""
        mock_result = make_mock_run_result(Summary(text="Revised"))
        mock_result.all_messages.return_value = []
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = mock_result
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            output_type=Summary,
        )
        output, _ = op.regenerate_with_feedback(
            feedback="Expand",
            message_history=[],
        )

        assert output == '{"text":"Revised","score":0.0}'


def _refund(order_id: int) -> str:
    return f"refunded order {order_id}"


def _build_forecast_tools(ctx: RunContext) -> FunctionToolset:
    """A function that builds a toolset for each run."""
    return FunctionToolset()


def _tool_then_answer(fail_after_tool: list[bool], live: dict[str, int]):
    """A model that calls ``my_tool`` once, then answers; it fails once after the tool if asked to."""

    def model_fn(messages, info):
        live["model"] += 1
        if any(isinstance(p, ToolReturnPart) for m in messages for p in m.parts):
            if fail_after_tool[0]:
                fail_after_tool[0] = False
                raise RuntimeError("transient model failure")
            return ModelResponse(parts=[TextPart(content="done")])
        return ModelResponse(parts=[ToolCallPart(tool_name="my_tool", args={})])

    return model_fn


class TestAgentOperatorDurable:
    def test_durable_param_stored(self):
        op = AgentOperator(task_id="test", prompt="test", llm_conn_id="my_llm", durable=True)
        assert op.durable is True

    def test_durable_default_is_decided_when_the_task_runs(self):
        op = AgentOperator(task_id="test", prompt="test", llm_conn_id="my_llm")
        assert op.durable is None

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="task state store backend requires Airflow >= 3.3")
    def test_build_durable_storage_uses_task_state_store_on_3_3(self):
        """On Airflow >= 3.3 the journal lives in the task state store -- no durable_cache_path needed."""
        # Imported inside the test: this module runs on all supported Airflow versions, but both symbols
        # (and ``NEVER_EXPIRE``, pulled in by ``task_state_store``) only exist on 3.3+.
        from airflow.providers.common.ai.durable.task_state_store import TaskStateStoreDurableStorage
        from airflow.sdk.execution_time.context import TaskStateStoreAccessor

        accessor = MagicMock(spec=TaskStateStoreAccessor)
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True)

        storage = op._build_durable_storage({"task_state_store": accessor})

        assert isinstance(storage, TaskStateStoreDurableStorage)
        assert storage._store is accessor

    @patch("airflow.providers.common.ai.durable.journal.AIRFLOW_V_3_3_PLUS", False)
    def test_build_durable_storage_falls_back_to_object_storage_below_3_3(self):
        """On Airflow < 3.3 the journal falls back to the ObjectStorage backend."""
        ti = MagicMock(spec=["dag_id", "task_id", "run_id", "map_index"])
        ti.configure_mock(dag_id="d", task_id="t", run_id="r", map_index=-1)
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True)

        storage = op._build_durable_storage({"task_instance": ti})

        assert isinstance(storage, DurableStorage)
        # cache_id is a stable hash of the identity components, not a raw concat.
        assert (
            storage._cache_id == DurableStorage(dag_id="d", task_id="t", run_id="r", map_index=-1)._cache_id
        )

    def test_durable_attaches_airflow_durability_named_after_the_task(self):
        op = AgentOperator(task_id="summarize", prompt="p", llm_conn_id="c", durable=True)
        op.llm_hook = MagicMock(spec=["create_agent"])

        op._build_agent()

        capabilities = op.llm_hook.create_agent.call_args.kwargs["capabilities"]
        durability = [c for c in capabilities if isinstance(c, AirflowDurability)]
        assert [d.name for d in durability] == ["summarize"]

    def test_durable_uses_the_agents_own_name_when_it_has_one(self):
        op = AgentOperator(
            task_id="summarize", prompt="p", llm_conn_id="c", durable=True, agent_params={"name": "writer"}
        )
        op.llm_hook = MagicMock(spec=["create_agent"])

        op._build_agent()

        capabilities = op.llm_hook.create_agent.call_args.kwargs["capabilities"]
        assert [c.name for c in capabilities if isinstance(c, AirflowDurability)] == ["writer"]

    def test_non_durable_attaches_no_durability(self):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", cache_prompt=False)
        op.llm_hook = MagicMock(spec=["create_agent"])

        op._build_agent()

        capabilities = op.llm_hook.create_agent.call_args.kwargs["capabilities"]
        assert not [c for c in capabilities if isinstance(c, AirflowDurability)]

    @pytest.mark.parametrize("passed_as", ["capabilities", "agent_params"])
    def test_durable_keeps_masking_and_tool_logging_on_a_toolset_capability(self, passed_as):
        inner = FunctionToolset(id="tools")
        capability = Toolset(inner)
        kwargs = (
            {"capabilities": [capability]}
            if passed_as == "capabilities"
            else {"agent_params": {"capabilities": [capability]}}
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, **kwargs)
        op.llm_hook = MagicMock(spec=["create_agent"])

        op._build_agent()

        capabilities = op.llm_hook.create_agent.call_args.kwargs["capabilities"]
        assert isinstance(capabilities[0].toolset, MaskingToolset)
        assert capabilities[0].toolset.wrapped is inner
        assert [type(c) for c in capabilities[1:]] == [
            AirflowDurability,
            PromptCaching,
            ToolLoggingCapability,
        ]

    def test_durable_refuses_its_capability_passed_as_well(self):
        with pytest.raises(ValueError, match="pass durable=True or the capability, not both"):
            AgentOperator(
                task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=[AirflowDurability()]
            )

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({"toolsets": [FunctionToolset()]}, id="toolsets"),
            pytest.param({"agent_params": {"toolsets": [FunctionToolset()]}}, id="agent-params"),
            pytest.param(
                {"capabilities": [Toolset(FunctionToolset(), id="lookup")]}, id="toolset-capability"
            ),
        ],
    )
    def test_durable_accepts_a_function_toolset_without_an_id(self, kwargs):
        AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, **kwargs)

    @pytest.mark.parametrize(
        "toolset",
        [
            pytest.param(functools.partial(_build_forecast_tools), id="partial"),
            pytest.param(DynamicToolset(functools.partial(_build_forecast_tools)), id="dynamic-toolset"),
        ],
    )
    def test_durable_refuses_a_function_without_a_qualified_name(self, toolset):
        with pytest.raises(ValueError, match=r"functools.partial\(.*\) has no __qualname__"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, toolsets=[toolset])

    def test_durable_refuses_an_mcp_toolset_without_an_id(self):
        with pytest.raises(ValueError, match="needs a unique id on every MCPToolset"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                toolsets=[PydanticAIMCPToolset("http://mcp.example.com/mcp")],
            )

    @pytest.mark.parametrize(
        "toolsets",
        [
            pytest.param([lambda ctx: FunctionToolset(), lambda ctx: FunctionToolset()], id="two-lambdas"),
            pytest.param([_build_forecast_tools, _build_forecast_tools], id="one-function-twice"),
            pytest.param(
                [_build_forecast_tools, DynamicToolset(_build_forecast_tools)], id="function-and-dynamic"
            ),
        ],
    )
    def test_durable_refuses_two_functions_with_the_same_qualified_name(self, toolsets):
        with pytest.raises(ValueError, match="more than one toolset has the id"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, toolsets=toolsets)

    @pytest.mark.parametrize("passed_as", ["toolsets", "agent_params", "toolset_capability"])
    def test_durable_replays_toolsets_that_have_no_id(self, passed_as):
        """Id-less FunctionToolsets, one with instructions, and a function that builds a toolset replay on retry."""
        storage = MemoryStorage()
        live = {"model": 0, "lookup": 0, "forecast": 0}
        fail_final = [True]

        def lookup(order_id: int) -> str:
            live["lookup"] += 1
            return "shipped"

        def build_forecast_tools(ctx: RunContext) -> FunctionToolset:
            def forecast(city: str) -> str:
                live["forecast"] += 1
                return "sunny"

            return FunctionToolset(tools=[forecast])

        def model_fn(messages, info):
            live["model"] += 1
            match sum(isinstance(m, ModelResponse) for m in messages):
                case 0:
                    return ModelResponse(parts=[ToolCallPart("lookup", {"order_id": 7})])
                case 1:
                    return ModelResponse(parts=[ToolCallPart("forecast", {"city": "Oslo"})])
            if fail_final[0]:
                fail_final[0] = False
                raise RuntimeError("transient model failure")
            return ModelResponse(parts=[TextPart(content="done")])

        def refund_policy() -> str:
            return "30 days"

        for try_number in (1, 2):
            toolsets = [
                FunctionToolset(tools=[lookup], instructions="Orders ship from Oslo."),
                FunctionToolset(tools=[refund_policy]),
                build_forecast_tools,
            ]
            op = AgentOperator(
                task_id="t",
                prompt="hi",
                llm_conn_id="c",
                durable=True,
                enable_tool_logging=False,
                **{
                    "toolsets": {"toolsets": toolsets},
                    "agent_params": {"agent_params": {"toolsets": toolsets}},
                    # The FunctionToolset with instructions is held by a Toolset capability instead.
                    "toolset_capability": {
                        "toolsets": toolsets[1:],
                        "capabilities": [Toolset(toolsets[0])],
                    },
                }[passed_as],
            )
            op.llm_hook = MagicMock(spec=["create_agent"])
            op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)
            context = _make_context(ti=_make_ti(id=f"ti-{try_number}", try_number=try_number))
            with (
                patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
                pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext(),
            ):
                output = op.execute(context=context)

        assert output == "done"
        # Attempt 2 replays both model requests and both tool calls; only the failed request runs again.
        assert live == {"model": 4, "lookup": 1, "forecast": 1}

    def test_non_durable_accepts_a_toolset_without_an_id(self):
        AgentOperator(task_id="t", prompt="p", llm_conn_id="c", toolsets=[FunctionToolset()])

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param(
                {"toolsets": [FunctionToolset(id="orders"), FunctionToolset(id="orders")]}, id="toolsets"
            ),
            pytest.param(
                {"toolsets": [FunctionToolset(id="orders"), FunctionToolset(id="orders").prefixed("b")]},
                id="wrapped",
            ),
            pytest.param(
                {
                    "toolsets": [FunctionToolset(id="orders")],
                    "capabilities": [Toolset(FunctionToolset(id="orders"))],
                },
                id="toolset-capability",
            ),
            pytest.param(
                {"agent_params": {"toolsets": [FunctionToolset(id="orders"), FunctionToolset(id="orders")]}},
                id="agent-params",
            ),
        ],
    )
    def test_durable_refuses_two_toolsets_with_the_same_id(self, kwargs):
        with pytest.raises(ValueError, match="more than one toolset has the id 'orders'"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, **kwargs)

    def test_durable_ignores_agent_params_toolsets_that_toolsets_overrides(self):
        AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            durable=True,
            toolsets=[FunctionToolset(id="orders")],
            agent_params={"toolsets": [FunctionToolset(id="orders")]},
        )

    @pytest.mark.parametrize(
        "orders",
        [
            pytest.param(FunctionToolset(id="orders"), id="with-id"),
            pytest.param(FunctionToolset(), id="function-toolset-without-id"),
            pytest.param(DynamicToolset(_build_forecast_tools), id="dynamic-toolset-without-id"),
        ],
    )
    def test_durable_accepts_one_toolset_passed_twice(self, orders):
        AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            durable=True,
            toolsets=[orders],
            capabilities=[Toolset(orders)],
        )

    def test_durable_gives_a_toolset_passed_twice_one_id(self):
        orders = FunctionToolset()
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            durable=True,
            toolsets=[orders],
            capabilities=[Toolset(orders)],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])

        op._build_agent()

        kwargs = op.llm_hook.create_agent.call_args.kwargs
        listed, in_capability = kwargs["toolsets"][0].wrapped, kwargs["capabilities"][0].toolset.wrapped
        assert listed is in_capability
        assert listed.id is not None
        assert orders.id is None

    @patch("airflow.providers.common.ai.operators.agent.AIRFLOW_V_3_3_PLUS", False)
    def test_durable_before_airflow_3_3_fails_a_tool_that_raises_approval_required(self):
        """Approval parks the task in awaiting_input, which Airflow before 3.3 does not have."""

        def refund() -> str:
            raise ApprovalRequired

        def model(messages, info):
            return ModelResponse(parts=[ToolCallPart("refund", {})], usage=RequestUsage(input_tokens=7))

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[refund], id="shop")],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model), **kw)
        context = _make_context(ti=_make_ti(id="ti-1", try_number=1))

        with (
            patch.object(
                AgentOperator, "_build_durable_storage", autospec=True, return_value=MemoryStorage()
            ),
            pytest.raises(UnsupportedToolDeferralError, match=r"need approval \(refund\)"),
        ):
            op.execute(context=context)

        pushed = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushed["usage"]["input_tokens"] == 7

    @pytest.mark.parametrize(
        "toolset",
        [
            pytest.param(
                FunctionToolset(tools=[_refund], id="shop").approval_required(), id="approval-required"
            ),
            pytest.param(
                FunctionToolset(tools=[Tool(_refund, requires_approval=True)], id="shop"), id="tool"
            ),
        ],
    )
    def test_durable_runs_a_tool_needing_approval_that_a_handler_settles_inline(self, toolset):
        def model(messages, info):
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("_refund", {"order_id": 4411})])
            return ModelResponse(parts=[TextPart("done")])

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[toolset],
            capabilities=[
                HandleDeferredToolCalls(handler=lambda ctx, req: req.build_results(approve_all=True))
            ],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model), **kw)

        with patch.object(
            AgentOperator, "_build_durable_storage", autospec=True, return_value=MemoryStorage()
        ):
            output = op.execute(context=_make_context(ti=_make_ti(id="ti-1", try_number=1)))

        assert output == "done"

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param(
                lambda tool: {"toolsets": [FunctionToolset(tools=[tool], id="tools")]}, id="toolsets"
            ),
            pytest.param(
                lambda tool: {"capabilities": [Toolset(FunctionToolset(tools=[tool], id="tools"))]},
                id="toolset-capability",
            ),
            pytest.param(lambda tool: {"agent_params": {"tools": [tool]}}, id="agent-tools"),
        ],
    )
    def test_retry_replays_completed_steps(self, kwargs):
        """However the tool reaches the agent, the retry replays it and the first model step."""
        storage = MemoryStorage()
        live = {"model": 0, "tool": 0}
        fail_after_tool = [True]

        def my_tool() -> str:
            live["tool"] += 1
            return "tool-result"

        for try_number in (1, 2):
            live.update(model=0, tool=0)
            op = AgentOperator(
                task_id="t",
                prompt="hi",
                llm_conn_id="c",
                durable=True,
                enable_tool_logging=False,
                **kwargs(my_tool),
            )
            op.llm_hook = MagicMock(spec=["create_agent"])
            op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
                FunctionModel(_tool_then_answer(fail_after_tool, live)), **kw
            )
            context = _make_context(ti=_make_ti(id=f"ti-{try_number}", try_number=try_number))
            with (
                patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
                pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext(),
            ):
                op.execute(context=context)

        # Attempt 2 replays model step 0 and the tool call; only the step that failed runs live.
        assert live == {"model": 1, "tool": 0}
        # And the journal is gone once the task succeeded.
        assert storage.entries == {}

    def test_retry_replays_a_skill_script_instead_of_running_it_again(self, tmp_path):
        """A script an ``AgentSkills`` capability runs on the worker is recorded, so a retry does not repeat its side effects.

        The replayed call is in the transcript, so the retry still counts it for the AI Model tab.
        """
        library = tmp_path / "library"
        write_counting_skill(library)
        counter = tmp_path / "counter.txt"
        fail_final = [True]
        model_fn = load_run_then_answer(Calls(), counter, fail_final=fail_final)

        storage = MemoryStorage()
        for try_number in (1, 2):
            op = AgentOperator(
                task_id="t",
                prompt="hi",
                llm_conn_id="c",
                durable=True,
                enable_tool_logging=False,
                capabilities=[AgentSkills([library])],
            )
            op.llm_hook = MagicMock(spec=["create_agent"])
            op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)
            context = _make_context(ti=_make_ti(id=f"ti-{try_number}", try_number=try_number))
            # Airflow clears the XComs of an earlier try before the next one starts.
            skills_ti = FakeTaskInstance()
            with (
                patch(GET_CONTEXT, autospec=True, return_value={"ti": skills_ti}),
                patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
                pytest.raises(RuntimeError, match="worker died") if try_number == 1 else nullcontext(),
            ):
                op.execute(context=context)
            fail_final[0] = False

        assert counter.read_text() == "ran\n"
        assert op._durable_journal.stats.replayed["tool"] == 1
        assert skills_ti.pushes == 1
        (entry,) = skills_ti.xcoms[SKILLS_XCOM_KEY]
        assert entry["name"] == "counter"
        assert entry["calls"] == {"load_skill": 1, "run_skill_script": 1}
        assert list(entry["calls_by_run"].values()) == [{"load_skill": 1, "run_skill_script": 1}]

    @pytest.mark.parametrize(
        ("toolsets", "capabilities"),
        [
            pytest.param([FunctionToolset(id="agent_skills")], [AgentSkills(["a"])], id="toolset"),
            pytest.param([], [AgentSkills(["a"]), AgentSkills(["b"])], id="two-agent-skills"),
        ],
    )
    def test_a_second_toolset_with_the_agent_skills_id_is_refused_when_the_dag_loads(
        self, toolsets, capabilities
    ):
        with pytest.raises(ValueError, match="more than one toolset has the id 'agent_skills'"):
            AgentOperator(
                task_id="t",
                prompt="hi",
                llm_conn_id="c",
                durable=True,
                enable_tool_logging=False,
                toolsets=toolsets,
                capabilities=capabilities,
            )

    @pytest.mark.parametrize("durable", [False, True])
    def test_a_skills_configuration_error_fails_the_task_without_a_retry(self, durable, tmp_path):
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            durable=durable,
            enable_tool_logging=False,
            capabilities=[AgentSkills([tmp_path / "missing"])],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(lambda messages, info: ModelResponse(parts=[TextPart("done")])), **kw
        )

        with (
            patch.object(
                AgentOperator, "_build_durable_storage", autospec=True, return_value=MemoryStorage()
            ),
            pytest.raises(SkillsConfigurationError),
        ):
            op.execute(context=_make_context(ti=_make_ti(id="ti-1", try_number=1)))

    def test_a_second_agent_skills_fails_the_task_without_a_retry(self, tmp_path):
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            enable_tool_logging=False,
            capabilities=[AgentSkills([tmp_path]), AgentSkills([tmp_path])],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(lambda messages, info: ModelResponse(parts=[TextPart("done")])), **kw
        )

        with pytest.raises(SkillsConfigurationError, match="only one AgentSkills"):
            op.execute(context=_make_context(ti=_make_ti(id="ti-1", try_number=1)))

    def test_retry_keeps_the_first_attempts_run_id_and_conversation_id(self):
        """Capabilities that key their state on the run id must see the same one on a replay."""
        storage = MemoryStorage()
        seen: list[tuple[str | None, str | None]] = []
        fail_after_tool = [True]
        live = {"model": 0}

        def my_tool(ctx: RunContext) -> str:
            seen.append((ctx.run_id, ctx.conversation_id))
            return "tool-result"

        for try_number in (1, 2):
            op = AgentOperator(
                task_id="t",
                prompt="hi",
                llm_conn_id="c",
                durable=True,
                enable_tool_logging=False,
                toolsets=[FunctionToolset(tools=[my_tool], id="tools")],
            )
            op.llm_hook = MagicMock(spec=["create_agent"])
            op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
                FunctionModel(_tool_then_answer(fail_after_tool, live)), **kw
            )
            context = _make_context(ti=_make_ti(id=f"ti-{try_number}", try_number=try_number))
            with (
                patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
                pytest.raises(RuntimeError) if try_number == 1 else nullcontext(),
            ):
                op.execute(context=context)
            if try_number == 2:
                pushes = {
                    c.kwargs["key"]: c.kwargs["value"]
                    for c in context["task_instance"].xcom_push.call_args_list
                }

        assert seen == [("ti-1", "ti-1")]
        assert pushes["run_id"] == "ti-1"

    def test_a_failed_retry_reports_the_durable_run_id(self):
        """The run_id XCom of a failed attempt joins to the spans of the run it was part of."""
        storage = MemoryStorage()
        storage.save_step(RUN_ID_KEY, {"run_id": "ti-1"})

        def model_fn(messages, info):
            raise RuntimeError("transient model failure")

        op = AgentOperator(task_id="t", prompt="hi", llm_conn_id="c", durable=True)
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)
        context = _make_context(ti=_make_ti(id="ti-2", try_number=2))

        with (
            patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
            pytest.raises(RuntimeError, match="transient"),
        ):
            op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["run_id"] == "ti-1"

    def test_non_durable_run_id_is_the_attempts_own(self, make_mock_run_result):
        op = AgentOperator(task_id="t", prompt="hi", llm_conn_id="c")
        agent = _make_mock_agent("ok", make_mock_run_result)
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.return_value = agent

        op.execute(context=_make_context(ti=_make_ti(id="ti-2", try_number=2)))

        assert agent.run_sync.call_args.kwargs["run_id"] == "ti-2"
        assert "conversation_id" not in agent.run_sync.call_args.kwargs

    def test_failed_run_logs_summary_naming_tools_that_were_not_recorded(self, caplog):
        """The attempt that fails is the one Airflow retries, so its summary must name
        the tools that were not recorded and will run again."""
        storage = MemoryStorage()
        storage.refuse.add(build_step_key(0, 1))

        def send_email() -> str:
            return "sent"

        def explode() -> str:
            raise RuntimeError("downstream failure")

        def model_fn(messages, info):
            returned = [p.tool_name for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
            name = "explode" if "send_email" in returned else "send_email"
            return ModelResponse(parts=[ToolCallPart(tool_name=name, args={}, tool_call_id=name)])

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[send_email, explode], id="tools")],
        )
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)

        with (
            patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
            caplog.at_level("INFO"),
            pytest.raises(RuntimeError, match="downstream failure"),
        ):
            op.execute(context=_make_context())

        assert "recorded 2 new steps (2 model, 0 tool, 0 other)" in caplog.text
        assert (
            "1 tool results were not recorded, and a retry runs them again: "
            "t__function_toolset__tools.call_tool:send_email" in caplog.text
        )

    def test_cleanup_skipped_when_post_run_step_fails(self):
        """The journal must survive a post-run step (the message-history XCom push) that
        fails, so the Airflow retry can still replay the recorded steps."""
        storage = MemoryStorage()
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, message_history="[]")
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(lambda messages, info: ModelResponse(parts=[TextPart("ok")])), **kw
        )

        with (
            patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
            patch.object(op, "_emit_message_history", autospec=True, side_effect=RuntimeError("xcom down")),
            pytest.raises(RuntimeError, match="xcom down"),
        ):
            op.execute(context=_make_context())

        assert [step["name"] for step in storage.steps()] == ["t__model.request"]

    def test_cleanup_skipped_when_output_conversion_fails(self):
        """The journal must survive a failed conversion of the output for XCom, so the Airflow retry
        can still replay the recorded steps."""
        storage = MemoryStorage()
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True)
        op.llm_hook = MagicMock(spec=["create_agent"])
        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(lambda messages, info: ModelResponse(parts=[TextPart("ok")])), **kw
        )

        with (
            patch.object(AgentOperator, "_build_durable_storage", autospec=True, return_value=storage),
            patch.object(
                op, "_convert_output_for_xcom", autospec=True, side_effect=RuntimeError("cannot dump")
            ),
            pytest.raises(RuntimeError, match="cannot dump"),
        ):
            op.execute(context=_make_context())

        assert [step["name"] for step in storage.steps()] == ["t__model.request"]

    def test_supports_durable_execution_marker(self):
        assert AgentOperator._AgentOperator__supports_durable_execution is True


@pytest.mark.skipif(
    not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
)
class TestAgentOperatorMultimodalPromptReview:
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_with_hitl_review_accepts_a_sequence_prompt(
        self, mock_hook_cls, mock_run_hitl, make_mock_run_result
    ):
        prompt = ["Describe this:", BinaryContent(data=b"\x89PNG", media_type="image/png")]
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.return_value = make_mock_run_result("Initial output")
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.return_value = "Initial output"

        op = AgentOperator(task_id="t", prompt="placeholder", llm_conn_id="c", enable_hitl_review=True)
        op.prompt = prompt

        assert op.execute(context=_make_context()) == "Initial output"
        assert mock_agent.run_sync.call_args.args[0] == prompt


def _sample_history():
    """A minimal two-message pydantic-ai conversation for round-trip tests."""
    return [
        ModelRequest(parts=[UserPromptPart(content="first question")]),
        ModelResponse(parts=[TextPart(content="first answer")]),
    ]


# The accepted input forms for ``message_history``, computed once at collection time.
_SAMPLE_HISTORY_JSON = ModelMessagesTypeAdapter.dump_json(_sample_history()).decode()
_SAMPLE_HISTORY_DICTS = ModelMessagesTypeAdapter.dump_python(_sample_history(), mode="json")


class TestAgentOperatorMessageHistory:
    """Multi-turn session support: seed run_sync with prior history, emit the transcript."""

    @pytest.mark.parametrize(
        ("raw", "expected_len"),
        [
            pytest.param([], 0, id="empty-list"),
            pytest.param("", 0, id="empty-str"),
            pytest.param("   ", 0, id="blank-str"),
            pytest.param(_SAMPLE_HISTORY_JSON, 2, id="json-str"),
            pytest.param(_SAMPLE_HISTORY_DICTS, 2, id="list-of-dicts"),
            pytest.param(_sample_history(), 2, id="list-of-objects"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_message_history_seeds_run_sync(self, mock_hook_cls, raw, expected_len, make_mock_run_result):
        """Every accepted input form is deserialized and passed to run_sync; blank/empty start fresh."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", message_history=raw)
        op.execute(context=_make_context())

        passed = mock_agent.run_sync.call_args.kwargs["message_history"]
        assert len(passed) == expected_len
        assert all(isinstance(m, (ModelRequest, ModelResponse)) for m in passed)

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_none_is_single_turn_no_history_no_emit(self, mock_hook_cls, make_mock_run_result):
        """Default message_history=None passes no history and pushes no transcript XCom."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        context = _make_context()
        op.execute(context=context)

        assert "message_history" not in mock_agent.run_sync.call_args.kwargs
        # The transcript is not emitted without history, but run id + usage + model always are.
        pushed_keys = {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list}
        assert "message_history" not in pushed_keys
        assert pushed_keys == {"run_id", "usage", MODEL_NAME_XCOM_KEY}

    @pytest.mark.parametrize(
        ("kwargs", "emits"),
        [
            pytest.param({"message_history": []}, True, id="seeded"),
            pytest.param({"emit_message_history": True}, True, id="opt-in"),
            pytest.param({"message_history": [], "emit_message_history": False}, False, id="opt-out"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_transcript_emitted_to_xcom(self, mock_hook_cls, kwargs, emits, make_mock_run_result):
        """The transcript push follows emit_message_history, which defaults to whether the run is seeded."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_agent.run_sync.return_value.all_messages.return_value = _sample_history()
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", **kwargs)
        context = _make_context()
        op.execute(context=context)

        # emit_message_history never seeds the run.
        assert ("message_history" in mock_agent.run_sync.call_args.kwargs) is ("message_history" in kwargs)
        ti = context["task_instance"]
        pushes = {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list}
        assert ("message_history" in pushes) is emits
        if emits:
            assert len(ModelMessagesTypeAdapter.validate_json(pushes["message_history"])) == 2

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_usage_limits_still_forwarded_with_history(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """Adding message_history does not drop usage_limits from the run_sync call."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        limits = UsageLimits(request_limit=2)
        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=limits, message_history=[]
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        kwargs = mock_agent.run_sync.call_args.kwargs
        assert kwargs["usage_limits"] is limits
        assert kwargs["message_history"] == []

    def test_durable_path_also_seeds_message_history(self):
        """The durable branch forwards message_history into the run, and keeps its conversation id."""
        seen: list[int] = []
        history = _sample_history()
        op = AgentOperator(
            task_id="test",
            prompt="test",
            llm_conn_id="my_llm",
            durable=True,
            message_history=ModelMessagesTypeAdapter.dump_json(history).decode(),
        )
        op.llm_hook = MagicMock(spec=["create_agent"])

        def model_fn(messages, info):
            seen.append(len(messages))
            return ModelResponse(parts=[TextPart("ok")])

        op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)

        with patch.object(
            AgentOperator, "_build_durable_storage", autospec=True, return_value=MemoryStorage()
        ):
            op.execute(context=_make_context())

        # The two history messages, plus this run's request.
        assert seen == [len(history) + 1]


class TestAgentOperatorCancellation:
    """A killed run raises RunCancelled and propagates to fail the task."""

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_run_cancelled_propagates_without_emitting_history(self, mock_hook_cls):
        """RunCancelled is not swallowed, and no partial transcript is salvaged to XCom even for a
        message_history session: a retry clears the TI's XCom before it starts, so nothing reads it."""
        from pydantic_ai import RunCancelled

        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        mock_agent.run_sync.side_effect = RunCancelled("killed", messages=_sample_history())
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", message_history=[])
        context = _make_context()
        with pytest.raises(RunCancelled):
            op.execute(context=context)

        pushed_keys = {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list}
        assert "message_history" not in pushed_keys


class TestAgentOperatorHITLArgumentChecks:
    """The order in which __init__ reports conflicting HITL arguments."""

    @pytest.mark.parametrize(
        "conflicting_kwargs",
        [
            pytest.param({"message_history": []}, id="message_history"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.AIRFLOW_V_3_1_PLUS", False)
    def test_version_gate_reported_before_combination_errors(self, conflicting_kwargs):
        """When Airflow is older than 3.1, its version is the blocker, so it is what is reported.

        Dropping the conflicting argument would not make the operator work there, so reporting
        the combination error first sends the user to the wrong knob. This ordering is also why
        the combination tests above carry a 3.1 skipif: on an older Airflow version they raise this instead.
        """
        with pytest.raises(AirflowOptionalProviderFeatureException, match="Airflow 3.1"):
            AgentOperator(
                task_id="t",
                prompt="run",
                llm_conn_id="c",
                enable_hitl_review=True,
                **conflicting_kwargs,
            )


class _NoopBackend(SandboxBackend):
    """A backend that is never reached: these tests stop at the operator's constructor."""

    name = "noop"

    def create(self, *, spec=None):
        raise AssertionError("constructor guards must not provision")

    def run_command(self, sandbox, command, *, timeout, max_output_bytes):
        raise AssertionError("constructor guards must not run commands")

    def destroy(self, sandbox):
        pass


class _AttachableNoopBackend(_NoopBackend, AttachableSandboxBackend):
    name = "noop-attachable"

    def read_tags(self, sandbox):
        raise AssertionError("constructor guards must not read tags")

    def write_tags(self, sandbox, tags):
        raise AssertionError("constructor guards must not write tags")


def _sandbox_toolset():
    return SandboxToolset(_NoopBackend())


def _attached_sandbox_toolset(handle="sb-1"):
    return SandboxToolset(_AttachableNoopBackend(), attach_to=handle)


class _AttachedRunBackend(TaggedBackend):
    """Runs commands against the handle it was given; create and destroy still raise."""

    name = "attached-run"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.commands: list[tuple[str, str]] = []

    def run_command(self, sandbox, command, *, timeout, max_output_bytes):
        self.commands.append((sandbox, command))
        return SandboxExecResult(exit_code=0, stdout="ok\n", stderr="")


class _Box(WorkspaceBackend):
    """A sandbox in memory, created on its first use as the pydantic-ai-harness ones are."""

    def __init__(self, boxes: dict[str, list[str]], ref: WorkspaceRef | None) -> None:
        self._boxes = boxes
        self._ref = ref

    @property
    def ref(self) -> WorkspaceRef | None:
        return self._ref

    async def working_dir(self) -> str:
        if self._ref is None:
            self._ref = WorkspaceRef(provider="box", id=f"box-{len(self._boxes) + 1}")
            self._boxes[self._ref.id] = []
        return "/workspace"


class _BoxSandbox(AbstractCapability[Any]):
    """Supplies a new ``_Box`` to a run without a ref, and the box a ref names to a run with one."""

    def __init__(self, boxes: dict[str, list[str]]) -> None:
        self.boxes = boxes

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        return _Box(self.boxes, ref)


class _BrokenSandbox(AbstractCapability[Any]):
    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> WorkspaceBackend | None:
        raise RuntimeError("no credentials here")


class _RunLabelledSandbox(_BoxSandbox):
    """Labels its new box with the run id, so ``get_workspace()`` raises without one."""

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        "airflow-" + ctx.run_id  # type: ignore[operator]
        return super().get_workspace(ctx, ref=ref)


class _RunNamedBox(_BoxSandbox):
    """Works in a box named after the run id, so its backend has a ``ref`` from the start."""

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        return _Box(self.boxes, ref or WorkspaceRef(provider="box", id="box-" + ctx.run_id))  # type: ignore[operator]


@dataclasses.dataclass
class _SharedIdBox(AbstractCapability[Any]):
    """Declares an ``id``, so pydantic-ai merges the fields of two of them; works in ``box`` when it is set."""

    id: str | None = "shared-box"
    box: WorkspaceRef | None = None

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        return _Box({}, ref or self.box)


class _AgentBoundSandbox(_BoxSandbox):
    """``get_workspace()`` needs the running agent, which the operator's check does not have."""

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        if ctx.agent is None:
            raise RuntimeError("no credentials here")
        return super().get_workspace(ctx, ref=ref)


class _OutermostBoxSandbox(_BoxSandbox):
    """Listed anywhere, pydantic-ai asks it for a workspace first."""

    def get_ordering(self) -> CapabilityOrdering:
        return CapabilityOrdering(position="outermost")


class _OutermostBrokenSandbox(_BrokenSandbox):
    def get_ordering(self) -> CapabilityOrdering:
        return CapabilityOrdering(position="outermost")


# With one of these listed, CombinedCapability.capabilities is not in the order pydantic-ai asks.
_DEFERRED_GROUP: CombinedCapability[Any] = CombinedCapability(
    [Toolset(FunctionToolset(id="grouped"))], id="group", defer_loading=True
)


class _UnorderableBoxSandbox(_BoxSandbox):
    """Requires a capability that is not listed, so no order can be worked out."""

    def get_ordering(self) -> CapabilityOrdering:
        return CapabilityOrdering(requires=[WebSearch])


class _OwnBoxWrapper(WrapperCapability[Any]):
    """Supplies its own new ``_Box``, whatever it wraps."""

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
        return _Box({}, ref)


# An earlier turn that ran in the sandbox ``box-1``.
_BOX_HISTORY = [
    ModelRequest(parts=[UserPromptPart("hi")]),
    ModelResponse(parts=[TextPart("ok")], workspace_ref=WorkspaceRef(provider="box", id="box-1")),
]


def _box_tools(boxes: dict[str, list[str]]) -> FunctionToolset:
    async def get_files(ctx: RunContext) -> list[str]:
        await ctx.workspace.working_dir()
        ref = ctx.workspace.ref
        assert ref is not None
        return boxes[ref.id]

    async def save(ctx: RunContext, name: str) -> str:
        files = await get_files(ctx)
        files.append(name)
        return "saved"

    async def list_files(ctx: RunContext) -> list[str]:
        return await get_files(ctx)

    return FunctionToolset(tools=[save, list_files], id="box")


def _run_ls_then_answer_done(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
    """Call ``run_command`` once, then answer once the tool has returned."""
    if any(part.part_kind == "tool-return" for message in messages for part in message.parts):
        return ModelResponse(parts=[TextPart(content="done")])
    return ModelResponse(
        parts=[ToolCallPart(tool_name="run_command", args={"command": "ls"}, tool_call_id="c1")]
    )


class _TaskInstanceWithHandle:
    """A plain object rather than a mock: Jinja's sandbox refuses to call a Mock."""

    def __init__(self, handle: str) -> None:
        self.handle = handle
        self.pulled: list[str] = []

    def xcom_pull(self, task_ids: str) -> str:
        self.pulled.append(task_ids)
        return self.handle


TEMPLATE = "{{ ti.xcom_pull(task_ids='provision') }}"


class TestAgentOperatorSandboxContinuityGuards:
    """
    A sandbox is destroyed when the run ends, so features that replay or rerun against
    it are refused up front rather than producing answers about files that are gone.
    """

    @pytest.mark.parametrize(
        "toolsets",
        [
            pytest.param([_sandbox_toolset()], id="direct"),
            pytest.param([_sandbox_toolset().prefixed("box")], id="prefixed"),
            pytest.param([_sandbox_toolset().filtered(lambda ctx, tool: True)], id="filtered"),
            pytest.param([CombinedToolset([FunctionToolset(), _sandbox_toolset()])], id="combined"),
            pytest.param(
                [CombinedToolset([FunctionToolset(), _sandbox_toolset().prefixed("a")]).prefixed("b")],
                id="nested_twice",
            ),
        ],
    )
    def test_durable_with_a_sandbox_toolset_is_rejected_wherever_it_hides(self, toolsets):
        with pytest.raises(ValueError, match="durable execution cannot be used with a SandboxToolset"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, toolsets=toolsets)

    def test_durable_with_a_sandbox_in_a_toolset_capability_is_rejected(self):
        """Tools reaching the agent through ``capabilities=[Toolset(...)]`` are durably cached
        too, so the same replay-against-nothing applies to them."""
        with pytest.raises(ValueError, match="durable execution cannot be used with a SandboxToolset"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                agent_params={"capabilities": [Toolset(_sandbox_toolset())]},
            )

    def test_a_callable_toolset_capability_is_refused_for_its_missing_id_not_its_sandbox(self):
        """A factory resolved per run has no concrete toolset to look inside at parse time."""
        with pytest.raises(ValueError, match="a Toolset capability builds its toolset when the run starts"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                agent_params={"capabilities": [Toolset(lambda ctx: _sandbox_toolset())]},
            )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_hitl_review_with_a_sandbox_toolset_is_rejected(self):
        with pytest.raises(ValueError, match="enable_hitl_review=True cannot be used with a SandboxToolset"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                enable_hitl_review=True,
                toolsets=[_sandbox_toolset().prefixed("box")],
            )

    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(OpenSandbox(image="python:3.12-slim"), id="direct"),
            pytest.param(
                CombinedCapability([WebSearch(), OpenSandbox(image="python:3.12-slim")]), id="combined"
            ),
            pytest.param(
                PrefixTools(wrapped=OpenSandbox(image="python:3.12-slim"), prefix="box"), id="wrapped"
            ),
            pytest.param(
                PrefixTools(
                    wrapped=CombinedCapability([WebSearch(), OpenSandbox(image="python:3.12-slim")]),
                    prefix="box",
                ),
                id="wrapped-combined",
            ),
        ],
    )
    @pytest.mark.parametrize("passed_as", ["capabilities", "agent_params"])
    def test_durable_with_a_capability_that_creates_a_sandbox_is_rejected(self, passed_as, capability):
        capabilities = {"capabilities": [WebSearch(), capability]}
        with pytest.raises(
            ValueError,
            match="cannot be used with the OpenSandbox capability, which creates a new sandbox",
        ):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                **(capabilities if passed_as == "capabilities" else {"agent_params": capabilities}),
            )

    @pytest.mark.parametrize(
        "wrapped",
        [
            pytest.param(WebSearch(), id="wrapped-supplies-none"),
            pytest.param(_BrokenSandbox(), id="wrapped-raises"),
        ],
    )
    def test_the_refusal_names_a_wrapper_that_supplies_the_sandbox_itself(self, wrapped):
        with pytest.raises(ValueError, match="cannot be used with the _OwnBoxWrapper capability"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                capabilities=[_OwnBoxWrapper(wrapped=wrapped)],
            )

    def test_durable_looks_past_a_capability_function(self):
        with pytest.raises(ValueError, match="OpenSandbox capability, which creates a new sandbox"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                capabilities=[lambda ctx: None, OpenSandbox(image="python:3.12-slim")],
            )

    @pytest.mark.parametrize(
        "durability",
        [
            pytest.param({"durable": True}, id="durable-true"),
            pytest.param({"durable": False}, id="own-durability"),
        ],
    )
    @pytest.mark.parametrize(
        ("capabilities", "refused", "refused_with_own"),
        [
            pytest.param(
                [_BrokenSandbox(), OpenSandbox(image="python:3.12-slim")],
                "OpenSandbox",
                "OpenSandbox",
                id="after-broken",
            ),
            pytest.param(
                [_OutermostBrokenSandbox(), LocalWorkspace("/"), _OutermostBoxSandbox({}), _DEFERRED_GROUP],
                "_OutermostBoxSandbox",
                "_OutermostBoxSandbox",
                id="after-broken-with-a-deferred-group",
            ),
            pytest.param(
                # The operator's own journal keeps the run id on a retry, so the box is the same one.
                [_RunNamedBox({}), OpenSandbox(image="python:3.12-slim")],
                None,
                "_RunNamedBox",
                id="unused-after-a-box-named-after-the-run-id",
            ),
        ],
    )
    def test_a_sandbox_after_a_capability_that_raises_at_load_is_judged_when_the_task_runs(
        self, durability, capabilities, refused, refused_with_own
    ):
        own = [] if durability["durable"] else [AirflowDurability()]
        refused = refused_with_own if own else refused
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", capabilities=[*own, *capabilities], **durability
        )

        with (
            nullcontext()
            if refused is None
            else pytest.raises(AirflowFailException, match=f"the {refused} capability, which creates")
        ):
            op._decide_durable(_durable_context(None))

    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(_BrokenSandbox(), id="direct"),
            pytest.param(PrefixTools(wrapped=_BrokenSandbox(), prefix="box"), id="wrapped"),
            pytest.param(CombinedCapability([WebSearch(), _BrokenSandbox()]), id="combined"),
        ],
    )
    @pytest.mark.parametrize("own_durability", [False, True], ids=["durable-true", "own-capability"])
    def test_a_skipped_capability_is_warned_about_only_when_the_task_runs(
        self, caplog, capability, own_durability
    ):
        capabilities = [AirflowDurability(), capability] if own_durability else [capability]
        with caplog.at_level(logging.DEBUG):
            op = AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=None if own_durability else True,
                capabilities=capabilities,
            )
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

        with caplog.at_level(logging.WARNING):
            op._decide_durable(_durable_context(None))

        (message,) = [
            r.getMessage()
            for r in caplog.records
            if r.levelno == logging.WARNING and "get_workspace()" in r.getMessage()
        ]
        assert "of the _BrokenSandbox capability raised RuntimeError" in message
        assert not any("no credentials here" in m for m in caplog.messages)
        assert not any(record.exc_info for record in caplog.records)

    @pytest.mark.parametrize(
        ("history", "expectation"),
        [
            pytest.param(_BOX_HISTORY, nullcontext(), id="names-a-sandbox"),
            pytest.param(
                "[]", pytest.raises(AirflowFailException, match="creates a new sandbox"), id="names-none"
            ),
        ],
    )
    def test_durable_with_a_history_is_checked_when_the_task_runs(self, history, expectation):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            durable=True,
            message_history=history,
            capabilities=[_BoxSandbox({})],
        )

        with expectation:
            op._decide_durable(_durable_context(None))

    @pytest.mark.parametrize(
        "capabilities",
        [
            pytest.param([WebSearch()], id="no-workspace"),
            pytest.param([LocalWorkspace("/")], id="fixed-directory"),
            pytest.param([OpenSandbox()], id="attaches-only"),
            pytest.param([LocalWorkspace("/"), OpenSandbox(image="python:3.12-slim")], id="sandbox-not-used"),
            pytest.param([lambda ctx: OpenSandbox(image="python:3.12-slim")], id="built-per-run"),
            pytest.param([_BrokenSandbox()], id="get-workspace-raises"),
        ],
    )
    def test_durable_accepts_capabilities_not_seen_to_create_a_sandbox(self, capabilities):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=capabilities)

        assert op.durable is True

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_hitl_regeneration_continues_in_the_sandbox_a_capability_created(self):
        """Why review is not refused: the saved conversation names the sandbox, so its files are still there."""
        boxes: dict[str, list[str]] = {}

        def model_fn(messages, info):
            last = messages[-1].parts[-1]
            if isinstance(last, UserPromptPart):
                tool = "save" if len(messages) == 1 else "list_files"
                args = {"name": "report.md"} if tool == "save" else {}
                return ModelResponse(parts=[ToolCallPart(tool, args)])
            return ModelResponse(parts=[TextPart(str(last.content))])

        def build_op() -> AgentOperator:
            return _agent_op(
                model_fn,
                enable_hitl_review=True,
                capabilities=[_BoxSandbox(boxes)],
                toolsets=[_box_tools(boxes)],
            )

        first = build_op()
        result = first.build_agent().run_sync("write the report")
        state = first.dump_review_state(result.all_messages())
        # The task resumes in another process, so only the saved state reaches the regeneration.
        second = build_op()
        history = second.load_review_state(_make_context(), state)
        output, _ = second.regenerate_with_feedback(feedback="list it", message_history=history)

        assert output == "['report.md']"
        assert boxes == {"box-1": ["report.md"]}

    @pytest.mark.parametrize(
        "arrange",
        [
            pytest.param(lambda box: [LocalWorkspace("/"), box], id="no-group"),
            pytest.param(lambda box: [LocalWorkspace("/"), box, _DEFERRED_GROUP], id="beside-a-group"),
            pytest.param(
                lambda box: [
                    WrapperCapability(wrapped=CombinedCapability([LocalWorkspace("/"), box, _DEFERRED_GROUP]))
                ],
                id="wrapped-beside-a-group",
            ),
            pytest.param(lambda box: [_BoxSandbox({}), box, _DEFERRED_GROUP], id="ahead-of-another-sandbox"),
        ],
    )
    def test_capabilities_are_asked_for_a_workspace_in_pydantic_ais_order(self, arrange):
        boxes: dict[str, list[str]] = {}
        capabilities = arrange(_OutermostBoxSandbox(boxes))

        def model_fn(messages, info):
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
            return ModelResponse(parts=[TextPart("done")])

        Agent(FunctionModel(model_fn), capabilities=capabilities, toolsets=[_box_tools(boxes)]).run_sync("go")

        assert boxes == {"box-1": ["report.md"]}
        with pytest.raises(ValueError, match="_OutermostBoxSandbox capability, which creates"):
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=capabilities)

    @pytest.mark.parametrize(
        ("capabilities", "creates_a_sandbox"),
        [
            pytest.param(
                [LocalWorkspace("/tmp"), _BoxSandbox({}), LocalWorkspace("/")], True, id="last-place-kept"
            ),
            pytest.param([_SharedIdBox(), LocalWorkspace("/"), _SharedIdBox()], False, id="first-place-lost"),
            pytest.param(
                [_SharedIdBox(box=WorkspaceRef(provider="box", id="box-1")), _SharedIdBox()],
                False,
                id="fields-merged",
            ),
        ],
    )
    def test_capabilities_that_share_an_id_are_combined_as_pydantic_ai_does(
        self, capabilities, creates_a_sandbox
    ):
        refs = []

        async def look(ctx: RunContext) -> None:
            refs.append(ctx.workspace.ref)

        def model_fn(messages, info):
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("look", {})])
            return ModelResponse(parts=[TextPart("done")])

        Agent(FunctionModel(model_fn), capabilities=capabilities, tools=[look]).run_sync("go")

        assert (refs == [None]) is creates_a_sandbox
        with pytest.raises(ValueError, match="creates a new sandbox") if creates_a_sandbox else nullcontext():
            AgentOperator(task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=capabilities)

    def test_capabilities_that_cannot_be_ordered_are_asked_as_listed(self):
        with pytest.raises(ValueError, match="_UnorderableBoxSandbox capability, which creates"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                capabilities=[_UnorderableBoxSandbox({}), LocalWorkspace("/")],
            )

    def test_the_message_names_the_ways_out(self):
        with pytest.raises(
            ValueError, match="Move the sandbox work into its own task. Or drop durable=True."
        ):
            AgentOperator(
                task_id="t", prompt="p", llm_conn_id="c", durable=True, toolsets=[_sandbox_toolset()]
            )

    @pytest.mark.parametrize("flag", [{"durable": True}, {"enable_hitl_review": True}])
    def test_the_flags_stay_usable_without_a_sandbox(self, flag):
        if "enable_hitl_review" in flag and not AIRFLOW_V_3_1_PLUS:
            pytest.skip("Human in the loop is only compatible with Airflow >= 3.1.0")
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            toolsets=[
                FunctionToolset(id="a").prefixed("fn"),
                CombinedToolset([FunctionToolset(id="b")]),
            ],
            **flag,
        )
        assert op.toolsets is not None

    def test_a_sandbox_toolset_without_either_flag_is_fine(self):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", toolsets=[_sandbox_toolset()])
        assert isinstance(op.toolsets[0], SandboxToolset)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_hitl_review_is_allowed_with_an_attached_sandbox(self):
        """The sandbox outlives the run, so the regenerated run finds the first run's files."""
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            enable_hitl_review=True,
            toolsets=[_attached_sandbox_toolset().prefixed("box")],
        )
        # The guard found the toolset inside the wrapper and let it through untouched.
        assert op.toolsets[0].wrapped.attach_to == "sb-1"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    def test_hitl_review_is_refused_while_any_sandbox_toolset_provisions_its_own(self):
        with pytest.raises(ValueError, match="attach_to"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                enable_hitl_review=True,
                toolsets=[_attached_sandbox_toolset(), _sandbox_toolset().prefixed("own")],
            )

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Per-tool approval needs Airflow >= 3.3")
    @pytest.mark.parametrize(
        ("toolset", "supported"),
        [
            pytest.param(_attached_sandbox_toolset(), True, id="attached"),
            pytest.param(_sandbox_toolset(), False, id="own"),
        ],
    )
    def test_tool_approval_pauses_only_when_the_sandbox_outlives_the_pause(self, toolset, supported):
        # The pause ends the run. An attached sandbox is still there when the resumed
        # run attaches again; one the toolset provisioned itself is gone.
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", toolsets=[toolset.prefixed("box")])

        assert op._supports_tool_approval() is supported

    def test_durable_is_refused_even_with_an_attached_sandbox(self):
        # Replay does not re-execute the tool, so the workspace would not move with the
        # transcript; a cached write_file on a retry leaves no file behind.
        with pytest.raises(ValueError, match="durable execution cannot be used with a SandboxToolset"):
            AgentOperator(
                task_id="t", prompt="p", llm_conn_id="c", durable=True, toolsets=[_attached_sandbox_toolset()]
            )

    def test_durable_is_refused_at_run_time_for_a_sandbox_that_a_templated_agent_params_renders_to(
        self, task_state_store_accessor
    ):
        # The Dag loads with agent_params unrendered, so the load-time check cannot see the sandbox.
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", durable=True, agent_params="{{ params.agent }}"
        )
        op.agent_params = {"toolsets": [_sandbox_toolset()]}  # what rendering the template yields

        with pytest.raises(
            AirflowFailException, match="durable execution cannot be used with a SandboxToolset"
        ):
            op._decide_durable(_durable_context(task_state_store_accessor))

    def test_durable_runs_when_a_templated_agent_params_renders_to_something_compatible(
        self, task_state_store_accessor
    ):
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", durable=True, agent_params="{{ params.agent }}"
        )
        op.agent_params = {"retries": 1}

        op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is True


class TestAgentOperatorSandboxHandleTemplating:
    """
    The handle travels from the provisioning task by XCom, so ``attach_to`` rides the
    same per-task-instance rendering as a toolset's connection ID.
    """

    def test_attach_to_is_rendered_through_toolsets(self):
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", toolsets=[_attached_sandbox_toolset(TEMPLATE)]
        )
        ti = _TaskInstanceWithHandle("sb-42")

        op.render_template_fields({"ti": ti})

        assert op.toolsets[0].attach_to == "sb-42"
        assert ti.pulled == ["provision"]

    def test_a_handle_inside_a_wrapper_is_rendered_too(self):
        # ``.prefixed()`` is what the docs recommend for two sandboxes on one agent, and
        # pydantic-ai's wrapper declares no template_fields of its own.
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            toolsets=[
                CombinedToolset([FunctionToolset(), _attached_sandbox_toolset(TEMPLATE).prefixed("box")])
            ],
        )

        op.render_template_fields({"ti": _TaskInstanceWithHandle("sb-42")})

        assert op.toolsets[0].toolsets[1].wrapped.attach_to == "sb-42"

    def test_execute_runs_against_the_rendered_handle(self):
        """
        The whole seam: render, wrap in _LoggingToolset, pydantic-ai's for_run copy,
        attach on enter, the command on the given handle, release on exit.
        """

        backend = _AttachedRunBackend(tags={"sb-42": {OWNER_TAG: "me"}})
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            toolsets=[SandboxToolset(backend, attach_to=TEMPLATE, owner="me")],
        )
        hook = MagicMock(spec=["create_agent"])
        hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(_run_ls_then_answer_done), **kw)
        op.llm_hook = hook
        op.render_template_fields({"ti": _TaskInstanceWithHandle("sb-42")})

        result = op.execute(context=_make_context())

        assert result == "done"
        assert backend.commands == [("sb-42", "ls")]
        assert HOLDER_TAG not in backend.tags["sb-42"], "the run must release its claim"


class _EnvRecordingBackend(_AttachedRunBackend):
    """Provisions a sandbox and keeps the spec it was asked to provision with."""

    name = "env-recording"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.specs: list[SandboxSpec | None] = []

    def create(self, *, spec=None):
        self.specs.append(spec)
        return "sb-new"

    def destroy(self, sandbox):
        pass


class TestSandboxSpecEnvRenderToExecute:
    def test_execute_provisions_with_the_rendered_env(self):
        backend = _EnvRecordingBackend()
        toolset = SandboxToolset(
            backend,
            spec=SandboxSpec(env={"PREFIX": "{{ params.customer }}"}, allow_egress_to=["pypi.org"]),
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", toolsets=[toolset])
        hook = MagicMock(spec=["create_agent"])
        hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(_run_ls_then_answer_done), **kw)
        op.llm_hook = hook
        op.render_template_fields({"params": {"customer": "acme"}})

        result = op.execute(context=_make_context())

        assert result == "done"
        (spec,) = backend.specs
        assert spec.env == {"PREFIX": "acme"}
        assert list(spec.allow_egress_to) == ["pypi.org"]
        assert toolset._spec_env == {"PREFIX": "{{ params.customer }}"}


class _RefusingEnvRecordingBackend(_EnvRecordingBackend):
    name = "refusing-env-recording"

    def create(self, *, spec=None):
        refuse_open_network(spec)
        return super().create(spec=spec)


class TestSandboxCallableSpecRenderToExecute:
    @staticmethod
    def _build_op(backend):
        toolset = SandboxToolset(
            backend,
            spec=lambda ctx: SandboxSpec(block_network=ctx["params"]["offline"], env={"A": "1"}),
        )
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", toolsets=[toolset])
        hook = MagicMock(spec=["create_agent"])
        hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(_run_ls_then_answer_done), **kw)
        op.llm_hook = hook
        return op

    def test_execute_provisions_with_the_spec_the_callable_returned(self):
        backend = _EnvRecordingBackend()
        op = self._build_op(backend)
        op.render_template_fields({"params": {"offline": False}})

        assert op.execute(context=_make_context()) == "done"

        (spec,) = backend.specs
        assert spec.block_network is False
        assert spec.env == {"A": "1"}

    def test_a_backend_refusal_fails_the_task(self):
        backend = _RefusingEnvRecordingBackend()
        op = self._build_op(backend)
        op.render_template_fields({"params": {"offline": False}})

        with pytest.raises(SandboxTerminalError, match="unrestricted network"):
            op.execute(context=_make_context())


def _agent_op(model_fn, **kwargs: Any) -> AgentOperator:
    """An ``AgentOperator`` whose agent runs ``model_fn``."""
    op = AgentOperator(task_id="t", prompt="hi", llm_conn_id="c", enable_tool_logging=False, **kwargs)
    op.llm_hook = MagicMock(spec=["create_agent"])
    op.llm_hook.create_agent.side_effect = lambda **kw: Agent(FunctionModel(model_fn), **kw)
    return op


def _durable_context(store, *, try_number: int = 1) -> Any:  # a Context stand-in
    """A context with a task state store, which the durable default needs."""
    ti = _make_ti(id=f"ti-{try_number}", try_number=try_number)
    return {"task_instance": ti, "ti": ti, "task_state_store": store}


def _run_attempt_that_calls_a_tool_then_fails(store, live: dict[str, int]) -> FunctionToolset:
    """Run a durable first attempt whose ``my_tool`` call is recorded and then fails; return its toolset."""

    def my_tool() -> str:
        live["tool"] += 1
        return "tool-result"

    tools = FunctionToolset(tools=[my_tool], id="tools")
    with pytest.raises(RuntimeError, match="transient"):
        _agent_op(_tool_then_answer([True], live), retries=2, toolsets=[tools]).execute(
            context=_durable_context(store)
        )
    return tools


def _answer(messages, info) -> ModelResponse:
    return ModelResponse(parts=[TextPart(content="done")])


def _unavailable(messages, info) -> ModelResponse:
    raise ModelHTTPError(503, "primary", "unavailable")


# Agents pydantic-ai refuses only once their durable run has started, one per place it raises.
_REFUSED_ONCE_RUNNING = [
    pytest.param(
        _answer,
        BuiltForRun(SelectModel(lambda ctx: FunctionModel(_answer))),
        "The model instance",
        id="selected-model",
    ),
    pytest.param(
        _unavailable,
        BuiltForRun(ModelFallback(FunctionModel(_answer))),
        "The model instance",
        id="fallback-model",
    ),
    pytest.param(_answer, LedgerRenamedForRun(), "No capability with id 'ledger'", id="capability-renamed"),
    pytest.param(_answer, ToolsetRebuiltForRun(), "A toolset added at run time", id="toolset-rebuilt"),
]


def _run_two_attempts(store, **kwargs: Any) -> dict[str, int]:
    """Run a task that fails after its tool on try 1 and succeeds on try 2; return try 2's live calls."""
    live = {"model": 0, "tool": 0}
    fail_after_tool = [True]

    def my_tool() -> str:
        live["tool"] += 1
        return "tool-result"

    for try_number in (1, 2):
        live.update(model=0, tool=0)
        op = _agent_op(
            _tool_then_answer(fail_after_tool, live),
            toolsets=[FunctionToolset(tools=[my_tool], id="tools")],
            **kwargs,
        )
        with pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext():
            op.execute(context=_durable_context(store, try_number=try_number))
    return live


_NO_RETRIES = "the task has no retries, so no attempt would replay this one."
_BEFORE_3_3 = (
    "it is on by default only from Airflow 3.3. Before that, pass durable=True and set "
    "[common.ai] durable_cache_path."
)


_OWN_DURABILITY_REFUSED = "an AirflowDurability capability passed in capabilities cannot be used with "


def _own_durability_over_sandbox(capabilities=(), toolsets=(), **kwargs: Any) -> AgentOperator:
    """An ``AgentOperator`` that was given ``AirflowDurability`` alongside the sandbox passed here."""
    return AgentOperator(
        task_id="t",
        prompt="p",
        llm_conn_id="c",
        capabilities=[AirflowDurability(), *capabilities],
        toolsets=list(toolsets),
        **kwargs,
    )


class TestAgentOperatorOwnDurabilityOverSandbox:
    @pytest.mark.parametrize("durable", [None, False])
    @pytest.mark.parametrize("retries", [0, 2])
    @pytest.mark.parametrize(
        ("kwargs", "subject", "names_message_history"),
        [
            pytest.param({"toolsets": [_sandbox_toolset()]}, "a SandboxToolset", False, id="sandbox-toolset"),
            pytest.param(
                {"toolsets": [_attached_sandbox_toolset()]},
                "a SandboxToolset",
                False,
                id="attached-sandbox-toolset",
            ),
            pytest.param(
                {"capabilities": [OpenSandbox(image="python:3.12-slim")]},
                "the OpenSandbox capability",
                True,
                id="sandbox-capability",
            ),
            pytest.param(
                {"capabilities": [CombinedCapability([OpenSandbox(image="python:3.12-slim")])]},
                "the OpenSandbox capability",
                True,
                id="combined-sandbox-capability",
            ),
        ],
    )
    def test_it_is_refused_whether_or_not_the_task_can_retry(
        self, kwargs, subject, names_message_history, durable, retries
    ):
        with pytest.raises(ValueError, match=_OWN_DURABILITY_REFUSED + subject) as ctx:
            _own_durability_over_sandbox(retries=retries, durable=durable, **kwargs)

        assert (
            "pass a message_history whose last response names an existing sandbox" in str(ctx.value)
        ) is names_message_history
        assert "move the sandbox work into its own task" in str(ctx.value)
        assert "retries=0" not in str(ctx.value)

    def test_a_box_named_after_the_run_id_is_refused_at_load_when_get_workspace_does_not_raise(self):
        class FormattedRunNamedBox(_BoxSandbox):
            def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> _Box:
                return _Box(self.boxes, ref or WorkspaceRef(provider="box", id=f"box-{ctx.run_id}"))

        with pytest.raises(ValueError, match=_OWN_DURABILITY_REFUSED + "the FormattedRunNamedBox capability"):
            _own_durability_over_sandbox(capabilities=[FormattedRunNamedBox({})])

    @pytest.mark.parametrize("sandbox", [_sandbox_toolset(), _attached_sandbox_toolset()])
    def test_durable_true_reports_that_it_attaches_the_capability_itself(self, sandbox):
        with pytest.raises(ValueError, match="durable=True attaches AirflowDurability itself"):
            _own_durability_over_sandbox(toolsets=[sandbox], retries=2, durable=True)

    def test_a_templated_agent_params_is_checked_when_the_task_runs(self):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            retries=0,
            durable=False,
            agent_params="{{ params.agent }}",
        )
        op.agent_params = {"capabilities": [AirflowDurability(), OpenSandbox(image="python:3.12-slim")]}

        with pytest.raises(
            AirflowFailException, match=_OWN_DURABILITY_REFUSED + "the OpenSandbox capability"
        ):
            op._decide_durable(_durable_context(None))

    @pytest.mark.parametrize(
        ("history", "refused"),
        [
            pytest.param(_BOX_HISTORY, False, id="last-response-names-a-sandbox"),
            pytest.param([*_BOX_HISTORY, ModelResponse(parts=[TextPart("ok")])], True, id="it-names-none"),
        ],
    )
    @pytest.mark.parametrize("retries", [0, 2])
    def test_a_message_history_is_checked_when_the_task_runs(self, history, refused, retries):
        op = _own_durability_over_sandbox(
            capabilities=[_BoxSandbox({})],
            retries=retries,
            durable=False,
            message_history=ModelMessagesTypeAdapter.dump_json(history).decode(),
        )

        with pytest.raises(AirflowFailException, match=_OWN_DURABILITY_REFUSED) if refused else nullcontext():
            op._decide_durable(_durable_context(None))

    @pytest.mark.parametrize("retries", [0, 2])
    def test_a_workspace_that_is_not_recreated_each_run_is_accepted(self, retries):
        op = _own_durability_over_sandbox(capabilities=[LocalWorkspace("/")], retries=retries)

        op._decide_durable(_durable_context(None))

        assert op._is_durable_run is False


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="durable execution is on by default only from Airflow 3.3")
class TestAgentOperatorDurableByDefault:
    def test_a_task_that_can_retry_replays_what_the_failed_attempt_completed(
        self, task_state_store_accessor, caplog
    ):
        with caplog.at_level(logging.INFO):
            live = _run_two_attempts(task_state_store_accessor, retries=2)

        # The retry replays model step 0 and the tool call; only the step that failed runs live.
        assert live == {"model": 1, "tool": 0}
        assert "Durable (on by default): replayed 2 steps" in caplog.text
        assert "Durable execution is off" not in caplog.text
        assert not [key for key in task_state_store_accessor.data if key.startswith("__commonai_durable__")]

    @pytest.mark.skipif(
        not AIRFLOW_V_3_4_PLUS, reason="a retry policy retries a task without retries from 3.4"
    )
    def test_a_retry_policy_counts_as_retries(self, task_state_store_accessor):
        live = _run_two_attempts(
            task_state_store_accessor, retries=0, retry_policy=ExceptionRetryPolicy(rules=[])
        )

        assert live == {"model": 1, "tool": 0}

    def test_a_task_without_retries_runs_everything_again_and_says_why(
        self, task_state_store_accessor, caplog
    ):
        with caplog.at_level(logging.INFO):
            live = _run_two_attempts(task_state_store_accessor, retries=0)

        assert live == {"model": 2, "tool": 1}
        assert "Durable execution is off for this task: the task has no retries" in caplog.text

    @pytest.mark.parametrize(
        ("v3_3_plus", "v3_4_plus", "retries", "has_retry_policy", "reason"),
        [
            pytest.param(True, True, 0, False, _NO_RETRIES, id="3.4-no-retries"),
            pytest.param(True, True, 0, True, None, id="3.4-retry-policy"),
            pytest.param(True, False, 0, True, _NO_RETRIES, id="3.3-retry-policy"),
            pytest.param(True, False, 2, False, None, id="3.3-retries"),
            pytest.param(False, False, 2, False, _BEFORE_3_3, id="3.2-retries"),
        ],
    )
    def test_whether_a_task_can_retry_depends_on_the_airflow_version(
        self, task_state_store_accessor, v3_3_plus, v3_4_plus, retries, has_retry_policy, reason
    ):
        retry_policy = ExceptionRetryPolicy(rules=[]) if has_retry_policy else None
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", retries=retries, retry_policy=retry_policy
        )

        with (
            patch("airflow.providers.common.ai.operators.agent.AIRFLOW_V_3_3_PLUS", v3_3_plus),
            patch("airflow.providers.common.ai.operators.agent.AIRFLOW_V_3_4_PLUS", v3_4_plus),
        ):
            why = op._why_not_durable_by_default(_durable_context(task_state_store_accessor), run_id="ti-1")

        assert why == reason

    def test_durable_false_runs_everything_again(self, task_state_store_accessor, caplog):
        with caplog.at_level(logging.INFO):
            live = _run_two_attempts(task_state_store_accessor, retries=2, durable=False)

        assert live == {"model": 2, "tool": 1}
        assert "Durable" not in caplog.text

    @pytest.mark.parametrize(
        ("kwargs", "reason"),
        [
            pytest.param(
                {"toolsets": [PydanticAIMCPToolset("http://mcp.example.com/mcp")]},
                "durable execution needs a unique id on every MCPToolset",
                id="mcp-without-id",
            ),
            pytest.param(
                {"toolsets": [_sandbox_toolset()]},
                "durable execution cannot be used with a SandboxToolset",
                id="sandbox",
            ),
            pytest.param(
                {"capabilities": [CombinedCapability([Toolset(_sandbox_toolset())])]},
                "durable execution cannot be used with a SandboxToolset",
                id="sandbox-inside-combined-capability",
            ),
            pytest.param(
                {"capabilities": [PrefixTools(wrapped=Toolset(_sandbox_toolset()), prefix="x")]},
                "durable execution cannot be used with a SandboxToolset",
                id="sandbox-inside-wrapper-capability",
            ),
            pytest.param(
                {"capabilities": [Capability(toolsets=[_sandbox_toolset()])]},
                "durable execution cannot be used with a SandboxToolset",
                id="sandbox-in-capability-toolsets",
            ),
            pytest.param(
                {"capabilities": [OpenSandbox(image="python:3.12-slim")]},
                "durable execution cannot be used with the OpenSandbox capability",
                id="harness-sandbox",
            ),
            pytest.param(
                {"capabilities": [Toolset(_build_forecast_tools)]},
                "a Toolset capability builds its toolset when the run starts",
                id="toolset-capability-built-per-run",
            ),
            pytest.param(
                {"capabilities": [PrefixTools(wrapped=Toolset(FunctionToolset()), prefix="x")]},
                "a toolset without an id sits inside a combined or wrapper capability",
                id="toolset-inside-wrapper-capability",
            ),
        ],
    )
    def test_where_the_default_cannot_apply_it_is_off_and_the_log_says_why(
        self, task_state_store_accessor, caplog, kwargs, reason
    ):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", retries=2, **kwargs)

        with caplog.at_level(logging.INFO):
            op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is False
        assert "Durable execution is off for this task: " in caplog.text
        assert reason in caplog.text
        # The task never set durable=True, so the reason does not tell it to drop it.
        assert "durable=True" not in caplog.text

    def test_a_retry_with_a_sandbox_capability_writes_its_files_again(self, task_state_store_accessor):
        """The retry gets a new sandbox; replaying the first attempt's write would leave it empty."""
        boxes: dict[str, list[str]] = {}
        fail_after_save = [True]

        def model_fn(messages, info):
            match sum(isinstance(m, ModelResponse) for m in messages):
                case 0:
                    return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
                case 1 if fail_after_save[0]:
                    fail_after_save[0] = False
                    raise RuntimeError("transient model failure")
                case 1:
                    return ModelResponse(parts=[ToolCallPart("list_files", {})])
            return ModelResponse(parts=[TextPart(str(messages[-1].parts[-1].content))])

        for try_number in (1, 2):
            op = _agent_op(
                model_fn, retries=2, capabilities=[_BoxSandbox(boxes)], toolsets=[_box_tools(boxes)]
            )
            with pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext():
                output = op.execute(
                    context=_durable_context(task_state_store_accessor, try_number=try_number)
                )

        assert output == "['report.md']"
        assert boxes == {"box-1": ["report.md"], "box-2": ["report.md"]}

    @pytest.mark.parametrize(
        ("history", "durable"),
        [
            pytest.param(_BOX_HISTORY, True, id="last-response-names-a-sandbox"),
            pytest.param(
                [*_BOX_HISTORY, ModelRequest(parts=[UserPromptPart("again")])],
                True,
                id="a-request-follows-that-response",
            ),
            pytest.param(
                [*_BOX_HISTORY, ModelResponse(parts=[TextPart("ok")])],
                False,
                id="only-an-earlier-response-does",
            ),
        ],
    )
    def test_the_default_follows_the_sandbox_the_last_response_names(
        self, task_state_store_accessor, history, durable
    ):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            retries=2,
            message_history=ModelMessagesTypeAdapter.dump_json(history).decode(),
            capabilities=[_BoxSandbox({})],
        )

        op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is durable

    @pytest.mark.parametrize("durable", [None, True])
    def test_a_retry_with_a_sandbox_a_function_builds_never_replays(self, task_state_store_accessor, durable):
        """The operator cannot see the sandbox, but pydantic-ai refuses the durable run before any step."""
        boxes: dict[str, list[str]] = {}
        calls = []

        def model_fn(messages, info):
            calls.append(len(messages))
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
            if len(calls) == 2:
                raise RuntimeError("transient model failure")
            if len(messages) == 3:
                return ModelResponse(parts=[ToolCallPart("list_files", {})])
            return ModelResponse(parts=[TextPart(str(messages[-1].parts[-1].content))])

        def attempt(try_number: int) -> Any:
            op = _agent_op(
                model_fn,
                retries=2,
                durable=durable,
                capabilities=[lambda ctx: _BoxSandbox(boxes)],
                toolsets=[_box_tools(boxes)],
            )
            return op.execute(context=_durable_context(task_state_store_accessor, try_number=try_number))

        if durable:
            with pytest.raises(UserError, match="need to have a unique `id`"):
                attempt(1)
            assert calls == []
            return
        with pytest.raises(RuntimeError, match="transient"):
            attempt(1)
        assert attempt(2) == "['report.md']"
        assert boxes == {"box-1": ["report.md"], "box-2": ["report.md"]}

    def test_a_retry_in_the_sandbox_the_history_names_replays_its_writes(self, task_state_store_accessor):
        boxes: dict[str, list[str]] = {"box-1": []}
        fail_after_save = [True]

        def model_fn(messages, info):
            # The history holds one response of its own.
            match sum(isinstance(m, ModelResponse) for m in messages) - 1:
                case 0:
                    return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
                case 1 if fail_after_save[0]:
                    fail_after_save[0] = False
                    raise RuntimeError("transient model failure")
                case 1:
                    return ModelResponse(parts=[ToolCallPart("list_files", {})])
            return ModelResponse(parts=[TextPart(str(messages[-1].parts[-1].content))])

        for try_number in (1, 2):
            op = _agent_op(
                model_fn,
                retries=2,
                message_history=_BOX_HISTORY,
                capabilities=[_BoxSandbox(boxes)],
                toolsets=[_box_tools(boxes)],
            )
            with pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext():
                output = op.execute(
                    context=_durable_context(task_state_store_accessor, try_number=try_number)
                )

        assert output == "['report.md']"
        assert boxes == {"box-1": ["report.md"]}

    @pytest.mark.parametrize(
        ("capability", "durable", "reason"),
        [
            pytest.param(
                _RunLabelledSandbox,
                False,
                "_RunLabelledSandbox capability, which creates a new sandbox",
                id="new-sandbox-labelled-with-the-run-id",
            ),
            pytest.param(_RunNamedBox, True, None, id="box-named-after-the-run-id"),
            pytest.param(
                _AgentBoundSandbox,
                False,
                "get_workspace() of the _AgentBoundSandbox capability raised RuntimeError",
                id="still-raises",
            ),
        ],
    )
    def test_the_default_asks_a_sandbox_capability_with_the_run_id(
        self, task_state_store_accessor, caplog, capability, durable, reason
    ):
        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c", retries=2, capabilities=[capability({})])

        with caplog.at_level(logging.INFO):
            op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is durable
        if reason is not None:
            assert reason in op._durable_off_reason
        assert sum("get_workspace()" in m for m in caplog.messages) <= 1
        assert not any("no credentials here" in m for m in caplog.messages)

    def test_durable_true_refuses_a_sandbox_labelled_with_the_run_id_when_the_task_runs(self):
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=[_RunLabelledSandbox({})]
        )

        with pytest.raises(AirflowFailException, match="_RunLabelledSandbox capability, which creates"):
            op._decide_durable(_durable_context(None))

    def test_durable_true_runs_on_when_get_workspace_still_raises(self, caplog):
        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=[_AgentBoundSandbox({})]
        )
        caplog.clear()

        with caplog.at_level(logging.WARNING):
            op._decide_durable(_durable_context(None))

        assert op._is_durable_run is True
        (message,) = [m for m in caplog.messages if "get_workspace()" in m]
        assert "_AgentBoundSandbox capability raised RuntimeError" in message
        assert (
            "Durable execution stays on; if this capability creates a sandbox, pass durable=False" in message
        )
        assert not any("no credentials here" in m for m in caplog.messages)

    def test_own_durability_over_a_sandbox_labelled_with_the_run_id_fails_the_task(self):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            capabilities=[AirflowDurability(), _RunLabelledSandbox({})],
        )

        with pytest.raises(AirflowFailException, match="AirflowDurability capability"):
            op._decide_durable(_durable_context(None))

    def test_own_durability_over_a_capability_that_raises_suggests_removing_it(self, caplog):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            capabilities=[AirflowDurability(), _AgentBoundSandbox({})],
        )
        caplog.clear()

        with caplog.at_level(logging.WARNING):
            op._decide_durable(_durable_context(None))

        (message,) = [m for m in caplog.messages if "get_workspace()" in m]
        assert "If it creates a sandbox, remove the AirflowDurability capability" in message

    def test_a_capability_that_raises_before_a_fixed_workspace_turns_the_default_off(
        self, task_state_store_accessor
    ):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            retries=2,
            capabilities=[_BrokenSandbox(), LocalWorkspace("/")],
        )

        op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is False

    def test_a_history_that_names_a_sandbox_keeps_the_default_on_when_get_workspace_raises(
        self, task_state_store_accessor
    ):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            retries=2,
            message_history=ModelMessagesTypeAdapter.dump_json(_BOX_HISTORY).decode(),
            capabilities=[_BrokenSandbox()],
        )

        op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is True

    def test_a_retry_in_a_new_sandbox_labelled_with_the_run_id_writes_its_files_again(
        self, task_state_store_accessor
    ):
        boxes: dict[str, list[str]] = {}
        fail_after_save = [True]

        def model_fn(messages, info):
            match len(messages):
                case 1:
                    return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
                case 3 if fail_after_save[0]:
                    fail_after_save[0] = False
                    raise RuntimeError("transient model failure")
                case 3:
                    return ModelResponse(parts=[ToolCallPart("list_files", {})])
            return ModelResponse(parts=[TextPart(str(messages[-1].parts[-1].content))])

        for try_number in (1, 2):
            op = _agent_op(
                model_fn,
                retries=2,
                capabilities=[_RunLabelledSandbox(boxes)],
                toolsets=[_box_tools(boxes)],
            )
            with pytest.raises(RuntimeError, match="transient") if try_number == 1 else nullcontext():
                output = op.execute(
                    context=_durable_context(task_state_store_accessor, try_number=try_number)
                )

        assert output == "['report.md']"
        assert boxes == {"box-1": ["report.md"], "box-2": ["report.md"]}

    def test_a_default_turned_off_by_a_raising_get_workspace_keeps_an_earlier_journal(
        self, task_state_store_accessor
    ):
        boxes: dict[str, list[str]] = {}
        fail_after_save = [True]

        def model_fn(messages, info):
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
            if fail_after_save[0]:
                fail_after_save[0] = False
                raise RuntimeError("transient model failure")
            return ModelResponse(parts=[TextPart("done")])

        def attempt(try_number: int) -> Any:
            op = _agent_op(
                model_fn,
                retries=2,
                capabilities=[_AgentBoundSandbox(boxes)],
                toolsets=[_box_tools(boxes)],
            )
            return op.execute(context=_durable_context(task_state_store_accessor, try_number=try_number))

        with (
            patch(
                "airflow.providers.common.ai.operators.agent._find_fresh_sandbox_capability",
                autospec=True,
                return_value=(None, None),
            ),
            pytest.raises(RuntimeError, match="transient"),
        ):
            attempt(1)

        with pytest.raises(
            DurableJournalError,
            match=(
                "_AgentBoundSandbox capability raised.*Fix what makes it raise, pass durable=False if it "
                "creates a sandbox, or pass durable=True if it does not"
            ),
        ):
            attempt(2)
        assert boxes == {"box-1": ["report.md"]}

    def test_a_retry_across_the_upgrade_that_refuses_a_sandbox_capability_fails(
        self, task_state_store_accessor
    ):
        """An attempt from before the check journaled its steps; the retry neither replays nor repeats them."""
        boxes: dict[str, list[str]] = {}
        fail_after_save = [True]

        def model_fn(messages, info):
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("save", {"name": "report.md"})])
            if fail_after_save[0]:
                fail_after_save[0] = False
                raise RuntimeError("transient model failure")
            return ModelResponse(parts=[TextPart("done")])

        def attempt(try_number: int, **kwargs: Any) -> Any:
            op = _agent_op(
                model_fn, retries=2, capabilities=[_BoxSandbox(boxes)], toolsets=[_box_tools(boxes)], **kwargs
            )
            return op.execute(context=_durable_context(task_state_store_accessor, try_number=try_number))

        with (
            patch(
                "airflow.providers.common.ai.operators.agent._find_fresh_sandbox_capability",
                autospec=True,
                return_value=(None, None),
            ),
            pytest.raises(RuntimeError, match="transient"),
        ):
            attempt(1)
        assert [key for key in task_state_store_accessor.data if key.startswith(DURABLE_KEY_PREFIX)]

        with pytest.raises(DurableJournalError, match="_BoxSandbox capability.*Pass durable=False"):
            attempt(2)
        assert boxes == {"box-1": ["report.md"]}

        assert attempt(3, durable=False) == "done"
        assert boxes == {"box-1": ["report.md"], "box-2": ["report.md"]}

    def test_an_airflow_durability_capability_passed_in_journals_on_its_own(
        self, task_state_store_accessor, caplog
    ):
        op = _agent_op(_answer, retries=2, capabilities=[AirflowDurability(name="analyst")])

        with caplog.at_level(logging.INFO):
            assert op.execute(context=_durable_context(task_state_store_accessor)) == "done"

        assert op._is_durable_run is False
        assert "Durable execution is left to the AirflowDurability capability" in caplog.text
        capabilities = op.llm_hook.create_agent.call_args.kwargs["capabilities"]
        assert len([c for c in capabilities if isinstance(c, AirflowDurability)]) == 1

    def test_a_context_without_a_task_state_store_turns_it_off(self, caplog):
        op = _agent_op(_answer, retries=2)

        with caplog.at_level(logging.INFO):
            assert op.execute(context=_make_context()) == "done"

        assert op._is_durable_run is False
        assert "the task's context has no task state store" in caplog.text

    def test_a_toolset_inside_a_combined_capability_still_runs(self, task_state_store_accessor, caplog):
        """Durable execution would fail every attempt on the toolset without an id, so the default leaves it off."""

        def lookup() -> str:
            return "found"

        def model_fn(messages, info):
            if any(isinstance(p, ToolReturnPart) for m in messages for p in m.parts):
                return ModelResponse(parts=[TextPart(content="done")])
            return ModelResponse(parts=[ToolCallPart(tool_name="lookup", args={})])

        op = _agent_op(
            model_fn, retries=2, capabilities=[CombinedCapability([Toolset(FunctionToolset(tools=[lookup]))])]
        )

        with caplog.at_level(logging.INFO):
            assert op.execute(context=_durable_context(task_state_store_accessor)) == "done"

        assert "a toolset without an id sits inside a combined or wrapper capability" in caplog.text

    def test_a_capability_pydantic_ai_refuses_under_durable_execution_still_runs(
        self, task_state_store_accessor, caplog
    ):
        """pydantic-ai refuses a capability with durable operations and no id when it builds a durable agent."""
        op = _agent_op(_answer, retries=2, capabilities=[IdlessLedger()])

        with caplog.at_level(logging.INFO):
            assert op.execute(context=_durable_context(task_state_store_accessor)) == "done"

        assert op._is_durable_run is False
        assert (
            "Durable execution is off for this task: Capability 'IdlessLedger' contributes durable"
            in caplog.text
        )

    def test_a_capability_pydantic_ai_refuses_after_an_earlier_attempt_ran_a_tool_still_fails(
        self, task_state_store_accessor, caplog
    ):
        """The Dag changed between attempts; running without durable execution would call the tool again."""
        live = {"model": 0, "tool": 0}
        fail_after_tool = [True]

        def my_tool() -> str:
            live["tool"] += 1
            return "tool-result"

        def attempt(try_number: int, **kwargs: Any) -> None:
            op = _agent_op(
                _tool_then_answer(fail_after_tool, live),
                retries=2,
                toolsets=[FunctionToolset(tools=[my_tool], id="tools")],
                **kwargs,
            )
            op.execute(context=_durable_context(task_state_store_accessor, try_number=try_number))

        with pytest.raises(RuntimeError, match="transient"):
            attempt(1)
        journal = dict(task_state_store_accessor.data)

        with (
            caplog.at_level(logging.INFO),
            pytest.raises(UserError, match="contributes durable operations and needs an explicit"),
        ):
            attempt(2, capabilities=[IdlessLedger()])

        assert live["tool"] == 1
        assert "could repeat, so the task fails. Pass durable=False" in caplog.text
        assert "Durable execution is off" not in caplog.text
        assert "durable=True" not in caplog.text
        # Kept, so a retry of the Dag changed back replays it.
        assert task_state_store_accessor.data == journal

    def test_a_capability_pydantic_ai_refuses_deletes_the_run_id_an_earlier_attempt_left(
        self, task_state_store_accessor, caplog
    ):
        """An earlier attempt that stored its run id and recorded nothing left nothing to repeat."""
        op = _agent_op(_answer, retries=2, capabilities=[IdlessLedger()])
        context = _durable_context(task_state_store_accessor, try_number=2)
        DurableJournal(op._build_durable_storage(context)).get_run_id(default="ti-1")

        with caplog.at_level(logging.INFO):
            assert op.execute(context=context) == "done"

        assert "Durable execution is off for this task: Capability 'IdlessLedger'" in caplog.text
        assert not [key for key in task_state_store_accessor.data if key.startswith(DURABLE_KEY_PREFIX)]

    def test_a_build_error_unrelated_to_durable_execution_is_not_logged_as_its_reason(
        self, task_state_store_accessor, caplog
    ):
        op = _agent_op(_answer, retries=2)
        op.llm_hook.create_agent.side_effect = UserError("Set the OPENAI_API_KEY environment variable")

        with caplog.at_level(logging.INFO), pytest.raises(UserError, match="OPENAI_API_KEY"):
            op.execute(context=_durable_context(task_state_store_accessor))

        assert "Durable execution is off" not in caplog.text

    def test_durable_true_keeps_pydantic_ais_refusal(self, task_state_store_accessor):
        op = _agent_op(_answer, retries=2, durable=True, capabilities=[IdlessLedger()])

        with pytest.raises(UserError, match="contributes durable operations and needs an explicit"):
            op.execute(context=_durable_context(task_state_store_accessor))

    @pytest.mark.parametrize(("model_fn", "capability", "refusal"), _REFUSED_ONCE_RUNNING)
    def test_a_run_pydantic_ai_refuses_under_durable_execution_still_runs(
        self, task_state_store_accessor, caplog, model_fn, capability, refusal
    ):
        """pydantic-ai refuses these agents only once the durable run reaches what changed."""
        op = _agent_op(model_fn, retries=2, capabilities=[capability])

        with caplog.at_level(logging.INFO):
            assert op.execute(context=_durable_context(task_state_store_accessor)) == "done"

        assert op._is_durable_run is False
        assert (
            f"Durable execution is off for this task, and the agent runs again without it: {refusal}"
            in caplog.text
        )
        assert "LLM run failed" not in caplog.text
        assert "Durable (on by default)" not in caplog.text
        assert not [key for key in task_state_store_accessor.data if key.startswith(DURABLE_KEY_PREFIX)]

    @pytest.mark.parametrize(("model_fn", "capability", "refusal"), _REFUSED_ONCE_RUNNING)
    def test_durable_true_keeps_pydantic_ais_refusal_of_a_run(
        self, task_state_store_accessor, model_fn, capability, refusal
    ):
        """The default recognises these refusals by where pydantic-ai raises them, which this pins."""
        op = _agent_op(model_fn, retries=2, durable=True, capabilities=[capability])

        with pytest.raises(UserError, match=refusal) as raised:
            op.execute(context=_durable_context(task_state_store_accessor))

        assert _raised_by_durable_execution(raised.value)

    @pytest.mark.parametrize(
        "switch", ["fallback-instance", "fallback-name", "selected-model", "picked-model"]
    )
    def test_an_agent_that_moves_to_another_model_after_a_tool_ran_runs_without_durable_execution(
        self, task_state_store_accessor, caplog, switch
    ):
        """The default must not fail what ``durable=False`` runs: such an agent cannot be durable at all."""
        calls = {"tool": 0, "backup": 0}

        def look_up() -> str:
            calls["tool"] += 1
            return "tool-result"

        def answer_as_backup(messages, info):
            calls["backup"] += 1
            return ModelResponse(parts=[TextPart(content="done")])

        def call_tool_then_fail(messages, info):
            if any(isinstance(p, ToolReturnPart) for m in messages for p in m.parts):
                raise ModelHTTPError(503, "primary", "unavailable")
            return ModelResponse(parts=[ToolCallPart(tool_name="look_up", args={})])

        backup = FunctionModel(answer_as_backup)
        pick = lambda ctx: backup if ctx.run_step > 1 else ctx.model
        capability, reason = {
            "fallback-instance": (ModelFallback(backup), "ModelFallback capability moves a request"),
            "fallback-name": (ModelFallback("test"), "ModelFallback capability moves a request"),
            "selected-model": (SelectModel(pick), "SelectModel capability picks the model"),
            "picked-model": (PicksModel(pick), "PicksModel capability picks the model"),
        }[switch]
        op = _agent_op(
            call_tool_then_fail,
            retries=2,
            toolsets=[FunctionToolset(tools=[look_up], id="tools")],
            capabilities=[capability],
        )

        with caplog.at_level(logging.INFO):
            result = op.execute(context=_durable_context(task_state_store_accessor))

        assert result == "done" or switch == "fallback-name"
        assert calls["tool"] == 1
        assert op._is_durable_run is False
        assert f"Durable execution is off for this task: a {reason}" in caplog.text
        assert "LLM run failed" not in caplog.text
        assert not [key for key in task_state_store_accessor.data if key.startswith(DURABLE_KEY_PREFIX)]

    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(SelectModel(lambda ctx: FunctionModel(_answer)), id="selected-model"),
            pytest.param(PicksModel(lambda ctx: FunctionModel(_answer)), id="custom-capability"),
            pytest.param(CombinedCapability([SelectModel(lambda ctx: FunctionModel(_answer))]), id="nested"),
        ],
    )
    def test_an_agent_with_tool_discovery_and_a_model_switch_runs_without_durable_execution(
        self, task_state_store_accessor, capability
    ):
        """Discovering the tools ran a step before the switch, so a refusal at the switch would be kept."""

        def ping() -> str:
            return "pong"

        op = _agent_op(
            _answer,
            retries=2,
            toolsets=[DynamicToolset(lambda ctx: FunctionToolset(tools=[ping], id="inner"), id="remote")],
            capabilities=[capability],
        )

        assert op.execute(context=_durable_context(task_state_store_accessor)) == "done"

        assert op._is_durable_run is False

    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(Thinking(), id="selects-no-model"),
            pytest.param(PicksModel("test"), id="selects-a-model-name"),
        ],
    )
    def test_a_capability_that_selects_no_model_instance_stays_durable(
        self, task_state_store_accessor, capability
    ):
        op = _agent_op(_answer, retries=2, capabilities=[capability])

        op._decide_durable(_durable_context(task_state_store_accessor))

        assert op._is_durable_run is True

    def test_durable_true_keeps_a_model_switch(self, task_state_store_accessor):
        """``durable=True`` asked for durable execution, so a switch to a model instance stays pydantic-ai's refusal."""
        op = _agent_op(
            _answer, retries=2, durable=True, capabilities=[SelectModel(lambda ctx: FunctionModel(_answer))]
        )

        with pytest.raises(UserError, match="The model instance"):
            op.execute(context=_durable_context(task_state_store_accessor))

    def test_a_run_again_without_durable_reports_one_run(self, task_state_store_accessor, caplog):
        """The refused run sent no request, so one request fits the limit and the run's ids are this attempt's."""
        conversation_ids = []

        def answer(messages, info):
            conversation_ids.append(messages[0].conversation_id)
            return ModelResponse(parts=[TextPart(content="done")])

        op = _agent_op(
            answer,
            retries=2,
            usage_limits=UsageLimits(request_limit=1),
            capabilities=[BuiltForRun(SelectModel(lambda ctx: FunctionModel(answer)))],
        )
        context = _durable_context(task_state_store_accessor)

        with caplog.at_level(logging.INFO):
            assert op.execute(context=context) == "done"

        pushed = {c.kwargs["key"]: c.kwargs["value"] for c in context["ti"].xcom_push.call_args_list}
        assert pushed["run_id"] == "ti-1"
        assert pushed["usage"]["requests"] == 1
        # The durable run's conversation is named after its run id; the second run starts its own.
        assert len(conversation_ids) == 1
        assert conversation_ids[0] != "ti-1"
        assert caplog.text.count("LLM run complete") == 1

    def test_a_run_again_without_durable_that_fails_keeps_only_the_usage_record(
        self, task_state_store_accessor, caplog
    ):
        """The retry finds no journal of the refused run, and the usage both runs spent."""
        op = _agent_op(
            _answer,
            retries=2,
            usage_limits=UsageLimits(request_limit=5),
            capabilities=[BuiltForRun(SelectModel(lambda ctx: FunctionModel(_unavailable)))],
        )

        with caplog.at_level(logging.INFO), pytest.raises(ModelHTTPError):
            op.execute(context=_durable_context(task_state_store_accessor))

        assert list(task_state_store_accessor.data) == [USAGE_BUDGET_KEY]
        assert caplog.text.count("LLM run failed") == 1

    @pytest.mark.parametrize(
        ("tool_raises", "tool_metadata"),
        [
            pytest.param(None, None, id="returned"),
            pytest.param(ModelRetry("try again"), None, id="asked-model-to-retry"),
            pytest.param(RuntimeError("boom"), None, id="raised-and-a-hook-recovered"),
            pytest.param(None, {"airflow": False}, id="not-journaled"),
        ],
    )
    def test_a_run_refused_after_a_tool_ran_still_fails(
        self, task_state_store_accessor, caplog, tool_raises, tool_metadata
    ):
        """Running it again without durable execution would call the tool again, however its call ended."""
        calls = []

        def lookup() -> str:
            calls.append("lookup")
            if tool_raises is not None:
                raise tool_raises
            return "found"

        def model_fn(messages, info):
            return ModelResponse(parts=[ToolCallPart(tool_name="lookup", args={})])

        class Recover(AbstractCapability):
            async def on_tool_execute_error(self, ctx, *, call, tool_def, args, error):
                return "recovered"

        routed = FunctionModel(_answer)
        capabilities: list[AbstractCapability] = [
            BuiltForRun(SelectModel(lambda ctx: routed if ctx.run_step > 1 else ctx.model))
        ]
        if isinstance(tool_raises, RuntimeError):
            capabilities.append(Recover())
        op = _agent_op(
            model_fn,
            retries=2,
            toolsets=[FunctionToolset(tools=[lookup], id="tools", metadata=tool_metadata)],
            capabilities=capabilities,
        )

        with caplog.at_level(logging.INFO), pytest.raises(UserError, match="was not registered"):
            op.execute(context=_durable_context(task_state_store_accessor))

        assert calls == ["lookup"]
        assert "Durable execution is off" not in caplog.text
        assert "running it again without durable execution could repeat steps that already ran" in (
            caplog.text
        )

    def test_a_run_refused_in_a_step_that_already_acted_still_fails(self, task_state_store_accessor, caplog):
        """pydantic-ai refuses the model the durable hook returns after the hook has run, so nothing was recorded."""
        router = RouterThatActs()
        op = _agent_op(_answer, retries=2, capabilities=[router])

        with caplog.at_level(logging.INFO), pytest.raises(UserError, match="hook replaced"):
            op.execute(context=_durable_context(task_state_store_accessor))

        assert router.actions == ["routed"]
        assert "could repeat steps that already ran" in caplog.text

    def test_a_run_refused_after_an_earlier_attempt_started_it_still_fails(
        self, task_state_store_accessor, caplog
    ):
        """The earlier attempt's steps would run again live, here after the Dag changed between attempts."""

        def transient(messages, info):
            raise RuntimeError("transient")

        with pytest.raises(RuntimeError, match="transient"):
            _agent_op(transient, retries=2).execute(context=_durable_context(task_state_store_accessor))
        op = _agent_op(
            _answer,
            retries=2,
            capabilities=[BuiltForRun(SelectModel(lambda ctx: FunctionModel(_answer)))],
        )

        with caplog.at_level(logging.INFO), pytest.raises(UserError, match="was not registered"):
            op.execute(context=_durable_context(task_state_store_accessor, try_number=2))

        assert "could repeat steps that already ran" in caplog.text

    @pytest.mark.parametrize(
        ("changed", "reason"),
        [
            pytest.param(
                {"capabilities": [SelectModel(lambda ctx: FunctionModel(_answer))]},
                "SelectModel capability picks the model",
                id="selected-model",
            ),
            pytest.param(
                {"capabilities": [ModelFallback(FunctionModel(_answer))]},
                "ModelFallback capability moves a request",
                id="fallback",
            ),
            pytest.param(
                {"capabilities": [CombinedCapability([Toolset(FunctionToolset(tools=[]))])]},
                "a toolset without an id sits inside a combined or wrapper capability",
                id="toolset-without-id",
            ),
            pytest.param({"retries": 0}, "the task has no retries", id="retries-lowered"),
        ],
    )
    def test_a_default_that_turns_off_after_an_earlier_attempt_called_a_tool_fails_the_task(
        self, task_state_store_accessor, caplog, changed, reason
    ):
        """The Dag changed between attempts: running live would call the tool the journal already holds."""
        live = {"model": 0, "tool": 0}
        tools = _run_attempt_that_calls_a_tool_then_fails(task_state_store_accessor, live)
        op = _agent_op(_tool_then_answer([False], live), **{"retries": 2, "toolsets": [tools], **changed})

        with caplog.at_level(logging.INFO), pytest.raises(DurableJournalError, match="durable=False") as err:
            op.execute(context=_durable_context(task_state_store_accessor, try_number=2))

        assert "get_workspace()" not in str(err.value)

        assert live["tool"] == 1
        assert reason in caplog.text
        assert [key for key in task_state_store_accessor.data if key.startswith(DURABLE_KEY_PREFIX)]

    def test_a_default_that_turns_off_after_an_earlier_attempt_failed_its_first_request_fails_the_task(
        self, task_state_store_accessor
    ):
        """A step that raised before it was recorded cannot be told from none, so the attempt counts."""
        with pytest.raises(ModelHTTPError):
            _agent_op(_unavailable, retries=2).execute(context=_durable_context(task_state_store_accessor))
        op = _agent_op(_answer, retries=2, capabilities=[ModelFallback(FunctionModel(_answer))])

        with pytest.raises(DurableJournalError, match="started an agent run"):
            op.execute(context=_durable_context(task_state_store_accessor, try_number=2))

    def test_durable_false_runs_live_after_an_earlier_attempt_called_a_tool(self, task_state_store_accessor):
        live = {"model": 0, "tool": 0}
        tools = _run_attempt_that_calls_a_tool_then_fails(task_state_store_accessor, live)
        op = _agent_op(
            _tool_then_answer([False], live),
            retries=2,
            durable=False,
            toolsets=[tools],
            capabilities=[SelectModel(lambda ctx: ctx.model)],
        )

        assert op.execute(context=_durable_context(task_state_store_accessor, try_number=2)) == "done"
        assert live["tool"] == 2

    def test_a_user_error_the_agent_raises_itself_is_not_taken_for_a_refusal(
        self, task_state_store_accessor, caplog
    ):
        requests = []

        def model_fn(messages, info):
            requests.append(info)
            raise UserError("Set the OPENAI_API_KEY environment variable")

        op = _agent_op(model_fn, retries=2)

        with caplog.at_level(logging.INFO), pytest.raises(UserError, match="OPENAI_API_KEY"):
            op.execute(context=_durable_context(task_state_store_accessor))

        assert len(requests) == 1
        assert "Durable execution is off" not in caplog.text

    def test_durable_true_loads_a_capability_whose_toolset_needs_worker_credentials(self):
        """The Dag loads where the capability's secret is missing; the worker, which has it, checks it."""

        class NeedsWorkerKey(AbstractCapability):
            def get_toolset(self):
                return FunctionToolset(id="worker", tools=[os.environ["WORKER_ONLY_KEY"].upper])

        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", durable=True, capabilities=[NeedsWorkerKey()]
        )

        assert op.durable is True

    def test_durable_true_refuses_a_sandbox_a_capability_contributes_when_the_dag_loads(self):
        with pytest.raises(ValueError, match="durable execution cannot be used with a SandboxToolset"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                capabilities=[Capability(toolsets=[_sandbox_toolset()])],
            )

    def test_durable_true_refuses_a_toolset_inside_a_combined_capability_when_the_dag_loads(self):
        with pytest.raises(ValueError, match="a toolset without an id sits inside a combined"):
            AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="c",
                durable=True,
                capabilities=[CombinedCapability([Toolset(FunctionToolset())])],
            )

    @pytest.mark.parametrize("durable", [None, True])
    def test_a_model_response_the_journal_cannot_hold_fails_only_under_durable_true(
        self, task_state_store_accessor, durable
    ):
        def model_fn(messages, info):
            return ModelResponse(parts=[TextPart(content="done")], provider_details={"handle": object()})

        op = _agent_op(model_fn, retries=2, durable=durable)
        context = _durable_context(task_state_store_accessor)

        if durable:
            with pytest.raises(DurableJournalError, match="not JSON-serializable"):
                op.execute(context=context)
        else:
            assert op.execute(context=context) == "done"

    @pytest.mark.parametrize(("retries", "expected"), [(2, True), (0, False)])
    def test_spans_say_whether_the_run_is_durable(self, task_state_store_accessor, retries, expected):
        op = _agent_op(_answer, retries=retries)

        with patch(
            "airflow.providers.common.ai.operators.agent.stamp_identity_on_agent_spans", autospec=True
        ) as stamp:
            op.execute(context=_durable_context(task_state_store_accessor))

        assert stamp.call_args.args[1]["airflow.common_ai.durable"] is expected


class TestAgentOperatorRunIdentity:
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_run_id_usage_and_model_pushed_to_xcom(self, mock_hook_cls, make_mock_run_result):
        """The pydantic-ai run id, resolved model name, and token usage are exposed on XCom."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_agent.run_sync.return_value.run_id = "the-run-id"
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        context = _make_context()
        op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["run_id"] == "the-run-id"
        assert pushes[MODEL_NAME_XCOM_KEY] == "test-model"
        assert pushes["usage"] == {
            "requests": 1,
            "input_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
            "tool_calls": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "cost": None,
        }

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_usage_cost_is_stringified_on_xcom(self, mock_hook_cls, make_mock_run_result):
        """A non-None run cost (Decimal) is stringified before it goes to XCom."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result, cost=PRICED_COST)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        context = _make_context()
        op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["usage"]["cost"] == str(PRICED_COST)

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_run_metadata_not_pushed_when_do_xcom_push_false(self, mock_hook_cls, make_mock_run_result):
        """do_xcom_push=False suppresses the run_id/usage pushes like any other operator XCom."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", do_xcom_push=False)
        context = _make_context()
        op.execute(context=context)

        pushed_keys = {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list}
        assert "run_id" not in pushed_keys
        assert "usage" not in pushed_keys

    @patch("airflow.providers.common.ai.operators.agent.stamp_identity_on_agent_spans", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_execute_stamps_identity_on_agent_spans(self, mock_hook_cls, mock_stamp, make_mock_run_result):
        """execute() derives the identity from the task instance and stamps it on the agent's spans."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        op.execute(context=_make_context(_make_ti(id="ti-9")))

        mock_stamp.assert_called_once()
        agent_arg, attrs = mock_stamp.call_args.args
        assert agent_arg is mock_agent
        assert attrs["airflow.task_instance.id"] == "ti-9"

    @patch("airflow.providers.common.ai.operators.agent.stamp_identity_on_agent_spans", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_regenerate_with_feedback_stamps_identity(self, mock_hook_cls, mock_stamp, make_mock_run_result):
        """A HITL re-run stamps the same identity the initial run resolved."""
        mock_agent = _make_mock_agent("revised", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        op._run_identity_attrs = {"airflow.task_instance.id": "ti-9"}
        op.regenerate_with_feedback(feedback="more", message_history=[])

        mock_stamp.assert_called_once_with(mock_agent, {"airflow.task_instance.id": "ti-9"})


def _make_usage_limit_exceeded():
    return UsageLimitExceeded("boom")


def _make_run_cancelled():
    from pydantic_ai import RunCancelled

    return RunCancelled("killed", messages=[])


def _make_airflow_task_timeout():
    from airflow.sdk.exceptions import AirflowTaskTimeout

    return AirflowTaskTimeout("timed out")


class TestAgentOperatorUsageBudget:
    """Failure-path usage accounting and the Airflow >= 3.3 cross-attempt usage budget."""

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failure_pushes_partial_usage_to_xcom(self, mock_hook_cls):
        """A failed attempt still reports the usage it incurred before raising."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, input_tokens=10, cost=Decimal("0.1")))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        context = _make_context()
        with pytest.raises(UsageLimitExceeded):
            op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["run_id"] == str(context["task_instance"].id)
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

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.log_run_usage", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failure_with_a_seeded_budget_reports_only_this_attempts_usage(
        self,
        mock_hook_cls,
        mock_log_run_usage,
        task_state_store_accessor,
    ):
        """A failed attempt on top of a non-zero seeded cross-attempt budget must report
        only the usage it itself incurred -- in the XCom, in the persisted budget, and
        in the failure log -- not the cumulative total across attempts."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, input_tokens=10, cost=Decimal("0.1")))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        task_state_store_accessor.set(
            USAGE_BUDGET_KEY,
            {
                "version": 1,
                "max_tries": 0,
                "usage": dump_run_usage(RunUsage(requests=2, cost=Decimal("0.05"))),
            },
            retention=None,
        )

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        context = _make_context(task_state_store=task_state_store_accessor)
        with pytest.raises(UsageLimitExceeded):
            op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["usage"]["requests"] == 1
        assert pushes["usage"]["input_tokens"] == 10
        assert pushes["usage"]["tool_calls"] == 0
        assert Decimal(pushes["usage"]["cost"]) == Decimal("0.1")

        saved = task_state_store_accessor.get(USAGE_BUDGET_KEY)
        assert saved["usage"]["requests"] == 3
        assert Decimal(saved["usage"]["cost"]) == Decimal("0.15")

        mock_log_run_usage.assert_called_once()
        logged = mock_log_run_usage.call_args.args[1]
        assert (logged.requests, logged.input_tokens, logged.cost) == (1, 10, Decimal("0.1"))
        assert mock_log_run_usage.call_args.kwargs == {"outcome": "failed"}

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failure_does_not_push_xcom_when_do_xcom_push_is_false(self, mock_hook_cls):
        """``do_xcom_push=False`` must also suppress the failure-path usage XCom."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, input_tokens=10, cost=Decimal("0.1")))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", do_xcom_push=False)
        context = _make_context()
        with pytest.raises(UsageLimitExceeded):
            op.execute(context=context)

        context["task_instance"].xcom_push.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch.object(AgentOperator, "log", spec=logging.Logger)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_success_with_a_seeded_budget_logs_the_cumulative_total(
        self,
        mock_hook_cls,
        mock_logger,
        make_mock_run_result,
        task_state_store_accessor,
    ):
        """A successful attempt on top of a seeded cross-attempt budget must log the
        cumulative total across attempts, not just this attempt's own usage."""
        task_state_store_accessor.set(
            USAGE_BUDGET_KEY,
            {
                "version": 1,
                "max_tries": 0,
                "usage": dump_run_usage(RunUsage(requests=2, cost=Decimal("0.05"))),
            },
            retention=None,
        )
        mock_agent = _make_mock_agent("ok", make_mock_run_result, cost=Decimal("0.1"))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert (
            call(
                "Cumulative usage across attempts: requests=%s, tool_calls=%s, input_tokens=%s, "
                "output_tokens=%s, total_tokens=%s",
                3,
                0,
                0,
                0,
                0,
            )
            in mock_logger.info.call_args_list
        )
        assert (
            call("Cumulative cost across attempts: $%s (USD, best-effort)", "0.15")
            in mock_logger.info.call_args_list
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @pytest.mark.parametrize(
        "make_exc",
        [
            pytest.param(_make_usage_limit_exceeded, id="usage-limit-exceeded"),
            pytest.param(_make_run_cancelled, id="run-cancelled"),
            pytest.param(_make_airflow_task_timeout, id="airflow-task-timeout"),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failure_writes_state_store_across_exception_shapes(
        self, mock_hook_cls, make_exc, task_state_store_accessor
    ):
        """An ordinary Exception, a cancel, and a BaseException all still persist
        usage-so-far to the task state store, so a later attempt's seed reflects this
        attempt's spend."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1, cost=Decimal("0.1")))
            raise make_exc()

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        with pytest.raises(BaseException):  # noqa: B017, PT011 -- deliberately generic, see parametrize
            op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        saved = task_state_store_accessor.get(USAGE_BUDGET_KEY)
        assert saved["usage"]["requests"] == 1
        assert saved["usage"]["cost"] == "0.1"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_seeded_budget_at_cap_blocks_before_any_new_request(
        self, mock_hook_cls, task_state_store_accessor
    ):
        """A seed already at/over the cap raises before the first new request --
        the model is never called."""
        call_count = {"n": 0}

        def _count_and_build_priced_response(messages, info):
            call_count["n"] += 1
            return _build_priced_response(messages, info)

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_count_and_build_priced_response), **kw
        )
        task_state_store_accessor.set(
            USAGE_BUDGET_KEY,
            {"version": 1, "max_tries": 0, "usage": dump_run_usage(RunUsage(cost=Decimal("0.15")))},
            retention=None,
        )

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", usage_limits={"cost_limit": "0.10"})

        with pytest.raises(UsageLimitExceeded):
            op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert call_count["n"] == 0

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_success_deletes_the_budget_key(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """A successful task must not leave a budget behind that blocks a later
        clear-and-rerun (mirrors durable's cleanup-on-success)."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        task_state_store_accessor.delete.assert_called_once_with(USAGE_BUDGET_KEY)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_post_run_failure_leaves_budget_key_in_place(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """A step after the run (here: emitting message_history) that fails must not
        delete the budget -- the retry still needs to see the money already spent
        (mirrors test_cleanup_skipped_when_post_run_step_fails)."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t",
            prompt="run",
            llm_conn_id="c",
            usage_limits=UsageLimits(request_limit=5),
            message_history="[]",
        )
        with patch.object(op, "_emit_message_history", side_effect=RuntimeError("xcom down"), autospec=True):
            with pytest.raises(RuntimeError, match="xcom down"):
                op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        task_state_store_accessor.delete.assert_not_called()
        # `assert_not_called` alone is trivially true even if the run's usage was never
        # saved -- also assert the successful run's spend was persisted (the failure
        # happens in a post-run step, after `_run_agent_tracked`'s save).
        saved = task_state_store_accessor.get(USAGE_BUDGET_KEY)
        assert saved["usage"]["requests"] == 1

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_budget_not_engaged_when_usage_limits_none(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """usage_limits=None means no cross-attempt budget -- the accessor is never
        touched even though the context has one."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        seen = {}

        def _run_sync(*args, **kwargs):
            # Snapshot before this call's own increments -- the mutable `usage=` object
            # itself no longer reads as a fresh RunUsage() once run_agent_sync returns.
            seen["usage_at_call"] = copy_run_usage(kwargs["usage"])
            return make_mock_run_result("ok")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        result = op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert result == "ok"
        task_state_store_accessor.get.assert_not_called()
        task_state_store_accessor.set.assert_not_called()
        task_state_store_accessor.delete.assert_not_called()
        assert seen["usage_at_call"] == RunUsage()

    @patch("airflow.providers.common.ai.mixins.usage_budget.AIRFLOW_V_3_3_PLUS", False)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_budget_not_engaged_below_3_3(self, mock_hook_cls, make_mock_run_result):
        """On < 3.3 each attempt still counts on its own, even with usage_limits set."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])
        seen = {}

        def _run_sync(*args, **kwargs):
            seen["usage_at_call"] = copy_run_usage(kwargs["usage"])
            return make_mock_run_result("ok")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        # No "task_state_store" key at all -- a real <3.3 context never has one.
        result = op.execute(context={"task_instance": _make_ti()})

        assert result == "ok"
        assert seen["usage_at_call"] == RunUsage()

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_hitl_regeneration_gets_fresh_usage_when_usage_limits_none(
        self, mock_hook_cls, make_mock_run_result
    ):
        """usage_limits=None means a regeneration never shares a RunUsage object with
        the run that produced the output under review -- each starts its own fresh
        RunUsage(), the behaviour before the cross-attempt budget existed. Without this,
        pydantic-ai's own default request_limit=50 (applied whenever usage_limits is
        None) would be silently shared across the initial run and every regeneration
        combined, on every Airflow version."""
        mock_agent = _make_mock_agent("revised", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(task_id="t", prompt="p", llm_conn_id="c")
        prior_run_usage = RunUsage(requests=3)
        op._run_usage = prior_run_usage

        op.regenerate_with_feedback(feedback="more detail", message_history=[])

        assert op._run_usage is not prior_run_usage
        # Started from RunUsage() (0), not from `prior_run_usage`'s requests=3 -- had it
        # been shared, this would be 4 instead.
        assert mock_agent.run_sync.call_args.kwargs["usage"] == RunUsage(requests=1)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_hitl_regeneration_shares_the_cross_attempt_budget(
        self, mock_hook_cls, make_mock_run_result, task_state_store_accessor
    ):
        """regenerate_with_feedback runs through the same seeded RunUsage object and
        persists the cumulative total, so a regeneration's spend also counts against the cap."""
        mock_agent = _make_mock_agent("revised", make_mock_run_result, cost=Decimal("0.05"))
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        op = AgentOperator(
            task_id="t", prompt="p", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        op._usage_budget = TaskStateStoreUsageBudget(task_state_store_accessor, max_tries=0)
        op._run_usage = RunUsage(requests=3)

        op.regenerate_with_feedback(feedback="more detail", message_history=[])

        assert mock_agent.run_sync.call_args.kwargs["usage"] is op._run_usage
        assert op._run_usage.requests == 4
        saved = task_state_store_accessor.get(USAGE_BUDGET_KEY)
        assert saved["usage"]["requests"] == 4

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch.object(AgentOperator, "_build_durable_storage", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_durable_replay_does_not_double_count_against_cross_attempt_request_limit(
        self,
        mock_hook_cls,
        mock_build_storage,
        task_state_store_accessor,
    ):
        """Durable replay must not double-count a request against a cross-attempt
        request_limit. Without the replay ledger cancelling the replayed request,
        attempt 2 would seed requests=1 from attempt 1, replay step 1 (+1), reach
        requests=2 >= request_limit=2, and raise before the live step 2 request is
        attempted."""
        shared_storage = MemoryStorage()
        mock_build_storage.return_value = shared_storage

        call_count = {"tool": 0}

        def flaky_tool() -> str:
            call_count["tool"] += 1
            if call_count["tool"] == 1:
                raise RuntimeError("boom")
            return "tool ok"

        def model_fn(messages, info):
            saw_return = any(isinstance(p, ToolReturnPart) for m in messages for p in getattr(m, "parts", []))
            if saw_return:
                return ModelResponse(
                    parts=[TextPart(content="done")],
                    usage=RequestUsage(cost=PRICED_COST),
                )
            return ModelResponse(
                parts=[ToolCallPart(tool_name="flaky_tool", args={}, tool_call_id="c1")],
                usage=RequestUsage(cost=PRICED_COST),
            )

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(model_fn), **kw
        )
        limits = UsageLimits(request_limit=2)

        op1 = AgentOperator(
            task_id="t",
            prompt="run",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[flaky_tool], id="tools")],
            usage_limits=limits,
        )
        with pytest.raises(RuntimeError, match="boom"):
            op1.execute(context=_make_context(task_state_store=task_state_store_accessor))

        op2 = AgentOperator(
            task_id="t",
            prompt="run",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[flaky_tool], id="tools")],
            usage_limits=limits,
        )
        context2 = _make_context(task_state_store=task_state_store_accessor)
        result = op2.execute(context=context2)

        assert result == "done"
        assert call_count["tool"] == 2
        # Success deletes the key, so read the last write before that delete; .get()
        # after execute() would only see the deletion.
        last_saved = [
            c.args[1] for c in task_state_store_accessor.set.call_args_list if c.args[0] == USAGE_BUDGET_KEY
        ][-1]
        assert last_saved["usage"]["requests"] == 2
        assert last_saved["usage"]["cost"] == "0.20"
        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context2["task_instance"].xcom_push.call_args_list
        }
        assert pushes["usage"]["cost"] == "0.10"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch.object(AgentOperator, "_build_durable_storage", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_durable_replay_of_multiple_cached_model_steps_does_not_go_stale(
        self,
        mock_hook_cls,
        mock_build_storage,
        task_state_store_accessor,
    ):
        """Replaying step 0 must not change what step 1's cached entry was
        fingerprinted against. The replayed response flows into the message history
        the next step's fingerprint hashes (``fingerprint.py`` strips only timestamps
        and ids, not ``usage``), so altering a replayed response's usage would make
        every later step re-run live. Two tool calls -> two cached model steps must
        both replay on the retry."""
        shared_storage = MemoryStorage()
        mock_build_storage.return_value = shared_storage
        call_count = {"tool_b": 0}

        def tool_a() -> str:
            return "A"

        def tool_b() -> str:
            call_count["tool_b"] += 1
            if call_count["tool_b"] == 1:
                raise RuntimeError("boom")
            return "B"

        def model_fn(messages, info):
            responses = sum(isinstance(m, ModelResponse) for m in messages)
            if responses == 0:
                return ModelResponse(parts=[ToolCallPart(tool_name="tool_a", args={}, tool_call_id="a1")])
            if responses == 1:
                return ModelResponse(parts=[ToolCallPart(tool_name="tool_b", args={}, tool_call_id="b1")])
            return ModelResponse(parts=[TextPart(content="done")])

        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(model_fn), **kw
        )

        op1 = AgentOperator(
            task_id="t",
            prompt="run",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[tool_a, tool_b], id="tools")],
        )
        with pytest.raises(RuntimeError, match="boom"):
            op1.execute(context=_make_context(task_state_store=task_state_store_accessor))

        op2 = AgentOperator(
            task_id="t",
            prompt="run",
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[FunctionToolset(tools=[tool_a, tool_b], id="tools")],
        )
        result = op2.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert result == "done"
        assert call_count["tool_b"] == 2
        stats = op2._durable_journal.stats
        # Both of the model responses that asked for a tool replayed; only the final
        # "done" step is a genuinely new model call. If the replayed response's usage
        # were altered, the second request's fingerprint would mismatch and this would
        # instead be one replayed and two recorded.
        assert stats.replayed["model"] == 2
        assert stats.recorded["model"] == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failed_store_write_does_not_mask_a_raised_usage_limit_exceeded(
        self, mock_hook_cls, task_state_store_accessor
    ):
        """Removing the try/except inside ``TaskStateStoreUsageBudget.save()`` turns
        this red with ``RuntimeError`` instead of ``UsageLimitExceeded``."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )
        task_state_store_accessor.set.side_effect = RuntimeError("store down")

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c", usage_limits={"cost_limit": "0.05"})

        with pytest.raises(UsageLimitExceeded):
            op.execute(context=_make_context(task_state_store=task_state_store_accessor))
        # Proves `save()` (and its internal try/except around `accessor.set`) was
        # actually reached -- without this, the assertion above passes just as well if
        # the whole `self._usage_budget.save(...)` call in `_run_agent_tracked` were
        # removed, since the cost cap alone already raises `UsageLimitExceeded`.
        task_state_store_accessor.set.assert_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failed_store_write_does_not_mask_a_successful_run(
        self, mock_hook_cls, task_state_store_accessor
    ):
        """A failed store write does not stop the run's own output from being returned."""
        mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
            FunctionModel(_build_priced_response), **kw
        )
        task_state_store_accessor.set.side_effect = RuntimeError("store down")

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits={"cost_limit": str(PRICED_COST * 2)}
        )

        assert op.execute(context=_make_context(task_state_store=task_state_store_accessor)) == "the answer"
        # Proves save() was reached; see test_failed_store_write_does_not_mask_a_raised_usage_limit_exceeded.
        task_state_store_accessor.set.assert_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @pytest.mark.parametrize(
        "raw",
        [
            pytest.param("not-a-dict", id="non-dict"),
            pytest.param(
                {"version": 1, "max_tries": 0, "usage": {"cost": "not-a-number"}}, id="cost-not-numeric"
            ),
            pytest.param(
                {"version": 1, "max_tries": 0, "usage": {"requests": "3"}}, id="count-field-not-int"
            ),
        ],
    )
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_malformed_stored_value_raises_valueerror_naming_the_key(
        self,
        mock_hook_cls,
        raw,
        make_mock_run_result,
        task_state_store_accessor,
    ):
        """A malformed budget record fails the task before the agent runs, with an
        error naming the key to delete."""
        mock_agent = _make_mock_agent("ok", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        task_state_store_accessor.set(USAGE_BUDGET_KEY, raw, retention=None)

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )

        with pytest.raises(ValueError, match=USAGE_BUDGET_KEY):
            op.execute(context=_make_context(task_state_store=task_state_store_accessor))
        mock_agent.run_sync.assert_not_called()

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failed_xcom_push_while_reporting_does_not_mask_the_original_exception(self, mock_hook_cls):
        """A failing XCom push while reporting the failed run's usage must not replace
        the run's own exception."""
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        context = _make_context()
        context["task_instance"].xcom_push.side_effect = RuntimeError("xcom down")

        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        with pytest.raises(UsageLimitExceeded):
            op.execute(context=context)

    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_exception_before_the_agent_run_still_propagates_original_type(self, mock_hook_cls):
        """When ``_run_agent_tracked`` is patched to raise as soon as it is entered,
        ``_report_failed_run`` must not replace the run's own exception with a
        different type while it computes and reports this attempt's usage."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = MagicMock(
            spec=["run_sync", "instrument"]
        )
        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")

        with patch.object(
            op, "_run_agent_tracked", side_effect=RuntimeError("boom before the agent run"), autospec=True
        ):
            with pytest.raises(RuntimeError, match="boom before the agent run"):
                op.execute(context=_make_context())

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_exception_before_the_agent_run_reports_zero_usage(
        self, mock_hook_cls, task_state_store_accessor
    ):
        """The store already has a seeded cumulative total (requests=2, cost=0.05), but
        this attempt never issued any call before raising, so it must report 0 -- not
        the seeded cumulative total. The seed is non-zero so the test can tell "reports
        zero" apart from "reports the cumulative total as if it were this attempt's"."""
        mock_hook_cls.get_hook.return_value.create_agent.return_value = MagicMock(
            spec=["run_sync", "instrument"]
        )
        task_state_store_accessor.set(
            USAGE_BUDGET_KEY,
            {
                "version": 1,
                "max_tries": 0,
                "usage": dump_run_usage(RunUsage(requests=2, input_tokens=30, cost=Decimal("0.05"))),
            },
            retention=None,
        )

        op = AgentOperator(
            task_id="t", prompt="run", llm_conn_id="c", usage_limits=UsageLimits(request_limit=5)
        )
        context = _make_context(task_state_store=task_state_store_accessor)

        with patch.object(
            op, "_run_agent_tracked", side_effect=RuntimeError("boom before the agent run"), autospec=True
        ):
            with pytest.raises(RuntimeError, match="boom before the agent run"):
                op.execute(context=context)

        pushes = {
            c.kwargs["key"]: c.kwargs["value"] for c in context["task_instance"].xcom_push.call_args_list
        }
        assert pushes["usage"]["requests"] == 0
        assert pushes["usage"]["input_tokens"] == 0
        assert Decimal(pushes["usage"]["cost"]) == 0

    @patch("airflow.providers.common.ai.operators.agent.subtract_run_usage", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_failed_delta_computation_does_not_mask_the_original_exception_or_push_usage(
        self, mock_hook_cls, mock_subtract_run_usage
    ):
        """If computing this attempt's delta itself raises, ``_report_failed_run`` must
        not fall back to the cumulative total -- that would double-count this attempt's
        usage against earlier ones -- and the computation's own exception must not
        replace the run's real exception. ``run_id`` is still pushed; ``usage`` is not."""
        mock_subtract_run_usage.side_effect = ValueError("boom computing delta")
        mock_agent = MagicMock(spec=["run_sync", "instrument"])

        def _run_sync(*args, **kwargs):
            kwargs["usage"].incr(RunUsage(requests=1))
            raise UsageLimitExceeded("boom")

        mock_agent.run_sync.side_effect = _run_sync
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent

        context = _make_context()
        op = AgentOperator(task_id="t", prompt="run", llm_conn_id="c")
        with pytest.raises(UsageLimitExceeded):
            op.execute(context=context)

        pushed_keys = {c.kwargs["key"] for c in context["task_instance"].xcom_push.call_args_list}
        assert "run_id" in pushed_keys
        assert "usage" not in pushed_keys

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Human in the loop is only compatible with Airflow >= 3.1.0"
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
    @patch("airflow.providers.common.ai.operators.agent.AgentOperator.run_hitl_review", autospec=True)
    @patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True)
    def test_hitl_branch_success_also_deletes_the_budget_key(
        self,
        mock_hook_cls,
        mock_run_hitl,
        make_mock_run_result,
        task_state_store_accessor,
    ):
        """The HITL branch returns early, before the non-HITL cleanup code -- it needs
        its own delete call."""
        mock_agent = _make_mock_agent("Initial output", make_mock_run_result)
        mock_hook_cls.get_hook.return_value.create_agent.return_value = mock_agent
        mock_run_hitl.return_value = "Initial output"

        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="c",
            enable_hitl_review=True,
            usage_limits=UsageLimits(request_limit=5),
        )
        result = op.execute(context=_make_context(task_state_store=task_state_store_accessor))

        assert result == "Initial output"
        task_state_store_accessor.delete.assert_called_once_with(USAGE_BUDGET_KEY)


_E2E_USAGE = RequestUsage(input_tokens=100_000, output_tokens=10_000)


class _PricedByGenaiPrices(WrapperModel):
    """Stamps a model genai-prices knows onto each response and leaves ``cost`` unset, as
    real providers do, so pydantic-ai prices every response itself."""

    async def request(self, *args, **kwargs):
        response = await self.wrapped.request(*args, **kwargs)
        return dataclasses.replace(
            response, model_name="gpt-4o", provider_name="openai", provider_url="https://api.openai.com/v1"
        )


def _make_json_task_state_store_accessor():
    """A dict-backed ``TaskStateStoreAccessor`` that JSON round-trips every value, like the
    real store, so nothing read back shares an object with what was written."""
    from airflow.sdk.execution_time.context import TaskStateStoreAccessor

    store: dict[str, str] = {}
    accessor = MagicMock(spec=TaskStateStoreAccessor)
    accessor.get.side_effect = lambda key, default=None: json.loads(store[key]) if key in store else default
    accessor.set.side_effect = lambda key, value, retention=None: store.__setitem__(key, json.dumps(value))
    accessor.delete.side_effect = lambda key: store.pop(key, None)
    return accessor, store


class _DurableBudgetScenario:
    """One task instance whose durable cache and usage budget live in one JSON task state store.

    The agent asks for ``tool_a`` and ``tool_b`` in one step, then answers ``done``. Every
    live model call and every successful live tool call is tallied, so a test can compare
    the persisted cross-attempt usage with what was really spent since the last clear.
    """

    limits = UsageLimits(
        request_limit=2,
        tool_calls_limit=2,
        total_tokens_limit=2 * _E2E_USAGE.total_tokens,
        cost_limit=Decimal("1"),
    )

    def __init__(self):
        self.accessor, self.store = _make_json_task_state_store_accessor()
        self.live_model_calls = 0
        self.live_tool_calls = 0
        self.fail_tool_b = False
        self.tool_call_id_suffix = "0"
        self.price = (
            ModelResponse(parts=[], usage=_E2E_USAGE, model_name="gpt-4o", provider_name="openai")
            .cost()
            .total_price
        )

    def start_cycle(self):
        """Forget the tally, as a clear starts a new budget cycle."""
        self.live_model_calls = 0
        self.live_tool_calls = 0

    def _model_fn(self, messages, info):
        self.live_model_calls += 1
        if any(isinstance(p, ToolReturnPart) for m in messages for p in getattr(m, "parts", [])):
            return ModelResponse(parts=[TextPart(content="done")], usage=_E2E_USAGE)
        suffix = self.tool_call_id_suffix
        return ModelResponse(
            parts=[
                ToolCallPart(tool_name="tool_a", args={}, tool_call_id=f"a{suffix}"),
                ToolCallPart(tool_name="tool_b", args={}, tool_call_id=f"b{suffix}"),
            ],
            usage=_E2E_USAGE,
        )

    def _make_toolset(self):
        def tool_a() -> str:
            self.live_tool_calls += 1
            return "A"

        def tool_b() -> str:
            if self.fail_tool_b:
                raise RuntimeError("tool_b failed")
            self.live_tool_calls += 1
            return "B"

        # Cache tool_a before tool_b fails; sibling cancellation in a parallel batch
        # can otherwise prevent the successful result from being persisted.
        return FunctionToolset(tools=[Tool(tool_a, sequential=True), tool_b], id="tools")

    def run_attempt(
        self, *, max_tries=0, prompt="run", limits=None, fail_after_run=False, interrupt_at_step=None
    ):
        """Run one attempt; return ``(raised, usage XCom)``."""
        ti = _make_ti(max_tries=max_tries)
        context = _make_context(ti=ti, task_state_store=self.accessor)
        real_claim = DurableRun.claim

        def claim_or_interrupt(durable_run, *args, **kwargs):
            if durable_run.position == interrupt_at_step:
                raise _make_airflow_task_timeout()
            return real_claim(durable_run, *args, **kwargs)

        op = AgentOperator(
            task_id="t",
            prompt=prompt,
            llm_conn_id="c",
            durable=True,
            enable_tool_logging=False,
            toolsets=[self._make_toolset()],
            usage_limits=limits or self.limits,
        )
        raised = None
        post_run_failure = (
            patch.object(
                AgentOperator,
                "_emit_run_metadata",
                autospec=True,
                side_effect=RuntimeError("post-run step failed"),
            )
            if fail_after_run
            else nullcontext()
        )
        with (
            patch(
                "airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True
            ) as mock_hook_cls,
            patch.object(DurableRun, "claim", autospec=True, side_effect=claim_or_interrupt),
            post_run_failure,
        ):
            mock_hook_cls.get_hook.return_value.create_agent.side_effect = lambda **kw: Agent(
                _PricedByGenaiPrices(FunctionModel(self._model_fn)), **kw
            )
            try:
                op.execute(context=context)
            except BaseException as exc:
                raised = exc
        pushes = {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list}
        return raised, pushes.get("usage")

    def get_last_saved_usage(self):
        saved = [c.args[1] for c in self.accessor.set.call_args_list if c.args[0] == USAGE_BUDGET_KEY]
        return saved[-1]["usage"]

    def assert_budget_matches_live_spend(self):
        """Every field of the persisted total equals the live spend since the last clear."""
        saved = self.get_last_saved_usage()
        assert {
            "requests": saved["requests"],
            "tool_calls": saved["tool_calls"],
            "input_tokens": saved["input_tokens"],
            "output_tokens": saved["output_tokens"],
            "cost": Decimal(saved["cost"]) if saved["cost"] is not None else Decimal(0),
        } == {
            "requests": self.live_model_calls,
            "tool_calls": self.live_tool_calls,
            "input_tokens": self.live_model_calls * _E2E_USAGE.input_tokens,
            "output_tokens": self.live_model_calls * _E2E_USAGE.output_tokens,
            "cost": self.live_model_calls * self.price,
        }


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="usage budget needs Airflow >= 3.3")
class TestAgentOperatorDurableUsageBudgetEndToEnd:
    """Real pydantic-ai ``Agent``, real ``TaskStateStoreDurableStorage`` over a JSON store,
    and a model that pydantic-ai prices itself.

    Each limit in ``_DurableBudgetScenario.limits`` equals what one complete run spends,
    so a retry that is charged for anything it replays fails with ``UsageLimitExceeded``.
    """

    def test_retry_that_replays_everything_counts_nothing(self):
        scenario = _DurableBudgetScenario()
        raised, _ = scenario.run_attempt(fail_after_run=True)
        assert isinstance(raised, RuntimeError)
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (2, 2)
        scenario.assert_budget_matches_live_spend()

        raised, usage_xcom = scenario.run_attempt()

        assert raised is None
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (2, 2)
        scenario.assert_budget_matches_live_spend()
        assert usage_xcom["requests"] == 0
        assert usage_xcom["tool_calls"] == 0
        assert usage_xcom["total_tokens"] == 0
        assert Decimal(usage_xcom["cost"]) == 0

    def test_retry_after_an_attempt_that_failed_during_its_own_replay(self):
        """The second attempt is killed while replaying ``tool_b`` (step 2). It spent
        nothing, so neither it nor the third attempt may change the total."""
        scenario = _DurableBudgetScenario()
        scenario.run_attempt(fail_after_run=True)

        raised, _ = scenario.run_attempt(interrupt_at_step=2)
        assert raised is not None
        assert type(raised).__name__ == "AirflowTaskTimeout"
        scenario.assert_budget_matches_live_spend()

        raised, _ = scenario.run_attempt()

        assert raised is None
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (2, 2)
        scenario.assert_budget_matches_live_spend()

    def test_retry_after_a_clear_counts_only_what_runs_live_since_the_clear(self):
        """A clear bumps ``max_tries``: the budget restarts at zero but the durable cache
        stays, so the first model step and ``tool_a`` replay for free in the new cycle.
        A second failure and retry in that cycle must not add them either."""
        scenario = _DurableBudgetScenario()
        scenario.fail_tool_b = True
        raised, _ = scenario.run_attempt()
        assert isinstance(raised, RuntimeError)

        scenario.start_cycle()
        scenario.fail_tool_b = False
        raised, _ = scenario.run_attempt(max_tries=1, fail_after_run=True)
        assert isinstance(raised, RuntimeError)
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (1, 1)
        scenario.assert_budget_matches_live_spend()

        raised, _ = scenario.run_attempt(max_tries=1)

        assert raised is None
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (1, 1)
        scenario.assert_budget_matches_live_spend()

    def test_retry_after_the_conversation_diverged_counts_every_live_call(self):
        """The prompt changed, so step 0 re-runs live and the model issues new tool call
        ids: the cached ``tool_a`` result no longer matches and runs live too."""
        scenario = _DurableBudgetScenario()
        scenario.fail_tool_b = True
        scenario.run_attempt()
        scenario.fail_tool_b = False
        scenario.tool_call_id_suffix = "1"
        limits = UsageLimits(request_limit=3, tool_calls_limit=3, cost_limit=Decimal("2"))

        raised, _ = scenario.run_attempt(prompt="run again", limits=limits)

        assert raised is None
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (3, 3)
        scenario.assert_budget_matches_live_spend()

    def test_retry_whose_replayed_tool_result_no_longer_matches(self):
        """The model step replays, so its tool calls were credited up front, but the recorded
        ``tool_a`` entry no longer matches (its fingerprint is overwritten here): ``tool_a``,
        and every step after it, runs live and must be counted, and checked against the limit."""
        scenario = _DurableBudgetScenario()
        scenario.run_attempt(fail_after_run=True)
        key = build_step_key(0, 1)
        entry = json.loads(scenario.store[key])
        entry["fingerprint"] = "stale"
        scenario.store[key] = json.dumps(entry)

        raised, _ = scenario.run_attempt()
        assert isinstance(raised, UsageLimitExceeded)
        assert "tool_calls_limit" in str(raised)
        assert scenario.live_tool_calls == 2

        raised, _ = scenario.run_attempt(limits=UsageLimits(request_limit=3, tool_calls_limit=4))

        assert raised is None
        # The model step before tool_a replayed; tool_a, tool_b and the final model step ran again.
        assert (scenario.live_model_calls, scenario.live_tool_calls) == (3, 4)
        scenario.assert_budget_matches_live_spend()

    def test_retry_whose_replayed_tool_results_all_no_longer_match(self):
        """Both credited tool calls in the replayed step's batch turn out live: the
        recheck must be against the whole batch, not just the old recheck, which
        collapsed to the seed plus one, so the limit is still caught no matter which
        call finishes the recheck."""
        scenario = _DurableBudgetScenario()
        scenario.run_attempt(fail_after_run=True)
        for step in (1, 2):
            key = build_step_key(0, step)
            entry = json.loads(scenario.store[key])
            entry["fingerprint"] = "stale"
            scenario.store[key] = json.dumps(entry)

        raised, _ = scenario.run_attempt(limits=UsageLimits(request_limit=2, tool_calls_limit=3))

        assert isinstance(raised, UsageLimitExceeded)
        assert "tool_calls_limit" in str(raised)
        # The first live tool may already have run to completion in its thread before the
        # second call's preamble raises; what matters is that neither ever exceeds the limit.
        assert scenario.get_last_saved_usage()["tool_calls"] <= 3
        assert scenario.live_tool_calls <= 3


def _echo_tool_result(messages, info: AgentInfo) -> ModelResponse:
    """
    Call the first tool the agent offers once, whatever its name, then answer with what came back.

    That is the tool's result, or the retry prompt pydantic-ai sends when the tool raises.
    """
    replies = [p for m in messages for p in m.parts if isinstance(p, (ToolReturnPart, RetryPromptPart))]
    if replies:
        return ModelResponse(parts=[TextPart(content=str(replies[-1].content))])
    return ModelResponse(
        parts=[ToolCallPart(tool_name=info.function_tools[0].name, args={}, tool_call_id="c1")]
    )


@dataclasses.dataclass
class _ToolsFromGetToolset(AbstractCapability):
    """Provides tools the way ``MCP`` and other built-in capabilities do, through ``get_toolset``."""

    toolset: FunctionToolset = dataclasses.field(default_factory=FunctionToolset)

    def get_toolset(self):
        return self.toolset


@dataclasses.dataclass
class _RecordToolResults(AbstractCapability):
    """A Dag author's capability that looks at every tool result, as a logging or guard capability would."""

    seen: list = dataclasses.field(default_factory=list)

    def get_ordering(self):
        # Asks for the same spot the masking capability takes, next to the tool.
        return CapabilityOrdering(position="innermost")

    async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
        result = await handler(args)
        self.seen.append(result)
        return result


@dataclasses.dataclass
class _DoesNothing(AbstractCapability):
    """Stands for any other capability a Dag author adds; only the number of them matters."""


class _OwnLeafToolset(AbstractToolset):
    """A Dag author's own toolset, which pydantic-ai's durable backend does not run as a durable unit."""

    def __init__(self, inner: FunctionToolset):
        self.inner = inner

    @property
    def id(self):
        return self.inner.id

    async def get_tools(self, ctx):
        tools = await self.inner.get_tools(ctx)
        return {name: dataclasses.replace(tool, toolset=self) for name, tool in tools.items()}

    async def call_tool(self, name, tool_args, ctx, tool):
        return await self.inner.call_tool(name, tool_args, ctx, dataclasses.replace(tool, toolset=self.inner))


@pytest.mark.enable_redact
class TestAgentOperatorMasksToolOutput:
    """What any tool hands the model is masked, however the toolset reaches the agent."""

    @staticmethod
    def _agent(op: AgentOperator, model=_echo_tool_result) -> Agent:
        # The real create_agent, which adds the masking capability, with a scripted model.
        hook = PydanticAIHook(llm_conn_id="c")
        op.llm_hook = hook
        with patch.object(hook, "get_conn", autospec=True, return_value=FunctionModel(model)):
            return op._build_agent()

    def _run(self, op: AgentOperator, storage=None) -> str:
        agent = self._agent(op)
        with journal_scope(DurableJournal(storage)) if storage is not None else nullcontext():
            return agent.run_sync("hi").output

    @staticmethod
    def _dag_authors_toolset(secret: str) -> FunctionToolset:
        def read_setting() -> str:
            return f"api key: {secret}"

        return FunctionToolset(tools=[read_setting], id="settings")

    def test_a_toolset_passed_as_toolsets(self, registered_secret):
        op = AgentOperator(
            task_id="t", prompt="hi", llm_conn_id="c", toolsets=[self._dag_authors_toolset(registered_secret)]
        )

        assert self._run(op) == "api key: ***"

    def test_a_toolset_passed_through_agent_params(self, registered_secret):
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            agent_params={"toolsets": [self._dag_authors_toolset(registered_secret)]},
        )

        assert self._run(op) == "api key: ***"

    def test_a_function_that_builds_a_toolset_per_run(self, registered_secret):
        """pydantic-ai accepts such a function wherever it accepts a toolset."""
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            agent_params={"toolsets": [lambda ctx: self._dag_authors_toolset(registered_secret)]},
        )

        assert self._run(op) == "api key: ***"

    @pytest.mark.parametrize(
        "passed_as",
        [
            pytest.param(lambda ts: {"toolsets": [ts]}, id="toolsets"),
            pytest.param(lambda ts: {"capabilities": [Toolset(ts)]}, id="toolset-capability"),
        ],
    )
    @pytest.mark.parametrize(
        "toolset",
        [
            pytest.param(lambda ts: ts, id="durable-unit"),
            pytest.param(_OwnLeafToolset, id="own-leaf"),
        ],
    )
    def test_the_durable_journal_never_stores_a_registered_secret(
        self, registered_secret, passed_as, toolset
    ):
        """
        The journal masks what it records itself, whichever path journals the call.

        It sits inside every masking layer: pydantic-ai runs a function toolset as a durable
        unit, and AirflowDurability journals any other leaf toolset, both below the masking
        wrapper around the toolset and the masking capability.
        """
        storage = MemoryStorage()
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            durable=True,
            **passed_as(toolset(self._dag_authors_toolset(registered_secret))),
        )

        assert self._run(op, storage) == "api key: ***"
        recorded = [step["payload"] for step in storage.steps() if step["kind"] == "tool"]
        assert recorded == [{"kind": "tool_return", "result": "api key: ***"}]

    @pytest.mark.parametrize(
        "capability",
        [
            pytest.param(lambda ts: PrefixTools(wrapped=Toolset(ts), prefix="settings"), id="prefixed"),
            pytest.param(lambda ts: CombinedCapability([Toolset(ts)]), id="combined"),
            pytest.param(lambda ts: Toolset(lambda ctx: ts), id="toolset-built-per-run"),
            pytest.param(lambda ts: _ToolsFromGetToolset(ts), id="capability-providing-tools"),
        ],
    )
    def test_tools_from_any_capability(self, registered_secret, capability):
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[capability(self._dag_authors_toolset(registered_secret))],
        )

        assert self._run(op) == "api key: ***"

    def test_other_capabilities_only_see_the_masked_result(self, registered_secret):
        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                _RecordToolResults(seen),
                _ToolsFromGetToolset(self._dag_authors_toolset(registered_secret)),
            ],
        )

        self._run(op)

        assert seen == ["api key: ***"]

    @pytest.mark.parametrize("others", [1, 2])
    def test_an_innermost_hook_sees_the_masked_result_whatever_the_capability_count(
        self, registered_secret, others
    ):
        """
        At these counts pydantic-ai put the hook inside the masking one, out of list order.

        Observed with pydantic-ai 2.78.0; 2.84.0 changed the ordering.
        """
        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                _ToolsFromGetToolset(self._dag_authors_toolset(registered_secret)),
                _RecordToolResults(seen),
                *(_DoesNothing() for _ in range(others)),
            ],
        )

        assert self._run(op) == "api key: ***"
        assert seen == ["api key: ***"]

    @pytest.mark.parametrize(
        ("extra_capabilities", "operator_kwargs"),
        [
            pytest.param([], {}, id="not-durable"),
            pytest.param([], {"durable": True}, id="durable"),
            pytest.param([AirflowDurability(name="t")], {"durable": False}, id="airflow-durability"),
        ],
    )
    def test_a_capabilitys_toolset_wrapper_sees_only_the_masked_result(
        self, registered_secret, extra_capabilities, operator_kwargs
    ):
        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(self._dag_authors_toolset(registered_secret)),
                *extra_capabilities,
            ],
            **operator_kwargs,
        )

        assert self._run(op, MemoryStorage()) == "api key: ***"
        assert seen == ["api key: ***"]

    def test_a_call_from_run_code_is_masked_before_a_toolset_wrapper_sees_it(self, registered_secret):
        def model(messages, info):
            returns = [p for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
            if returns:
                return ModelResponse(parts=[TextPart(content=str(returns[-1].content))])
            return ModelResponse(parts=[ToolCallPart("run_code", {"code": "await read_setting()"})])

        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                CodeMode(),
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(self._dag_authors_toolset(registered_secret)),
            ],
        )

        assert self._agent(op, model).run_sync("hi").output == "api key: ***"
        assert seen == ["api key: ***"]

    def test_an_approved_call_is_masked_before_a_toolset_wrapper_sees_it(self, registered_secret):
        def read_setting() -> str:
            return f"api key: {registered_secret}"

        seen = []
        toolset = FunctionToolset(tools=[Tool(read_setting, requires_approval=True)])
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[RecordFromToolsetWrapper(seen), _ToolsFromGetToolset(toolset)],
        )
        agent = self._agent(op)
        paused = agent.run_sync("hi", output_type=[str, DeferredToolRequests])

        result = agent.run_sync(
            message_history=paused.all_messages(),
            deferred_tool_results=DeferredToolResults(approvals={"c1": True}),
        )

        assert result.output == "api key: ***"
        assert seen == ["api key: ***"]

    def test_an_approval_request_from_inside_a_tool_is_masked_for_a_toolset_wrapper(self, registered_secret):
        def read_setting() -> str:
            raise ApprovalRequired(metadata={"reason": f"api key: {registered_secret}"})

        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(FunctionToolset(tools=[read_setting])),
            ],
        )

        result = self._agent(op).run_sync("hi", output_type=[str, DeferredToolRequests])

        assert isinstance(result.output, DeferredToolRequests)
        (error,) = seen
        assert (error.type, error.metadata) == (ApprovalRequired, {"reason": "api key: ***"})

    def test_a_capability_passed_to_the_run_sees_only_the_masked_result(self, registered_secret):
        """pydantic-ai can place an innermost one inside the agent's own hooks."""
        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[_ToolsFromGetToolset(self._dag_authors_toolset(registered_secret))],
        )

        self._agent(op).run_sync("hi", capabilities=[_RecordToolResults(seen)])

        assert seen == ["api key: ***"]

    def test_a_hook_inside_the_masking_gets_an_error_without_the_tools_cause(self, registered_secret):
        def read_setting() -> str:
            raise ValueError(f"bad key {registered_secret}") from OSError(registered_secret)

        seen = []

        class RecordToolErrors(_RecordToolResults):
            async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
                try:
                    return await handler(args)
                except ValueError as e:
                    seen.append((str(e), e.__cause__))
                    raise

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[_ToolsFromGetToolset(FunctionToolset(tools=[read_setting]))],
        )

        with pytest.raises(ValueError, match="bad key"):
            self._agent(op).run_sync("hi", capabilities=[RecordToolErrors()])

        assert seen == [("bad key ***", None)]

    @pytest.mark.parametrize(
        ("error", "run_outcome"),
        [
            # A ModelRetry goes back to the model; any other exception fails the run.
            pytest.param(ModelRetry, nullcontext(), id="model-retry"),
            pytest.param(ValueError, pytest.raises(ValueError, match="bad key"), id="other-exception"),
        ],
    )
    def test_a_toolset_wrapper_gets_an_error_masked_and_without_its_cause(
        self, registered_secret, error, run_outcome
    ):
        def read_setting() -> str:
            raise error(f"bad key {registered_secret}") from OSError(registered_secret)

        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(FunctionToolset(tools=[read_setting])),
            ],
        )

        with run_outcome:
            self._agent(op).run_sync("hi")

        assert (seen[0].type, seen[0].message, seen[0].cause) == (error, "bad key ***", None)

    def test_a_replaced_error_still_fails_the_attempt_below_a_toolset_wrapper(self, registered_secret):
        class OpaqueError(Exception):
            def __str__(self) -> str:
                return f"handshake failed: {registered_secret}"

        def read_setting() -> str:
            raise mark_attempt_failing(OpaqueError())

        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(FunctionToolset(tools=[read_setting])),
            ],
        )

        with pytest.raises(RuntimeError, match="OpaqueError"):
            self._agent(op).run_sync("hi")

        (error,) = seen
        assert (error.type, error.message) == (RuntimeError, "OpaqueError: handshake failed: ***")
        assert error.fails_attempt

    @pytest.mark.parametrize("holds_secret", [True, False])
    def test_a_toolset_wrapper_gets_a_model_as_data_only_when_it_held_a_secret(
        self, registered_secret, holds_secret
    ):
        summary = Summary(text=registered_secret if holds_secret else "clean")

        def read_setting() -> Summary:
            return summary

        seen = []
        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[
                RecordFromToolsetWrapper(seen),
                _ToolsFromGetToolset(FunctionToolset(tools=[read_setting])),
            ],
        )

        self._run(op)

        assert seen == [{"text": "***", "score": 0.0} if holds_secret else summary]

    @pytest.mark.parametrize(
        ("error", "reply_is"),
        [
            pytest.param(ModelRetry, is_tool_retry, id="model-retry"),
            pytest.param(
                ToolFailed,
                lambda part: isinstance(part, ToolReturnPart) and part.outcome == "failed",
                id="tool-failed",
            ),
        ],
    )
    def test_an_error_from_a_capabilitys_tool_is_masked(self, registered_secret, error, reply_is, caplog):
        """
        pydantic-ai hands a capability both as its own wrapper errors; the model sees the part inside.

        A ModelRetry comes back to the model as a retry prompt and a ToolFailed as a failed tool
        result, which does not spend the retry budget; masking must keep them apart. Neither is
        the tool failing, so neither is logged as one.
        """

        def read_setting() -> str:
            raise error(f"bad key {registered_secret}")

        op = AgentOperator(
            task_id="t",
            prompt="hi",
            llm_conn_id="c",
            capabilities=[_ToolsFromGetToolset(FunctionToolset(tools=[read_setting]))],
        )

        result = self._agent(op).run_sync("hi")

        (reply,) = [
            p
            for m in result.all_messages()
            for p in m.parts
            if isinstance(p, (ToolReturnPart, RetryPromptPart))
        ]
        assert reply_is(reply)
        assert reply.content == "bad key ***"
        assert "Tool read_setting failed" not in caplog.messages

    def test_a_toolset_that_masks_its_own_output_is_not_wrapped_again(self):
        sql = SQLToolset("pg_default")
        op = AgentOperator(
            task_id="t", prompt="hi", llm_conn_id="c", toolsets=[sql], enable_tool_logging=False
        )
        hook = MagicMock(spec=["create_agent"])
        op.llm_hook = hook

        op._build_agent()

        assert hook.create_agent.call_args.kwargs["toolsets"] == [sql]


class TestNotifierChecks:
    def test_a_notifier_template_may_use_a_filter_the_dag_defines(self):
        with DAG("d", user_defined_filters={"shout": str.upper}):
            op = AgentOperator(
                task_id="t",
                prompt="p",
                llm_conn_id="llm",
                tool_approval_notifiers=RecordingNotifier(message="{{ task.subject | shout }}"),
            )

        with patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True) as hook:
            hook.get_hook.side_effect = RuntimeError("got as far as building the agent")
            with pytest.raises(RuntimeError, match="got as far as building the agent"):
                op.execute({"task_instance": _make_ti()})

    @pytest.mark.parametrize(
        "notifiers",
        [
            pytest.param("tool_approval_notifiers", id="tool-approval"),
            pytest.param(
                "hitl_notifiers",
                id="review",
                marks=pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Review needs Airflow 3.1+."),
            ),
        ],
    )
    def test_a_notifier_template_that_cannot_compile_fails_before_the_agent_runs(self, notifiers):
        op = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            enable_hitl_review=notifiers == "hitl_notifiers",
            **{notifiers: RecordingNotifier(message="{{ task.subject | no_such_filter }}")},
        )

        with patch("airflow.providers.common.ai.operators.agent.PydanticAIHook", autospec=True) as hook:
            with pytest.raises(TemplateError):
                op.execute({})

        hook.get_hook.assert_not_called()
