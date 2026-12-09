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
"""Tests for the skills XCom helpers that ``AgentSkills`` and ``AgentSkillsToolset`` share."""

from __future__ import annotations

import pytest
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart

from airflow.providers.common.ai.skills import GitSkills, _attribute_agent_skills_call, _SkillsLocation
from airflow.providers.common.ai.toolsets.skills import _attribute_pydantic_ai_skills_call
from airflow.providers.common.ai.utils.skills_xcom import (
    _iter_parts,
    count_skill_calls,
    describe_skill_source,
)

from unit.common.ai.skills_xcom_parts import build_json_round_trip, write_demo_skill


class TestCountSkillCalls:
    @pytest.mark.parametrize(
        ("outcome", "expected"),
        [
            pytest.param("success", {"alpha": {"run_skill_script": 1}}, id="success"),
            pytest.param("denied", {}, id="denied"),
            pytest.param("failed", {}, id="failed"),
            pytest.param("interrupted", {}, id="interrupted"),
            # A missing resource or script: pydantic-ai records the ModelRetry as a "retried" return.
            pytest.param("retried", {}, id="retried"),
        ],
    )
    def test_counts_only_calls_that_succeeded(self, outcome, expected):
        args = {"skill_name": "alpha", "script_name": "run.py"}
        messages = [
            ModelResponse(
                parts=[ToolCallPart("run_skill_script", args, tool_call_id="call-1")], run_id="run"
            ),
            ModelRequest(
                parts=[ToolReturnPart("run_skill_script", "output", tool_call_id="call-1", outcome=outcome)],
                run_id="run",
            ),
        ]

        assert count_skill_calls(messages, "run", _attribute_pydantic_ai_skills_call) == expected

    @pytest.mark.parametrize(
        ("nested_return_outcome", "metadata_extra", "return_run_id", "expected"),
        [
            pytest.param("success", {"code_mode": True}, "run", {"alpha": {"run_skill_script": 1}}, id="ok"),
            pytest.param("denied", {"code_mode": True}, "run", {}, id="denied"),
            pytest.param("retried", {"code_mode": True}, "run", {}, id="retried"),
            pytest.param("success", {}, "run", {}, id="not_code_mode"),
            pytest.param("success", {"code_mode": True}, "other", {}, id="another_run"),
        ],
    )
    @pytest.mark.parametrize("round_trip", [False, True], ids=["native", "json_round_trip"])
    def test_counts_the_calls_a_code_mode_return_holds(
        self, nested_return_outcome, metadata_extra, return_run_id, expected, round_trip
    ):
        nested_call = ToolCallPart(
            "run_skill_script", {"skill_name": "alpha", "script": "x"}, tool_call_id="outer__1"
        )
        nested_return = ToolReturnPart(
            "run_skill_script", "out", tool_call_id="outer__1", outcome=nested_return_outcome
        )
        messages = [
            ModelResponse(
                parts=[ToolCallPart("run_code", {"code": "..."}, tool_call_id="outer")], run_id="run"
            ),
            ModelRequest(
                parts=[
                    ToolReturnPart(
                        "run_code",
                        "result",
                        tool_call_id="outer",
                        metadata={
                            **metadata_extra,
                            "tool_calls": {"outer__1": nested_call},
                            "tool_returns": {"outer__1": nested_return},
                        },
                    )
                ],
                run_id=return_run_id,
            ),
        ]
        if round_trip:
            restored = build_json_round_trip(messages)
            assert isinstance(restored[1].parts[0].metadata["tool_calls"]["outer__1"], dict)
            messages = restored

        assert count_skill_calls(messages, "run", _attribute_agent_skills_call) == expected
        # A return that is not marked as CodeMode's holds no nested parts, however it was stored.
        assert list(_iter_parts(messages[1]))[1:] == ([nested_call, nested_return] if metadata_extra else [])

    @pytest.mark.parametrize(
        "malformed",
        [
            pytest.param({"part_kind": "tool-return", "tool_name": "run_skill_script"}, id="missing_content"),
            pytest.param({"part_kind": "retry-prompt", "tool_name": "run_skill_script"}, id="wrong_kind"),
            pytest.param("not a part", id="string"),
            pytest.param(None, id="none"),
        ],
    )
    def test_a_nested_value_that_cannot_be_rebuilt_is_skipped_on_its_own(self, malformed):
        good_call = ToolCallPart(
            "run_skill_script", {"skill_name": "alpha", "script": "x"}, tool_call_id="outer__2"
        )
        good_return = ToolReturnPart("run_skill_script", "out", tool_call_id="outer__2")
        request = ModelRequest(
            parts=[
                ToolReturnPart(
                    "run_code",
                    "result",
                    tool_call_id="outer",
                    metadata={
                        "code_mode": True,
                        "tool_calls": {"outer__1": malformed, "outer__2": good_call},
                        "tool_returns": {"outer__1": malformed, "outer__2": good_return},
                    },
                )
            ],
            run_id="run",
        )
        messages = [
            ModelResponse(
                parts=[ToolCallPart("run_code", {"code": "..."}, tool_call_id="outer")], run_id="run"
            ),
            build_json_round_trip([request])[0],
        ]

        assert list(_iter_parts(messages[1])) == [messages[1].parts[0], good_call, good_return]
        assert count_skill_calls(messages, "run", _attribute_agent_skills_call) == {
            "alpha": {"run_skill_script": 1}
        }

    def test_a_code_mode_return_does_not_hide_native_calls(self):
        nested_call = ToolCallPart(
            "read_skill_resource", {"skill_name": "beta", "resource": "x"}, tool_call_id="outer__1"
        )
        messages = [
            ModelResponse(
                parts=[
                    ToolCallPart(
                        "run_skill_script", {"skill_name": "alpha", "script": "x"}, tool_call_id="c1"
                    ),
                    ToolCallPart("run_code", {"code": "..."}, tool_call_id="outer"),
                ],
                run_id="run",
            ),
            ModelRequest(
                parts=[
                    ToolReturnPart("run_skill_script", "out", tool_call_id="c1"),
                    ToolReturnPart(
                        "run_code",
                        "result",
                        tool_call_id="outer",
                        metadata={
                            "code_mode": True,
                            "tool_calls": {"outer__1": nested_call},
                            "tool_returns": {
                                "outer__1": ToolReturnPart(
                                    "read_skill_resource", "text", tool_call_id="outer__1"
                                )
                            },
                        },
                    ),
                ],
                run_id="run",
            ),
        ]

        assert count_skill_calls(messages, "run", _attribute_agent_skills_call) == {
            "alpha": {"run_skill_script": 1},
            "beta": {"read_skill_resource": 1},
        }


class TestDescribeSkillSource:
    @pytest.mark.parametrize(
        ("repo_path", "expected_path"),
        [
            pytest.param("skills", "skills/alpha", id="sub_path"),
            pytest.param("", "alpha", id="repo_root"),
        ],
    )
    def test_git_skill_names_repository_path_and_commit(self, tmp_path, repo_path, expected_path):
        skills_dir = tmp_path / "clone" / repo_path
        skill_dir = write_demo_skill(skills_dir, "alpha")
        source = GitSkills(repo_url="https://github.com/org/repo", path=repo_path, branch="main")
        locations = [_SkillsLocation(str(skills_dir), git=source, commit="0123abc")]

        assert describe_skill_source(str(skill_dir), locations) == {
            "repo_url": "https://github.com/org/repo",
            "path": expected_path,
            "branch": "main",
            "commit": "0123abc",
        }

    @pytest.mark.parametrize("nested_first", [False, True], ids=["containing_first", "nested_first"])
    def test_nested_source_wins_over_the_one_containing_it(self, tmp_path, nested_first):
        skill_dir = write_demo_skill(tmp_path / "clone", "alpha")
        source = GitSkills(repo_url="https://github.com/org/repo")
        locations = [
            _SkillsLocation(str(tmp_path)),
            _SkillsLocation(str(tmp_path / "clone"), git=source, commit="0123abc"),
        ]
        if nested_first:
            locations.reverse()

        assert describe_skill_source(str(skill_dir), locations)["repo_url"] == "https://github.com/org/repo"


class TestAttributeAgentSkillsCall:
    @pytest.mark.parametrize(
        ("tool_name", "args", "expected"),
        [
            pytest.param("load_capability", {"id": "alpha"}, ("alpha", "load_skill"), id="load"),
            pytest.param(
                "read_skill_resource",
                {"skill_name": "alpha", "resource": "x"},
                ("alpha", "read_skill_resource"),
                id="resource",
            ),
            pytest.param(
                "run_skill_script",
                {"skill_name": "alpha", "script": "x"},
                ("alpha", "run_skill_script"),
                id="script",
            ),
            pytest.param("load_capability", {"id": 1}, None, id="id_not_a_string"),
            # A prefixed AgentSkillsToolset on the same agent has its own tools, counted by itself.
            pytest.param("x_read_skill_resource", {"skill_name": "alpha"}, None, id="prefixed_tool"),
            pytest.param("load_skill", {"skill_name": "alpha"}, None, id="toolset_load_skill"),
            # The shape of harness 0.75+'s ``load_skill(name: str)`` (pydantic_ai_harness/skills/_toolset.py).
            pytest.param("load_skill", {"name": "alpha"}, ("alpha", "load_skill"), id="harness_load_skill"),
            pytest.param("load_skill", {"name": 1}, None, id="harness_load_skill_name_not_a_string"),
        ],
    )
    def test_maps_each_skill_tool(self, tool_name, args, expected):
        assert _attribute_agent_skills_call(ToolCallPart(tool_name, args)) == expected


class TestCountSkillCallsOfAgentSkills:
    def test_counts_a_call_approved_after_a_pause(self):
        messages = [
            ModelResponse(
                parts=[ToolCallPart("load_capability", {"id": "alpha"}, tool_call_id="call-1")],
                run_id="paused",
            ),
            ModelRequest(
                parts=[ToolReturnPart("load_capability", "ok", tool_call_id="call-1", outcome="success")],
                run_id="resumed",
            ),
        ]

        assert count_skill_calls(messages, "resumed", _attribute_agent_skills_call) == {
            "alpha": {"load_skill": 1}
        }
        assert count_skill_calls(messages, "paused", _attribute_agent_skills_call) == {}

    @pytest.mark.parametrize(
        ("outcome", "expected"),
        [
            pytest.param("success", {"alpha": {"load_skill": 1}}, id="loaded"),
            pytest.param("retried", {}, id="retried"),
        ],
    )
    def test_counts_a_successful_load_skill(self, outcome, expected):
        # The shape of harness 0.75+: a plain ``load_skill(name)`` function tool.
        messages = [
            ModelResponse(
                parts=[ToolCallPart("load_skill", {"name": "alpha"}, tool_call_id="c1")], run_id="run"
            ),
            ModelRequest(
                parts=[ToolReturnPart("load_skill", "body", tool_call_id="c1", outcome=outcome)], run_id="run"
            ),
        ]

        assert count_skill_calls(messages, "run", _attribute_agent_skills_call) == expected
