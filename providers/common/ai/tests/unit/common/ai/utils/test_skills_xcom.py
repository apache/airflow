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
"""Tests for the skills XCom helpers that ``AirflowSkills`` and ``AgentSkillsToolset`` share."""

from __future__ import annotations

import pytest
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart

from airflow.providers.common.ai.skills import GitSkills, _attribute_airflow_skills_call, _SkillsLocation
from airflow.providers.common.ai.toolsets.skills import _attribute_pydantic_ai_skills_call
from airflow.providers.common.ai.utils.skills_xcom import count_skill_calls, describe_skill_source


def _write_skill(directory, name="demo-skill"):
    skill_dir = directory / name
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: A {name} skill for tests.\n---\n\n# Demo\n"
    )
    return skill_dir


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
        skill_dir = _write_skill(skills_dir, "alpha")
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
        skill_dir = _write_skill(tmp_path / "clone", "alpha")
        source = GitSkills(repo_url="https://github.com/org/repo")
        locations = [
            _SkillsLocation(str(tmp_path)),
            _SkillsLocation(str(tmp_path / "clone"), git=source, commit="0123abc"),
        ]
        if nested_first:
            locations.reverse()

        assert describe_skill_source(str(skill_dir), locations)["repo_url"] == "https://github.com/org/repo"


class TestAttributeAirflowSkillsCall:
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
        ],
    )
    def test_maps_each_skill_tool(self, tool_name, args, expected):
        assert _attribute_airflow_skills_call(ToolCallPart(tool_name, args)) == expected


class TestCountSkillCallsOfAirflowSkills:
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

        assert count_skill_calls(messages, "resumed", _attribute_airflow_skills_call) == {
            "alpha": {"load_skill": 1}
        }
        assert count_skill_calls(messages, "paused", _attribute_airflow_skills_call) == {}
