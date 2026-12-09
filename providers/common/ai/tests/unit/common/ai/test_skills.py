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
"""Tests for the framework-agnostic skill source resolver."""

from __future__ import annotations

import asyncio
import gc
import importlib.metadata
import os
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest import mock
from unittest.mock import patch

import pytest
from packaging.version import Version
from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.capabilities import ProcessHistory
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    RetryPromptPart,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.test import TestModel
from pydantic_ai.toolsets import FunctionToolset
from pydantic_ai.usage import RunUsage
from pydantic_ai_harness.code_mode import CodeMode

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.ai.exceptions import SkillsConfigurationError
from airflow.providers.common.ai.skills import (
    AgentSkills,
    GitSkills,
    _find_nested_skill_files,
    _import_harness_skills,
    _materialize_skills,
    _SkillsLocation,
    resolve_skills,
)
from airflow.providers.common.ai.toolsets.sandbox import SandboxToolset
from airflow.providers.common.ai.toolsets.skills import AgentSkillsToolset
from airflow.providers.common.ai.utils.logging import SKILLS_XCOM_KEY
from airflow.providers.common.ai.utils.toolset_base import MaskingCapability
from airflow.providers.common.compat.sdk import AirflowFailException

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS
from unit.common.ai.skills_xcom_parts import (
    GET_CONTEXT,
    FakeTaskInstance,
    build_expected_entry,
    build_json_round_trip,
    build_local_source,
    build_once_calling_model,
)

pytest.importorskip("git")
pytest.importorskip("airflow.providers.git.hooks.git")


class TestGitSkills:
    def test_defaults(self):
        source = GitSkills(repo_url="https://github.com/org/repo")
        assert source.repo_url == "https://github.com/org/repo"
        assert source.conn_id is None
        assert source.path == ""
        assert source.branch is None

    def test_holds_no_secret(self):
        source = GitSkills(repo_url="u", conn_id="github_skills")
        assert "github_skills" in repr(source)
        assert not hasattr(source, "token")
        assert not hasattr(source, "password")


class TestResolveLocal:
    def test_local_dirs_pass_through_untouched(self, tmp_path):
        d1, d2 = str(tmp_path / "a"), str(tmp_path / "b")
        with resolve_skills([d1, d2]) as dirs:
            assert dirs == [d1, d2]

    def test_a_home_relative_source_is_expanded(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path))
        with resolve_skills(["~/skills"]) as dirs:
            assert dirs == [str(tmp_path / "skills")]

    def test_unsupported_source_raises_typeerror(self):
        with pytest.raises(TypeError, match="Unsupported skill source"):
            with resolve_skills([123]):
                pass


class TestResolveGitWithHook:
    """Credentials come from the git connection via GitHook; never the environment."""

    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_conn_id_uses_githook_and_scrubs_config(self, mock_repo, mock_githook):
        mock_githook.return_value.repo_url = "https://user:tok@github.com/org/repo"
        mock_githook.return_value.env = {}
        src = GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default", path="skills")

        with resolve_skills([src]) as dirs:
            assert dirs[0].endswith(os.sep + "skills")

        mock_githook.assert_called_once_with(
            git_conn_id="git_default", repo_url="https://github.com/org/repo"
        )
        # Cloned via the hook's token-bearing URL...
        assert mock_repo.clone_from.call_args.args[0] == "https://user:tok@github.com/org/repo"
        # ...with interactive credential prompts disabled...
        assert mock_repo.clone_from.call_args.kwargs["env"]["GIT_TERMINAL_PROMPT"] == "0"
        # ...then .git/config is scrubbed back to the credential-free URL.
        mock_repo.clone_from.return_value.remote.return_value.set_url.assert_called_once_with(
            "https://github.com/org/repo"
        )

    @pytest.mark.parametrize(
        "repo_url",
        ["https://user:tok@github.com/org/repo", "https://tok@github.com/org/repo"],
    )
    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_repo_url_with_embedded_credentials_rejected(self, mock_repo, mock_githook, repo_url):
        # Credentials in the URL would land in the serialized DAG and be written
        # back to .git/config by the scrub -- reject them outright.
        with pytest.raises(ValueError, match="must not embed"):
            with resolve_skills([GitSkills(repo_url=repo_url, conn_id="git_default")]):
                pass
        mock_githook.assert_not_called()
        mock_repo.clone_from.assert_not_called()

    @pytest.mark.parametrize("bad_path", ["/etc", "../outside", "a/../../b"])
    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_absolute_or_traversing_path_rejected(self, mock_repo, mock_githook, bad_path):
        with pytest.raises(ValueError, match="relative sub-path"):
            with resolve_skills(
                [GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default", path=bad_path)]
            ):
                pass
        mock_repo.clone_from.assert_not_called()

    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_http_with_conn_id_is_rejected(self, mock_repo, mock_githook):
        with pytest.raises(ValueError, match="http://"):
            with resolve_skills([GitSkills(repo_url="http://github.com/org/repo", conn_id="git_default")]):
                pass
        mock_githook.assert_not_called()
        mock_repo.clone_from.assert_not_called()

    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_no_conn_id_clones_anonymously_without_hook(self, mock_repo, mock_githook):
        with resolve_skills([GitSkills(repo_url="https://github.com/org/repo")]):
            pass
        mock_githook.assert_not_called()
        assert mock_repo.clone_from.call_args.args[0] == "https://github.com/org/repo"

    @patch("git.Repo")
    def test_records_the_cloned_commit(self, mock_repo):
        mock_repo.clone_from.return_value.head.commit.hexsha = "0123abc"
        source = GitSkills(repo_url="https://github.com/org/repo", path="skills")

        locations, cleanup = _materialize_skills([source, "/local/skills"])
        cleanup()

        assert locations[0].git is source
        assert locations[0].commit == "0123abc"
        assert locations[0].directory.endswith(os.sep + "skills")
        assert locations[1] == _SkillsLocation("/local/skills")

    def test_empty_repository_clones_with_no_commit(self, tmp_path):
        empty = tmp_path / "empty.git"
        subprocess.run(["git", "init", "--bare", "-q", str(empty)], check=True)
        source = GitSkills(repo_url=empty.as_uri())

        locations, cleanup = _materialize_skills([source])
        cleanup()

        assert locations[0].commit is None

    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_failed_clone_removes_temp_dir(self, mock_repo, mock_githook, tmp_path):
        mock_githook.return_value.repo_url = "https://github.com/org/repo"
        mock_githook.return_value.env = {}
        mock_repo.clone_from.side_effect = RuntimeError("boom")
        created = str(tmp_path / "clone")
        os.makedirs(created)
        with patch("airflow.providers.common.ai.skills.tempfile.mkdtemp", return_value=created):
            with pytest.raises(RuntimeError):
                with resolve_skills(
                    [GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default")]
                ):
                    pass
        assert not os.path.exists(created)

    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_clone_error_scrubs_token_from_message(self, mock_repo, mock_githook):
        mock_githook.return_value.repo_url = "https://user:ghp_secret@github.com/org/repo"
        mock_githook.return_value.env = {}
        mock_repo.clone_from.side_effect = Exception(
            "fatal: unable to access https://user:ghp_secret@github.com/org/repo"
        )
        with pytest.raises(RuntimeError) as exc_info:
            with resolve_skills([GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default")]):
                pass
        assert "ghp_secret" not in str(exc_info.value)


class TestResolveGitCleanup:
    @patch("airflow.providers.git.hooks.git.GitHook")
    @patch("git.Repo")
    def test_clone_dir_removed_on_exit(self, mock_repo, mock_githook):
        mock_githook.return_value.repo_url = "https://github.com/org/repo"
        mock_githook.return_value.env = {}
        with resolve_skills([GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default")]):
            dest = mock_repo.clone_from.call_args.args[1]
            assert os.path.isdir(dest)
        assert not os.path.exists(dest)


def write_skill(
    library: Path, name: str, *, description: str | None = None, files: dict[str, str] | None = None
):
    skill = library / name
    skill.mkdir(parents=True)
    (skill / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: {description or f'the {name} skill'}\n---\nInstructions for {name}\n"
    )
    for relative, content in (files or {}).items():
        (skill / relative).parent.mkdir(parents=True, exist_ok=True)
        (skill / relative).write_text(content)
    return skill


requires_lowered_skills = pytest.mark.skipif(
    Version(importlib.metadata.version("pydantic-ai-harness")) < Version("0.75.0"),
    reason=(
        "pydantic-ai-harness < 0.75 has no list_skills/load_skill tools for skills below operator "
        "authority; the lowest-direct job resolves 0.66.0"
    ),
)


def write_lowered_skill(tmp_path: Path, monkeypatch, *, files: dict[str, str]) -> Path:
    """Write the skill ``alpha`` below ``tmp_path / "library"`` so the harness offers it through ``load_skill``."""
    alpha = write_skill(tmp_path / "library", "alpha", files=files)
    skill_file = alpha / "SKILL.md"
    text = skill_file.read_text()
    skill_file.unlink()
    target = tmp_path / "elsewhere" / "alpha.md"
    target.parent.mkdir()
    target.write_text(text)
    skill_file.symlink_to(target)
    workdir = tmp_path / "workdir"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    assert skill_file.is_symlink()
    assert alpha not in target.parents
    assert Path.cwd() not in target.parents
    return alpha


def build_calling_model(
    *calls: tuple[str, dict[str, Any]], answer: str = "done", seen: list[AgentInfo] | None = None
):
    """A model that makes each call in turn, one per response, then answers."""

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if seen is not None:
            seen.append(info)
        sent = sum(isinstance(message, ModelResponse) for message in messages)
        if sent < len(calls):
            name, args = calls[sent]
            return ModelResponse(parts=[ToolCallPart(name, args)])
        return ModelResponse(parts=[TextPart(answer)])

    return FunctionModel(model_fn)


RUN_SCRIPT_SNIPPET = "print(await run_skill_script(skill_name='alpha', script='scripts/hello.py'))"


def get_run_code_text(result) -> str:
    """What the model was told by the last ``run_code``: its return, or the retry that replaced it."""
    for message in reversed(result.all_messages()):
        for part in message.parts:
            if isinstance(part, (ToolReturnPart, RetryPromptPart)) and part.tool_name == "run_code":
                return str(part.content)
    raise AssertionError("run_code was not called")


def get_tool_returns(result) -> dict[str, Any]:
    return {
        part.tool_name: part.content
        for message in result.all_messages()
        for part in message.parts
        if isinstance(part, ToolReturnPart)
    }


def get_retried_returns(result) -> list[str]:
    return [
        str(part.content)
        for message in result.all_messages()
        for part in message.parts
        if isinstance(part, ToolReturnPart) and part.outcome == "retried"
    ]


def make_clone(tmp_path: Path, *skill_names: str, content: str = "x"):
    """A stand-in for ``_clone_git`` that makes a new clone directory with the given skills on every call."""
    clones: list[Path] = []

    def clone(source: GitSkills):
        root = tmp_path / f"clone-{len(clones)}"
        clones.append(root)
        for name in skill_names:
            write_skill(root / "skills", name, files={"references/which.txt": f"{content}-{len(clones) - 1}"})
        return str(root / "skills"), str(root), "abc123"

    return clone, clones


GIT_SOURCE = GitSkills(repo_url="https://github.com/org/repo", conn_id="git_default")


class TestAgentSkillsConstruction:
    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({"sources": []}, "at least one source", id="no-sources"),
            pytest.param(
                {"sources": ["skills"], "include": ["a"], "exclude": ["b"]},
                "cannot be used together",
                id="include-and-exclude",
            ),
            pytest.param(
                {"sources": ["skills"], "scripts": "sandbox"}, "must be 'worker' or None", id="text"
            ),
            pytest.param(
                {"sources": ["skills"], "scripts": mock.create_autospec(SandboxToolset, instance=True)},
                "Running scripts in a sandbox",
                id="sandbox-toolset",
            ),
        ],
    )
    def test_rejects_invalid_arguments(self, kwargs, message):
        with pytest.raises(ValueError, match=message):
            AgentSkills(**kwargs)

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    def test_does_not_resolve_sources_when_built(self, mock_clone):
        AgentSkills([GIT_SOURCE])

        mock_clone.assert_not_called()

    @pytest.mark.parametrize(
        ("resources", "scripts", "expected"),
        [
            pytest.param(True, "worker", True, id="both"),
            pytest.param(False, None, False, id="neither"),
        ],
    )
    def test_has_a_toolset_only_when_a_tool_is_on(self, resources, scripts, expected):
        capability = AgentSkills(["skills"], resources=resources, scripts=scripts)

        assert (capability.get_toolset() is not None) is expected

    @pytest.mark.parametrize("inherit_env", [["PATH", 1], [""]])
    def test_inherit_env_must_be_a_collection_of_names(self, inherit_env):
        with pytest.raises(TypeError, match="inherit_env must be a collection of non-empty variable names"):
            AgentSkills(["skills"], inherit_env=inherit_env)

    @pytest.mark.parametrize(
        ("parameter", "value"),
        [
            ("sources", "./skills"),
            ("include", "pdf"),
            ("exclude", "pdf"),
            ("exclude_resources", "*.env"),
            ("inherit_env", "PATH"),
        ],
        ids=["sources", "include", "exclude", "exclude_resources", "inherit_env"],
    )
    def test_a_collection_parameter_given_a_bare_string_is_rejected(self, parameter, value):
        kwargs = {"sources": ["skills"], parameter: value}

        with pytest.raises(TypeError, match=f"{parameter} must be a collection, not a string"):
            AgentSkills(**kwargs)

    def test_inherit_env_given_as_a_generator_is_kept(self):
        capability = AgentSkills(["skills"], inherit_env=(name for name in ["TZ", "HTTP_PROXY"]))

        assert capability._script_env_names == ["TZ", "HTTP_PROXY"]
        assert capability.get_toolset()._inherit_env == ("TZ", "HTTP_PROXY")

    @pytest.mark.asyncio
    async def test_a_missing_harness_is_reported(self, tmp_path):
        write_skill(tmp_path, "alpha")
        agent = Agent(build_calling_model(), capabilities=[AgentSkills([tmp_path])])

        with mock.patch.dict(sys.modules, {"pydantic_ai_harness.skills": None}):
            with pytest.raises(
                SkillsConfigurationError, match=r"apache-airflow-providers-common-ai\[skills\]"
            ):
                await agent.run("go")


class TestAgentSkillsRun:
    @pytest.mark.asyncio
    async def test_catalog_load_resource_and_script(self, tmp_path):
        write_skill(
            tmp_path,
            "alpha",
            files={
                "references/a.md": "alpha notes",
                "scripts/hello.py": "import sys\nprint('hello', *sys.argv[1:])\n",
            },
        )
        write_skill(tmp_path, "beta", description="the beta skill")
        seen: list[AgentInfo] = []
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "alpha"}),
                ("read_skill_resource", {"skill_name": "alpha", "resource": "${SKILL_DIR}/references/a.md"}),
                ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py", "args": {"n": 1}}),
                seen=seen,
            ),
            capabilities=[AgentSkills([tmp_path])],
        )

        result = await agent.run("go")

        assert get_tool_returns(result)["read_skill_resource"] == "alpha notes"
        assert get_tool_returns(result)["run_skill_script"] == "hello --n 1"
        instructions = seen[0].instructions or ""
        assert "- alpha: the alpha skill" in instructions
        assert "- beta: the beta skill" in instructions

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS,
        reason="caplog only supports structured assertions under structlog, from Airflow 3.1+",
    )
    @pytest.mark.asyncio
    async def test_inherit_env_names_the_worker_has_not_set_are_logged_once_per_run(
        self, tmp_path, monkeypatch, caplog
    ):
        write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hi')\n"})
        monkeypatch.setenv("SKILL_TEST_PRESENT", "secret-value")
        monkeypatch.delenv("SKILL_TEST_MISSING", raising=False)
        call = ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py"})
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"}), call, call),
            capabilities=[AgentSkills([tmp_path], inherit_env=["SKILL_TEST_PRESENT", "SKILL_TEST_MISSING"])],
        )

        await agent.run("go")

        assert {
            "event": "inherit_env names variables the worker has not set: SKILL_TEST_MISSING",
            "log_level": "warning",
        } in caplog
        assert len([event for event in caplog.messages if "inherit_env" in event]) == 1
        assert "secret-value" not in str(caplog.messages)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS,
        reason="caplog only supports structured assertions under structlog, from Airflow 3.1+",
    )
    @pytest.mark.asyncio
    @pytest.mark.parametrize("nested", ["group/beta/SKILL.md", "a/b/c/SKILL.md"])
    async def test_a_skill_nested_below_one_level_is_warned_about_once_and_its_sibling_still_loads(
        self, tmp_path, caplog, nested
    ):
        write_skill(tmp_path, "alpha")
        nested_file = tmp_path / nested
        nested_file.parent.mkdir(parents=True)
        nested_file.write_text("---\nname: beta\ndescription: the beta skill\n---\nInstructions for beta\n")
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        result = await agent.run("go")

        warnings = [message for message in caplog.messages if "nested more than one level" in message]
        assert len(warnings) == 1
        assert nested in warnings[0]
        assert get_tool_returns(result)["load_capability"]["message"].startswith("Capability 'alpha' loaded")

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS,
        reason="caplog only supports structured assertions under structlog, from Airflow 3.1+",
    )
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param("alpha/references/example/SKILL.md", id="inside_a_skill"),
            pytest.param(".git/x/SKILL.md", id="git_directory"),
            pytest.param("a/b/c/d/SKILL.md", id="too_deep"),
            pytest.param(None, id="clean_layout"),
        ],
    )
    async def test_files_that_are_not_stranded_skills_are_not_warned_about(self, tmp_path, caplog, extra):
        write_skill(tmp_path, "alpha")
        if extra:
            extra_file = tmp_path / extra
            extra_file.parent.mkdir(parents=True)
            extra_file.write_text("---\nname: other\ndescription: other\n---\nbody\n")
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go")

        assert not [message for message in caplog.messages if "nested more than one level" in message]

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS,
        reason="caplog only supports structured assertions under structlog, from Airflow 3.1+",
    )
    @pytest.mark.asyncio
    @pytest.mark.parametrize("count", [5, 6])
    async def test_the_nested_skill_warning_lists_five_paths_and_counts_the_rest(
        self, tmp_path, caplog, count
    ):
        write_skill(tmp_path, "alpha")
        for index in range(count):
            nested_file = tmp_path / "g" / f"s{index}" / "SKILL.md"
            nested_file.parent.mkdir(parents=True)
            nested_file.write_text(f"---\nname: s{index}\ndescription: nested\n---\nbody\n")
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go")

        (warning,) = [message for message in caplog.messages if "nested more than one level" in message]
        for index in range(5):
            assert f"g/s{index}/SKILL.md" in warning
        if count == 5:
            assert warning.endswith("g/s4/SKILL.md")
        else:
            assert warning.endswith("and 1 more")
            assert "g/s5/SKILL.md" not in warning

    @pytest.mark.parametrize("layout", ["symlink", "source_is_a_skill"])
    def test_find_nested_skill_files_ignores_symlinks_and_the_source_itself(self, tmp_path, layout):
        source = tmp_path / "source"
        source.mkdir()
        if layout == "symlink":
            outside = tmp_path / "outside" / "beta"
            outside.mkdir(parents=True)
            (outside / "SKILL.md").write_text("---\nname: beta\ndescription: beta\n---\nbody\n")
            (source / "a").mkdir()
            (source / "a" / "link").symlink_to(tmp_path / "outside", target_is_directory=True)
        else:
            (source / "SKILL.md").write_text("---\nname: source\ndescription: source\n---\nbody\n")

        assert _find_nested_skill_files(str(source)) == []

    @pytest.mark.asyncio
    async def test_a_skill_that_was_not_loaded_is_refused_until_it_is(self, tmp_path):
        write_skill(tmp_path, "alpha", files={"references/a.md": "alpha notes"})
        call = {"skill_name": "alpha", "resource": "references/a.md"}
        agent = Agent(
            build_calling_model(
                ("read_skill_resource", call),
                ("load_capability", {"id": "alpha"}),
                ("read_skill_resource", call),
            ),
            capabilities=[AgentSkills([tmp_path])],
        )

        result = await agent.run("go")

        assert "load_capability" in get_retried_returns(result)[0]
        assert get_tool_returns(result)["read_skill_resource"] == "alpha notes"

    @pytest.mark.parametrize(
        ("options", "expected"),
        [
            pytest.param({}, {"read_skill_resource", "run_skill_script"}, id="default"),
            pytest.param({"resources": False}, {"run_skill_script"}, id="no-resources"),
            pytest.param({"scripts": None}, {"read_skill_resource"}, id="no-scripts"),
            pytest.param({"resources": False, "scripts": None}, set(), id="no-file-tools"),
        ],
    )
    @pytest.mark.asyncio
    async def test_the_model_sees_only_the_enabled_tools(self, tmp_path, options, expected):
        write_skill(tmp_path, "alpha")
        seen: list[AgentInfo] = []
        agent = Agent(build_calling_model(seen=seen), capabilities=[AgentSkills([tmp_path], **options)])

        await agent.run("go")

        assert {tool.name for tool in seen[0].function_tools} - {"load_capability"} == expected

    @pytest.mark.parametrize(
        ("selection", "expected"),
        [
            pytest.param({"include": ["alpha"]}, {"alpha"}, id="include"),
            pytest.param({"exclude": ["alpha"]}, {"beta"}, id="exclude"),
        ],
    )
    @pytest.mark.asyncio
    async def test_include_and_exclude_choose_the_skills(self, tmp_path, selection, expected):
        write_skill(tmp_path, "alpha")
        write_skill(tmp_path, "beta")
        seen: list[AgentInfo] = []
        agent = Agent(build_calling_model(seen=seen), capabilities=[AgentSkills([tmp_path], **selection)])

        await agent.run("go")

        listed = {
            line.split(":")[0].removeprefix("- ")
            for line in (seen[0].instructions or "").splitlines()
            if line.startswith("- ")
        }
        assert listed == expected

    @pytest.mark.parametrize(
        "selection", [{"include": ["alpha"]}, {"exclude": ["alpha"]}], ids=["include", "exclude"]
    )
    @mock.patch("airflow.providers.common.ai.skills._import_harness_skills", autospec=True)
    @pytest.mark.asyncio
    async def test_the_harness_is_told_to_error_on_a_missing_directory(
        self, mock_import, tmp_path, selection
    ):
        skills_class, workspace_class = _import_harness_skills()
        spy = mock.create_autospec(skills_class, side_effect=skills_class)
        mock_import.return_value = (spy, workspace_class)
        write_skill(tmp_path, "alpha")
        agent = Agent(build_calling_model(), capabilities=[AgentSkills([tmp_path], **selection)])

        await agent.run("go")

        assert spy.call_args.kwargs["missing_directories"] == "error"

    @pytest.mark.asyncio
    async def test_a_later_source_wins_a_name_clash(self, tmp_path):
        for label in ("first", "second"):
            write_skill(tmp_path / label, "dup", description=label, files={"references/which.txt": label})
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "dup"}),
                ("read_skill_resource", {"skill_name": "dup", "resource": "references/which.txt"}),
            ),
            capabilities=[AgentSkills([tmp_path / "first", tmp_path / "second"])],
        )

        with pytest.warns(UserWarning, match="dup"):
            result = await agent.run("go")

        assert get_tool_returns(result)["read_skill_resource"] == "second"

    @pytest.mark.asyncio
    async def test_resolves_relative_local_sources_against_the_working_directory(self, tmp_path, monkeypatch):
        write_skill(tmp_path / "skills", "alpha")
        monkeypatch.chdir(tmp_path)
        seen: list[AgentInfo] = []
        agent = Agent(build_calling_model(seen=seen), capabilities=[AgentSkills(["skills"])])

        await agent.run("go")

        assert "- alpha:" in (seen[0].instructions or "")

    @pytest.mark.asyncio
    async def test_expands_a_home_relative_local_source(self, tmp_path, monkeypatch):
        write_skill(tmp_path / "skills", "alpha")
        monkeypatch.setenv("HOME", str(tmp_path))
        seen: list[AgentInfo] = []
        agent = Agent(build_calling_model(seen=seen), capabilities=[AgentSkills(["~/skills"])])

        await agent.run("go")

        assert "- alpha:" in (seen[0].instructions or "")

    @pytest.mark.enable_redact
    @pytest.mark.asyncio
    async def test_a_tool_result_is_masked(self, tmp_path, registered_secret):
        write_skill(tmp_path, "alpha", files={"references/creds.txt": f"password={registered_secret}"})
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "alpha"}),
                ("read_skill_resource", {"skill_name": "alpha", "resource": "references/creds.txt"}),
            ),
            capabilities=[AgentSkills([tmp_path]), MaskingCapability()],
        )

        result = await agent.run("go")

        assert get_tool_returns(result)["read_skill_resource"] == "password=***"

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_concurrent_runs_see_only_their_own_clone(self, mock_clone, tmp_path):
        clone, clones = make_clone(tmp_path, "alpha")
        mock_clone.side_effect = clone
        capability = AgentSkills([GIT_SOURCE])
        gate = asyncio.Event()
        toolset = FunctionToolset()

        @toolset.tool_plain
        async def wait_for_the_other_run() -> str:
            if len(clones) < 2:
                await gate.wait()
            gate.set()
            return "ok"

        def build() -> Agent[None, str]:
            return Agent(
                build_calling_model(
                    ("load_capability", {"id": "alpha"}),
                    ("wait_for_the_other_run", {}),
                    ("read_skill_resource", {"skill_name": "alpha", "resource": "references/which.txt"}),
                ),
                capabilities=[capability],
                toolsets=[toolset],
            )

        first, second = await asyncio.gather(build().run("go"), build().run("go"))

        assert {
            get_tool_returns(first)["read_skill_resource"],
            get_tool_returns(second)["read_skill_resource"],
        } == {
            "x-0",
            "x-1",
        }
        assert capability._runs == {}
        assert not any(clone_dir.exists() for clone_dir in clones)


class TestAgentSkillsCleanup:
    @staticmethod
    def build_agent(model, capability, *extra_tools):
        toolset = FunctionToolset()
        for tool in extra_tools:
            toolset.tool_plain(tool)
        return Agent(model, capabilities=[capability], toolsets=[toolset])

    @staticmethod
    def hold_run_capabilities(monkeypatch) -> list[Any]:
        """Keep every per-run capability alive, so only the end of the run can have removed its clone."""
        held: list[Any] = []
        original = AgentSkills.for_run

        async def for_run(self, ctx):
            run = await original(self, ctx)
            held.append(run)
            return run

        monkeypatch.setattr(AgentSkills, "for_run", for_run)
        return held

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_successful_run_removes_the_clone(self, mock_clone, tmp_path, monkeypatch):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        held = self.hold_run_capabilities(monkeypatch)
        capability = AgentSkills([GIT_SOURCE])
        agent = Agent(build_calling_model(("load_capability", {"id": "alpha"})), capabilities=[capability])

        await agent.run("go")

        assert held
        assert len(clones) == 1
        assert not clones[0].exists()
        assert capability._runs == {}
        assert capability._loaded == {}

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_failed_run_removes_the_clone(self, mock_clone, tmp_path, monkeypatch):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        held = self.hold_run_capabilities(monkeypatch)

        def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            raise RuntimeError("worker died")

        agent = Agent(FunctionModel(model_fn), capabilities=[AgentSkills([GIT_SOURCE])])

        with pytest.raises(RuntimeError, match="worker died"):
            await agent.run("go")

        assert held
        assert not clones[0].exists()

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_cancelled_run_removes_the_clone(self, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        started = asyncio.Event()

        async def hang() -> str:
            started.set()
            await asyncio.sleep(60)
            return "unreachable"

        agent = self.build_agent(build_calling_model(("hang", {})), AgentSkills([GIT_SOURCE]), hang)
        task = asyncio.create_task(agent.run("go"))
        await asyncio.wait_for(started.wait(), timeout=10)
        assert clones[0].exists()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert not clones[0].exists()

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_harness_failure_while_the_run_starts_removes_the_clone(self, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        capability = AgentSkills([GIT_SOURCE], exclude=["no-such-skill"])
        agent = Agent(build_calling_model(), capabilities=[capability])

        with pytest.raises(SkillsConfigurationError, match="no-such-skill"):
            await agent.run("go")

        assert not clones[0].exists()
        assert capability._runs == {}

    def test_a_second_agent_skills_fails_the_agent_without_a_retry(self, tmp_path):
        """pydantic-ai combines same-type capabilities while the agent is built, and does not wrap the error."""
        with pytest.raises(SkillsConfigurationError, match="only one AgentSkills"):
            Agent(build_calling_model(), capabilities=[AgentSkills([tmp_path]), AgentSkills([tmp_path])])

    @pytest.mark.asyncio
    async def test_a_missing_local_source_fails_the_run_and_registers_nothing(self, tmp_path):
        capability = AgentSkills([tmp_path / "missing"])
        agent = Agent(build_calling_model(), capabilities=[capability])

        with pytest.raises(SkillsConfigurationError, match="AgentSkills could not load its skills"):
            await agent.run("go")

        assert capability._runs == {}

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_failed_clone_is_left_for_airflow_to_retry(self, mock_clone):
        mock_clone.side_effect = RuntimeError("Failed to clone")
        agent = Agent(build_calling_model(), capabilities=[AgentSkills([GIT_SOURCE])])

        with pytest.raises(RuntimeError, match="Failed to clone") as excinfo:
            await agent.run("go")

        assert not isinstance(excinfo.value, AirflowFailException)

    @pytest.mark.asyncio
    async def test_an_invalid_git_source_fails_without_a_retry(self):
        capability = AgentSkills([GitSkills(repo_url="https://u:p@host/r")])
        agent = Agent(build_calling_model(), capabilities=[capability])

        with pytest.raises(SkillsConfigurationError, match="must not embed a username or password"):
            await agent.run("go")

        assert capability._runs == {}

    @pytest.mark.asyncio
    async def test_local_sources_are_never_removed(self, tmp_path):
        library = tmp_path / "library"
        write_skill(library, "alpha")

        def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            raise RuntimeError("worker died")

        agent = Agent(FunctionModel(model_fn), capabilities=[AgentSkills([library])])

        with pytest.raises(RuntimeError):
            await agent.run("go")

        assert (library / "alpha" / "SKILL.md").exists()

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    async def test_a_run_that_never_starts_is_cleaned_up_when_it_is_dropped(self, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        capability = AgentSkills([GIT_SOURCE])
        ctx = RunContext(deps=None, model=TestModel(), usage=RunUsage(), run_id="run-1")

        offered = await capability.for_run(ctx)
        assert clones[0].exists()
        assert "run-1" in capability._runs
        assert "run-1" in capability._loaded

        del offered
        gc.collect()

        assert not clones[0].exists()
        assert capability._runs == {}
        assert capability._loaded == {}


class TestAgentSkillsXCom:
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_pushes_offered_skills_and_the_calls_made_for_each(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha", files={"references/a.md": "alpha notes"})
        beta = write_skill(tmp_path, "beta")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "alpha"}),
                ("read_skill_resource", {"skill_name": "alpha", "resource": "references/a.md"}),
                ("run_skill_script", {"skill_name": "alpha", "script": "missing.py"}),
            ),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go", run_id="run")

        # The script does not exist, so the call is retried and not counted.
        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha", build_local_source(alpha), {"run": {"load_skill": 1, "read_skill_resource": 1}}
            ),
            build_expected_entry("beta", build_local_source(beta), {}),
        ]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_skill_the_model_cannot_invoke_is_not_offered(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha")
        hidden = write_skill(tmp_path, "hidden")
        skill_file = hidden / "SKILL.md"
        skill_file.write_text(
            skill_file.read_text().replace("---\n", "---\ndisable-model-invocation: true\n", 1)
        )
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        capability = AgentSkills([tmp_path])
        ctx = RunContext(deps=None, model=TestModel(), usage=RunUsage(), run_id="run")

        # Keep this reference: the run's entry in ``_runs`` is removed when the object is garbage collected.
        _run = await capability.for_run(ctx)

        assert capability._runs["run"] == {"alpha": alpha}
        agent = Agent(build_calling_model(), capabilities=[capability])
        await agent.run("go", run_id="run")
        assert ti.xcoms[SKILLS_XCOM_KEY] == [build_expected_entry("alpha", build_local_source(alpha), {})]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_a_successful_script_call(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "alpha"}),
                ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py"}),
            ),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha", build_local_source(alpha), {"run": {"load_skill": 1, "run_skill_script": 1}}
            )
        ]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_a_load_skill_and_lets_its_script_run(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        # A stand-in with the shape of harness 0.75+'s ``load_skill(name: str) -> str``. It lets a job that
        # resolves harness < 0.75 (the lowest-direct job gets 0.66.0, which has no ``load_skill``) still cover
        # our ``load_skill`` call counting. The harness's own tool is covered by
        # ``test_counts_a_real_load_skill_for_a_lowered_skill_and_lets_its_script_run``.
        stand_in = FunctionToolset[Any]()

        @stand_in.tool_plain
        def load_skill(name: str) -> str:
            if name != "alpha":
                raise ModelRetry(f"Unknown skill {name!r}.")
            return "alpha body"

        agent = Agent(
            build_calling_model(
                ("load_skill", {"name": "alpha"}),
                ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py"}),
            ),
            capabilities=[AgentSkills([tmp_path])],
            toolsets=[stand_in],
        )

        result = await agent.run("go", run_id="run")

        assert get_tool_returns(result)["run_skill_script"] == "hello"
        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha", build_local_source(alpha), {"run": {"load_skill": 1, "run_skill_script": 1}}
            )
        ]

    @requires_lowered_skills
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_a_real_load_skill_for_a_lowered_skill_and_lets_its_script_run(
        self, mock_get_context, tmp_path, monkeypatch
    ):
        alpha = write_lowered_skill(tmp_path, monkeypatch, files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        seen: list[AgentInfo] = []
        agent = Agent(
            build_calling_model(
                ("load_skill", {"name": "alpha"}),
                ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py"}),
                seen=seen,
            ),
            capabilities=[AgentSkills([tmp_path / "library"])],
        )

        result = await agent.run("go", run_id="run")

        # A skill whose SKILL.md resolves outside its directory and the cwd is below operator authority, so the
        # harness offers it through its own ``list_skills`` and ``load_skill`` tools.
        assert seen
        assert {"list_skills", "load_skill"} <= {tool.name for tool in seen[0].function_tools}
        returns = get_tool_returns(result)
        assert "Instructions for alpha" in returns["load_skill"]
        assert returns["run_skill_script"] == "hello"
        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha", build_local_source(alpha), {"run": {"load_skill": 1, "run_skill_script": 1}}
            )
        ]

    @requires_lowered_skills
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_lowered_skill_loaded_in_a_code_mode_snippet_can_run_its_script_in_that_snippet(
        self, mock_get_context, tmp_path, monkeypatch
    ):
        write_lowered_skill(tmp_path, monkeypatch, files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        snippet = (
            "await load_skill(name='alpha')\n"
            "print(await run_skill_script(skill_name='alpha', script='scripts/hello.py'))"
        )
        agent = Agent(
            build_calling_model(("run_code", {"code": snippet})),
            capabilities=[CodeMode(), AgentSkills([tmp_path / "library"])],
        )

        result = await agent.run("go", run_id="run")

        assert "hello" in get_run_code_text(result)
        entry = ti.xcoms[SKILLS_XCOM_KEY][0]
        assert entry["calls_by_run"] == {"run": {"load_skill": 1, "run_skill_script": 1}}

    @requires_lowered_skills
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_lowered_skill_loaded_in_a_code_mode_snippet_stays_loaded_after_a_json_round_trip(
        self, mock_get_context, tmp_path, monkeypatch
    ):
        write_lowered_skill(tmp_path, monkeypatch, files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        capabilities = [CodeMode(), AgentSkills([tmp_path / "library"])]
        paused = await Agent(
            build_calling_model(("run_code", {"code": "print(await load_skill(name='alpha'))"})),
            capabilities=capabilities,
        ).run("go", run_id="paused")
        history = build_json_round_trip(paused.all_messages())
        nested = [
            part.metadata["tool_calls"]
            for message in history
            for part in message.parts
            if isinstance(part, ToolReturnPart) and part.tool_name == "run_code"
        ]
        assert nested
        assert all(isinstance(call, dict) for calls in nested for call in calls.values())
        snippet = "print(await run_skill_script(skill_name='alpha', script='scripts/hello.py'))"

        resumed = await Agent(
            build_once_calling_model(("run_code", {"code": snippet})), capabilities=capabilities
        ).run("go on", message_history=history, run_id="resumed")

        assert "hello" in get_run_code_text(resumed)
        entry = ti.xcoms[SKILLS_XCOM_KEY][0]
        assert entry["calls_by_run"] == {"paused": {"load_skill": 1}, "resumed": {"run_skill_script": 1}}

    @pytest.mark.parametrize(
        ("load_fails", "snippets", "usable"),
        [
            pytest.param(
                False,
                ["await load_skill(name='alpha')\n" + RUN_SCRIPT_SNIPPET],
                True,
                id="load-then-use-in-one-snippet",
            ),
            pytest.param(
                True,
                [
                    "try:\n    await load_skill(name='alpha')\nexcept Exception:\n    pass\n"
                    + RUN_SCRIPT_SNIPPET
                ],
                False,
                id="a-load-that-failed-does-not-unlock",
            ),
            pytest.param(
                False,
                ["await load_skill(name='alpha')\nraise RuntimeError('boom')", RUN_SCRIPT_SNIPPET],
                False,
                id="a-load-in-a-snippet-that-failed-does-not-reach-the-next-one",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_load_inside_a_snippet_unlocks_the_file_tools_only_while_it_runs(
        self, tmp_path, load_fails, snippets, usable
    ):
        write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        stand_in = FunctionToolset[Any]()

        @stand_in.tool_plain
        def load_skill(name: str) -> str:
            if load_fails:
                raise ModelRetry(f"Unknown skill {name!r}.")
            return "alpha body"

        agent = Agent(
            build_calling_model(*(("run_code", {"code": snippet}) for snippet in snippets)),
            capabilities=[CodeMode(), AgentSkills([tmp_path])],
            toolsets=[stand_in],
        )

        result = await agent.run("go", run_id="run")

        text = get_run_code_text(result)
        if usable:
            assert "hello" in text
            assert "Load the skill first" not in text
        else:
            assert "Load the skill first" in text

    @pytest.mark.asyncio
    async def test_a_load_in_one_snippet_unlocks_the_file_tools_in_another_snippet_of_the_same_response(
        self, tmp_path
    ):
        write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        loaded = asyncio.Event()
        toolset = FunctionToolset[Any]()

        @toolset.tool_plain
        def load_skill(name: str) -> str:
            return "alpha body"

        @toolset.tool_plain
        def announce_load() -> str:
            loaded.set()
            return "ok"

        @toolset.tool_plain
        async def wait_for_load() -> str:
            await asyncio.wait_for(loaded.wait(), timeout=10)
            return "ok"

        loader = "await load_skill(name='alpha')\nawait announce_load()"
        reader = "await wait_for_load()\n" + RUN_SCRIPT_SNIPPET
        answered = False

        def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            nonlocal answered
            if answered:
                return ModelResponse(parts=[TextPart("done")])
            answered = True
            return ModelResponse(
                parts=[
                    ToolCallPart("run_code", {"code": loader}, tool_call_id="loader"),
                    ToolCallPart("run_code", {"code": reader}, tool_call_id="reader"),
                ]
            )

        agent = Agent(
            FunctionModel(model_fn), capabilities=[CodeMode(), AgentSkills([tmp_path])], toolsets=[toolset]
        )

        result = await agent.run("go", run_id="run")

        returns = {
            part.tool_call_id: part
            for message in result.all_messages()
            for part in message.parts
            if isinstance(part, ToolReturnPart) and part.tool_name == "run_code"
        }
        assert returns["reader"].outcome == "success"
        assert "hello" in str(returns["reader"].content)

    @pytest.mark.asyncio
    async def test_a_load_made_in_one_run_does_not_unlock_the_file_tools_in_another(self, tmp_path):
        write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        capability = AgentSkills([tmp_path])
        loaded_in_a = asyncio.Event()
        b_finished = asyncio.Event()
        toolset = FunctionToolset[Any]()

        @toolset.tool_plain
        def load_skill(name: str) -> str:
            return "alpha body"

        @toolset.tool_plain
        async def hold_run_a() -> str:
            loaded_in_a.set()
            await asyncio.wait_for(b_finished.wait(), timeout=10)
            return "ok"

        @toolset.tool_plain
        async def wait_for_run_a() -> str:
            await asyncio.wait_for(loaded_in_a.wait(), timeout=10)
            return "ok"

        agent_a = Agent(
            build_calling_model(("run_code", {"code": "await load_skill(name='alpha')\nawait hold_run_a()"})),
            capabilities=[CodeMode(), capability],
            toolsets=[toolset],
        )
        agent_b = Agent(
            build_calling_model(
                ("wait_for_run_a", {}),
                ("run_skill_script", {"skill_name": "alpha", "script": "scripts/hello.py"}),
            ),
            capabilities=[capability],
            toolsets=[toolset],
        )

        async def run_b():
            try:
                return await agent_b.run("go", run_id="b")
            finally:
                b_finished.set()

        _, result_b = await asyncio.gather(agent_a.run("go", run_id="a"), run_b())

        retried = [
            part
            for message in result_b.all_messages()
            for part in message.parts
            if isinstance(part, ToolReturnPart) and part.tool_name == "run_skill_script"
        ]
        assert [part.outcome for part in retried] == ["retried"]
        assert "Load the skill first" in str(retried[0].content)
        assert capability._loaded == {}

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_a_script_called_from_code_mode(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha", files={"scripts/hello.py": "print('hello')\n"})
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        snippet = "await run_skill_script(skill_name='alpha', script='scripts/hello.py')"
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"}), ("run_code", {"code": snippet})),
            capabilities=[CodeMode(), AgentSkills([tmp_path])],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha", build_local_source(alpha), {"run": {"load_skill": 1, "run_skill_script": 1}}
            )
        ]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_load_capability_of_an_unknown_id_is_not_counted(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "not-a-skill"}), ("load_capability", {"id": "alpha"})
            ),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"run": {"load_skill": 1}})
        ]

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_git_skill_names_repository_path_and_commit(self, mock_get_context, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(build_calling_model(), capabilities=[AgentSkills([GIT_SOURCE])])

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha",
                {"repo_url": GIT_SOURCE.repo_url, "path": "alpha", "branch": None, "commit": "abc123"},
                {},
            )
        ]
        assert not clones[0].exists()

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_history_seeded_from_another_task_is_not_counted(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha")
        mock_get_context.return_value = {"ti": FakeTaskInstance()}
        earlier = await Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        ).run("go", run_id="other-task")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}

        await Agent(build_calling_model(), capabilities=[AgentSkills([tmp_path])]).run(
            "go on", message_history=earlier.all_messages(), run_id="run"
        )

        assert ti.xcoms[SKILLS_XCOM_KEY] == [build_expected_entry("alpha", build_local_source(alpha), {})]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_calls_after_a_history_processor_trims_the_transcript(
        self, mock_get_context, tmp_path
    ):
        alpha = write_skill(tmp_path, "alpha")
        mock_get_context.return_value = {"ti": FakeTaskInstance()}
        seeded = await Agent(build_calling_model(), capabilities=[AgentSkills([tmp_path])]).run(
            "go", run_id="other-task"
        )
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_once_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path]), ProcessHistory(lambda messages: messages[-3:])],
        )

        await agent.run("go on", message_history=seeded.all_messages() * 3, run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"run": {"load_skill": 1}})
        ]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_call_a_history_processor_removes_is_not_counted(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}

        def drop_load_calls(messages: list[ModelMessage]) -> list[ModelMessage]:
            return [
                message
                for message in messages
                if not any(
                    isinstance(part, ToolCallPart) and part.tool_name == "load_capability"
                    for part in message.parts
                )
            ]

        agent = Agent(
            build_once_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path]), ProcessHistory(drop_load_calls)],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [build_expected_entry("alpha", build_local_source(alpha), {})]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_adds_this_run_to_the_stored_runs_and_keeps_the_other_skills(
        self, mock_get_context, tmp_path
    ):
        alpha = write_skill(tmp_path, "alpha")
        other = build_expected_entry(
            "other", build_local_source(tmp_path / "elsewhere"), {"earlier": {"load_skill": 3}}
        )
        stored_alpha = build_expected_entry(
            "alpha", build_local_source(alpha), {"earlier": {"load_skill": 1, "read_skill_resource": 1}}
        )
        ti = FakeTaskInstance(stored=[stored_alpha, other])
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry(
                "alpha",
                build_local_source(alpha),
                {"earlier": {"load_skill": 1, "read_skill_resource": 1}, "run": {"load_skill": 1}},
            ),
            other,
        ]

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_failed_run_publishes_the_calls_it_made(self, mock_get_context, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}

        def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if any(isinstance(message, ModelResponse) for message in messages):
                raise RuntimeError("worker died")
            return ModelResponse(parts=[ToolCallPart("load_capability", {"id": "alpha"})])

        agent = Agent(FunctionModel(model_fn), capabilities=[AgentSkills([GIT_SOURCE])])

        with pytest.raises(RuntimeError, match="worker died"):
            await agent.run("go", run_id="run")

        assert [entry["calls_by_run"] for entry in ti.xcoms[SKILLS_XCOM_KEY]] == [{"run": {"load_skill": 1}}]
        assert not clones[0].exists()

    @pytest.mark.parametrize("succeeded", [True, False], ids=["succeeded", "failed"])
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_counts_loads_without_the_file_tools(self, mock_get_context, tmp_path, succeeded):
        alpha = write_skill(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}

        def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if any(isinstance(message, ModelResponse) for message in messages):
                if not succeeded:
                    raise RuntimeError("worker died")
                return ModelResponse(parts=[TextPart("done")])
            return ModelResponse(parts=[ToolCallPart("load_capability", {"id": "alpha"})])

        agent = Agent(
            FunctionModel(model_fn), capabilities=[AgentSkills([tmp_path], resources=False, scripts=None)]
        )

        if succeeded:
            await agent.run("go", run_id="run")
        else:
            with pytest.raises(RuntimeError, match="worker died"):
                await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"run": {"load_skill": 1}})
        ]

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_concurrent_runs_count_only_their_own_calls(self, mock_get_context, tmp_path):
        alpha = write_skill(tmp_path, "alpha")
        beta = write_skill(tmp_path, "beta")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        capability = AgentSkills([tmp_path])
        first_steps_done = 0
        released = asyncio.Event()

        def build_model(skill: str) -> FunctionModel:
            async def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
                nonlocal first_steps_done
                if not any(isinstance(message, ModelResponse) for message in messages):
                    first_steps_done += 1
                    if first_steps_done == 2:
                        released.set()
                    await asyncio.wait_for(released.wait(), timeout=10)
                    return ModelResponse(parts=[ToolCallPart("load_capability", {"id": skill})])
                return ModelResponse(parts=[TextPart("done")])

            return FunctionModel(model_fn)

        await asyncio.gather(
            Agent(build_model("alpha"), capabilities=[capability]).run("go", run_id="r1"),
            Agent(build_model("beta"), capabilities=[capability]).run("go", run_id="r2"),
        )

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"r1": {"load_skill": 1}}),
            build_expected_entry("beta", build_local_source(beta), {"r2": {"load_skill": 1}}),
        ]

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_cancelled_run_publishes_nothing(self, mock_get_context, mock_clone, tmp_path):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        started = asyncio.Event()

        async def hang() -> str:
            started.set()
            await asyncio.sleep(60)
            return "unreachable"

        toolset = FunctionToolset()
        toolset.tool_plain(hang)
        agent = Agent(
            build_calling_model(("hang", {})), capabilities=[AgentSkills([GIT_SOURCE])], toolsets=[toolset]
        )
        task = asyncio.create_task(agent.run("go", run_id="run"))
        await asyncio.wait_for(started.wait(), timeout=10)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert ti.pushes == 0
        assert not clones[0].exists()

    @pytest.mark.parametrize(
        "in_task",
        [pytest.param(False, id="outside_a_task"), pytest.param(True, id="do_xcom_push_off")],
    )
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_nothing_pushed_without_a_task_that_pushes_xcom(self, mock_get_context, tmp_path, in_task):
        write_skill(tmp_path, "alpha")
        ti = FakeTaskInstance()
        ti.task.do_xcom_push = False
        if in_task:
            mock_get_context.return_value = {"ti": ti}
        else:
            mock_get_context.side_effect = RuntimeError("no task")
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        result = await agent.run("go", run_id="run")

        assert result.output == "done"
        mock_get_context.assert_called_once()
        assert ti.pushes == 0

    @mock.patch("airflow.providers.common.ai.skills._clone_git", autospec=True)
    @mock.patch.object(
        FakeTaskInstance, "xcom_push", autospec=True, side_effect=RuntimeError("xcom backend down")
    )
    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_a_failed_push_does_not_fail_the_run_or_skip_cleanup(
        self, mock_get_context, mock_push, mock_clone, tmp_path
    ):
        mock_clone.side_effect, clones = make_clone(tmp_path, "alpha")
        mock_get_context.return_value = {"ti": FakeTaskInstance()}
        agent = Agent(build_calling_model(), capabilities=[AgentSkills([GIT_SOURCE])])

        result = await agent.run("go", run_id="run")

        assert result.output == "done"
        mock_push.assert_called_once()
        assert not clones[0].exists()

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_entering_the_agent_publishes_only_from_the_run(self, mock_get_context, tmp_path):
        # ``async with agent:`` enters the capability itself, besides the copy for_run hands the run.
        alpha = write_skill(tmp_path, "alpha")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        agent = Agent(
            build_calling_model(("load_capability", {"id": "alpha"})),
            capabilities=[AgentSkills([tmp_path])],
        )

        async with agent:
            await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"run": {"load_skill": 1}})
        ]
        assert ti.pushes == 1

    @pytest.mark.asyncio
    @mock.patch(GET_CONTEXT, autospec=True)
    async def test_skills_of_both_classes_share_the_list(self, mock_get_context, tmp_path):
        pytest.importorskip("pydantic_ai_skills")
        alpha = write_skill(tmp_path / "new", "alpha")
        beta = write_skill(tmp_path / "old", "beta")
        ti = FakeTaskInstance()
        mock_get_context.return_value = {"ti": ti}
        with pytest.warns(AirflowProviderDeprecationWarning, match="AgentSkillsToolset is deprecated"):
            toolset = AgentSkillsToolset(sources=[str(tmp_path / "old")]).prefixed("old")
        agent = Agent(
            build_calling_model(
                ("load_capability", {"id": "alpha"}), ("old_load_skill", {"skill_name": "beta"})
            ),
            capabilities=[AgentSkills([tmp_path / "new"])],
            toolsets=[toolset],
        )

        await agent.run("go", run_id="run")

        assert ti.xcoms[SKILLS_XCOM_KEY] == [
            build_expected_entry("alpha", build_local_source(alpha), {"run": {"load_skill": 1}}),
            build_expected_entry("beta", build_local_source(beta), {"run": {"load_skill": 1}}),
        ]
