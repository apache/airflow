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
import json
import shutil
import stat
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from unittest import mock

import pytest
from pydantic_ai import ModelRetry, RunContext
from pydantic_ai.messages import CompactionPart, ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart
from pydantic_ai.models.test import TestModel
from pydantic_ai.usage import RunUsage

from airflow.providers.common.ai.utils import skill_files
from airflow.providers.common.ai.utils.skill_files import build_skill_files_toolset

from unit.common.ai.skills_xcom_parts import build_json_round_trip

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pydantic_ai.messages import ModelMessage

RUN_ID = "run-1"


def make_context(
    *,
    loaded: set[str] | None = None,
    run_id: str = RUN_ID,
    max_retries: int = 3,
    messages: Sequence[ModelMessage] = (),
):
    return RunContext(
        deps=None,
        model=TestModel(),
        usage=RunUsage(),
        run_id=run_id,
        loaded_capability_ids={"demo"} if loaded is None else loaded,
        max_retries=max_retries,
        messages=list(messages),
    )


def make_toolset(skill_dir: Path, **overrides: Any):
    runs = {RUN_ID: {"demo": skill_dir}}
    options: dict[str, Any] = {
        "runs": runs,
        "loaded": {},
        "resources": True,
        "scripts": True,
        "exclude_resources": [],
        "inherit_env": (),
        "max_retries": None,
    }
    options.update(overrides)
    toolset = build_skill_files_toolset(**options)
    assert toolset is not None
    return toolset


async def call(toolset, name: str, ctx: RunContext[Any] | None = None, **tool_args: Any) -> Any:
    ctx = ctx or make_context()
    tools = await toolset.get_tools(ctx)
    return await toolset.call_tool(name, tool_args, ctx, tools[name])


@pytest.fixture
def skill_dir(tmp_path: Path) -> Path:
    directory = tmp_path / "demo"
    (directory / "scripts").mkdir(parents=True)
    (directory / "references").mkdir()
    (directory / "SKILL.md").write_text("---\nname: demo\ndescription: demo skill\n---\nBody\n")
    return directory


def make_load_skill_history(
    name: Any = "demo",
    *,
    outcome: Literal["success", "failed", "denied", "interrupted", "retried"] = "success",
    tool_name: str = "load_skill",
    arg: str = "name",
    returned: bool = True,
    run_id: str = RUN_ID,
):
    # The shape of harness 0.75+: a plain function tool ``load_skill(name: str) -> str``
    # (pydantic_ai_harness/skills/_toolset.py), so an ordinary call part and tool return.
    messages: list[Any] = [
        ModelResponse(parts=[ToolCallPart(tool_name, {arg: name}, tool_call_id="c1")], run_id=run_id)
    ]
    if returned:
        messages.append(
            ModelRequest(
                parts=[ToolReturnPart(tool_name, "body", tool_call_id="c1", outcome=outcome)], run_id=run_id
            )
        )
    return messages


class TestToolRegistration:
    @pytest.mark.parametrize(
        ("resources", "scripts", "expected"),
        [
            pytest.param(True, True, {"read_skill_resource", "run_skill_script"}, id="both"),
            pytest.param(True, False, {"read_skill_resource"}, id="resources-only"),
            pytest.param(False, True, {"run_skill_script"}, id="scripts-only"),
        ],
    )
    @pytest.mark.asyncio
    async def test_registers_only_the_enabled_tools(self, skill_dir, resources, scripts, expected):
        toolset = make_toolset(skill_dir, resources=resources, scripts=scripts)

        assert set(await toolset.get_tools(make_context())) == expected

    def test_returns_none_when_both_tools_are_off(self):
        assert (
            build_skill_files_toolset(
                runs={},
                loaded={},
                resources=False,
                scripts=False,
                exclude_resources=[],
                inherit_env=(),
                max_retries=None,
            )
            is None
        )

    def test_toolset_id_is_stable(self, skill_dir):
        assert make_toolset(skill_dir).id == "agent_skills"

    @pytest.mark.parametrize(
        ("max_retries", "expected"),
        [pytest.param(None, 3, id="from-the-agent"), pytest.param(0, 0, id="explicit-zero"), (5, 5)],
    )
    @pytest.mark.asyncio
    async def test_max_retries(self, skill_dir, max_retries, expected):
        toolset = make_toolset(skill_dir, max_retries=max_retries)

        tools = await toolset.get_tools(make_context(max_retries=3))

        assert {tool.max_retries for tool in tools.values()} == {expected}

    def test_negative_max_retries_is_rejected(self, skill_dir):
        with pytest.raises(ValueError, match="max_retries must not be negative"):
            make_toolset(skill_dir, max_retries=-1)


class TestSkillLookup:
    @pytest.mark.parametrize("tool_args", [{"resource": "references/a.md"}, {"script": "scripts/a.py"}])
    @pytest.mark.asyncio
    async def test_refuses_a_skill_that_is_not_loaded(self, skill_dir, tool_args):
        (skill_dir / "references" / "a.md").write_text("a")
        name = "read_skill_resource" if "resource" in tool_args else "run_skill_script"

        with pytest.raises(ModelRetry, match="load_capability"):
            await call(
                make_toolset(skill_dir),
                name,
                make_context(loaded=set()),
                skill_name="demo",
                **tool_args,
            )

    @pytest.mark.parametrize("tool_name", ["read_skill_resource", "run_skill_script"])
    @pytest.mark.asyncio
    async def test_a_successful_load_skill_unlocks_the_file_tools(self, skill_dir, tool_name):
        (skill_dir / "references" / "a.md").write_text("a")
        (skill_dir / "scripts" / "a.py").write_text("print('ran')\n")
        tool_args = (
            {"resource": "references/a.md"}
            if tool_name == "read_skill_resource"
            else {"script": "scripts/a.py"}
        )

        result = await call(
            make_toolset(skill_dir),
            tool_name,
            make_context(loaded=set(), messages=make_load_skill_history()),
            skill_name="demo",
            **tool_args,
        )

        assert "a" in str(result)

    @pytest.mark.parametrize(
        "history",
        [
            pytest.param(make_load_skill_history(outcome="retried"), id="retried"),
            pytest.param(make_load_skill_history(outcome="denied"), id="denied"),
            pytest.param(make_load_skill_history(outcome="failed"), id="failed"),
            pytest.param(make_load_skill_history(returned=False), id="still-in-progress"),
            pytest.param(make_load_skill_history("other"), id="another-skill"),
            pytest.param(make_load_skill_history(arg="skill_name"), id="agent-skills-toolset-arg"),
            pytest.param(make_load_skill_history(None), id="name-is-none"),
            pytest.param(make_load_skill_history(1), id="name-not-a-string"),
            pytest.param(
                make_load_skill_history(tool_name="load_capability", arg="id"),
                id="load_capability-of-demo-is-not-this-path",
            ),
            pytest.param(make_load_skill_history(tool_name="read_skill_resource"), id="other-tool-name"),
            pytest.param(
                [
                    *make_load_skill_history(),
                    ModelResponse(parts=[CompactionPart(content="summary")], run_id=RUN_ID),
                ],
                id="load-then-compaction",
            ),
            pytest.param(
                [
                    ModelResponse(parts=[ToolCallPart("load_skill", {"name": "demo"}, tool_call_id="c1")]),
                    ModelRequest(parts=[ToolReturnPart("list_skills", "ok", tool_call_id="c1")]),
                ],
                id="return-of-another-tool-with-the-same-call-id",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_guard_the_evidence_must_be_a_successful_load_skill_of_this_skill(self, skill_dir, history):
        # Each row must be refused: none is a successful load_skill of demo, and loaded_capability_ids is empty.
        (skill_dir / "references" / "a.md").write_text("a")

        with pytest.raises(ModelRetry, match="load_capability.*load_skill"):
            await call(
                make_toolset(skill_dir),
                "read_skill_resource",
                make_context(loaded=set(), messages=history),
                skill_name="demo",
                resource="references/a.md",
            )

    @pytest.mark.asyncio
    async def test_a_load_skill_from_another_run_counts_like_load_capability(self, skill_dir):
        # pydantic-ai derives loaded_capability_ids from every run's messages (since the latest compaction),
        # so a load made before an approval pause stays valid.
        (skill_dir / "references" / "a.md").write_text("a")

        result = await call(
            make_toolset(skill_dir),
            "read_skill_resource",
            make_context(loaded=set(), messages=make_load_skill_history(run_id="paused")),
            skill_name="demo",
            resource="references/a.md",
        )

        assert result == "a"

    @pytest.mark.parametrize("round_trip", [False, True], ids=["native", "json_round_trip"])
    @pytest.mark.asyncio
    async def test_a_load_skill_made_from_run_code_unlocks_the_file_tools(self, skill_dir, round_trip):
        (skill_dir / "references" / "a.md").write_text("a")
        nested_call, nested_return = make_load_skill_history(run_id="r")
        messages = [
            ModelRequest(
                parts=[
                    ToolReturnPart(
                        "run_code",
                        "ok",
                        tool_call_id="outer",
                        metadata={
                            "code_mode": True,
                            "tool_calls": {"outer__1": nested_call.parts[0]},
                            "tool_returns": {"outer__1": nested_return.parts[0]},
                        },
                    )
                ],
                run_id=RUN_ID,
            )
        ]
        if round_trip:
            messages = build_json_round_trip(messages)

        result = await call(
            make_toolset(skill_dir),
            "read_skill_resource",
            make_context(loaded=set(), messages=messages),
            skill_name="demo",
            resource="references/a.md",
        )

        assert result == "a"

    @pytest.mark.parametrize(
        ("loaded", "allowed"),
        [
            pytest.param({RUN_ID: {"demo"}}, True, id="this-run-loaded-the-skill"),
            pytest.param({"other": {"demo"}}, False, id="another-run-loaded-the-skill"),
            pytest.param({RUN_ID: {"other-skill"}}, False, id="this-run-loaded-another-skill"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_load_recorded_for_the_run_unlocks_the_file_tools(self, skill_dir, loaded, allowed):
        (skill_dir / "references" / "a.md").write_text("a")
        request = {
            "toolset": make_toolset(skill_dir, loaded=loaded),
            "name": "read_skill_resource",
            "ctx": make_context(loaded=set()),
            "skill_name": "demo",
            "resource": "references/a.md",
        }

        if allowed:
            assert await call(**request) == "a"
        else:
            with pytest.raises(ModelRetry, match="Load the skill first"):
                await call(**request)

    @pytest.mark.asyncio
    async def test_unknown_skill_lists_the_available_ones(self, skill_dir):
        with pytest.raises(ModelRetry, match="Available skills: demo"):
            await call(make_toolset(skill_dir), "read_skill_resource", skill_name="nope", resource="a.md")

    @pytest.mark.asyncio
    async def test_a_run_only_sees_its_own_skills(self, skill_dir):
        with pytest.raises(ModelRetry, match="Unknown skill"):
            await call(
                make_toolset(skill_dir),
                "read_skill_resource",
                make_context(run_id="another-run"),
                skill_name="demo",
                resource="a.md",
            )


class TestReadSkillResource:
    @pytest.mark.parametrize(
        ("name", "content"),
        [
            pytest.param("notes.md", "# Notes\n", id="text"),
            pytest.param("data.json", '{"a": 1}', id="json"),
            pytest.param("broken.json", "{not json", id="invalid-json"),
            pytest.param(
                "data.yaml",
                "# trigger\non: push\nenabled: no\nb: [x]\n",
                id="yaml",
            ),
            pytest.param("data.yml", "a: 1\n", id="yml"),
        ],
    )
    @pytest.mark.asyncio
    async def test_reads_a_resource_as_written(self, skill_dir, name, content):
        (skill_dir / "references" / name).write_text(content)

        result = await call(
            make_toolset(skill_dir),
            "read_skill_resource",
            skill_name="demo",
            resource=f"references/{name}",
        )

        assert result == content

    @pytest.mark.parametrize("prefix", ["${SKILL_DIR}/", "${CLAUDE_SKILL_DIR}/"])
    @pytest.mark.asyncio
    async def test_skill_dir_prefix_names_the_skill_root(self, skill_dir, prefix):
        (skill_dir / "references" / "a.md").write_text("alpha")

        result = await call(
            make_toolset(skill_dir),
            "read_skill_resource",
            skill_name="demo",
            resource=f"{prefix}references/a.md",
        )

        assert result == "alpha"

    @pytest.mark.parametrize(
        ("resource", "message"),
        [
            pytest.param("/etc/hostname", "not a path inside the skill", id="absolute"),
            pytest.param("../other/secret.md", "not a path inside the skill", id="parent"),
            pytest.param("references/../../x", "not a path inside the skill", id="nested-parent"),
            pytest.param("", "not a path inside the skill", id="empty"),
            pytest.param("${SKILL_DIR}/", "not a path inside the skill", id="prefix-only"),
            pytest.param("references/__pycache__/a.md", "excluded", id="default-exclude-directory"),
            pytest.param("references/.DS_Store", "excluded", id="default-exclude-name"),
            pytest.param("references/old.draft", "excluded", id="custom-exclude"),
            pytest.param("references", "not a file", id="directory"),
            pytest.param("references/missing.md", "not a file", id="missing"),
            pytest.param("references/link.md", "outside the skill", id="symlink-escape"),
            pytest.param("references/link-to-excluded", "excluded", id="symlink-to-excluded-name"),
            pytest.param("references/binary.bin", "not UTF-8", id="binary"),
            pytest.param("references/.GIT/config", "excluded", id="exclude-ignores-case"),
            pytest.param("references/a\0.md", "NUL character", id="nul"),
        ],
    )
    @pytest.mark.asyncio
    async def test_refuses_a_path_it_should_not_read(self, tmp_path, skill_dir, resource, message):
        secret = tmp_path / "secret.md"
        secret.write_text("secret")
        (skill_dir / "references" / "__pycache__").mkdir()
        (skill_dir / "references" / "__pycache__" / "a.md").write_text("x")
        (skill_dir / "references" / ".DS_Store").write_text("x")
        (skill_dir / "references" / "old.draft").write_text("x")
        (skill_dir / "references" / "link.md").symlink_to(secret)
        (skill_dir / "references" / "real.md").write_text("x")
        (skill_dir / "references" / ".git").write_text("x")
        (skill_dir / "references" / "link-to-excluded").symlink_to(skill_dir / "references" / ".git")
        (skill_dir / "references" / "binary.bin").write_bytes(b"\xff\xfe\x00\x80")

        with pytest.raises(ModelRetry, match=message):
            await call(
                make_toolset(skill_dir, exclude_resources=["*.draft"]),
                "read_skill_resource",
                skill_name="demo",
                resource=resource,
            )

    @pytest.mark.asyncio
    async def test_a_resource_over_the_size_cap_is_refused(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_MAX_RESOURCE_BYTES", 10)
        (skill_dir / "references" / "exact.md").write_text("x" * 10)
        (skill_dir / "references" / "big.md").write_text("x" * 11)
        toolset = make_toolset(skill_dir)

        exact = await call(toolset, "read_skill_resource", skill_name="demo", resource="references/exact.md")
        with pytest.raises(ModelRetry, match="larger than 10 bytes"):
            await call(toolset, "read_skill_resource", skill_name="demo", resource="references/big.md")

        assert exact == "x" * 10

    @pytest.mark.asyncio
    async def test_a_directory_pattern_covers_files_nested_below_it(self, skill_dir):
        (skill_dir / "secrets" / "a").mkdir(parents=True)
        (skill_dir / "secrets" / "a" / "b.txt").write_text("hidden")

        with pytest.raises(ModelRetry, match="excluded"):
            await call(
                make_toolset(skill_dir, exclude_resources=["secrets/*"]),
                "read_skill_resource",
                skill_name="demo",
                resource="secrets/a/b.txt",
            )

    @pytest.mark.asyncio
    async def test_a_symlink_inside_the_skill_is_followed(self, skill_dir):
        (skill_dir / "references" / "real.md").write_text("real")
        (skill_dir / "references" / "alias.md").symlink_to(skill_dir / "references" / "real.md")

        result = await call(
            make_toolset(skill_dir), "read_skill_resource", skill_name="demo", resource="references/alias.md"
        )

        assert result == "real"

    @pytest.mark.asyncio
    async def test_exclude_resources_extend_the_defaults(self, skill_dir):
        (skill_dir / "references" / ".DS_Store").write_text("x")
        (skill_dir / "references" / "a.md").write_text("alpha")
        toolset = make_toolset(skill_dir, exclude_resources=["private/*"])

        with pytest.raises(ModelRetry, match="excluded"):
            await call(toolset, "read_skill_resource", skill_name="demo", resource="references/.DS_Store")
        assert (
            await call(toolset, "read_skill_resource", skill_name="demo", resource="references/a.md")
            == "alpha"
        )


class TestRunSkillScript:
    @staticmethod
    def write_script(skill_dir: Path, name: str, body: str, *, executable: bool = False) -> Path:
        path = skill_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)
        if executable:
            path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    @staticmethod
    def build_escaping_script(skill_dir: Path, *, delay: float) -> str:
        """A script that starts a child in a new session, which holds the output pipe and floods it after *delay*."""
        child = (
            "import os, pathlib, signal, sys, time\n"
            "signal.alarm(20)\n"
            f"time.sleep({delay})\n"
            "try:\n"
            "    while True:\n"
            "        os.write(1, b'x' * 65536)\n"
            "except BrokenPipeError:\n"
            f"    pathlib.Path({str(skill_dir / 'pipe-closed')!r}).write_text('x')\n"
        )
        return (
            "import subprocess, sys\n"
            f"subprocess.Popen([sys.executable, '-c', {child!r}], start_new_session=True)\n"
            "print('started')\n"
        )

    @pytest.fixture
    def script_deadlines(self, monkeypatch):
        """
        Make the script timeout come shortly after the script exits, however long it took to start.

        Returns the script timeouts, so that a test can check that they expired.
        """
        deadlines: list[asyncio.Timeout] = []
        real_timeout = asyncio.timeout
        real_wait_for_exit = skill_files._wait_for_exit

        def record_timeout(delay):
            timeout = real_timeout(delay)
            if delay == skill_files._SCRIPT_TIMEOUT_SECONDS:
                deadlines.append(timeout)
            return timeout

        async def wait_for_exit(process):
            await real_wait_for_exit(process)
            deadlines[-1].reschedule(asyncio.get_running_loop().time() + 0.2)

        monkeypatch.setattr(skill_files.asyncio, "timeout", record_timeout)
        monkeypatch.setattr(skill_files, "_wait_for_exit", wait_for_exit)
        return deadlines

    @pytest.mark.asyncio
    async def test_runs_a_python_script_in_the_skill_directory(self, skill_dir):
        self.write_script(
            skill_dir, "scripts/where.py", "import os, sys\nprint(os.getcwd())\nprint(sys.executable)\n"
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/where.py"
        )

        cwd, executable = output.splitlines()
        assert Path(cwd) == skill_dir.resolve()
        assert executable == sys.executable

    @pytest.mark.parametrize(
        ("args", "expected"),
        [
            pytest.param(None, [], id="none"),
            pytest.param({}, [], id="empty"),
            pytest.param({"week": 42}, ["--week", "42"], id="number"),
            pytest.param({"max-papers": 5}, ["--max-papers", "5"], id="key-kept-as-is"),
            pytest.param({"verbose": True, "quiet": False}, ["--verbose"], id="booleans"),
            pytest.param({"tag": ["a", "b"]}, ["--tag", "a", "--tag", "b"], id="list-repeats-the-flag"),
            pytest.param({"skip": None, "name": "x"}, ["--name", "x"], id="none-value-is-dropped"),
        ],
    )
    @pytest.mark.asyncio
    async def test_arguments_become_flags(self, skill_dir, args, expected):
        self.write_script(skill_dir, "scripts/echo.py", "import json, sys\nprint(json.dumps(sys.argv[1:]))\n")

        output = await call(
            make_toolset(skill_dir),
            "run_skill_script",
            skill_name="demo",
            script="scripts/echo.py",
            args=args,
        )

        assert json.loads(output) == expected

    @pytest.mark.parametrize(
        "args",
        [
            pytest.param({"a": "b\0"}, id="value"),
            pytest.param({"a": ["b", "c\0"]}, id="list-item"),
        ],
    )
    @pytest.mark.asyncio
    async def test_arguments_with_a_nul_character_are_refused(self, skill_dir, args):
        self.write_script(skill_dir, "scripts/echo.py", "print('ran')\n")

        with pytest.raises(ModelRetry, match="NUL character"):
            await call(
                make_toolset(skill_dir),
                "run_skill_script",
                skill_name="demo",
                script="scripts/echo.py",
                args=args,
            )

    @pytest.mark.parametrize(
        "key",
        [
            pytest.param("", id="empty"),
            pytest.param("-x", id="leading-dash"),
            pytest.param("--rm", id="double-dash"),
            pytest.param("a=b", id="equals"),
            pytest.param("a b", id="space"),
            pytest.param("a\0", id="nul"),
            pytest.param("a\n", id="trailing-newline"),
        ],
    )
    @pytest.mark.asyncio
    async def test_argument_names_that_are_not_flag_names_are_refused(self, skill_dir, key):
        self.write_script(skill_dir, "scripts/echo.py", "print('ran')\n")

        with pytest.raises(ModelRetry, match="Argument names must start with a letter"):
            await call(
                make_toolset(skill_dir),
                "run_skill_script",
                skill_name="demo",
                script="scripts/echo.py",
                args={key: 1},
            )

    @pytest.mark.asyncio
    async def test_scripts_in_the_skill_root_and_the_skill_dir_prefix(self, skill_dir):
        self.write_script(skill_dir, "root.py", "print('root')\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="${SKILL_DIR}/root.py"
        )

        assert output == "root"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_a_shebang_picks_the_interpreter(self, skill_dir):
        self.write_script(skill_dir, "scripts/tool", "#!/usr/bin/env sh\necho shebang\n", executable=True)

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool"
        )

        assert output == "shebang"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_the_interpreter_flags_of_an_env_shebang_are_kept(self, skill_dir):
        self.write_script(
            skill_dir,
            "scripts/tool",
            "#!/usr/bin/env -S sh -e\nfalse\nprintf 'CONTINUED AFTER FAILURE\\n'\n",
            executable=True,
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool"
        )

        assert "CONTINUED AFTER FAILURE" not in output
        assert output.endswith("Script exited with code 1")

    @pytest.mark.parametrize(
        "shebang",
        [
            pytest.param("-Ssh -e", id="attached-S"),
            pytest.param("--split-string=sh -e", id="long-option-with-equals"),
            pytest.param("-S sh -e # stop on errors", id="trailing-comment"),
        ],
    )
    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_an_env_shebang_with_the_split_string_flags_stops_at_the_first_failure(
        self, skill_dir, shebang
    ):
        self.write_script(
            skill_dir,
            "scripts/tool.sh",
            f"#!/usr/bin/env {shebang}\nprintf 'STARTED\\n'\nfalse\nprintf 'CONTINUED AFTER FAILURE\\n'\n",
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool.sh"
        )

        assert output.startswith("STARTED")
        assert "CONTINUED AFTER FAILURE" not in output
        assert output.endswith("Script exited with code 1")

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_an_env_assignment_in_the_shebang_reaches_the_script(self, skill_dir):
        self.write_script(skill_dir, "scripts/tool.sh", "#!/usr/bin/env FOO=1 sh\nprintf '%s' \"$FOO\"\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool.sh"
        )

        assert output == "1"

    @pytest.mark.parametrize(
        ("shebang", "expected"),
        [
            pytest.param("env FOO=inner sh", "inner", id="assignment-wins"),
            pytest.param("env sh", "outer", id="no-assignment-keeps-inherited"),
        ],
    )
    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_an_env_assignment_wins_over_inherit_env(self, skill_dir, monkeypatch, shebang, expected):
        monkeypatch.setenv("FOO", "outer")
        self.write_script(skill_dir, "scripts/tool.sh", f"#!/usr/bin/{shebang}\nprintf '%s' \"$FOO\"\n")

        output = await call(
            make_toolset(skill_dir, inherit_env=("FOO",)),
            "run_skill_script",
            skill_name="demo",
            script="scripts/tool.sh",
        )

        assert output == expected

    @pytest.mark.parametrize(
        ("shebang", "interpreter", "flags", "env"),
        [
            pytest.param("/usr/bin/env sh", "sh", [], {}, id="plain"),
            pytest.param("/usr/bin/env -S sh -e", "sh", ["-e"], {}, id="split-string"),
            pytest.param("/usr/bin/env -S sh -o errexit", "sh", ["-o", "errexit"], {}, id="flag-and-value"),
            pytest.param("/usr/bin/env -Ssh -e", "sh", ["-e"], {}, id="attached-S"),
            pytest.param("/usr/bin/env --split-string=sh -e", "sh", ["-e"], {}, id="long-option-with-equals"),
            pytest.param("/usr/bin/env --split-string sh -e", "sh", ["-e"], {}, id="long-option-separate"),
            pytest.param("/usr/bin/env -S sh -e # a comment", "sh", ["-e"], {}, id="trailing-comment"),
            pytest.param("/usr/bin/env -S sh -e\t# a comment", "sh", ["-e"], {}, id="tab-before-comment"),
            pytest.param(
                "/usr/bin/env -S sh -e # it's \\ \"",
                "sh",
                ["-e"],
                {},
                id="quotes-and-backslash-in-the-comment",
            ),
            pytest.param("/usr/bin/env -S sh -e # $HOME", "sh", ["-e"], {}, id="dollar-in-the-comment"),
            pytest.param(
                "/usr/bin/env -S sh -c a=1", "sh", ["-c", "a=1"], {}, id="interpreter-flag-with-equals"
            ),
            pytest.param("/usr/bin/env FOO=$X sh", "sh", [], {"FOO": "$X"}, id="dollar-without-S-is-literal"),
            pytest.param("/usr/bin/env FOO=1 sh", "sh", [], {"FOO": "1"}, id="assignment"),
            pytest.param("/usr/bin/env -S FOO=1 sh -e", "sh", ["-e"], {"FOO": "1"}, id="assignment-in-S"),
            pytest.param("/usr/bin/env FOO=1 FOO=2 sh", "sh", [], {"FOO": "2"}, id="later-assignment-wins"),
            pytest.param("/bin/sh -e", "/bin/sh", ["-e"], {}, id="without-env-is-unchanged"),
        ],
    )
    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    def test_an_env_shebang_is_resolved_like_env(self, skill_dir, shebang, interpreter, flags, env):
        script = self.write_script(skill_dir, "scripts/tool.sh", f"#!{shebang}\n:\n")
        resolved = interpreter if Path(interpreter).is_absolute() else shutil.which(interpreter)

        command = skill_files._build_script_command(script)

        assert command.argv == [resolved, *flags, str(script)]
        assert command.env == env

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    def test_a_path_assignment_in_an_env_shebang_locates_the_interpreter(self, skill_dir, tmp_path):
        tool_dir = tmp_path / "tools"
        tool = self.write_script(tool_dir, "mytool", "", executable=True)
        script = self.write_script(
            skill_dir, "scripts/tool.sh", f"#!/usr/bin/env PATH={tool_dir} mytool\n:\n"
        )

        command = skill_files._build_script_command(script)

        assert command.argv == [str(tool), str(script)]
        assert command.env == {"PATH": str(tool_dir)}

    @pytest.mark.parametrize(
        ("shebang", "reason"),
        [
            pytest.param("-u NAME bash", "option '-u'", id="unset"),
            pytest.param("-C /tmp bash", "option '-C'", id="chdir"),
            pytest.param("-i sh", "option '-i'", id="ignore-environment"),
            pytest.param("--unset=NAME sh", "option '--unset=NAME'", id="long-unset"),
            pytest.param("--chdir=/tmp sh", "option '--chdir=/tmp'", id="long-chdir"),
            pytest.param("-v sh", "option '-v'", id="verbose"),
            pytest.param("-Z sh", "option '-Z'", id="unknown-option"),
            pytest.param("", "no interpreter after env", id="nothing-after-env"),
            pytest.param("-S", "no interpreter after env", id="bare-S"),
            pytest.param("FOO=1", "no interpreter after env", id="only-an-assignment"),
            pytest.param("-S 'sh -e'", "quotes or a backslash in an env shebang", id="quoted-S-string"),
            pytest.param(
                "-S \"sh -c 'echo hi'\"", "quotes or a backslash in an env shebang", id="nested-quotes"
            ),
            pytest.param(
                "-S 'FOO=1 sh'", "quotes or a backslash in an env shebang", id="quoted-assignment-in-S"
            ),
            pytest.param(
                "-S 'FOO=\"a b\" sh'",
                "quotes or a backslash in an env shebang",
                id="nested-quoted-assignment",
            ),
            pytest.param("-S \"sh '#x'\"", "quotes or a backslash in an env shebang", id="quoted-hash"),
            pytest.param(
                "-S 'sh -e # stop on errors'", "quotes or a backslash in an env shebang", id="quoted-comment"
            ),
            pytest.param(
                "-S 'sh # it's' -e '", "quotes or a backslash in an env shebang", id="apostrophe-drops-a-flag"
            ),
            pytest.param(
                "-S 'sh -e # it's' 'x'",
                "quotes or a backslash in an env shebang",
                id="apostrophe-drops-an-argument",
            ),
            pytest.param(
                "-S 'sh -e # it's fine'",
                "quotes or a backslash in an env shebang",
                id="apostrophe-in-quoted-comment",
            ),
            pytest.param("-S sh -e#x", '"#" outside a -S comment', id="hash-inside-a-word"),
            pytest.param("-S echo a#b c", '"#" outside a -S comment', id="hash-inside-an-argument"),
            pytest.param("-Secho a#b c", '"#" outside a -S comment', id="hash-inside-an-argument-attached-S"),
            pytest.param("echo a#b c", '"#" outside a -S comment', id="hash-without-S"),
            pytest.param("FOO=a#b printenv FOO", '"#" outside a -S comment', id="hash-in-a-value"),
            pytest.param("-S FOO=a#b sh", '"#" outside a -S comment', id="hash-in-a-value-in-S"),
            pytest.param("sh # comment", '"#" outside a -S comment', id="comment-without-S"),
            pytest.param("sh -S # x", '"#" outside a -S comment', id="S-after-the-interpreter"),
            pytest.param("-S#x echo hi", '"#" outside a -S comment', id="hash-attached-to-S"),
            pytest.param("-S 'sh -c \"x'", "quotes or a backslash in an env shebang", id="unbalanced-quote"),
            pytest.param(
                "-S uv run --script --with 'requests>=2'",
                "quotes or a backslash in an env shebang",
                id="quoted-interpreter-argument",
            ),
            pytest.param(
                "-S 'sh -e ${HOME}'", "quotes or a backslash in an env shebang", id="quoted-expansion"
            ),
            pytest.param(
                "-S 'sh -e \\c x'", "quotes or a backslash in an env shebang", id="backslash-in-quotes"
            ),
            pytest.param("-S sh -e \\c x", "quotes or a backslash in an env shebang", id="backslash-in-S"),
            pytest.param(
                "FOO='x' printenv FOO", "quotes or a backslash in an env shebang", id="quoted-value"
            ),
            pytest.param("FOO=a\\b sh", "quotes or a backslash in an env shebang", id="backslash-in-a-value"),
            pytest.param(
                "FOO='a b' sh", "quotes or a backslash in an env shebang", id="quoted-value-with-a-space"
            ),
            pytest.param("-S sh -e ${X}", "$ in the -S string", id="expansion"),
            pytest.param("-S sh $HOME", "$ in the -S string", id="bare-dollar"),
            pytest.param("-Ssh -c $0", "$ in the -S string", id="dollar-with-attached-S"),
            pytest.param("--split-string=sh $HOME", "$ in the -S string", id="dollar-with-long-option"),
            pytest.param("-S FOO=$X sh", "$ in the -S string", id="dollar-in-an-assignment-in-S"),
            pytest.param("FOO=1 -S sh -e", "option '-S' after NAME=value", id="S-after-an-assignment"),
            pytest.param(
                "FOO=1 --split-string=sh",
                "option '--split-string=sh' after NAME=value",
                id="long-S-after-an-assignment",
            ),
            pytest.param("PATH=relbin:/bin sh", "a relative or empty directory in PATH", id="relative-PATH"),
            pytest.param("PATH= sh", "a relative or empty directory in PATH", id="empty-PATH"),
            pytest.param("PATH=/bin: sh", "a relative or empty directory in PATH", id="empty-PATH-entry"),
        ],
    )
    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    def test_an_unsupported_env_shebang_is_refused(self, skill_dir, shebang, reason):
        script = self.write_script(skill_dir, "scripts/tool.sh", f"#!/usr/bin/env {shebang}\n:\n")

        with pytest.raises(ModelRetry, match="cannot run the way env would") as refused:
            skill_files._build_script_command(script)

        assert f": {reason}. Only -S" in str(refused.value)
        assert "do not retry this script" in str(refused.value)

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    def test_a_non_ascii_space_does_not_separate_env_from_its_interpreter(self, skill_dir):
        script = self.write_script(skill_dir, "scripts/tool.sh", "#!/usr/bin/env\xa0sh\n:\n")

        with pytest.raises(ModelRetry, match="names the interpreter"):
            skill_files._build_script_command(script)

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_a_refused_env_shebang_does_not_run_the_script(self, skill_dir):
        marker = skill_dir / "ran"
        self.write_script(skill_dir, "scripts/tool.sh", f"#!/usr/bin/env -u NAME sh\n: > {marker}\n")

        with pytest.raises(ModelRetry, match="option '-u'"):
            await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool.sh"
            )

        assert not marker.exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_a_shebang_wins_over_the_suffix(self, skill_dir):
        self.write_script(skill_dir, "scripts/odd.py", "#!/bin/sh\necho from-sh\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/odd.py"
        )

        assert output == "from-sh"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_a_shell_script_without_a_shebang_runs_under_sh(self, skill_dir):
        self.write_script(skill_dir, "scripts/hi.sh", 'echo hi "$1"\n')

        output = await call(
            make_toolset(skill_dir),
            "run_skill_script",
            skill_name="demo",
            script="scripts/hi.sh",
            args={"a": 1},
        )

        assert output == "hi --a"

    @pytest.mark.parametrize(
        ("suffix", "interpreter"),
        [
            pytest.param(".sh", "sh", id="sh"),
            pytest.param(".bash", "bash", id="bash"),
            pytest.param(".zsh", "zsh", id="zsh"),
        ],
    )
    @pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
    @pytest.mark.asyncio
    async def test_a_script_suffix_picks_its_interpreter(self, skill_dir, suffix, interpreter):
        if shutil.which(interpreter) is None:
            pytest.skip(f"{interpreter} is not installed")
        self.write_script(skill_dir, f"scripts/hi{suffix}", "echo hello\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script=f"scripts/hi{suffix}"
        )

        assert output == "hello"

    @pytest.mark.parametrize("suffix", [".ps1", ".bat", ".cmd", ".fish"])
    @pytest.mark.asyncio
    async def test_a_suffix_that_cannot_run_on_posix_is_not_a_script(self, skill_dir, suffix):
        self.write_script(skill_dir, f"scripts/tool{suffix}", "echo x\n")

        with pytest.raises(ModelRetry, match="not a runnable script"):
            await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script=f"scripts/tool{suffix}"
            )

    @pytest.mark.asyncio
    async def test_an_executable_with_an_unresolvable_shebang_is_reported(self, skill_dir):
        self.write_script(skill_dir, "scripts/tool", "#!/nonexistent/interpreter\n", executable=True)

        with pytest.raises(ModelRetry, match="names the interpreter '/nonexistent/interpreter'"):
            await call(make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool")

    @pytest.mark.asyncio
    async def test_a_python_script_whose_shebang_interpreter_is_missing_is_not_run_by_the_worker(
        self, skill_dir
    ):
        marker = skill_dir / "ran"
        self.write_script(
            skill_dir,
            "scripts/tool.py",
            f"#!/usr/bin/env python-that-does-not-exist\nimport pathlib\npathlib.Path({str(marker)!r}).write_text('x')\n",
        )

        with pytest.raises(ModelRetry, match="names the interpreter 'python-that-does-not-exist'"):
            await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/tool.py"
            )

        assert not marker.exists()

    @pytest.mark.asyncio
    async def test_stderr_is_merged_and_a_failure_is_reported_as_text(self, skill_dir):
        self.write_script(
            skill_dir,
            "scripts/fail.py",
            "import sys\nprint('out')\nprint('err', file=sys.stderr)\nsys.exit(3)\n",
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/fail.py"
        )

        assert "out" in output
        assert "err" in output
        assert output.endswith("Script exited with code 3")

    @pytest.mark.asyncio
    async def test_a_script_with_no_output(self, skill_dir):
        self.write_script(skill_dir, "scripts/quiet.py", "pass\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/quiet.py"
        )

        assert output == "(no output)"

    @pytest.mark.asyncio
    async def test_undecodable_output_is_replaced(self, skill_dir):
        self.write_script(
            skill_dir, "scripts/bytes.py", "import sys\nsys.stdout.buffer.write(b'ok \\xff done')\n"
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/bytes.py"
        )

        assert output == "ok � done"

    @pytest.mark.asyncio
    async def test_long_output_is_truncated(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_MAX_SCRIPT_OUTPUT_BYTES", 10)
        # The script must still be running when the output cap is hit, so it is reported as killed.
        # If CI fails here with "[output truncated at 10 bytes]" (no "and the script was killed"),
        # send a PR to make the sleep a bit longer.
        self.write_script(
            skill_dir, "scripts/long.py", "import time\nprint('x' * 100, flush=True)\ntime.sleep(1)\n"
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/long.py"
        )

        assert output == "x" * 10 + "\n[output truncated at 10 bytes and the script was killed]"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_that_exited_is_not_reported_as_killed_when_a_background_child_overflows(
        self, skill_dir, monkeypatch
    ):
        monkeypatch.setattr(skill_files, "_MAX_SCRIPT_OUTPUT_BYTES", 10)
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 10)
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 5.0)
        self.write_script(
            skill_dir, "scripts/spawn.sh", "echo started\n(sleep 0.3; echo yyyyyyyyyyyyyyyyyyyy) &\nexit 3\n"
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output == "started\nyy\n[output truncated at 10 bytes]\n\nScript exited with code 3"

    @pytest.mark.asyncio
    async def test_output_of_exactly_the_cap_is_not_truncated(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_MAX_SCRIPT_OUTPUT_BYTES", 10)
        self.write_script(skill_dir, "scripts/exact.py", "import sys\nsys.stdout.write('x' * 10)\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/exact.py"
        )

        assert output == "x" * 10

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_cancelling_the_call_kills_the_running_script(self, skill_dir):
        started = skill_dir / "started"
        survived = skill_dir / "survived"
        self.write_script(
            skill_dir,
            "scripts/slow.py",
            "import pathlib, time\n"
            f"pathlib.Path({str(started)!r}).write_text('x')\n"
            "time.sleep(1.5)\n"
            f"pathlib.Path({str(survived)!r}).write_text('x')\n",
        )
        task = asyncio.create_task(
            call(make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/slow.py")
        )
        for _ in range(100):
            if started.exists():
                break
            await asyncio.sleep(0.05)
        assert started.exists()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(2.5)

        assert not survived.exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_that_floods_the_pipe_is_cut_off_at_the_output_cap(self, skill_dir, monkeypatch):
        """Writes far more than the stream reader buffers at once, so the pipe backs up behind the cap."""
        monkeypatch.setattr(skill_files, "_MAX_SCRIPT_OUTPUT_BYTES", 1000)
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 3)
        # Longer than the timeout above: if the killed script's pipe is not drained, waiting for it
        # outlasts the timeout and the model gets the timeout note instead of the truncation note.
        monkeypatch.setattr(skill_files, "_REAP_TIMEOUT_SECONDS", 6)
        self.write_script(
            skill_dir, "scripts/flood.py", "import os\nwhile True:\n    os.write(1, b'x' * 262144)\n"
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/flood.py"
        )

        assert output.endswith("[output truncated at 1000 bytes and the script was killed]")

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_that_outlives_the_timeout_is_killed(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 0.5)
        marker = skill_dir / "survived"
        self.write_script(
            skill_dir,
            "scripts/slow.py",
            f"import time, pathlib\ntime.sleep(3)\npathlib.Path({str(marker)!r}).write_text('x')\n",
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/slow.py"
        )

        assert output == "Script 'slow.py' timed out after 0.5 seconds and was killed."
        assert not marker.exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_timeout_keeps_the_output_printed_before_it(self, skill_dir, monkeypatch):
        """The script is still running when the timeout comes."""
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 2)
        self.write_script(skill_dir, "scripts/spawn.sh", "echo started\nsleep 30\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output.startswith("started\n")
        assert output.endswith("Script 'spawn.sh' timed out after 2 seconds and was killed.")

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_returns_when_it_exits_although_a_background_child_holds_the_pipe(
        self, skill_dir, monkeypatch
    ):
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 10)
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 0.2)
        self.write_script(skill_dir, "scripts/spawn.sh", "echo started\nsleep 30 &\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output == "started"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_background_child_is_killed_when_the_script_exits(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 0.2)
        marker = skill_dir / "survived"
        self.write_script(skill_dir, "scripts/spawn.sh", f"echo started\n(sleep 2 && touch {marker}) &\n")

        await call(make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh")
        await asyncio.sleep(2.5)

        assert not marker.exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_the_exit_code_is_kept_when_a_background_child_holds_the_pipe(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 0.2)
        self.write_script(skill_dir, "scripts/spawn.sh", "echo started\nsleep 30 &\nexit 3\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output == "started\n\nScript exited with code 3"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_output_a_background_child_prints_within_the_grace_period_is_kept(
        self, skill_dir, monkeypatch
    ):
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 5.0)
        self.write_script(skill_dir, "scripts/spawn.sh", "echo a\n(sleep 0.1 && echo b) &\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output == "a\nb"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_that_closes_its_output_and_keeps_running_still_reports_its_exit_code(
        self, skill_dir
    ):
        self.write_script(skill_dir, "scripts/quiet.sh", "exec >&- 2>&-\nsleep 0.5\nexit 4\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/quiet.sh"
        )

        assert output == "Script exited with code 4"

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_script_that_exited_before_the_timeout_is_not_reported_as_timed_out(
        self, skill_dir, monkeypatch, script_deadlines
    ):
        """The timeout comes while the output of a background child is still being read."""
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 10)
        self.write_script(skill_dir, "scripts/spawn.sh", "echo started\nsleep 30 &\nexit 3\n")

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.sh"
        )

        assert output == "started\n\nScript exited with code 3"
        assert [deadline.expired() for deadline in script_deadlines] == [True]

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_timeout_during_the_grace_period_reaps_the_script_once(
        self, skill_dir, monkeypatch, script_deadlines
    ):
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 10)
        monkeypatch.setattr(skill_files, "_REAP_TIMEOUT_SECONDS", 1.0)
        self.write_script(skill_dir, "scripts/spawn.py", self.build_escaping_script(skill_dir, delay=5))
        real_reap = skill_files._reap_process

        with mock.patch.object(skill_files, "_reap_process", autospec=True, side_effect=real_reap) as reap:
            output = await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.py"
            )

        assert output == "started"
        assert [deadline.expired() for deadline in script_deadlines] == [True]
        reap.assert_called_once()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_a_process_that_left_the_group_gets_a_closed_pipe(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_OUTPUT_DRAIN_GRACE_SECONDS", 0.2)
        monkeypatch.setattr(skill_files, "_REAP_TIMEOUT_SECONDS", 0.5)
        self.write_script(skill_dir, "scripts/spawn.py", self.build_escaping_script(skill_dir, delay=1))

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.py"
        )
        for _ in range(100):
            if (skill_dir / "pipe-closed").exists():
                break
            await asyncio.sleep(0.05)

        assert output == "started"
        assert (skill_dir / "pipe-closed").exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_cancelling_the_call_closes_the_pipe_a_process_that_left_the_group_holds(self, skill_dir):
        ready = skill_dir / "leader-ready"
        # The child floods the pipe after 1.5 s and ends itself on EPIPE (or its 20 s alarm), so none outlives the test.
        script = self.build_escaping_script(skill_dir, delay=1.5) + (
            f"import pathlib, time\npathlib.Path({str(ready)!r}).write_text('x')\ntime.sleep(30)\n"
        )
        self.write_script(skill_dir, "scripts/spawn.py", script)
        task = asyncio.create_task(
            call(make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/spawn.py")
        )
        for _ in range(100):
            if ready.exists():
                break
            await asyncio.sleep(0.05)
        assert ready.exists()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for _ in range(100):
            if (skill_dir / "pipe-closed").exists():
                break
            await asyncio.sleep(0.05)

        assert (skill_dir / "pipe-closed").exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="needs process groups")
    @pytest.mark.asyncio
    async def test_the_output_kept_at_a_timeout_is_cut_at_the_output_cap(self, skill_dir, monkeypatch):
        monkeypatch.setattr(skill_files, "_MAX_SCRIPT_OUTPUT_BYTES", 10)
        monkeypatch.setattr(skill_files, "_SCRIPT_TIMEOUT_SECONDS", 0.3)
        self.write_script(skill_dir, "scripts/slow.sh", "sleep 30\n")

        async def collect_past_the_cap(process, data):
            data.extend(b"x" * 15)
            await asyncio.sleep(60)

        with mock.patch.object(
            skill_files, "_collect_output", autospec=True, side_effect=collect_past_the_cap
        ):
            output = await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/slow.sh"
            )

        assert output == "x" * 10 + "\nScript 'slow.sh' timed out after 0.3 seconds and was killed."

    @pytest.mark.parametrize(
        ("script", "message"),
        [
            pytest.param(
                "scripts/nested/deep.py", "scripts live in the skill root or in scripts/", id="nested"
            ),
            pytest.param(
                "references/tool.py", "scripts live in the skill root or in scripts/", id="other-directory"
            ),
            pytest.param("scripts/__init__.py", "not a runnable script", id="package-marker"),
            pytest.param("scripts/data.txt", "not a runnable script", id="not-a-script"),
            pytest.param("SKILL.md", "not a runnable script", id="skill-file"),
            pytest.param("../escape.py", "not a path inside the skill", id="parent"),
            pytest.param("scripts/__pycache__/x.py", "excluded", id="excluded"),
            pytest.param("scripts/missing.py", "not a file", id="missing"),
        ],
    )
    @pytest.mark.asyncio
    async def test_refuses_what_is_not_a_script(self, skill_dir, script, message):
        for name in (
            "scripts/nested/deep.py",
            "references/tool.py",
            "scripts/__init__.py",
            "scripts/data.txt",
        ):
            self.write_script(skill_dir, name, "print('x')\n")
        self.write_script(skill_dir, "scripts/__pycache__/x.py", "print('x')\n")

        with pytest.raises(ModelRetry, match=message):
            await call(make_toolset(skill_dir), "run_skill_script", skill_name="demo", script=script)

    @pytest.mark.skipif(sys.platform == "win32", reason="needs symlinks")
    @pytest.mark.asyncio
    async def test_a_symlinked_script_pointing_outside_is_refused(self, tmp_path, skill_dir):
        outside = tmp_path / "outside.py"
        outside.write_text("print('escaped')\n")
        (skill_dir / "scripts" / "link.py").symlink_to(outside)

        with pytest.raises(ModelRetry, match="outside the skill directory"):
            await call(
                make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/link.py"
            )

    @pytest.mark.asyncio
    async def test_a_script_does_not_see_the_workers_other_variables(self, skill_dir, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_SKILL_TEST", "secret")
        self.write_script(
            skill_dir,
            "scripts/env.py",
            "import os\nprint(os.environ.get('AIRFLOW_CONN_SKILL_TEST', 'unset'))\nprint('PATH' in os.environ)\n",
        )

        output = await call(
            make_toolset(skill_dir), "run_skill_script", skill_name="demo", script="scripts/env.py"
        )

        assert output == "unset\nTrue"

    @pytest.mark.asyncio
    async def test_inherit_env_passes_the_named_worker_variables(self, skill_dir, monkeypatch):
        monkeypatch.setenv("A_SKILL_VAR", "a")
        monkeypatch.setenv("B_SKILL_VAR", "b")
        monkeypatch.delenv("MISSING_SKILL_VAR", raising=False)
        self.write_script(
            skill_dir,
            "scripts/env.py",
            "import os\n"
            "for name in ('A_SKILL_VAR', 'B_SKILL_VAR', 'MISSING_SKILL_VAR'):\n"
            "    print(os.environ.get(name, 'unset'))\n",
        )

        output = await call(
            make_toolset(skill_dir, inherit_env=("A_SKILL_VAR", "MISSING_SKILL_VAR")),
            "run_skill_script",
            skill_name="demo",
            script="scripts/env.py",
        )

        assert output == "a\nunset\nunset"


class TestKillProcess:
    @mock.patch.object(skill_files.os, "killpg", autospec=True, side_effect=ProcessLookupError)
    def test_it_kills_the_process_itself_when_its_group_is_gone(self, mock_killpg):
        process = mock.create_autospec(asyncio.subprocess.Process, instance=True)
        process.pid = 4242

        skill_files._kill_process(process)

        mock_killpg.assert_called_once()
        process.kill.assert_called_once_with()


class TestReapProcess:
    @pytest.mark.asyncio
    @mock.patch.object(skill_files, "_REAP_TIMEOUT_SECONDS", 0.05)
    @mock.patch.object(skill_files, "_kill_process", autospec=True)
    async def test_it_reads_the_pipe_to_eof_before_waiting_for_the_process(self, mock_kill):
        """A process whose wait only returns once its pipe is closed hangs unless the pipe is drained."""
        pipe_closed = asyncio.Event()
        chunks = [b"x" * 10, b""]

        async def read(_size):
            chunk = chunks.pop(0)
            if not chunk:
                pipe_closed.set()
            return chunk

        waited = False

        async def wait():
            nonlocal waited
            await pipe_closed.wait()
            waited = True
            return -9

        process = mock.create_autospec(asyncio.subprocess.Process, instance=True)
        process.stdout = mock.create_autospec(asyncio.StreamReader, instance=True)
        process.stdout.read.side_effect = read
        process.wait.side_effect = wait

        await skill_files._reap_process(process)

        mock_kill.assert_called_once_with(process)
        assert not chunks
        assert waited
