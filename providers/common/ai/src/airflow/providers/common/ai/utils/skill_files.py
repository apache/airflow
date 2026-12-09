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
"""
File tools for :class:`~airflow.providers.common.ai.skills.AgentSkills`.

``read_skill_resource`` reads a file bundled with a skill and ``run_skill_script`` runs one of its
scripts on the worker. Both resolve the skill through the run's own table of skill directories,
so one toolset instance, built once with a stable id, serves every run.
"""

from __future__ import annotations

import asyncio
import contextlib
import fnmatch
import itertools
import json
import os
import re
import shlex
import shutil
import signal
import sys
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, NamedTuple

from pydantic_ai import ModelRetry, RunContext
from pydantic_ai.messages import post_compaction_window
from pydantic_ai.toolsets import FunctionToolset

from airflow.providers.common.ai.utils.skills_xcom import iter_successful_calls
from airflow.providers.common.ai.utils.toolset_base import validate_max_retries

if TYPE_CHECKING:
    from pydantic_ai.messages import ToolCallPart

TOOLSET_ID = "agent_skills"

DEFAULT_RESOURCE_EXCLUDES = ("__pycache__", "*.pyc", "*.pyo", ".DS_Store", ".git")

# Spellings of the skill's own directory that skill authors write in SKILL.md; the harness leaves them as
# literal text, and the tools take them to mean the skill's root.
_SKILL_DIR_PREFIXES = ("${SKILL_DIR}/", "${CLAUDE_SKILL_DIR}/")

# The variables a script inherits from the worker, the same as pydantic-ai's ``LocalWorkspaceBackend``.
_INHERITED_ENV_NAMES = ("PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE")

_SCRIPT_TIMEOUT_SECONDS = 30.0
# How long to wait for the pipe to close after the script was killed; a process that left its group can hold it open.
_REAP_TIMEOUT_SECONDS = 2.0
# Output read after the script itself has exited, in case a background child it started is still printing.
_OUTPUT_DRAIN_GRACE_SECONDS = 2.0
# asyncio's ``Process.wait`` returns only once the output pipe is closed, which a background child can prevent,
# so the exit is found by polling ``returncode`` (pydantic-ai's ``LocalWorkspaceBackend`` does the same).
_EXIT_POLL_INTERVAL_SECONDS = 0.005
_MAX_SCRIPT_OUTPUT_BYTES = 50_000
_DRAIN_CHUNK_BYTES = 65536
_MAX_RESOURCE_BYTES = 1_000_000
_ARGUMENT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]*")
_SCRIPT_PARENTS = frozenset({".", "scripts"})
_SCRIPT_SUFFIXES = frozenset({".py", ".sh", ".bash", ".zsh"})
_IGNORED_SCRIPT_NAMES = frozenset({"__init__.py", "SKILL.md"})
_SHELL_INTERPRETERS: dict[str, list[str]] = {
    ".sh": ["sh"],
    ".bash": ["bash"],
    ".zsh": ["zsh"],
}


def _build_script_env(inherit_env: Sequence[str]) -> dict[str, str]:
    names = (*_INHERITED_ENV_NAMES, *inherit_env)
    return {name: os.environ[name] for name in names if name in os.environ}


def get_loaded_skill_name(call: ToolCallPart) -> str | None:
    """
    Return the skill a ``load_skill`` call names, whether or not it succeeded, or ``None`` for any other call.

    Any tool with this exact name counts; pydantic-ai refuses a second tool with the same name, so it can
    only be another toolset's ``load_skill`` when the harness offers none.
    """
    if call.tool_name != "load_skill":
        return None
    name = call.args_as_dict().get("name")
    return name if isinstance(name, str) else None


def _strip_skill_dir_prefix(relative: str) -> str:
    for prefix in _SKILL_DIR_PREFIXES:
        if relative.startswith(prefix):
            return relative[len(prefix) :]
    return relative


def _is_excluded(relative: PurePosixPath, patterns: Sequence[str]) -> bool:
    # Case-folded because macOS and Windows filesystems serve ``.GIT/config`` as ``.git/config``.
    text = relative.as_posix().casefold()
    parts = [part.casefold() for part in relative.parts]
    return any(
        fnmatch.fnmatchcase(text, folded) or any(fnmatch.fnmatchcase(part, folded) for part in parts)
        for folded in (pattern.casefold() for pattern in patterns)
    )


def _resolve_skill_file(skill_dir: Path, relative: str, patterns: Sequence[str]) -> Path:
    """Return the file *relative* names inside *skill_dir*, or raise ``ModelRetry`` if it is not one."""
    if "\0" in relative:
        raise ModelRetry("The path contains a NUL character.")
    pure = PurePosixPath(_strip_skill_dir_prefix(relative))
    if not pure.parts or pure.is_absolute() or ".." in pure.parts:
        raise ModelRetry(
            f"{relative!r} is not a path inside the skill. Use a path relative to the skill directory."
        )
    if _is_excluded(pure, patterns):
        raise ModelRetry(f"{relative!r} is excluded from this skill's files.")
    root = skill_dir.resolve()
    resolved = (root / pure).resolve()
    if not resolved.is_relative_to(root):
        raise ModelRetry(f"{relative!r} resolves outside the skill directory.")
    if _is_excluded(PurePosixPath(resolved.relative_to(root).as_posix()), patterns):
        raise ModelRetry(f"{relative!r} is excluded from this skill's files.")
    if not resolved.is_file():
        raise ModelRetry(f"{relative!r} is not a file in the skill.")
    return resolved


def _read_resource_text(path: Path, resource: str) -> str:
    with path.open("rb") as handle:
        data = handle.read(_MAX_RESOURCE_BYTES + 1)
    if len(data) > _MAX_RESOURCE_BYTES:
        raise ModelRetry(f"{resource!r} is larger than {_MAX_RESOURCE_BYTES} bytes and cannot be read.")
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        raise ModelRetry(f"{resource!r} is not UTF-8 text.") from None


def _parse_resource(path: Path, text: str) -> Any:
    suffix = path.suffix.lower()
    if suffix == ".json":
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    if suffix in (".yaml", ".yml"):
        # PyYAML is only a transitive dependency; importing it here keeps it off the AgentOperator import path.
        import yaml

        try:
            return yaml.safe_load(text)
        except yaml.YAMLError:
            return text
    return text


class _ScriptCommand(NamedTuple):
    argv: list[str]
    env: Mapping[str, str] = {}


_ENV_ASSIGNMENT = re.compile(r"[^=]+=")


def _build_env_shebang_error(script: Path, reason: str) -> ModelRetry:
    return ModelRetry(
        f"{script.name!r} starts with an env shebang that this tool cannot run the way env would: {reason}. "
        "Only -S, --split-string and NAME=value are supported before the interpreter. "
        "The skill needs a fix; do not retry this script."
    )


def _is_split_string_option(token: str) -> bool:
    return token == "--split-string" or token.startswith(("-S", "--split-string="))


def _locate_interpreter(script: Path, interpreter: str, search_path: str | None = None) -> str:
    resolved = interpreter if Path(interpreter).is_absolute() else shutil.which(interpreter, path=search_path)
    if not resolved or not Path(resolved).exists():
        raise ModelRetry(
            f"{script.name!r} names the interpreter {interpreter!r} in its shebang, and the worker does not "
            "have it. The skill needs a fix; do not retry this script."
        )
    return resolved


def _parse_env_shebang(script: Path, rest: str) -> _ScriptCommand:
    tokens = re.split(r"[ \t]+", rest) if rest else []
    has_split_string = bool(tokens) and _is_split_string_option(tokens[0])
    if has_split_string:
        tokens = list(itertools.takewhile(lambda token: not token.startswith("#"), tokens))
    text = " ".join(tokens)
    # The macOS kernel cuts the line at any "#" and passes quotes through untouched, while Linux
    # hands env the whole tail as one argument, so reading any of these disagrees with one of them.
    if any(char in text for char in "'\"\\"):
        raise _build_env_shebang_error(script, "quotes or a backslash in an env shebang")
    if "#" in text:
        raise _build_env_shebang_error(script, '"#" outside a -S comment')
    if has_split_string and "$" in text:
        raise _build_env_shebang_error(script, "$ in the -S string")
    assignments: dict[str, str] = {}
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if _is_split_string_option(token):
            if assignments:
                raise _build_env_shebang_error(script, f"option {token!r} after NAME=value")
            split_string = token[2:] if token.startswith("-S") else token.partition("=")[2]
            tokens[index : index + 1] = [split_string] if split_string else []
        elif token.startswith("-"):
            raise _build_env_shebang_error(script, f"option {token!r}")
        elif _ENV_ASSIGNMENT.match(token):
            name, _, value = token.partition("=")
            if name == "PATH" and any(
                not Path(directory).is_absolute() for directory in value.split(os.pathsep)
            ):
                raise _build_env_shebang_error(script, "a relative or empty directory in PATH")
            assignments[name] = value
            index += 1
        else:
            break
    if index >= len(tokens):
        raise _build_env_shebang_error(script, "no interpreter after env")
    resolved = _locate_interpreter(script, tokens[index], assignments.get("PATH"))
    return _ScriptCommand([resolved, *tokens[index + 1 :]], assignments)


def _resolve_shebang_command(script: Path) -> _ScriptCommand | None:
    try:
        with script.open("rb") as handle:
            first_line = handle.readline()
    except OSError:
        return None
    if not first_line.startswith(b"#!"):
        return None
    line = first_line[2:].decode("utf-8", errors="ignore").strip()
    words = re.split(r"[ \t]+", line, maxsplit=1)
    if words and Path(words[0]).name == "env":
        return _parse_env_shebang(script, words[1] if len(words) > 1 else "")
    try:
        parts = shlex.split(line)
    except ValueError:
        return None
    if not parts:
        return None
    return _ScriptCommand([_locate_interpreter(script, parts[0]), *parts[1:]])


def _build_script_command(script: Path) -> _ScriptCommand:
    shebang = _resolve_shebang_command(script)
    if shebang is not None:
        return _ScriptCommand([*shebang.argv, str(script)], shebang.env)
    suffix = script.suffix.lower()
    if suffix == ".py":
        return _ScriptCommand([sys.executable, str(script)])
    if suffix in _SHELL_INTERPRETERS:
        return _ScriptCommand([*_SHELL_INTERPRETERS[suffix], str(script)])
    return _ScriptCommand([str(script)])


def _build_script_args(args: Mapping[str, Any] | None) -> list[str]:
    argv: list[str] = []
    for key, value in (args or {}).items():
        if not _ARGUMENT_NAME.fullmatch(key):
            raise ModelRetry(
                "Argument names must start with a letter and contain only letters, digits, '-' and '_'."
            )
        if isinstance(value, bool):
            if value:
                argv.append(f"--{key}")
        elif isinstance(value, list):
            for item in value:
                argv.extend([f"--{key}", str(item)])
        elif value is not None:
            argv.extend([f"--{key}", str(value)])
    if any("\0" in arg for arg in argv):
        raise ModelRetry("Script arguments cannot contain a NUL character.")
    return argv


def _kill_process(process: asyncio.subprocess.Process) -> None:
    # The script is its own process group leader (``start_new_session``), so its pid is the group id. After the
    # script has exited and asyncio has reaped it, the number stays reserved while any member of the group lives,
    # and ``killpg`` hits only that group. Once the group is empty the number can be reused, and ``killpg`` then
    # either finds nothing (``ESRCH``) or, if another group leader was given the same pid in the milliseconds since
    # the script exited, signals that group. asyncio offers no way to signal the group before it reaps the leader.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except OSError:
        with contextlib.suppress(OSError):
            process.kill()


class _SkillFilesToolset(FunctionToolset[Any]):
    def __init__(
        self,
        runs: Mapping[str, Mapping[str, Path]],
        *,
        loaded: Mapping[str, Collection[str]],
        resources: bool,
        scripts: bool,
        exclude_resources: Sequence[str],
        inherit_env: Sequence[str],
        max_retries: int | None,
    ) -> None:
        super().__init__(id=TOOLSET_ID, max_retries=validate_max_retries(max_retries))
        self._runs = runs
        self._loaded = loaded
        self._inherit_env = tuple(inherit_env)
        self._exclude_patterns = (*DEFAULT_RESOURCE_EXCLUDES, *exclude_resources)
        if resources:
            self.add_function(self.read_skill_resource, takes_ctx=True)
        if scripts:
            self.add_function(self.run_skill_script, takes_ctx=True)

    def _get_skill_dir(self, ctx: RunContext[Any], skill_name: str) -> Path:
        skill_dirs = self._runs.get(ctx.run_id or "")
        if skill_dirs is None or skill_name not in skill_dirs:
            available = ", ".join(sorted(skill_dirs)) if skill_dirs is not None else "none"
            raise ModelRetry(f"Unknown skill {skill_name!r}. Available skills: {available}.")
        # self._loaded holds this run's loads whose tool results are not in the messages yet.
        # The window loaded_capability_ids is derived from: every run's messages since the latest compaction.
        if (
            skill_name not in ctx.loaded_capability_ids
            and skill_name not in self._loaded.get(ctx.run_id or "", ())
            and not any(
                get_loaded_skill_name(call) == skill_name
                for _, call in iter_successful_calls(post_compaction_window(ctx.messages))
            )
        ):
            raise ModelRetry(
                f"Load the skill first with load_capability(id={skill_name!r}), "
                f"or with load_skill(name={skill_name!r}) if list_skills offers it."
            )
        return skill_dirs[skill_name]

    async def read_skill_resource(self, ctx: RunContext[Any], skill_name: str, resource: str) -> Any:
        """
        Read a file bundled with a loaded skill, such as a reference document or a template.

        Args:
            skill_name: The name of a skill already loaded, with load_capability or with load_skill.
            resource: Path of the file relative to the skill directory. A leading ${SKILL_DIR}/
                names the skill directory itself.
        """
        path = _resolve_skill_file(self._get_skill_dir(ctx, skill_name), resource, self._exclude_patterns)
        text = await asyncio.to_thread(_read_resource_text, path, resource)
        return _parse_resource(path, text)

    async def run_skill_script(
        self,
        ctx: RunContext[Any],
        skill_name: str,
        script: str,
        args: dict[str, Any] | None = None,
    ) -> str:
        """
        Run a script from a loaded skill on the worker and return its combined output.

        Args:
            skill_name: The name of a skill already loaded, with load_capability or with load_skill.
            script: Path of the script relative to the skill directory, for example scripts/run.py.
                A leading ${SKILL_DIR}/ names the skill directory itself.
            args: Named arguments passed as command-line flags: {"week": 42} becomes --week 42, true
                becomes a bare flag, and a list repeats the flag for each item.
                A name starts with a letter and contains only letters, digits, - and _.
        """
        skill_dir = self._get_skill_dir(ctx, skill_name)
        path = _resolve_skill_file(skill_dir, script, self._exclude_patterns)
        skill_root = skill_dir.resolve()
        if path.parent.relative_to(skill_root).as_posix() not in _SCRIPT_PARENTS:
            raise ModelRetry(f"{script!r} is not a script: scripts live in the skill root or in scripts/.")
        if path.name in _IGNORED_SCRIPT_NAMES or not (
            path.suffix.lower() in _SCRIPT_SUFFIXES or os.access(path, os.X_OK)
        ):
            raise ModelRetry(f"{script!r} is not a runnable script.")
        return await _run_script(
            path, skill_root, _build_script_args(args), _build_script_env(self._inherit_env)
        )


async def _run_script(script: Path, cwd: Path, argv: list[str], env: Mapping[str, str]) -> str:
    command = _build_script_command(script)
    try:
        process = await asyncio.create_subprocess_exec(
            *command.argv,
            *argv,
            cwd=cwd,
            env={**env, **command.env},
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
    except OSError as exc:
        raise ModelRetry(f"Failed to start {script.name!r}: {exc}") from None
    output = bytearray()
    timed_out = False
    try:
        async with asyncio.timeout(_SCRIPT_TIMEOUT_SECONDS):
            await _collect_output(process, output)
    except TimeoutError:
        # A script that exited before the deadline is not a timeout, even if the deadline came while a
        # background child it left was still being read.
        timed_out = process.returncode is None
    except BaseException:
        _kill_process(process)
        _close_output_pipe(process)
        raise
    # Still ``None`` when the script is running, which is when the reap below kills it.
    exit_code = process.returncode
    await _reap_process(process)
    text = _decode_output(output)
    if timed_out:
        note = f"Script {script.name!r} timed out after {_SCRIPT_TIMEOUT_SECONDS:g} seconds and was killed."
        return f"{text}\n{note}" if text else note
    if len(output) > _MAX_SCRIPT_OUTPUT_BYTES:
        killed = " and the script was killed" if exit_code is None else ""
        text = f"{text}\n[output truncated at {_MAX_SCRIPT_OUTPUT_BYTES} bytes{killed}]"
    if exit_code:
        text = f"{text}\n\nScript exited with code {exit_code}".strip()
    return text or "(no output)"


def _decode_output(data: bytearray) -> str:
    return data[:_MAX_SCRIPT_OUTPUT_BYTES].decode("utf-8", errors="replace").strip()


async def _reap_process(process: asyncio.subprocess.Process) -> None:
    """
    Kill the script's process group and wait until its pipe is closed.

    When the script has already exited, this kills the background processes it left behind.
    Unread output keeps the pipe open, and ``Process.wait`` does not return, nor is the transport
    closed, until it is. So the output is read and dropped to EOF.
    """
    _kill_process(process)

    async def finish() -> None:
        stream = process.stdout
        while stream is not None and await stream.read(_DRAIN_CHUNK_BYTES):
            pass
        await process.wait()

    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(_REAP_TIMEOUT_SECONDS):
            await finish()
    _close_output_pipe(process)


def _close_output_pipe(process: asyncio.subprocess.Process) -> None:
    """
    Close our end of the output pipe, which a process that left the group can keep open.

    The pipe then no longer holds a file descriptor, and that process gets ``EPIPE`` instead of blocking on a
    pipe nobody reads. asyncio has no public handle for this, so it goes through ``Process._transport``, as
    pydantic-ai's ``LocalWorkspaceBackend`` does. Closing an already closed pipe does nothing.
    """
    transport = getattr(process, "_transport", None)
    pipe = transport.get_pipe_transport(1) if transport is not None else None
    if pipe is not None:
        pipe.close()


async def _wait_for_exit(process: asyncio.subprocess.Process) -> None:
    while process.returncode is None:  # noqa: ASYNC110
        await asyncio.sleep(_EXIT_POLL_INTERVAL_SECONDS)


async def _read_output(stream: asyncio.StreamReader | None, data: bytearray) -> None:
    while len(data) <= _MAX_SCRIPT_OUTPUT_BYTES and stream is not None:
        chunk = await stream.read(_MAX_SCRIPT_OUTPUT_BYTES + 1 - len(data))
        if not chunk:
            break
        data.extend(chunk)


async def _collect_output(process: asyncio.subprocess.Process, data: bytearray) -> None:
    """
    Read the script's output into *data*, one byte past the cap at most.

    Returns once the script has exited and its output has been read for a short grace period, even if a
    background child still holds the pipe, or once the output passes the cap. The caller then reaps the
    process group. *data* is filled as the output arrives, so the caller still has what was read when the
    timeout cancels this.
    """
    reader = asyncio.create_task(_read_output(process.stdout, data))
    exit_waiter = asyncio.create_task(_wait_for_exit(process))
    try:
        done, _ = await asyncio.wait({reader, exit_waiter}, return_when=asyncio.FIRST_COMPLETED)
        if reader in done:
            if len(data) <= _MAX_SCRIPT_OUTPUT_BYTES:
                await exit_waiter
        else:
            await asyncio.wait({reader}, timeout=_OUTPUT_DRAIN_GRACE_SECONDS)
        if reader.done():
            reader.result()
    finally:
        # ``_reap_process`` reads the same stream, so the reader must be gone before it starts.
        for task in (reader, exit_waiter):
            task.cancel()
        await asyncio.gather(reader, exit_waiter, return_exceptions=True)


def build_skill_files_toolset(
    *,
    runs: Mapping[str, Mapping[str, Path]],
    loaded: Mapping[str, Collection[str]],
    resources: bool,
    scripts: bool,
    exclude_resources: Sequence[str],
    inherit_env: Sequence[str],
    max_retries: int | None,
) -> FunctionToolset[Any] | None:
    """
    Build the toolset serving *runs*, or ``None`` when both tools are switched off.

    Build it once and keep it: durable execution identifies a toolset by its id, and a run finds its
    skill directories in *runs* by ``ctx.run_id``.
    """
    if not resources and not scripts:
        return None
    return _SkillFilesToolset(
        runs,
        loaded=loaded,
        resources=resources,
        scripts=scripts,
        exclude_resources=exclude_resources,
        inherit_env=inherit_env,
        max_retries=max_retries,
    )
