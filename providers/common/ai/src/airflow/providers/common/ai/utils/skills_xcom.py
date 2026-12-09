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
"""The skills XCom that ``AgentSkills`` and ``AgentSkillsToolset`` both publish for the AI Model tab."""

from __future__ import annotations

import logging
import os
from collections import Counter, defaultdict
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar

from pydantic import TypeAdapter, ValidationError
from pydantic_ai.messages import ToolCallPart, ToolReturnPart

from airflow.providers.common.ai.utils.logging import SKILLS_XCOM_KEY
from airflow.providers.common.compat.sdk import get_current_context

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence

    from pydantic_ai.messages import ModelMessage, ModelRequestPart, ModelResponsePart

    from airflow.providers.common.ai.skills import _SkillsLocation

log = logging.getLogger(__name__)

_TOOL_CALL_ADAPTER = TypeAdapter(ToolCallPart)
_TOOL_RETURN_ADAPTER = TypeAdapter(ToolReturnPart)
_PartT = TypeVar("_PartT")


class OfferedSkill(NamedTuple):
    """A skill an agent was offered: its name, its description, and the directory it was read from."""

    name: str
    description: str | None
    directory: str


def describe_skill_source(skill_dir: str, locations: Sequence[_SkillsLocation]) -> dict[str, Any]:
    """Name where a discovered skill came from: its local path, or its repository, path and commit."""
    skill_dir = os.path.realpath(skill_dir)
    # Nested sources can both contain the skill; the deepest one is where it came from.
    owner, owner_root = None, ""
    for location in locations:
        root = os.path.realpath(location.directory)
        if os.path.commonpath([skill_dir, root]) == root and len(root) > len(owner_root):
            owner, owner_root = location, root
    if owner is None or owner.git is None:
        return {"path": skill_dir}
    return {
        # GitSkills rejects a repo_url carrying credentials, so it is safe to publish.
        "repo_url": owner.git.repo_url,
        "path": PurePosixPath(owner.git.path, Path(skill_dir).relative_to(owner_root).as_posix()).as_posix(),
        "branch": owner.git.branch,
        "commit": owner.commit,
    }


def _rebuild_nested_parts(
    nested: object, part_type: type[_PartT], adapter: TypeAdapter[_PartT]
) -> Iterator[_PartT]:
    if not isinstance(nested, dict):
        return
    for value in nested.values():
        if isinstance(value, part_type):
            yield value
        elif isinstance(value, dict):
            try:
                yield adapter.validate_python(value)
            except ValidationError:
                continue


def _iter_parts(message: ModelMessage) -> Iterator[ModelRequestPart | ModelResponsePart]:
    """
    Yield the parts of ``message``, and the tool calls CodeMode ran inside a ``run_code`` return.

    CodeMode reports those nested calls only in the ``run_code`` return's metadata, calls first so that
    each return finds its call. After a JSON round trip the nested values are dicts: they are rebuilt
    into parts, and a value that does not validate is skipped. A snippet that fails before returning
    leaves no metadata, so the calls it made are not seen.
    """
    for part in message.parts:
        yield part
        metadata = part.metadata if isinstance(part, ToolReturnPart) else None
        # The flag, not the tool name, is how the harness marks these returns.
        if isinstance(metadata, dict) and metadata.get("code_mode") is True:
            yield from _rebuild_nested_parts(metadata.get("tool_calls"), ToolCallPart, _TOOL_CALL_ADAPTER)
            yield from _rebuild_nested_parts(
                metadata.get("tool_returns"), ToolReturnPart, _TOOL_RETURN_ADAPTER
            )


def iter_successful_calls(messages: Sequence[ModelMessage]) -> Iterator[tuple[ModelMessage, ToolCallPart]]:
    """
    Yield each tool call that completed successfully, with the message that holds its return.

    A call approved after a pause was made in the paused run, so calls are matched to returns across
    the whole transcript. A denied, failed or interrupted call never ran its tool to completion, and a
    call with no return yet is not yielded.
    """
    calls: dict[str, ToolCallPart] = {}
    for message in messages:
        for part in _iter_parts(message):
            if isinstance(part, ToolCallPart):
                calls[part.tool_call_id] = part
            elif (
                isinstance(part, ToolReturnPart)
                and part.outcome == "success"
                and (call := calls.get(part.tool_call_id))
                and part.tool_name == call.tool_name
            ):
                yield message, call


def count_skill_calls(
    messages: Sequence[ModelMessage],
    run_id: str,
    attribute: Callable[[ToolCallPart], tuple[str, str] | None],
) -> defaultdict[str, Counter[str]]:
    """
    Count, per skill, the skill-tool calls that succeeded in the agent run ``run_id``.

    ``attribute`` names the skill a call belongs to and the tool it is counted under, or returns ``None``
    for a call that is not a skill call. Only this run's returns are counted.
    """
    counts: defaultdict[str, Counter[str]] = defaultdict(Counter)
    for message, call in iter_successful_calls(messages):
        if message.run_id == run_id and (attributed := attribute(call)) is not None:
            skill_name, tool = attributed
            counts[skill_name][tool] += 1
    return counts


def publish_skills_xcom(
    *,
    run_id: str | None,
    messages: Sequence[ModelMessage],
    attribute: Callable[[ToolCallPart], tuple[str, str] | None],
    list_offered: Callable[[], Iterable[OfferedSkill]],
    locations: Sequence[_SkillsLocation],
) -> None:
    """Publish the skills offered to the agent and the skill tools it called, for the AI Model tab."""
    try:
        context = get_current_context()
    except RuntimeError:
        # Used outside an Airflow task: there is no task instance to publish on.
        return
    if run_id is None or not context["ti"].task.do_xcom_push:
        return
    # Telemetry only: a failure here must not fail the run or skip the clean-up after it.
    try:
        # Only this run's calls: history seeded from another task holds that task's calls.
        counts = count_skill_calls(messages, run_id, attribute)
        # An earlier run of this try (before an approval pause or a review regeneration), or
        # another skills class on this run's agent, may have published already. Calls are kept
        # per run: another class of this run counts the same calls and replaces them, while an
        # earlier run's stay. XComs from an earlier try are cleared before this one starts.
        ti = context["ti"]
        stored = {
            entry["name"]: entry
            for entry in ti.xcom_pull(key=SKILLS_XCOM_KEY, task_ids=ti.task_id, map_indexes=ti.map_index)
            or []
        }
        skills: dict[str, dict[str, Any]] = {}
        for offered in list_offered():
            calls_by_run = dict(stored.get(offered.name, {}).get("calls_by_run", {}))
            # A run that made no call to the skill is left out, so the XCom grows with calls,
            # not with every resume of a paused run.
            if calls := counts.get(offered.name):
                calls_by_run[run_id] = dict(calls)
            skills[offered.name] = {
                "name": offered.name,
                "description": offered.description,
                "source": describe_skill_source(offered.directory, locations),
                "calls": dict(sum((Counter(calls) for calls in calls_by_run.values()), Counter())),
                "calls_by_run": calls_by_run,
            }
        merged = stored | skills
        ti.xcom_push(key=SKILLS_XCOM_KEY, value=[merged[name] for name in sorted(merged)])
    except Exception:
        log.warning("Failed to push the skills XCom", exc_info=True)
