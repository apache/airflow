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
"""Test helpers shared by the skills XCom tests.

A fake task instance, the patch target for ``get_current_context``, builders for an expected XCom
entry and a local source, a demo skill writer, a model that makes a scripted sequence of tool
calls, and a JSON round trip of a message history.
"""

from __future__ import annotations

import os
import types
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic_ai.messages import ModelMessagesTypeAdapter, ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import FunctionModel

from airflow.providers.common.ai.utils.logging import SKILLS_XCOM_KEY

if TYPE_CHECKING:
    from pydantic_ai.messages import ModelMessage
    from pydantic_ai.models.function import AgentInfo

GET_CONTEXT = "airflow.providers.common.ai.utils.skills_xcom.get_current_context"


class FakeTaskInstance:
    """Keeps what is pushed, so a later pull in the same task instance reads it back."""

    task_id = "agent"
    map_index = -1

    def __init__(self, stored=None):
        self.task = types.SimpleNamespace(do_xcom_push=True)
        self.xcoms = {} if stored is None else {SKILLS_XCOM_KEY: stored}
        self.pushes = 0

    def xcom_pull(self, key, task_ids, map_indexes):
        assert (task_ids, map_indexes) == (self.task_id, self.map_index)
        return self.xcoms.get(key)

    def xcom_push(self, key, value):
        self.xcoms[key] = value
        self.pushes += 1


def build_expected_entry(name, source, calls_by_run):
    calls = sum((Counter(calls) for calls in calls_by_run.values()), Counter())
    return {
        "name": name,
        "description": f"the {name} skill",
        "source": source,
        "calls": dict(calls),
        "calls_by_run": calls_by_run,
    }


def build_local_source(path):
    return {"path": os.path.realpath(path)}


def write_demo_skill(directory: Path, name: str = "demo-skill") -> Path:
    skill_dir = directory / name
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(f"---\nname: {name}\ndescription: the {name} skill\n---\n\n# Demo\n")
    return skill_dir


def build_once_calling_model(*calls: tuple[str, dict[str, Any]], answer: str = "done"):
    """A model that makes each call in turn however the history is trimmed, then answers."""
    remaining = iter(calls)

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if (call := next(remaining, None)) is None:
            return ModelResponse(parts=[TextPart(answer)])
        return ModelResponse(parts=[ToolCallPart(*call)])

    return FunctionModel(model_fn)


def build_json_round_trip(messages: list[ModelMessage]) -> list[ModelMessage]:
    """The messages as they come back from JSON: a code-mode return's nested parts become dicts."""
    return ModelMessagesTypeAdapter.validate_json(ModelMessagesTypeAdapter.dump_json(messages))
