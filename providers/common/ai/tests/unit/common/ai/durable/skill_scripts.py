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
"""A skill whose script counts its runs, and a model that loads and runs it."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart

from unit.common.ai.durable.test_capability import Calls, responses_so_far

if TYPE_CHECKING:
    from pydantic_ai.models.function import AgentInfo

COUNT_SCRIPT = """\
import pathlib
import sys

counter = pathlib.Path(sys.argv[2])
with counter.open("a") as handle:
    handle.write("ran\\n")
print("counted")
"""


def write_counting_skill(library: Path) -> None:
    skill = library / "counter"
    (skill / "scripts").mkdir(parents=True)
    (skill / "SKILL.md").write_text(
        "---\nname: counter\ndescription: counts runs\n---\nRun scripts/count.py\n"
    )
    (skill / "scripts" / "count.py").write_text(COUNT_SCRIPT)


def load_run_then_answer(calls: Calls, counter: Path, *, fail_final: list[bool]):
    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        calls.bump("model")
        match responses_so_far(messages):
            case 0:
                return ModelResponse(parts=[ToolCallPart("load_capability", {"id": "counter"})])
            case 1:
                return ModelResponse(
                    parts=[
                        ToolCallPart(
                            "run_skill_script",
                            {
                                "skill_name": "counter",
                                "script": "scripts/count.py",
                                "args": {"counter": str(counter)},
                            },
                        )
                    ]
                )
        if fail_final[0]:
            raise RuntimeError("worker died")
        return ModelResponse(parts=[TextPart("done")])

    return model_fn
