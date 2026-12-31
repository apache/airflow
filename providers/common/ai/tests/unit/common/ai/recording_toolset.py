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
"""A Dag author's capability that records what its own toolset wrapper gets back from a tool."""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace

from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.toolsets.wrapper import WrapperToolset

from airflow.providers.common.ai.utils.attempt_failure import fails_attempt


@dataclasses.dataclass
class RecordingToolset(WrapperToolset):
    """Records what comes back through it, errors included."""

    seen: list = dataclasses.field(default_factory=list)

    async def call_tool(self, name, tool_args, ctx, tool):
        try:
            result = await self.wrapped.call_tool(name, tool_args, ctx, tool)
        except Exception as e:
            # Read now: a masking layer further out rewrites the same exception object.
            self.seen.append(
                SimpleNamespace(
                    type=type(e),
                    message=str(e),
                    cause=e.__cause__,
                    metadata=getattr(e, "metadata", None),
                    fails_attempt=fails_attempt(e),
                )
            )
            raise
        self.seen.append(result)
        return result


@dataclasses.dataclass
class RecordFromToolsetWrapper(AbstractCapability):
    """A Dag author's capability that wraps the toolset, which runs below every capability's tool hooks."""

    seen: list = dataclasses.field(default_factory=list)

    def get_wrapper_toolset(self, toolset):
        return RecordingToolset(wrapped=toolset, seen=self.seen)
