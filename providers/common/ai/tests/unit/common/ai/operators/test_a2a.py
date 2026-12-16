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

from unittest.mock import patch

import pytest

from airflow.providers.common.ai.hooks.a2a import A2AHook, get_task_state
from airflow.providers.common.ai.operators.a2a import A2AAgentOperator
from airflow.providers.common.ai.triggers.a2a import A2ATaskTrigger
from airflow.providers.common.compat.sdk import TaskDeferred


def test_send_contract():
    with patch.object(A2AHook, "_rpc", autospec=True) as rpc:
        A2AHook("remote").send("summarize", "m1")
        assert rpc.call_args.args[1:] == (
            "message/send",
            {
                "message": {
                    "kind": "message", "role": "user", "messageId": "m1",
                    "parts": [{"kind": "text", "text": "summarize"}],
                },
                "configuration": {"blocking": False},
            },
        )


def test_wrong_remote_task_rejected():
    with patch.object(A2AHook, "_rpc", autospec=True, return_value={"kind": "task", "id": "other"}):
        with pytest.raises(ValueError, match="different task"):
            A2AHook("remote").get_task("expected")


def test_invalid_status():
    with pytest.raises(ValueError, match="valid status"):
        get_task_state({"status": {}})


def test_new_submissions_cannot_retry():
    op = A2AAgentOperator(task_id="send", a2a_conn_id="remote", prompt="hello", retries=1)
    with pytest.raises(ValueError, match="retries=0"):
        op.execute({})


def test_reattach_defers_without_resubmitting():
    result = {"kind": "task", "id": "t1", "status": {"state": "working"}}
    with patch.object(A2AHook, "get_task", autospec=True, return_value=result):
        op = A2AAgentOperator(task_id="wait", a2a_conn_id="remote", remote_task_id="t1")
        with pytest.raises(TaskDeferred) as exc:
            op.execute({})
    assert exc.value.trigger.remote_task_id == "t1"
    assert exc.value.kwargs == {"remote_task_id": "t1"}


@pytest.mark.asyncio
async def test_trigger_completion():
    trigger = A2ATaskTrigger(
        a2a_conn_id="remote", remote_task_id="t1", poll_interval=1,
        deadline=9999999999, request_timeout=1, cancel_on_timeout=False,
    )
    result = {"kind": "task", "id": "t1", "status": {"state": "completed"}}
    with patch.object(A2AHook, "get_task", autospec=True, return_value=result):
        events = [event async for event in trigger.run()]
    assert [event.payload for event in events] == [{"state": "completed", "task_id": "t1"}]
    _, arguments = trigger.serialize()
    assert A2ATaskTrigger(**arguments).serialize() == trigger.serialize()
