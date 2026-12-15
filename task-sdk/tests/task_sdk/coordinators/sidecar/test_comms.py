#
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

from typing import ClassVar, Literal

import pytest
from pydantic import BaseModel, ValidationError

from airflow.sdk.coordinators._sidecar.comms import (
    CUT_SHORT_ERROR,
    SidecarCall,
    SidecarCallError,
    call_stuck_error,
    call_timed_out_error,
    is_timeout_failure,
)
from airflow.sdk.exceptions import ErrorType

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


class _Reply(BaseModel):
    value: int
    type: Literal["Reply"] = "Reply"


class _OtherReply(BaseModel):
    name: str
    type: Literal["OtherReply"] = "OtherReply"


class _PlainCall(SidecarCall[_Reply]):
    type: Literal["PlainCall"] = "PlainCall"


class _PolicyCall(SidecarCall[_Reply]):
    error_code: ClassVar[ErrorType] = ErrorType.API_SERVER_ERROR
    type: Literal["PolicyCall"] = "PolicyCall"

    def get_timeout(self) -> float | None:
        return 3.0

    def get_fallback(self, error: str) -> _Reply | None:
        return _Reply(value=len(error))


class _UnionCall(SidecarCall[_Reply | _OtherReply]):
    type: Literal["UnionCall"] = "UnionCall"


def test_a_call_names_its_reply_type():
    assert _PlainCall.reply_type is _Reply
    assert _UnionCall.reply_type == _Reply | _OtherReply


def test_a_call_must_name_its_reply_type():
    with pytest.raises(TypeError, match="must name its reply type"):

        class _NoReplyCall(SidecarCall):  # type: ignore[type-arg]
            pass


def test_a_call_has_no_policy_by_default():
    call = _PlainCall()

    assert call.get_timeout() is None
    assert call.get_fallback("boom") is None
    assert call.error_code is ErrorType.GENERIC_ERROR
    assert call.error_type is SidecarCallError


def test_a_call_sets_its_policy():
    call = _PolicyCall()

    assert call.get_timeout() == 3.0
    assert call.get_fallback("boom") == _Reply(value=4)
    assert call.error_code is ErrorType.API_SERVER_ERROR


@pytest.mark.parametrize("name", ["get_timeout", "get_fallback"])
def test_a_field_named_after_a_policy_method_is_refused(name):
    """The field would hide the method, so the call would silently lose its policy."""
    with (
        pytest.warns(UserWarning, match="shadows an attribute"),
        pytest.raises(TypeError, match=f"fields named after its policy methods: \\['{name}'\\]"),
    ):
        type("_ShadowingCall", (SidecarCall[_Reply],), {"__annotations__": {name: "float"}, name: 1.0})


@pytest.mark.parametrize("call_type", [_PlainCall, _PolicyCall, _UnionCall])
def test_the_policy_is_not_part_of_the_call(call_type):
    """The call is what crosses the process boundary, so only its payload fields do."""
    assert set(call_type.model_fields) == {"type"}
    assert call_type().model_dump() == {"type": call_type.model_fields["type"].default}


def test_the_reply_adapter_is_built_once_per_call_class():
    assert _PlainCall().reply_adapter is _PlainCall().reply_adapter
    assert _PlainCall.reply_adapter.validate_python({"value": 1}) == _Reply(value=1)


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(_Reply(value=1), id="first-member"),
        pytest.param(_OtherReply(name="x"), id="second-member"),
    ],
)
def test_a_union_reply_is_validated_and_dumped_as_either_member(reply):
    adapter = _UnionCall.reply_adapter

    dumped = adapter.dump_python(reply, mode="json")

    assert dumped == reply.model_dump(mode="json")
    assert adapter.validate_python(dumped) == reply


def test_a_union_reply_that_fits_no_member_is_invalid():
    with pytest.raises(ValidationError):
        _UnionCall.reply_adapter.validate_python({"type": "Reply", "value": "one"})


def test_the_error_of_a_call_that_the_sidecar_stopped():
    assert call_timed_out_error("LoadXCom", 0.1) == "LoadXCom did not finish within its timeout of 0.1s"


def test_the_error_of_a_call_that_made_the_supervisor_kill_the_sidecar():
    assert call_stuck_error("LoadXCom", 5.0, 3.0) == "LoadXCom ran 5.0s past its timeout of 3.0s"


@pytest.mark.parametrize(
    "error",
    [
        call_timed_out_error("LoadXCom", 60.0),
        call_timed_out_error("_TimedCall", 0.1),
        call_stuck_error("LoadXCom", 5.0, 60.0),
    ],
)
def test_a_timeout_failure_is_known_by_its_error(error):
    assert is_timeout_failure(error)


@pytest.mark.parametrize(
    "error",
    [
        CUT_SHORT_ERROR,
        "The Python sidecar was stopped",
        "ValueError: LoadXCom did not finish within its timeout of 0.1s",
        "AirflowTaskTimeout: upload timed out",
        "LoadXCom did not finish within its timeout of 0.1s, then crashed",
        "",
    ],
)
def test_any_other_failure_is_not_a_timeout_failure(error):
    assert not is_timeout_failure(error)
