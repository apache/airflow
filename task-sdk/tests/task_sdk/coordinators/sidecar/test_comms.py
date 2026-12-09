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

from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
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

    @property
    def timeout(self) -> float | None:
        return 3.0

    @property
    def fallback(self) -> _Reply | None:
        return _Reply(value=-1)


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

    assert call.timeout is None
    assert call.fallback is None
    assert call.error_code is ErrorType.GENERIC_ERROR
    assert call.error_type is SidecarCallError


def test_a_call_sets_its_policy():
    call = _PolicyCall()

    assert call.timeout == 3.0
    assert call.fallback == _Reply(value=-1)
    assert call.error_code is ErrorType.API_SERVER_ERROR


@pytest.mark.parametrize("call_type", [_PlainCall, _PolicyCall, _UnionCall])
def test_the_policy_is_not_part_of_the_call(call_type):
    """The call is what crosses the process boundary, so only its payload fields do."""
    assert set(call_type.model_fields) == {"type"}
    assert call_type().model_dump() == {"type": call_type.model_fields["type"].default}


def test_the_reply_adapter_is_built_once_per_reply_type():
    assert _PlainCall.get_reply_adapter() is _PlainCall().get_reply_adapter()
    assert _PlainCall.get_reply_adapter() is _PolicyCall.get_reply_adapter()
    assert _UnionCall.get_reply_adapter() is not _PlainCall.get_reply_adapter()


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(_Reply(value=1), id="first-member"),
        pytest.param(_OtherReply(name="x"), id="second-member"),
    ],
)
def test_a_union_reply_is_validated_and_dumped_as_either_member(reply):
    adapter = _UnionCall.get_reply_adapter()

    dumped = adapter.dump_python(reply, mode="json")

    assert dumped == reply.model_dump(mode="json")
    assert adapter.validate_python(dumped) == reply


def test_a_union_reply_that_fits_no_member_is_invalid():
    with pytest.raises(ValidationError):
        _UnionCall.get_reply_adapter().validate_python({"type": "Reply", "value": "one"})
