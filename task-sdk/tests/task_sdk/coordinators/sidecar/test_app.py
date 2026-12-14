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

from typing import Literal

import pytest
from pydantic import BaseModel

from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


class _Reply(BaseModel):
    value: int


class _FirstCall(SidecarCall[_Reply]):
    type: Literal["FirstCall"] = "FirstCall"


class _SecondCall(SidecarCall[_Reply]):
    type: Literal["SecondCall"] = "SecondCall"


class _UntypedCall(SidecarCall[_Reply]):
    pass


class _CopiedTypeCall(SidecarCall[_Reply]):
    type: Literal["FirstCall"] = "FirstCall"


def _first(call, ctx):
    return _Reply(value=1)


def _second(call, ctx):
    return _Reply(value=2)


def _build_router(**handlers) -> SidecarRouter:
    router = SidecarRouter()
    for call_type, handler in handlers.values():
        router.handles(call_type)(handler)
    return router


class TestSidecarRouter:
    def test_registers_each_handler_and_returns_it_unchanged(self):
        router = SidecarRouter()

        registered = router.handles(_FirstCall)(_first)

        assert registered is _first
        assert dict(router.handlers) == {_FirstCall: _first}

    def test_refuses_a_second_handler_for_a_call(self):
        router = _build_router(first=(_FirstCall, _first))

        with pytest.raises(ValueError, match="_FirstCall already has a Python sidecar handler"):
            router.handles(_FirstCall)(_second)

        assert dict(router.handlers) == {_FirstCall: _first}


class TestSidecarApp:
    def test_takes_the_calls_of_every_router(self):
        app = SidecarApp.build(
            _build_router(first=(_FirstCall, _first)), _build_router(second=(_SecondCall, _second))
        )

        assert dict(app.handlers) == {_FirstCall: _first, _SecondCall: _second}
        assert app.call_types == (_FirstCall, _SecondCall)

    def test_refuses_a_call_that_two_routers_take(self):
        with pytest.raises(ValueError, match="Two Python sidecar jobs take _FirstCall"):
            SidecarApp.build(
                _build_router(first=(_FirstCall, _first)), _build_router(other=(_FirstCall, _second))
            )

    @pytest.mark.parametrize(
        ("second", "error", "match"),
        [
            pytest.param(_UntypedCall, TypeError, "_UntypedCall must have a field such as", id="no-type"),
            pytest.param(
                _CopiedTypeCall,
                ValueError,
                "_FirstCall and _CopiedTypeCall share the type 'FirstCall'",
                id="shared",
            ),
        ],
    )
    def test_refuses_a_call_the_sidecar_cannot_tell_apart(self, second, error, match):
        with pytest.raises(error, match=match):
            SidecarApp.build(_build_router(first=(_FirstCall, _first), second=(second, _second)))

    def test_is_not_changed_by_a_later_registration(self):
        router = _build_router(first=(_FirstCall, _first))
        app = SidecarApp.build(router)

        router.handles(_SecondCall)(_second)

        assert app.call_types == (_FirstCall,)

    def test_refuses_a_call_it_does_not_take(self):
        app = SidecarApp.build(_build_router(first=(_FirstCall, _first)))

        app.check_call_type(_FirstCall())
        with pytest.raises(ValueError, match="The Python sidecar takes no _SecondCall"):
            app.check_call_type(_SecondCall())
