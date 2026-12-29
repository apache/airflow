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

from typing import Any

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_2_PLUS

if not AIRFLOW_V_3_1_PLUS:
    pytest.skip("Human in the loop public API compatible with Airflow >= 3.1.0", allow_module_level=True)

import asyncio
import logging
from datetime import datetime, timedelta
from unittest import mock

from uuid6 import uuid7

from airflow._shared.timezones.timezone import utc, utcnow
from airflow.api_fastapi.execution_api.datamodels.hitl import HITLDetailResponse, HITLUser
from airflow.providers.standard.triggers.hitl import (
    HITLTrigger,
    HITLTriggerEventFailurePayload,
    HITLTriggerEventSuccessPayload,
)
from airflow.triggers.base import TriggerEvent

TI_ID = uuid7()


@pytest.fixture
def default_trigger_args() -> dict[str, Any]:
    return {
        "ti_id": TI_ID,
        "options": ["1", "2", "3", "4", "5"],
        "params": {
            "input": {
                "value": 1,
                "schema": {},
                "description": None,
                "source": "task",
            },
        },
        "multiple": False,
    }


class TestHITLTrigger:
    def test_serialization(self, default_trigger_args):
        trigger = HITLTrigger(
            defaults=["1"],
            timeout_datetime=None,
            poke_interval=50.0,
            **default_trigger_args,
        )
        classpath, kwargs = trigger.serialize()

        expected_params_in_trigger_kwargs: dict[str, dict[str, Any]]
        if AIRFLOW_V_3_2_PLUS:
            expected_params_in_trigger_kwargs = {
                "input": {"value": 1, "description": None, "schema": {}, "source": "task"}
            }
        else:
            expected_params_in_trigger_kwargs = {"input": {"value": 1, "description": None, "schema": {}}}

        assert classpath == "airflow.providers.standard.triggers.hitl.HITLTrigger"
        assert kwargs == {
            "ti_id": TI_ID,
            "options": ["1", "2", "3", "4", "5"],
            "params": expected_params_in_trigger_kwargs,
            "defaults": ["1"],
            "multiple": False,
            "timeout_datetime": None,
            "poke_interval": 50.0,
        }

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.execution_time.hitl.update_hitl_detail_response", autospec=True)
    async def test_run_failed_due_to_timeout(self, mock_update, mock_supervisor_comms, default_trigger_args):
        trigger = HITLTrigger(
            timeout_datetime=utcnow() + timedelta(seconds=0.1),
            poke_interval=5,
            **default_trigger_args,
        )
        mock_supervisor_comms.send.return_value = HITLDetailResponse(
            response_received=False,
            responded_by_user=None,
            responded_at=None,
            chosen_options=None,
            params_input={},
        )

        gen = trigger.run()
        await asyncio.sleep(0.3)
        trigger_task = asyncio.create_task(gen.__anext__())
        event = await trigger_task
        assert event == TriggerEvent(
            HITLTriggerEventFailurePayload(
                error="The timeout has passed, and the response has not yet been received.",
                error_type="timeout",
            )
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch.object(HITLTrigger, "log", spec=logging.Logger)
    @mock.patch("airflow.sdk.execution_time.hitl.update_hitl_detail_response", autospec=True)
    async def test_run_fallback_to_default_due_to_timeout(
        self, mock_update, mock_log, mock_supervisor_comms, default_trigger_args
    ):
        trigger = HITLTrigger(
            defaults=["1"],
            timeout_datetime=utcnow() + timedelta(seconds=0.1),
            poke_interval=5,
            **default_trigger_args,
        )
        mock_supervisor_comms.send.return_value = HITLDetailResponse(
            response_received=False,
            responded_by_user=None,
            responded_at=None,
            chosen_options=None,
            params_input={},
        )

        gen = trigger.run()
        await asyncio.sleep(0.3)
        trigger_task = asyncio.create_task(gen.__anext__())
        event = await trigger_task

        assert event == TriggerEvent(
            HITLTriggerEventSuccessPayload(
                chosen_options=["1"],
                params_input={"input": 1},
                responded_by_user=None,
                responded_at=mock.ANY,
                timedout=True,
            )
        )

        assert mock_log.info.call_args == mock.call(
            "[HITL] timeout reached before receiving response, fallback to default %s", ["1"]
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch.object(HITLTrigger, "log", spec=logging.Logger)
    @mock.patch("airflow.sdk.execution_time.hitl.update_hitl_detail_response", autospec=True)
    async def test_run_should_check_response_in_timeout_handler(
        self, mock_update, mock_log, mock_supervisor_comms, default_trigger_args
    ):
        # action time only slightly before timeout
        action_datetime = utcnow() + timedelta(seconds=0.1)
        timeout_datetime = utcnow() + timedelta(seconds=0.1)

        trigger = HITLTrigger(
            defaults=["1"],
            timeout_datetime=timeout_datetime,
            poke_interval=5,
            **default_trigger_args,
        )
        mock_supervisor_comms.send.return_value = HITLDetailResponse(
            response_received=True,
            responded_by_user=HITLUser(id="1", name="test"),
            responded_at=action_datetime,
            chosen_options=["2"],
            params_input={},
        )

        gen = trigger.run()
        await asyncio.sleep(0.3)
        trigger_task = asyncio.create_task(gen.__anext__())
        event = await trigger_task

        assert event == TriggerEvent(
            HITLTriggerEventSuccessPayload(
                chosen_options=["2"],
                params_input={},
                responded_at=mock.ANY,
                responded_by_user={"id": "1", "name": "test"},
                timedout=False,
            )
        )

        assert mock_log.info.call_args == mock.call(
            "[HITL] responded_by=%s (id=%s) options=%s at %s (timeout fallback skipped)",
            "test",
            "1",
            ["2"],
            action_datetime,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch.object(HITLTrigger, "log", spec=logging.Logger)
    @mock.patch("airflow.providers.standard.triggers.hitl.update_hitl_detail_response", autospec=True)
    async def test_run_replayed_after_timeout_fallback_has_no_responder(
        self, mock_update, mock_log, mock_supervisor_comms, default_trigger_args
    ):
        fallback_datetime = utcnow()
        trigger = HITLTrigger(
            defaults=["1"],
            timeout_datetime=utcnow() + timedelta(seconds=0.1),
            poke_interval=5,
            **default_trigger_args,
        )
        mock_supervisor_comms.send.return_value = HITLDetailResponse(
            response_received=True,
            responded_by_user=None,
            responded_at=fallback_datetime,
            chosen_options=["1"],
            params_input={},
        )

        gen = trigger.run()
        await asyncio.sleep(0.3)
        event = await asyncio.create_task(gen.__anext__())

        assert event == TriggerEvent(
            HITLTriggerEventSuccessPayload(
                chosen_options=["1"],
                params_input={},
                responded_at=fallback_datetime,
                responded_by_user=None,
                timedout=True,
            )
        )
        mock_update.assert_not_called()
        assert mock_log.info.call_args == mock.call(
            "[HITL] resuming with the timeout default %s recorded at %s "
            "(applied by an earlier run of this trigger)",
            ["1"],
            fallback_datetime,
        )

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @mock.patch.object(HITLTrigger, "log", spec=logging.Logger)
    @mock.patch("airflow.sdk.execution_time.hitl.update_hitl_detail_response", autospec=True)
    async def test_run(
        self, mock_update, mock_log, mock_supervisor_comms, time_machine, default_trigger_args
    ):
        time_machine.move_to(datetime(2025, 7, 29, 2, 0, 0))

        trigger = HITLTrigger(
            defaults=["1"],
            timeout_datetime=None,
            poke_interval=5,
            **default_trigger_args,
        )
        mock_supervisor_comms.send.return_value = HITLDetailResponse(
            response_received=True,
            responded_by_user=HITLUser(id="test", name="test"),
            responded_at=utcnow(),
            chosen_options=["3"],
            params_input={"input": 50},
        )

        gen = trigger.run()
        await asyncio.sleep(0.3)
        trigger_task = asyncio.create_task(gen.__anext__())
        event = await trigger_task
        assert event == TriggerEvent(
            HITLTriggerEventSuccessPayload(
                chosen_options=["3"],
                params_input={"input": 50},
                responded_at=mock.ANY,
                responded_by_user={"id": "test", "name": "test"},
                timedout=False,
            )
        )

        assert mock_log.info.call_args == mock.call(
            "[HITL] responded_by=%s (id=%s) options=%s at %s",
            "test",
            "test",
            ["3"],
            datetime(2025, 7, 29, 2, 0, 0, tzinfo=utc),
        )
