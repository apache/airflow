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

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.providers.anthropic.exceptions import (
    AnthropicAgentSessionError,
    AnthropicAgentSessionTimeout,
    AnthropicBatchTimeout,
    AnthropicError,
    AnthropicSessionBudgetExceeded,
    AnthropicTriggerEventError,
)
from airflow.providers.anthropic.hooks.anthropic import (
    DEFAULT_MODEL,
    MAX_CONSECUTIVE_POLL_FAILURES,
    AnthropicHook,
    BatchStatus,
    SessionPollResult,
    SessionStatus,
    _create_session_error,
    _is_permanent_poll_error,
    build_budget,
    evaluate_session_state,
    validate_execute_complete_event,
)

pytest.importorskip("anthropic")

from anthropic import APIStatusError, AsyncAnthropic, BadRequestError, WorkloadIdentityCredentials
from anthropic.resources.beta import AsyncBeta
from anthropic.resources.beta.sessions import AsyncSessions
from anthropic.resources.beta.sessions.events import AsyncEvents
from anthropic.resources.messages import AsyncMessages
from anthropic.resources.messages.batches import AsyncBatches
from anthropic.types import BetaMonetaryAmount
from anthropic.types.beta import BetaManagedAgentsServerToolUsage, BetaManagedAgentsSessionUsage
from anthropic.types.beta.beta_managed_agents_cache_creation_usage import (
    BetaManagedAgentsCacheCreationUsage,
)

HOOK_PATH = "airflow.providers.anthropic.hooks.anthropic"
# One id for both the mocked session object and the id passed to the hook, so an assertion
# on a message that interpolates the session id cannot pass against the wrong one.
SESSION_ID = "sess_1"


def _conn(password="sk-ant-test", host=None, extra=None):
    # No ``aextra_dejson``, as before Airflow 3.3.2.
    conn = mock.MagicMock(spec=["password", "host", "extra_dejson"])
    conn.password = password
    conn.host = host
    conn.extra_dejson = extra or {}
    return conn


def _make_hook(extra=None):
    """Build a hook with the cached connection + client pre-injected (no real lookup)."""
    hook = AnthropicHook()
    hook.__dict__["_connection"] = _conn(extra=extra)
    hook.__dict__["platform"] = (extra or {}).get("platform", "anthropic").lower()
    client = mock.MagicMock()
    hook.__dict__["conn"] = client
    return hook, client


class TestBatchStatus:
    @pytest.mark.parametrize(
        ("status", "expected"),
        [("in_progress", True), ("canceling", True), ("ended", False)],
    )
    def test_is_in_progress(self, status, expected):
        assert BatchStatus.is_in_progress(status) is expected


class TestSessionStatus:
    @pytest.mark.parametrize(
        ("status", "expected"),
        [("running", False), ("rescheduling", False), ("idle", True), ("terminated", True)],
    )
    def test_is_terminal(self, status, expected):
        assert SessionStatus.is_terminal(status) is expected


class TestValidateTriggerEvent:
    @pytest.mark.parametrize(
        ("event", "match"),
        [
            pytest.param(None, "event is None", id="none"),
            pytest.param({}, "Unexpected trigger event status None", id="missing-status"),
            pytest.param(
                {"status": "ended", "batch_id": "b"}, "Unexpected trigger event status", id="unknown-status"
            ),
        ],
    )
    def test_invalid_event_raises(self, event, match):
        with pytest.raises(AnthropicTriggerEventError, match=match):
            validate_execute_complete_event(event)

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param({"status": "success", "batch_id": "b"}, id="success"),
            pytest.param({"status": "error", "batch_id": "b", "message": "boom"}, id="error"),
            pytest.param({"status": "timeout", "batch_id": "b", "message": "slow"}, id="timeout"),
        ],
    )
    def test_valid_event_is_returned(self, event):
        assert validate_execute_complete_event(event) is event


def _session(status, outcome_results=None):
    s = mock.MagicMock()
    s.status = status
    s.id = SESSION_ID
    s.outcome_evaluations = [mock.MagicMock(result=r) for r in (outcome_results or [])]
    return s


def _idle_event(reason, event_id="evt_idle"):
    return mock.MagicMock(type="session.status_idle", id=event_id, stop_reason=mock.MagicMock(type=reason))


class TestEvaluateSessionState:
    def test_terminated_is_done_with_error(self):
        done, err, check = evaluate_session_state(_session("terminated"), expect_outcome=False)
        assert done is True
        assert err is not None
        assert "terminated" in err
        assert check is False

    @pytest.mark.parametrize("status", ["running", "rescheduling"])
    def test_non_idle_not_done(self, status):
        assert evaluate_session_state(_session(status), expect_outcome=False) == (False, None, False)

    def test_message_idle_needs_event_check(self):
        # message run: the session object can't say why it's idle -> defer to the event log
        assert evaluate_session_state(_session("idle"), expect_outcome=False) == (False, None, True)

    def test_outcome_idle_without_verdict_not_done(self):
        # just-created idle: no verdict yet -> keep waiting (fixes the start race)
        assert evaluate_session_state(_session("idle"), expect_outcome=True) == (False, None, False)

    def test_outcome_satisfied_is_done_success(self):
        assert evaluate_session_state(_session("idle", ["satisfied"]), expect_outcome=True) == (
            True,
            None,
            False,
        )

    @pytest.mark.parametrize("result", ["failed", "max_iterations_reached", "interrupted"])
    def test_outcome_failure_is_done_with_error(self, result):
        done, err, check = evaluate_session_state(_session("idle", [result]), expect_outcome=True)
        assert done is True
        assert err is not None
        assert result in err


async def _aiter(items):
    for item in items:
        yield item


class _SessionHarness:
    """
    One hook plus mocked client, driving either the sync or the async path.

    The scenario tests below run against both paths with identical expectations, which is
    how the twins are kept in step.
    """

    def __init__(self, is_async: bool):
        self.is_async = is_async
        self.hook, self.client = _make_hook()
        if is_async:
            # ``async with`` must hand back the same client, and closing must be observable.
            # ``beta``, ``sessions`` and ``events`` are cached properties, which autospec does not
            # follow, so each level is specced on its own resource class.
            self.client = mock.create_autospec(AsyncAnthropic, instance=True)
            self.client.__aenter__.return_value = self.client
            self.client.beta = mock.create_autospec(AsyncBeta, instance=True)
            self.client.beta.sessions = mock.create_autospec(AsyncSessions, instance=True)
            self.client.beta.sessions.events = mock.create_autospec(AsyncEvents, instance=True)
            self.hook.get_async_conn = mock.create_autospec(
                self.hook.get_async_conn, return_value=self.client
            )

    def set_session(self, session):
        self.client.beta.sessions.retrieve.return_value = session

    def set_events(self, events):
        if self.is_async:
            self.client.beta.sessions.events.list.side_effect = lambda *a, **kw: _aiter(events)
        else:
            self.client.beta.sessions.events.list.return_value = events

    async def poll(self, **kwargs):
        if self.is_async:
            return await self.hook.apoll_session_completion(SESSION_ID, **kwargs)
        return self.hook.poll_session_completion(SESSION_ID, **kwargs)

    async def archive(self, **kwargs):
        if self.is_async:
            return await self.hook.aarchive_session("sess_1", **kwargs)
        return self.hook.archive_session("sess_1", **kwargs)

    def assert_left_open(self):
        if self.is_async:
            self.client.__aexit__.assert_not_awaited()
            self.hook.get_async_conn.assert_not_awaited()

    def assert_closed(self):
        if self.is_async:
            self.client.__aexit__.assert_awaited_once()


@pytest.fixture(params=[False, True], ids=["sync", "async"])
def harness(request):
    return _SessionHarness(is_async=request.param)


@pytest.mark.asyncio
class TestPollSessionCompletion:
    async def test_terminated_is_error(self, harness):
        harness.set_session(_session("terminated"))
        poll_result = await harness.poll()
        assert poll_result.done is True
        assert poll_result.error_message is not None
        assert poll_result.stop_reason is None
        harness.assert_closed()

    async def test_message_end_turn_success(self, harness):
        harness.set_session(_session("idle"))
        harness.set_events([_idle_event("end_turn")])
        assert await harness.poll(kickoff_event_id="evt_kick") == SessionPollResult(
            done=True, error_message=None, stop_reason="end_turn"
        )
        harness.assert_closed()

    @pytest.mark.parametrize("reason", ["requires_action", "retries_exhausted"])
    async def test_message_blocked_is_error(self, harness, reason):
        harness.set_session(_session("idle"))
        harness.set_events([_idle_event(reason)])
        poll_result = await harness.poll(kickoff_event_id="evt_kick")
        assert poll_result == SessionPollResult(done=True, error_message=mock.ANY, stop_reason=reason)
        assert reason in poll_result.error_message

    async def test_message_no_response_yet_not_done(self, harness):
        # newest event is our kickoff (agent hasn't responded) -> keep waiting (start race)
        harness.set_session(_session("idle"))
        # Stub event: the SDK's event models are a discriminated union, so there is no single
        # class to spec against -- only ``type`` and ``id`` are read by the code under test.
        kickoff = mock.MagicMock(type="user.message", id="evt_kick")  # noqa: spec
        harness.set_events([kickoff])
        assert await harness.poll(kickoff_event_id="evt_kick") == SessionPollResult(
            done=False, error_message=None, stop_reason=None
        )

    async def test_outcome_satisfied_skips_event_check(self, harness):
        harness.set_session(_session("idle", ["satisfied"]))
        assert await harness.poll(expect_outcome=True) == SessionPollResult(
            done=True, error_message=None, stop_reason=None
        )
        harness.client.beta.sessions.events.list.assert_not_called()

    async def test_budget_reached_names_both_causes(self, harness):
        # A budget stop must not be reported as "configure an autonomous agent": that advice
        # is wrong, and the no-list-price cause is invisible without being named.
        harness.set_session(_session("idle"))
        harness.set_events([_idle_event("budget_reached")])
        poll_result = await harness.poll(kickoff_event_id="evt_kick")
        assert poll_result == SessionPollResult(
            done=True, error_message=mock.ANY, stop_reason="budget_reached"
        )
        for named_cause in ("budget", "no list price"):
            assert named_cause in poll_result.error_message
        # The inverse matters just as much: the generic advice must not appear here.
        assert "autonomous agent" not in poll_result.error_message

    async def test_event_walk_gives_up_after_the_scan_limit(self, harness):
        # An idle event beyond the 100th event is not looked for, so one poll stays bounded.
        harness.set_session(_session("idle"))
        filler = [SimpleNamespace(type="agent.message", id=f"evt_{i}") for i in range(100)]
        harness.set_events([*filler, _idle_event("end_turn")])
        assert await harness.poll(kickoff_event_id="evt_kick") == SessionPollResult(
            done=False, error_message=None, stop_reason=None
        )

    async def test_event_walk_finds_an_idle_event_at_the_scan_limit(self, harness):
        # The 100th event is the last one examined, so an idle event there is still found.
        harness.set_session(_session("idle"))
        filler = [SimpleNamespace(type="agent.message", id=f"evt_{i}") for i in range(99)]
        harness.set_events([*filler, _idle_event("end_turn")])
        assert await harness.poll(kickoff_event_id="evt_kick") == SessionPollResult(
            done=True, error_message=None, stop_reason="end_turn"
        )

    async def test_supplied_client_is_used_and_left_open(self):
        harness = _SessionHarness(is_async=True)
        harness.set_session(_session("terminated"))
        poll_result = await harness.poll(client=harness.client)
        assert poll_result.done is True
        harness.client.beta.sessions.retrieve.assert_called_once_with(SESSION_ID)
        harness.assert_left_open()

    @pytest.mark.parametrize("supplied", [False, True], ids=["owned", "supplied"])
    @mock.patch.object(
        AnthropicHook,
        "get_connection",
        new=staticmethod(
            mock.create_autospec(AnthropicHook.get_connection, side_effect=AssertionError("sync lookup"))
        ),
    )
    @mock.patch(f"{HOOK_PATH}.get_async_connection", autospec=True)
    async def test_connection_is_loaded_asynchronously(self, mock_get_async_connection, supplied):
        # An uncached connection must go through get_async_connection: the sync lookup would
        # block the triggerer's event loop when ``platform`` is read.
        harness = _SessionHarness(is_async=True)
        del harness.hook.__dict__["_connection"]
        del harness.hook.__dict__["platform"]
        harness.set_session(_session("terminated"))
        mock_get_async_connection.return_value = _conn()
        await harness.poll(**({"client": harness.client} if supplied else {}))
        mock_get_async_connection.assert_awaited_once_with(harness.hook.conn_id, hook=harness.hook)

    @pytest.mark.parametrize("supplied", [False, True], ids=["owned", "supplied"])
    async def test_unsupported_platform_is_rejected_before_any_client_is_built(self, supplied):
        harness = _SessionHarness(is_async=True)
        harness.hook.__dict__["platform"] = "bedrock"
        with pytest.raises(AnthropicError, match="Managed Agents"):
            await harness.poll(**({"client": harness.client} if supplied else {}))
        harness.client.beta.sessions.retrieve.assert_not_awaited()
        harness.hook.get_async_conn.assert_not_awaited()


class TestBuildBudget:
    @pytest.mark.parametrize(
        ("amount", "expected_minor_units"),
        [
            pytest.param(25, "2500", id="int-dollars"),
            pytest.param(25.0, "2500", id="float-dollars"),
            pytest.param("25.00", "2500", id="str-dollars"),
            pytest.param(Decimal("25.00"), "2500", id="decimal-dollars"),
            pytest.param(0.07, "7", id="float-cents-no-binary-artifact"),
            pytest.param("0.01", "1", id="one-cent"),
            pytest.param(1234.56, "123456", id="mixed"),
        ],
    )
    def test_scalar_is_usd_dollars(self, amount, expected_minor_units):
        assert build_budget(amount) == {
            "type": "limit",
            "max_list_cost": {"amount": expected_minor_units, "currency": "USD"},
        }

    def test_mapping_passes_through_unchanged(self):
        # The escape hatch for a payload shape the provider has not caught up with. Uses a
        # currently-valid payload: the API accepts only type "limit" and currency "USD".
        raw = {"type": "limit", "max_list_cost": {"amount": "500", "currency": "USD"}}
        assert build_budget(raw) == raw

    def test_mapping_is_deep_copied_not_aliased(self):
        # A shallow copy would leave max_list_cost aliased to the caller's dict, so editing
        # the returned payload would reach back into a templated operator field.
        raw = {"type": "limit", "max_list_cost": {"amount": "500", "currency": "USD"}}
        built = build_budget(raw)
        built["type"] = "mutated"
        built["max_list_cost"]["amount"] = "999999"
        assert raw == {"type": "limit", "max_list_cost": {"amount": "500", "currency": "USD"}}

    @pytest.mark.parametrize(
        ("amount", "match"),
        [
            pytest.param(0, "positive", id="zero"),
            pytest.param(-5, "positive", id="negative"),
            pytest.param("abc", "not a decimal", id="not-a-number"),
            pytest.param(True, "not a decimal", id="bool-is-not-an-amount"),
            pytest.param("0.001", "finer than a cent", id="sub-cent"),
            pytest.param(float("inf"), "positive", id="infinity"),
        ],
    )
    def test_rejects_bad_amounts(self, amount, match):
        with pytest.raises(ValueError, match=match):
            build_budget(amount)


class _StubResponse:
    """The only response attributes ``APIStatusError`` reads, so no HTTP library is needed."""

    status_code = 400
    headers: dict[str, str] = {}
    request = None


class _ServerErrorResponse(_StubResponse):
    status_code = 500


def _make_server_error() -> APIStatusError:
    return APIStatusError("upstream failure", response=_ServerErrorResponse(), body=None)  # type: ignore[arg-type]


def _make_bad_request(message="cannot be archived while its status is running") -> BadRequestError:
    """A real SDK BadRequestError -- archive_session only interrupts on this, not on any error."""
    return BadRequestError(message, response=_StubResponse(), body=None)  # type: ignore[arg-type]


@pytest.mark.asyncio
class TestArchiveSession:
    async def test_archives_directly_when_the_session_is_stoppable(self, harness):
        await harness.archive()
        harness.client.beta.sessions.archive.assert_called_once_with("sess_1")
        harness.client.beta.sessions.events.send.assert_not_called()
        harness.assert_closed()

    async def test_supplied_client_is_used_and_left_open(self):
        harness = _SessionHarness(is_async=True)
        await harness.archive(client=harness.client)
        harness.client.beta.sessions.archive.assert_called_once_with("sess_1")
        harness.assert_left_open()

    @pytest.mark.parametrize("supplied", [False, True], ids=["owned", "supplied"])
    async def test_unsupported_platform_is_rejected(self, supplied):
        harness = _SessionHarness(is_async=True)
        harness.hook.__dict__["platform"] = "bedrock"
        with pytest.raises(AnthropicError, match="Managed Agents"):
            await harness.archive(**({"client": harness.client} if supplied else {}))
        harness.client.beta.sessions.archive.assert_not_awaited()
        harness.hook.get_async_conn.assert_not_awaited()

    @mock.patch(f"{HOOK_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(f"{HOOK_PATH}.time.sleep", autospec=True)
    async def test_interrupts_and_retries_when_the_session_is_running(
        self, mock_time_sleep, mock_async_sleep, harness
    ):
        # A running session is refused by both archive and delete, so without the interrupt
        # it keeps accruing billable runtime with no way to release it.
        archived = object()
        harness.client.beta.sessions.archive.side_effect = [_make_bad_request(), archived]
        assert await harness.archive() is archived
        harness.client.beta.sessions.events.send.assert_called_once_with(
            "sess_1", events=[{"type": "user.interrupt"}]
        )
        assert harness.client.beta.sessions.archive.call_count == 2
        harness.assert_closed()

    @mock.patch(f"{HOOK_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(f"{HOOK_PATH}.time.sleep", autospec=True)
    async def test_gives_up_after_the_retry_budget(self, mock_time_sleep, mock_async_sleep, harness):
        harness.client.beta.sessions.archive.side_effect = _make_bad_request()
        with pytest.raises(BadRequestError):
            await harness.archive()
        # one initial attempt plus the bounded retry loop
        assert harness.client.beta.sessions.archive.call_count == 7
        harness.assert_closed()

    @mock.patch(f"{HOOK_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(f"{HOOK_PATH}.time.sleep", autospec=True)
    async def test_waits_with_the_sleep_that_matches_the_path(
        self, mock_time_sleep, mock_async_sleep, harness
    ):
        # The async path must not block the event loop with time.sleep, and the sync path
        # must not have an event loop to await on.
        harness.client.beta.sessions.archive.side_effect = [
            _make_bad_request(),
            _make_bad_request(),
            object(),
        ]
        await harness.archive(wait_seconds=3)
        used, unused = (
            (mock_async_sleep, mock_time_sleep) if harness.is_async else (mock_time_sleep, mock_async_sleep)
        )
        assert used.call_args_list == [mock.call(3)]
        unused.assert_not_called()

    @pytest.mark.parametrize("error", [RuntimeError("boom"), _make_server_error()], ids=["runtime", "5xx"])
    async def test_other_errors_are_reraised_without_an_interrupt(self, harness, error):
        # A transient failure must not send user.interrupt to a session that was working fine.
        harness.client.beta.sessions.archive.side_effect = error
        with pytest.raises(type(error)):
            await harness.archive()
        harness.client.beta.sessions.events.send.assert_not_called()
        harness.assert_closed()


class TestUpdateSession:
    def test_only_passes_supplied_keys(self):
        # The API distinguishes omitted (preserve) from None (clear), so an unmentioned
        # field must not be sent at all.
        hook, client = _make_hook()
        hook.update_session("sess_1", title="renamed")
        client.beta.sessions.update.assert_called_once_with("sess_1", title="renamed")

    def test_explicit_none_budget_clears(self):
        hook, client = _make_hook()
        hook.update_session("sess_1", budget=None)
        client.beta.sessions.update.assert_called_once_with("sess_1", budget=None)

    def test_normalizes_a_dollar_amount(self):
        hook, client = _make_hook()
        hook.update_session("sess_1", budget=25)
        client.beta.sessions.update.assert_called_once_with(
            "sess_1", budget={"type": "limit", "max_list_cost": {"amount": "2500", "currency": "USD"}}
        )

    @pytest.mark.parametrize("platform", ["bedrock", "vertex", "foundry"])
    def test_unavailable_on_non_first_party(self, platform):
        hook, _ = _make_hook(extra={"platform": platform})
        with pytest.raises(AnthropicError, match="Managed Agents is not available"):
            hook.update_session("sess_1", title="x")


class TestCreateSessionBudget:
    def test_normalizes_a_dollar_amount(self):
        hook, client = _make_hook()
        hook.create_session(agent="ag", environment_id="env", budget="25.00")
        assert client.beta.sessions.create.call_args.kwargs["budget"] == {
            "type": "limit",
            "max_list_cost": {"amount": "2500", "currency": "USD"},
        }

    def test_no_budget_key_when_not_requested(self):
        hook, client = _make_hook()
        hook.create_session(agent="ag", environment_id="env")
        assert "budget" not in client.beta.sessions.create.call_args.kwargs

    def test_drops_a_none_budget(self):
        # SessionCreateParams.budget is not Optional, so "budget": null is rejected -- but
        # budget=None is the idiom update_session teaches for clearing a ceiling.
        hook, client = _make_hook()
        hook.create_session(agent="ag", environment_id="env", budget=None)
        assert "budget" not in client.beta.sessions.create.call_args.kwargs


class TestGetSessionUsage:
    """
    Built on the real SDK usage models rather than mocks.

    Constructing the real model is not on its own a check on field names: it sets
    ``extra="allow"``, so a misspelling is accepted as an extra field rather than rejected.
    ``test_usage_fields_exist_on_the_sdk_model`` is what pins the names to the declared
    schema. Only the session wrapper is a stand-in, since ``get_session_usage`` reads
    nothing from it but ``.usage``.
    """

    def test_usage_fields_exist_on_the_sdk_model(self):
        # The reported breakdown must be fields the SDK actually declares. active_seconds
        # lived on session.stats rather than session.usage as recently as 0.117.0, and the
        # floor is an open-ended >= on a beta API -- if a field moves again, summarize_usage
        # would return it as None (or raise, swallowed into a warning) with no other signal.
        assert set(BetaManagedAgentsSessionUsage.model_fields) >= {
            "input_tokens",
            "output_tokens",
            "cache_read_input_tokens",
            "cache_creation",
            "server_tool_use",
            "active_seconds",
            "list_cost",
        }

    @staticmethod
    def _create_session(list_cost, cache_creation=None, server_tool_use=None):
        usage = BetaManagedAgentsSessionUsage(
            input_tokens=827,
            output_tokens=17065,
            cache_read_input_tokens=0,
            active_seconds=91.2,
            list_cost=list_cost,
            cache_creation=cache_creation,
            server_tool_use=server_tool_use,
        )
        return SimpleNamespace(usage=usage)

    def test_flattens_to_json_safe_scalars(self):
        hook, client = _make_hook()
        client.beta.sessions.retrieve.return_value = self._create_session(
            BetaMonetaryAmount(amount="44", currency="USD")
        )
        assert hook.get_session_usage(SESSION_ID) == {
            "input_tokens": 827,
            "output_tokens": 17065,
            "cache_read_input_tokens": 0,
            "cache_creation": None,
            "server_tool_use": None,
            "active_seconds": 91.2,
            "list_cost": {"amount": "44", "currency": "USD"},
        }

    def test_reports_every_billable_dimension(self):
        # list_cost is None exactly when a caller must price the run from usage, so the
        # expensive side (cache writes, server tool calls) cannot be missing.
        hook, client = _make_hook()
        client.beta.sessions.retrieve.return_value = self._create_session(
            None,
            cache_creation=BetaManagedAgentsCacheCreationUsage(
                ephemeral_5m_input_tokens=120, ephemeral_1h_input_tokens=340
            ),
            server_tool_use=BetaManagedAgentsServerToolUsage(web_search_requests=3, web_fetch_requests=5),
        )
        assert hook.get_session_usage(SESSION_ID) == {
            "input_tokens": 827,
            "output_tokens": 17065,
            "cache_read_input_tokens": 0,
            "cache_creation": {
                "ephemeral_5m_input_tokens": 120,
                "ephemeral_1h_input_tokens": 340,
            },
            "server_tool_use": {"web_search_requests": 3, "web_fetch_requests": 5},
            "active_seconds": 91.2,
            "list_cost": None,
        }

    def test_amount_stays_a_minor_unit_string(self):
        # Never floated: a cost figure must not pick up binary rounding.
        hook, client = _make_hook()
        client.beta.sessions.retrieve.return_value = self._create_session(
            BetaMonetaryAmount(amount="44", currency="USD")
        )
        assert hook.get_session_usage(SESSION_ID)["list_cost"]["amount"] == "44"

    def test_absent_list_cost_is_none(self):
        # Happens when usage includes a model with no list price.
        hook, client = _make_hook()
        client.beta.sessions.retrieve.return_value = self._create_session(None)
        assert hook.get_session_usage(SESSION_ID)["list_cost"] is None


class TestCreateSessionError:
    def test_budget_reached_maps_to_budget_exception(self):
        err = _create_session_error("over budget", "budget_reached")
        assert isinstance(err, AnthropicSessionBudgetExceeded)
        assert str(err) == "over budget"

    @pytest.mark.parametrize("stop_reason", [None, "requires_action", "retries_exhausted", "end_turn"])
    def test_other_reasons_map_to_generic_session_error(self, stop_reason):
        err = _create_session_error("boom", stop_reason)
        assert isinstance(err, AnthropicAgentSessionError)
        assert not isinstance(err, AnthropicSessionBudgetExceeded)

    def test_budget_exception_is_catchable_as_session_error(self):
        # Existing `except AnthropicAgentSessionError` handlers must keep catching it.
        assert isinstance(_create_session_error("over budget", "budget_reached"), AnthropicAgentSessionError)


class TestDefaultModel:
    def test_defaults_to_constant(self):
        hook, _ = _make_hook()
        assert hook.default_model == DEFAULT_MODEL

    def test_from_connection_extra(self):
        hook, _ = _make_hook(extra={"model": "claude-sonnet-4-6"})
        assert hook.default_model == "claude-sonnet-4-6"

    def test_create_message_uses_connection_model(self):
        hook, client = _make_hook(extra={"model": "claude-sonnet-4-6"})
        hook.create_message([{"role": "user", "content": "hi"}])
        assert client.messages.create.call_args.kwargs["model"] == "claude-sonnet-4-6"

    def test_explicit_model_overrides_connection(self):
        hook, client = _make_hook(extra={"model": "claude-sonnet-4-6"})
        hook.create_message([{"role": "user", "content": "hi"}], model="claude-haiku-4-5")
        assert client.messages.create.call_args.kwargs["model"] == "claude-haiku-4-5"

    def test_create_agent_uses_connection_model(self):
        hook, client = _make_hook(extra={"model": "claude-sonnet-4-6"})
        hook.create_agent(name="a")
        assert client.beta.agents.create.call_args.kwargs["model"] == "claude-sonnet-4-6"

    @pytest.mark.parametrize(
        "model",
        [None, "my-anthropic.model"],  # bare default id and a substring that is not a real prefix
    )
    def test_bedrock_rejects_invalid_model_id(self, model):
        extra = {"platform": "bedrock", **({"model": model} if model else {})}
        hook, client = _make_hook(extra=extra)
        with pytest.raises(AnthropicError, match="not a valid Amazon Bedrock model id"):
            hook.create_message([{"role": "user", "content": "hi"}])
        client.messages.create.assert_not_called()

    @pytest.mark.parametrize(
        ("platform", "model", "expected"),
        [
            (
                "bedrock",
                "anthropic.claude-sonnet-4-5-20250929-v1:0",
                "anthropic.claude-sonnet-4-5-20250929-v1:0",
            ),
            ("bedrock", "global.anthropic.claude-opus-4-6-v1", "global.anthropic.claude-opus-4-6-v1"),
            (
                "bedrock",
                "us.anthropic.claude-sonnet-4-5-20250929-v1:0",
                "us.anthropic.claude-sonnet-4-5-20250929-v1:0",
            ),
            ("vertex", None, DEFAULT_MODEL),  # non-Bedrock platforms skip the guard
        ],
    )
    def test_accepts_valid_model_id(self, platform, model, expected):
        extra = {"platform": platform, **({"model": model} if model else {})}
        hook, client = _make_hook(extra=extra)
        hook.create_message([{"role": "user", "content": "hi"}])
        assert client.messages.create.call_args.kwargs["model"] == expected


class TestManagedAgentsHook:
    def _hook_with_client(self, extra=None):
        hook = AnthropicHook()
        hook.__dict__["_connection"] = _conn(extra=extra)
        hook.__dict__["platform"] = (extra or {}).get("platform", "anthropic").lower()
        client = mock.MagicMock()
        hook.__dict__["conn"] = client
        return hook, client

    def test_create_agent(self):
        hook, client = self._hook_with_client()
        hook.create_agent(name="ag1", system="be brief")
        client.beta.agents.create.assert_called_once_with(name="ag1", model=DEFAULT_MODEL, system="be brief")

    def test_archive_session(self):
        hook, client = self._hook_with_client()
        hook.archive_session("sess_1")
        client.beta.sessions.archive.assert_called_once_with("sess_1")

    def test_create_session(self):
        hook, client = self._hook_with_client()
        hook.create_session(agent="ag", environment_id="env")
        client.beta.sessions.create.assert_called_once_with(agent="ag", environment_id="env")

    def test_create_environment_defaults_cloud(self):
        hook, client = self._hook_with_client()
        hook.create_environment(name="env1")
        client.beta.environments.create.assert_called_once_with(
            name="env1", config={"type": "cloud", "networking": {"type": "unrestricted"}}
        )

    def test_send_event_wraps_in_events_list(self):
        hook, client = self._hook_with_client()
        event = {"type": "user.message", "content": [{"type": "text", "text": "hi"}]}
        hook.send_event("sess_1", event)
        client.beta.sessions.events.send.assert_called_once_with("sess_1", events=[event])

    def test_get_session(self):
        hook, client = self._hook_with_client()
        hook.get_session("sess_1")
        client.beta.sessions.retrieve.assert_called_once_with("sess_1")

    @pytest.mark.parametrize("platform", ["bedrock", "vertex", "foundry"])
    def test_managed_agents_unavailable_on_non_first_party(self, platform):
        hook, _ = self._hook_with_client(extra={"platform": platform})
        with pytest.raises(AnthropicError, match="Managed Agents is not available"):
            hook.create_session(agent="ag", environment_id="env")


class TestWaitForSession:
    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "poll_session_completion")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_returns_when_done(self, mock_get_connection, mock_poll, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_poll.side_effect = [
            SessionPollResult(done=False, error_message=None, stop_reason=None),
            SessionPollResult(done=True, error_message=None, stop_reason="end_turn"),
        ]
        AnthropicHook().wait_for_session("sess_1", poll_interval=0.01)
        assert mock_poll.call_count == 2

    @mock.patch(f"{HOOK_PATH}.time.monotonic")
    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "poll_session_completion")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_raises_on_timeout(self, mock_get_connection, mock_poll, mock_sleep, mock_monotonic):
        mock_get_connection.return_value = _conn()
        mock_poll.return_value = SessionPollResult(done=False, error_message=None, stop_reason=None)
        mock_monotonic.side_effect = [0, 100]
        with pytest.raises(AnthropicAgentSessionTimeout, match="did not reach a terminal status"):
            AnthropicHook().wait_for_session("sess_1", poll_interval=0.01, timeout=10)

    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "poll_session_completion")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_failure_raises(self, mock_get_connection, mock_poll, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_poll.return_value = SessionPollResult(
            done=True, error_message="Outcome not satisfied for session sess_1: failed.", stop_reason=None
        )
        with pytest.raises(AnthropicAgentSessionError, match="not satisfied"):
            AnthropicHook().wait_for_session("sess_1", expect_outcome=True, poll_interval=0.01)

    @mock.patch(f"{HOOK_PATH}.time.sleep", autospec=True)
    @mock.patch.object(AnthropicHook, "poll_session_completion", autospec=True)
    @mock.patch.object(AnthropicHook, "get_connection", autospec=True)
    def test_budget_stop_raises_budget_exception(self, mock_get_connection, mock_poll, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_poll.return_value = SessionPollResult(
            done=True,
            error_message="Session sess_1 stopped against its budget.",
            stop_reason="budget_reached",
        )
        with pytest.raises(AnthropicSessionBudgetExceeded, match="budget"):
            AnthropicHook().wait_for_session("sess_1", poll_interval=0.01)


class TestAnthropicHookGetConn:
    @mock.patch(f"{HOOK_PATH}.Anthropic")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_first_party_uses_password_and_host(self, mock_get_connection, mock_anthropic):
        mock_get_connection.return_value = _conn(password="sk-ant", host="https://gw.example")
        client = AnthropicHook().get_conn()
        mock_anthropic.assert_called_once_with(api_key="sk-ant", base_url="https://gw.example")
        assert client is mock_anthropic.return_value

    @mock.patch(f"{HOOK_PATH}.Anthropic")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_client_kwargs_override_api_key_and_base_url(self, mock_get_connection, mock_anthropic):
        mock_get_connection.return_value = _conn(
            password="from-password",
            extra={"anthropic_client_kwargs": {"api_key": "from-extra", "max_retries": 5}},
        )
        AnthropicHook().get_conn()
        mock_anthropic.assert_called_once_with(api_key="from-extra", base_url=None, max_retries=5)

    @mock.patch(f"{HOOK_PATH}.AnthropicBedrock")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_bedrock_platform(self, mock_get_connection, mock_bedrock):
        mock_get_connection.return_value = _conn(extra={"platform": "bedrock", "aws_region": "us-east-1"})
        client = AnthropicHook().get_conn()
        mock_bedrock.assert_called_once_with(aws_region="us-east-1")
        assert client is mock_bedrock.return_value

    @mock.patch(f"{HOOK_PATH}.AnthropicVertex")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_vertex_platform(self, mock_get_connection, mock_vertex):
        mock_get_connection.return_value = _conn(
            extra={"platform": "vertex", "project_id": "p1", "region": "us-central1"}
        )
        AnthropicHook().get_conn()
        mock_vertex.assert_called_once_with(project_id="p1", region="us-central1")

    @mock.patch(f"{HOOK_PATH}.AnthropicAWS", autospec=True)
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_aws_platform(self, mock_get_connection, mock_aws):
        mock_get_connection.return_value = _conn(extra={"platform": "aws", "aws_region": "us-east-1"})
        AnthropicHook().get_conn()
        mock_aws.assert_called_once_with(aws_region="us-east-1")

    @mock.patch(f"{HOOK_PATH}.AnthropicAWS", autospec=True)
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_aws_platform_without_region(self, mock_get_connection, mock_aws):
        # No aws_region configured -> pass None so the SDK can still resolve one from the
        # environment or the AWS profile; it only fails when nothing supplies a region.
        mock_get_connection.return_value = _conn(extra={"platform": "aws"})
        AnthropicHook().get_conn()
        mock_aws.assert_called_once_with(aws_region=None)

    @pytest.mark.parametrize(
        ("platform", "client_name"),
        [("bedrock", "AnthropicBedrock"), ("aws", "AnthropicAWS")],
    )
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_unresolvable_aws_region_points_at_the_connection(
        self, mock_get_connection, platform, client_name
    ):
        mock_get_connection.return_value = _conn(extra={"platform": platform})
        sdk_error = ValueError("No AWS region was provided.")
        with mock.patch(f"{HOOK_PATH}.{client_name}", side_effect=sdk_error):
            with pytest.raises(AnthropicError) as exc_info:
                AnthropicHook().get_conn()
        message = str(exc_info.value)
        assert f"No AWS region configured for the {platform!r} platform" in message
        assert "'aws_region'" in message
        assert "'anthropic_default'" in message
        assert exc_info.value.__cause__ is sdk_error

    @mock.patch.object(AnthropicHook, "get_connection")
    def test_sdk_value_error_is_not_masked_when_a_region_is_configured(self, mock_get_connection):
        mock_get_connection.return_value = _conn(extra={"platform": "bedrock", "aws_region": "us-east-1"})
        with mock.patch(f"{HOOK_PATH}.AnthropicBedrock", side_effect=ValueError("bad profile")):
            with pytest.raises(ValueError, match="bad profile"):
                AnthropicHook().get_conn()

    @mock.patch(f"{HOOK_PATH}.AnthropicFoundry")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_foundry_platform(self, mock_get_connection, mock_foundry):
        mock_get_connection.return_value = _conn(
            password="azkey", extra={"platform": "foundry", "resource": "r1"}
        )
        AnthropicHook().get_conn()
        mock_foundry.assert_called_once_with(api_key="azkey", resource="r1")

    @mock.patch.object(AnthropicHook, "get_connection")
    def test_unknown_platform_raises(self, mock_get_connection):
        mock_get_connection.return_value = _conn(extra={"platform": "bogus"})
        with pytest.raises(AnthropicError, match="Unknown Anthropic platform"):
            AnthropicHook().get_conn()

    @mock.patch(f"{HOOK_PATH}.Anthropic")
    @mock.patch(f"{HOOK_PATH}.IdentityTokenFile")
    @mock.patch(f"{HOOK_PATH}.WorkloadIdentityCredentials")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_workload_identity_federation_explicit(
        self, mock_get_connection, mock_wic, mock_itf, mock_anthropic
    ):
        mock_get_connection.return_value = _conn(
            password=None,
            extra={
                "workload_identity": {
                    "identity_token_file": "/var/run/secrets/anthropic.com/token",
                    "federation_rule_id": "fdrl_x",
                    "organization_id": "org_x",
                    "service_account_id": "svac_x",
                    "workspace_id": "wrkspc_x",
                }
            },
        )
        AnthropicHook().get_conn()
        mock_itf.assert_called_once_with("/var/run/secrets/anthropic.com/token")
        mock_wic.assert_called_once_with(
            identity_token_provider=mock_itf.return_value,
            federation_rule_id="fdrl_x",
            organization_id="org_x",
            service_account_id="svac_x",
            workspace_id="wrkspc_x",
        )
        mock_anthropic.assert_called_once_with(credentials=mock_wic.return_value, base_url=None)

    @pytest.mark.parametrize("service_account_id", [None, ""])
    @mock.patch(f"{HOOK_PATH}.Anthropic")
    @mock.patch(f"{HOOK_PATH}.IdentityTokenFile")
    @mock.patch(f"{HOOK_PATH}.WorkloadIdentityCredentials")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_workload_identity_federation_service_account_is_optional(
        self, mock_get_connection, mock_wic, mock_itf, mock_anthropic, service_account_id
    ):
        workload_identity = {
            "identity_token_file": "/var/run/secrets/anthropic.com/token",
            "federation_rule_id": "fdrl_x",
            "organization_id": "org_x",
        }
        if service_account_id is not None:
            workload_identity["service_account_id"] = service_account_id
        mock_get_connection.return_value = _conn(
            password=None,
            extra={"workload_identity": workload_identity},
        )

        AnthropicHook().get_conn()

        mock_wic.assert_called_once_with(
            identity_token_provider=mock_itf.return_value,
            federation_rule_id="fdrl_x",
            organization_id="org_x",
        )
        mock_anthropic.assert_called_once_with(credentials=mock_wic.return_value, base_url=None)

    @pytest.mark.parametrize(
        ("missing_field", "missing_value"),
        [
            pytest.param(field, value, id=f"{field}-{'absent' if value is None else 'empty'}")
            for field in (
                "identity_token_file",
                "federation_rule_id",
                "organization_id",
            )
            for value in (None, "")
        ],
    )
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_workload_identity_federation_requires_fields(
        self, mock_get_connection, missing_field, missing_value
    ):
        workload_identity = {
            "identity_token_file": "/var/run/secrets/anthropic.com/token",
            "federation_rule_id": "fdrl_x",
            "organization_id": "org_x",
            "service_account_id": "svac_x",
        }
        if missing_value is None:
            workload_identity.pop(missing_field)
        else:
            workload_identity[missing_field] = missing_value
        mock_get_connection.return_value = _conn(
            password=None,
            extra={"workload_identity": workload_identity},
        )

        with pytest.raises(AnthropicError, match=missing_field):
            AnthropicHook().get_conn()

    @mock.patch(f"{HOOK_PATH}.Anthropic")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_no_key_lets_sdk_resolve_credentials(self, mock_get_connection, mock_anthropic):
        # No static key and no explicit WIF config: construct without api_key so the SDK
        # resolves env-driven Workload Identity Federation / profile credentials.
        mock_get_connection.return_value = _conn(password=None)
        AnthropicHook().get_conn()
        mock_anthropic.assert_called_once_with(base_url=None)


WIF_EXTRA = {
    "workload_identity": {
        "identity_token_file": "/var/run/secrets/anthropic.com/token",
        "federation_rule_id": "fdrl_x",
        "organization_id": "org_x",
        "service_account_id": "svac_x",
    }
}


class _LoopGuardedConnection:
    """A connection whose ``extra_dejson`` fails on an event loop, like the supervisor call it makes."""

    password = "sk-ant"
    host = None
    extra = {"model": "claude-from-conn"}

    @property
    def extra_dejson(self):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return self.extra
        raise AssertionError("extra_dejson read on the event loop")


class _LoopGuardedConnectionWithAsyncExtra(_LoopGuardedConnection):
    async def aextra_dejson(self):
        return self.extra


@pytest.mark.asyncio
@mock.patch.object(AnthropicHook, "get_connection", autospec=True)
@mock.patch(f"{HOOK_PATH}.get_async_connection", autospec=True)
class TestAnthropicHookGetAsyncConn:
    @pytest.mark.parametrize(
        ("password", "host", "extra", "async_name", "sync_name", "expected_kwargs"),
        [
            pytest.param(
                "sk-ant",
                "https://gw.example",
                {},
                "AsyncAnthropic",
                "Anthropic",
                {"api_key": "sk-ant", "base_url": "https://gw.example"},
                id="anthropic",
            ),
            pytest.param(
                "from-password",
                None,
                {"anthropic_client_kwargs": {"api_key": "from-extra", "max_retries": 5}},
                "AsyncAnthropic",
                "Anthropic",
                {"api_key": "from-extra", "base_url": None, "max_retries": 5},
                id="anthropic-client-kwargs",
            ),
            pytest.param(
                None,
                None,
                {},
                "AsyncAnthropic",
                "Anthropic",
                {"base_url": None},
                id="anthropic-sdk-resolves-credentials",
            ),
            pytest.param(
                None,
                None,
                {"platform": "bedrock", "aws_region": "us-east-1"},
                "AsyncAnthropicBedrock",
                "AnthropicBedrock",
                {"aws_region": "us-east-1"},
                id="bedrock",
            ),
            pytest.param(
                None,
                None,
                {"platform": "vertex", "project_id": "p1", "region": "us-central1"},
                "AsyncAnthropicVertex",
                "AnthropicVertex",
                {"project_id": "p1", "region": "us-central1"},
                id="vertex",
            ),
            pytest.param(
                None,
                None,
                {"platform": "AWS", "aws_region": "us-east-1"},
                "AsyncAnthropicAWS",
                "AnthropicAWS",
                {"aws_region": "us-east-1"},
                id="aws",
            ),
            pytest.param(
                "azkey",
                None,
                {"platform": "foundry", "resource": "r1"},
                "AsyncAnthropicFoundry",
                "AnthropicFoundry",
                {"api_key": "azkey", "resource": "r1"},
                id="foundry",
            ),
        ],
    )
    async def test_builds_the_async_client_for_each_platform(
        self,
        mock_get_async_connection,
        mock_get_connection,
        password,
        host,
        extra,
        async_name,
        sync_name,
        expected_kwargs,
    ):
        mock_get_async_connection.return_value = _conn(password=password, host=host, extra=extra)

        with (
            mock.patch(f"{HOOK_PATH}.{async_name}", autospec=True) as mock_async_client,
            mock.patch(f"{HOOK_PATH}.{sync_name}", autospec=True) as mock_sync_client,
        ):
            client = await AnthropicHook().get_async_conn()

        mock_async_client.assert_called_once_with(**expected_kwargs)
        assert client is mock_async_client.return_value
        mock_sync_client.assert_not_called()
        mock_get_connection.assert_not_called()

    async def test_looks_up_the_connection_once_and_asynchronously(
        self, mock_get_async_connection, mock_get_connection
    ):
        mock_get_async_connection.return_value = _conn(extra={"model": "claude-from-conn"})
        hook = AnthropicHook(conn_id="my_anthropic")

        with mock.patch(f"{HOOK_PATH}.AsyncAnthropic", autospec=True):
            await hook.get_async_conn()
            await hook.get_async_conn()

        # Through the hook, so a subclass's own connection lookup is honoured.
        mock_get_async_connection.assert_awaited_once_with("my_anthropic", hook=hook)
        # Later reads, such as the model default, use the same connection.
        assert hook.default_model == "claude-from-conn"
        mock_get_connection.assert_not_called()

    @pytest.mark.parametrize("cached", [False, True], ids=["uncached", "cached-connection"])
    @pytest.mark.parametrize("supplied", [False, True], ids=["owned", "supplied"])
    @pytest.mark.parametrize(
        "connection_class", [_LoopGuardedConnection, _LoopGuardedConnectionWithAsyncExtra]
    )
    @mock.patch(f"{HOOK_PATH}.AsyncAnthropic", autospec=True)
    async def test_extra_is_not_read_on_the_event_loop(
        self,
        mock_async_client,
        mock_get_async_connection,
        mock_get_connection,
        connection_class,
        supplied,
        cached,
    ):
        mock_get_async_connection.return_value = connection_class()
        hook = AnthropicHook()
        if cached:
            hook.__dict__["_connection"] = connection_class()

        if supplied:
            await hook.aget_batch("batch_1", client=_build_async_batches_client())
        else:
            await hook.get_async_conn()

        assert hook.default_model == "claude-from-conn"

    async def test_async_client_accepts_the_workload_identity_credential(
        self, mock_get_async_connection, mock_get_connection
    ):
        # Unmocked SDK classes: the async client takes the same synchronous WIF credential
        # the sync client does (the SDK runs its token exchange in a worker thread). Building
        # the client reads no token file and exchanges nothing, so no file or network is needed.
        mock_get_async_connection.return_value = _conn(password=None, extra=WIF_EXTRA)

        client = await AnthropicHook().get_async_conn()

        try:
            assert isinstance(client, AsyncAnthropic)
            assert isinstance(client.credentials, WorkloadIdentityCredentials)
        finally:
            await client.close()


class TestAnthropicHookFeatures:
    def _hook_with_client(self, extra=None):
        hook = AnthropicHook()
        # Pre-populate the cached_property values so no real connection lookup or
        # client construction happens.
        hook.__dict__["_connection"] = _conn(extra=extra)
        hook.__dict__["platform"] = (extra or {}).get("platform", "anthropic").lower()
        client = mock.MagicMock()
        hook.__dict__["conn"] = client
        return hook, client

    def test_create_message_passes_params(self):
        hook, client = self._hook_with_client()
        hook.create_message([{"role": "user", "content": "hi"}], system="be brief")
        client.messages.create.assert_called_once_with(
            model=DEFAULT_MODEL,
            max_tokens=1024,
            messages=[{"role": "user", "content": "hi"}],
            system="be brief",
        )

    def test_count_tokens_returns_input_tokens(self):
        hook, client = self._hook_with_client()
        client.messages.count_tokens.return_value.input_tokens = 42
        assert hook.count_tokens([{"role": "user", "content": "hi"}]) == 42

    def test_create_batch_passes_requests(self):
        hook, client = self._hook_with_client()
        reqs = [{"custom_id": "a", "params": {"model": DEFAULT_MODEL, "max_tokens": 1, "messages": []}}]
        hook.create_batch(reqs)
        client.messages.batches.create.assert_called_once_with(requests=reqs)

    def test_create_batch_defaults_missing_model_from_conn(self):
        hook, client = self._hook_with_client(extra={"model": "claude-sonnet-4-6"})
        hook.create_batch([{"custom_id": "a", "params": {"max_tokens": 1, "messages": []}}])
        sent = client.messages.batches.create.call_args.kwargs["requests"]
        assert sent[0]["params"]["model"] == "claude-sonnet-4-6"

    def test_create_batch_preserves_explicit_request_model(self):
        hook, client = self._hook_with_client(extra={"model": "claude-sonnet-4-6"})
        hook.create_batch(
            [{"custom_id": "a", "params": {"model": "claude-haiku-4-5", "max_tokens": 1, "messages": []}}]
        )
        sent = client.messages.batches.create.call_args.kwargs["requests"]
        assert sent[0]["params"]["model"] == "claude-haiku-4-5"

    def test_create_batch_model_arg_overrides_conn_default(self):
        hook, client = self._hook_with_client(extra={"model": "claude-sonnet-4-6"})
        hook.create_batch(
            [{"custom_id": "a", "params": {"max_tokens": 1, "messages": []}}], model="claude-opus-4-8"
        )
        sent = client.messages.batches.create.call_args.kwargs["requests"]
        assert sent[0]["params"]["model"] == "claude-opus-4-8"

    def test_create_batch_does_not_mutate_caller_requests(self):
        hook, _ = self._hook_with_client(extra={"model": "claude-sonnet-4-6"})
        original = [{"custom_id": "a", "params": {"max_tokens": 1, "messages": []}}]
        hook.create_batch(original)
        assert "model" not in original[0]["params"]

    def test_get_and_cancel_batch(self):
        hook, client = self._hook_with_client()
        hook.get_batch("batch_1")
        client.messages.batches.retrieve.assert_called_once_with("batch_1")
        hook.cancel_batch("batch_1")
        client.messages.batches.cancel.assert_called_once_with("batch_1")

    def test_stream_batch_results_is_generator(self):
        hook, client = self._hook_with_client()
        client.messages.batches.results.return_value = iter([1, 2, 3])
        assert list(hook.stream_batch_results("batch_1")) == [1, 2, 3]

    @pytest.mark.parametrize("platform", ["bedrock", "vertex", "foundry"])
    def test_batch_features_unavailable_on_non_first_party(self, platform):
        hook, _ = self._hook_with_client(extra={"platform": platform})
        with pytest.raises(AnthropicError, match="not available on the"):
            hook.create_batch([])
        with pytest.raises(AnthropicError, match="not available on the"):
            hook.count_tokens([{"role": "user", "content": "x"}])


def _build_async_batches_client():
    """Build an autospec'd async client as an async context manager that returns itself."""
    client = mock.create_autospec(AsyncAnthropic, instance=True)
    client.__aenter__.return_value = client
    client.messages = mock.create_autospec(AsyncMessages, instance=True)
    client.messages.batches = mock.create_autospec(AsyncBatches, instance=True)
    return client


class TestAnthropicHookAsyncBatches:
    def _build_hook_with_async_client(self, extra=None):
        hook = AnthropicHook()
        hook.__dict__["_connection"] = _conn(extra=extra)
        hook.__dict__["platform"] = (extra or {}).get("platform", "anthropic").lower()
        return hook, _build_async_batches_client()

    @pytest.mark.asyncio
    async def test_aget_batch_retrieves_and_closes_client(self):
        hook, client = self._build_hook_with_async_client()
        with mock.patch.object(
            AnthropicHook, "get_async_conn", autospec=True, return_value=client
        ) as mock_get_async_conn:
            result = await hook.aget_batch("batch_1")

        mock_get_async_conn.assert_awaited_once_with(hook)
        client.messages.batches.retrieve.assert_awaited_once_with("batch_1")
        client.messages.batches.cancel.assert_not_called()
        assert result is client.messages.batches.retrieve.return_value
        client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_acancel_batch_cancels_and_closes_client(self):
        hook, client = self._build_hook_with_async_client()
        with mock.patch.object(
            AnthropicHook, "get_async_conn", autospec=True, return_value=client
        ) as mock_get_async_conn:
            result = await hook.acancel_batch("batch_1")

        mock_get_async_conn.assert_awaited_once_with(hook)
        client.messages.batches.cancel.assert_awaited_once_with("batch_1")
        client.messages.batches.retrieve.assert_not_called()
        assert result is client.messages.batches.cancel.return_value
        client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aget_batch", "acancel_batch"])
    async def test_client_is_closed_when_the_call_fails(self, method):
        hook, client = self._build_hook_with_async_client()
        client.messages.batches.retrieve.side_effect = RuntimeError("boom")
        client.messages.batches.cancel.side_effect = RuntimeError("boom")
        with mock.patch.object(AnthropicHook, "get_async_conn", autospec=True, return_value=client):
            with pytest.raises(RuntimeError, match="boom"):
                await getattr(hook, method)("batch_1")

        client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aget_batch", "acancel_batch"])
    @pytest.mark.parametrize("platform", ["bedrock", "vertex", "foundry"])
    async def test_unavailable_on_non_first_party_before_building_a_client(self, method, platform):
        hook, _ = self._build_hook_with_async_client(extra={"platform": platform})
        with mock.patch.object(AnthropicHook, "get_async_conn", autospec=True) as mock_get_async_conn:
            with pytest.raises(AnthropicError, match="not available on the"):
                await getattr(hook, method)("batch_1")

        mock_get_async_conn.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aget_batch", "acancel_batch"])
    async def test_supplied_client_is_used_and_not_closed(self, method):
        hook, client = self._build_hook_with_async_client()
        with mock.patch.object(AnthropicHook, "get_async_conn", autospec=True) as mock_get_async_conn:
            await getattr(hook, method)("batch_1", client=client)

        mock_get_async_conn.assert_not_called()
        client.__aexit__.assert_not_called()
        called = (
            client.messages.batches.retrieve if method == "aget_batch" else client.messages.batches.cancel
        )
        called.assert_awaited_once_with("batch_1")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aget_batch", "acancel_batch"])
    @pytest.mark.parametrize("platform", ["bedrock", "vertex", "foundry"])
    async def test_supplied_client_is_rejected_on_non_first_party(self, method, platform):
        hook, client = self._build_hook_with_async_client(extra={"platform": platform})
        with pytest.raises(AnthropicError, match="not available on the"):
            await getattr(hook, method)("batch_1", client=client)

    @pytest.mark.asyncio
    async def test_loads_an_uncached_connection_asynchronously(self):
        hook = AnthropicHook()
        client = _build_async_batches_client()
        with (
            mock.patch(f"{HOOK_PATH}.get_async_connection", autospec=True) as mock_get_async_connection,
            mock.patch.object(
                hook, "get_connection", autospec=True, side_effect=AssertionError("sync lookup")
            ) as mock_get_connection,
            mock.patch.object(AnthropicHook, "get_async_conn", autospec=True, return_value=client),
        ):
            mock_get_async_connection.return_value = _conn()
            await hook.aget_batch("batch_1")

        mock_get_async_connection.assert_awaited_once_with(hook.conn_id, hook=hook)
        mock_get_connection.assert_not_called()

    @pytest.mark.asyncio
    async def test_rejected_platform_with_uncached_connection_raises_before_building_a_client(self):
        hook = AnthropicHook()
        with (
            mock.patch(f"{HOOK_PATH}.get_async_connection", autospec=True) as mock_get_async_connection,
            mock.patch.object(
                hook, "get_connection", autospec=True, side_effect=AssertionError("sync lookup")
            ) as mock_get_connection,
            mock.patch.object(AnthropicHook, "get_async_conn", autospec=True) as mock_get_async_conn,
        ):
            mock_get_async_connection.return_value = _conn(extra={"platform": "bedrock"})
            with pytest.raises(AnthropicError, match="not available on the"):
                await hook.aget_batch("batch_1")

        mock_get_async_connection.assert_awaited_once_with(hook.conn_id, hook=hook)
        mock_get_connection.assert_not_called()
        mock_get_async_conn.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aget_batch", "acancel_batch"])
    async def test_supplied_client_with_uncached_connection_loads_it_asynchronously(self, method):
        hook = AnthropicHook()
        _, client = self._build_hook_with_async_client()
        with (
            mock.patch(f"{HOOK_PATH}.get_async_connection", autospec=True) as mock_get_async_connection,
            mock.patch.object(
                hook, "get_connection", autospec=True, side_effect=AssertionError("sync lookup")
            ) as mock_get_connection,
        ):
            mock_get_async_connection.return_value = _conn()
            await getattr(hook, method)("batch_1", client=client)

        mock_get_async_connection.assert_awaited_once_with(hook.conn_id, hook=hook)
        mock_get_connection.assert_not_called()


def _api_status_error(status_code: int, headers: dict[str, str] | None = None) -> APIStatusError:
    # ``APIStatusError`` reads only these response attributes, so no HTTP library is needed.
    response = SimpleNamespace(status_code=status_code, headers=headers or {}, request=None)
    return APIStatusError(f"HTTP {status_code}", response=response, body=None)  # type: ignore[arg-type]


class TestIsPermanentPollError:
    @pytest.mark.parametrize(
        ("error", "permanent"),
        [
            pytest.param(_api_status_error(400), True, id="400"),
            pytest.param(_api_status_error(401), True, id="401"),
            pytest.param(_api_status_error(403), True, id="403"),
            pytest.param(_api_status_error(404), True, id="404"),
            pytest.param(_api_status_error(408), False, id="408-request-timeout"),
            pytest.param(_api_status_error(409), False, id="409-lock-timeout"),
            pytest.param(_api_status_error(429), False, id="429-rate-limit"),
            pytest.param(_api_status_error(500), False, id="500"),
            pytest.param(_api_status_error(529), False, id="529-overloaded"),
            pytest.param(
                _api_status_error(400, {"x-should-retry": "true"}), False, id="header-overrides-400"
            ),
            pytest.param(
                _api_status_error(503, {"x-should-retry": "false"}), True, id="header-overrides-503"
            ),
            pytest.param(RuntimeError("connection reset"), False, id="no-http-status"),
        ],
    )
    def test_matches_the_sdk_retry_rule(self, error, permanent):
        assert _is_permanent_poll_error(error) is permanent


class TestWaitForBatch:
    def _batch(self, status):
        batch = mock.MagicMock()
        batch.processing_status = status
        return batch

    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "get_batch")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_returns_when_ended(self, mock_get_connection, mock_get_batch, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_get_batch.side_effect = [self._batch("in_progress"), self._batch("ended")]
        AnthropicHook().wait_for_batch("batch_1", wait_seconds=0.01)
        assert mock_get_batch.call_count == 2

    @mock.patch(f"{HOOK_PATH}.time.monotonic")
    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "get_batch")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_raises_on_timeout(self, mock_get_connection, mock_get_batch, mock_sleep, mock_monotonic):
        mock_get_connection.return_value = _conn()
        mock_get_batch.return_value = self._batch("in_progress")
        mock_monotonic.side_effect = [0, 100]  # start=0, elapsed=100 > timeout
        with pytest.raises(AnthropicBatchTimeout, match="did not reach a terminal status"):
            AnthropicHook().wait_for_batch("batch_1", wait_seconds=0.01, timeout=10)

    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "get_batch")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_tolerates_transient_poll_error(self, mock_get_connection, mock_get_batch, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_get_batch.side_effect = [RuntimeError("blip"), self._batch("ended")]
        AnthropicHook().wait_for_batch("batch_1", wait_seconds=0.01)
        assert mock_get_batch.call_count == 2

    @mock.patch(f"{HOOK_PATH}.time.sleep")
    @mock.patch.object(AnthropicHook, "get_batch")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_gives_up_after_consecutive_poll_failures(self, mock_get_connection, mock_get_batch, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_get_batch.side_effect = RuntimeError("persistent")
        with pytest.raises(RuntimeError, match="persistent"):
            AnthropicHook().wait_for_batch("batch_1", wait_seconds=0.01)
        assert mock_get_batch.call_count == MAX_CONSECUTIVE_POLL_FAILURES

    @mock.patch(f"{HOOK_PATH}.time.sleep", autospec=True)
    @mock.patch.object(AnthropicHook, "get_batch", autospec=True)
    @mock.patch.object(AnthropicHook, "get_connection", autospec=True)
    def test_raises_permanent_api_error_without_retry(self, mock_get_connection, mock_get_batch, mock_sleep):
        mock_get_connection.return_value = _conn()
        mock_get_batch.side_effect = _api_status_error(404)
        with pytest.raises(APIStatusError, match="HTTP 404"):
            AnthropicHook().wait_for_batch("batch_1", wait_seconds=0.01)
        assert mock_get_batch.call_count == 1
        mock_sleep.assert_not_called()


class TestTestConnection:
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_first_party_calls_models_list(self, mock_get_connection):
        mock_get_connection.return_value = _conn()
        hook = AnthropicHook()
        client = mock.MagicMock()
        hook.__dict__["conn"] = client
        ok, msg = hook.test_connection()
        assert ok is True
        client.models.list.assert_called_once()

    @mock.patch.object(AnthropicHook, "get_conn")
    @mock.patch.object(AnthropicHook, "get_connection")
    def test_non_first_party_skips_live_check(self, mock_get_connection, mock_get_conn):
        mock_get_connection.return_value = _conn(extra={"platform": "bedrock", "aws_region": "us-east-1"})
        ok, msg = AnthropicHook().test_connection()
        assert ok is True
        assert "no live check" in msg
        mock_get_conn.assert_called_once()
