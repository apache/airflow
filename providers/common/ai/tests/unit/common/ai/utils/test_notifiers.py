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
import threading
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
from jinja2 import StrictUndefined, TemplateError

from airflow.providers.common.ai.utils import notifiers as notifiers_module
from airflow.providers.common.ai.utils.notifiers import (
    RenderedNotifier,
    check_notifier_templates,
    normalize_notifiers,
    render_notifiers,
    send_notifications,
)
from airflow.providers.common.compat.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

from unit.common.ai.notifiers import CallbackNotifier, RecordingNotifier


def _render(notifiers, *, context: Any = None, **task_attributes: Any) -> list[RenderedNotifier]:
    """Render as an operator with ``task_attributes`` does when the context's ``task`` is another object."""
    # A task's context always has its Dag, and Airflow before 3.1 reads it without a default.
    stale_context: Any = {"dag": DAG("d"), "task": SimpleNamespace(), **(context or {})}
    return render_notifiers(notifiers, stale_context, task=SimpleNamespace(**task_attributes))


class _TextBlock:
    """An object with its own ``template_fields``, which the templater renders in place."""

    template_fields = ("text",)

    def __init__(self, text: str):
        self.text = text


class TestNormalizeNotifiers:
    def test_bytes_are_refused_by_name(self):
        with pytest.raises(TypeError, match="hitl_notifiers must be a BaseNotifier or an iterable"):
            normalize_notifiers(b"slack", param="hitl_notifiers")

    def test_another_tasks_output_is_refused_by_name(self):
        """An ``XComArg`` looks iterable and refuses to be iterated."""
        with DAG("d"):
            upstream = EmptyOperator(task_id="upstream")

        with pytest.raises(TypeError, match="hitl_notifiers must be a BaseNotifier or an iterable"):
            normalize_notifiers(upstream.output, param="hitl_notifiers")


class TestCheckNotifierTemplates:
    @pytest.mark.parametrize(
        "message",
        ["{{ task.subject", "{{ task.subject | no_such_filter }}", {"blocks": ["fine", "{% if %}"]}],
        ids=["syntax-error", "unknown-filter", "nested-in-a-container"],
    )
    def test_a_template_that_cannot_compile_is_refused(self, message):
        with pytest.raises(TemplateError):
            check_notifier_templates([RecordingNotifier(message=message)], dag=DAG("d"))

    def test_a_template_that_reads_what_only_exists_later_is_accepted(self):
        """Nothing is rendered, so a message may read the request, or an XCom the run has yet to push."""
        strict = DAG("d", template_undefined=StrictUndefined)
        notifier = RecordingNotifier(
            message="{{ task.subject }} used {{ ti.xcom_pull(key='usage')['total_tokens'] }} tokens"
        )

        check_notifier_templates([notifier], dag=strict)


class TestRenderNotifiers:
    def test_a_literal_field_is_unwrapped_in_the_context_of_another_field(self):
        """A notifier built from YAML holds its non-template values as ``LiteralValue``."""
        literal_value = pytest.importorskip("airflow.sdk.definitions._internal.templater").LiteralValue
        notifier = RecordingNotifier(subject=literal_value("alerts"), message="to {{ subject }}")
        probe: Any = {"dag": None}
        notifier._update_context(probe)
        if isinstance(probe["subject"], literal_value):
            pytest.skip("BaseNotifier._update_context does not unwrap LiteralValue in this Airflow version")
        [rendered] = _render([notifier])
        assert rendered.notifier.message == "to alerts"

    def test_renders_a_copy_and_leaves_the_dags_notifier_as_written(self):
        notifier = RecordingNotifier(message="{{ task.body }}")

        (rendered,) = _render([notifier], body="Refund order 7")

        assert rendered.notifier.message == "Refund order 7"
        assert notifier.message == "{{ task.body }}"

    def test_text_from_the_request_is_never_rendered_as_a_template(self):
        """A notifier renders in place, so a second render of one object would evaluate the first message."""
        notifier = RecordingNotifier(message="{{ task.body }}")
        body = 'call_api {"note": "{{ 7 * 6 }}"}'

        _render([notifier], body=body)
        (rendered,) = _render([notifier], body=body)

        assert rendered.notifier.message == body

    def test_a_templated_object_shared_by_two_notifiers_is_rendered_once_for_each(self):
        block: Any = _TextBlock("{{ task.body }}")
        body = 'call_api {"note": "{{ 7 * 6 }}"}'

        rendered = _render([RecordingNotifier(message=block), RecordingNotifier(message=block)], body=body)

        assert [item.notifier.message.text for item in rendered] == [body, body]
        assert block.text == "{{ task.body }}"

    def test_task_in_a_template_is_the_operator_asking_not_the_one_in_the_context(self):
        """Airflow 3.1.0 to 3.1.2 runs a copy of the operator and leaves the original in the context."""
        context: Any = {"task": SimpleNamespace(subject="set on the original, which never asked")}

        (rendered,) = _render(
            [RecordingNotifier(message="{{ task.subject }}")], context=context, subject="Approve"
        )

        assert rendered.notifier.message == "Approve"
        assert context["task"].subject == "set on the original, which never asked"

    @pytest.mark.parametrize(
        ("message", "error"),
        [
            ("{{ 'x' | no_such_filter }}", TemplateError),
            ("{{ 1 // 0 }}", ZeroDivisionError),
        ],
        ids=["template-error", "error-raised-while-rendering"],
    )
    def test_any_error_while_rendering_propagates(self, message, error):
        with pytest.raises(error):
            _render([RecordingNotifier(message="fine"), RecordingNotifier(message=message)])

    def test_a_template_reads_the_notifiers_own_fields_as_it_can_when_called(self):
        """``BaseNotifier`` puts the notifier's template fields in the context it renders with."""
        strict: Any = {"dag": DAG("d", template_undefined=StrictUndefined)}
        notifier = RecordingNotifier(subject="Refund", message="{{ subject }} needs a decision")

        (rendered,) = _render([notifier], context=strict)

        assert rendered.notifier.message == "Refund needs a decision"


class TestSendNotifications:
    def test_delivers_the_rendered_message_with_the_context_it_was_rendered_with(self):
        received: list[Any] = []
        recording = RecordingNotifier(message="{{ task.body }}")

        rendered = _render([recording, CallbackNotifier(received.append)], body="Refund order 7")
        send_notifications(rendered)

        assert recording.sent == ["Refund order 7"]
        assert received == [rendered[1].context]

    @pytest.mark.parametrize(
        "error", [RuntimeError("slack is down"), TemplateError("a template the notifier renders itself")]
    )
    def test_a_delivery_that_raises_is_logged_and_the_rest_still_go(self, error):
        def fail(context):
            raise error

        delivered: list[Any] = []
        rendered = _render([CallbackNotifier(fail), CallbackNotifier(delivered.append)])

        with patch("airflow.providers.common.ai.utils.notifiers.log", autospec=True) as log:
            send_notifications(rendered)

        log.exception.assert_called_once_with(
            "Notifier %s failed; the request stays open", rendered[0].notifier
        )
        assert len(delivered) == 1

    def test_a_delivery_that_hangs_is_logged_and_left_behind(self, monkeypatch):
        """The request is already open, so a notifier that never returns must not keep the task from pausing."""
        # Set here, so the test covers the limit on every Airflow version; before 3.2 there is none.
        monkeypatch.setattr(notifiers_module, "_DELIVERY_TIMEOUT_SECONDS", 0.05)
        released = threading.Event()
        delivered: list[Any] = []
        rendered = _render(
            [CallbackNotifier(lambda context: released.wait(10)), CallbackNotifier(delivered.append)]
        )

        try:
            with patch("airflow.providers.common.ai.utils.notifiers.log", autospec=True) as log:
                send_notifications(rendered)
        finally:
            released.set()

        log.error.assert_called_once_with(
            "Notifier %s did not finish in %s seconds; the request stays open", rendered[0].notifier, 0.05
        )
        assert len(delivered) == 1

    def test_a_notifier_that_starts_its_own_event_loop_is_delivered_from_inside_a_running_one(self):
        delivered = []

        async def deliver() -> None:
            delivered.append("sent")

        def start_a_loop(context):
            asyncio.run(deliver())

        rendered = _render([CallbackNotifier(start_a_loop)])

        async def ask_from_inside_a_loop() -> None:
            send_notifications(rendered)

        asyncio.run(ask_from_inside_a_loop())

        assert delivered == ["sent"]
