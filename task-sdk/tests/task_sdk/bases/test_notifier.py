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
import copy
import pickle
from datetime import datetime
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import jinja2
import pytest

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import literal
from airflow.sdk.bases.notifier import BaseNotifier, render_notifier
from airflow.sdk.definitions.dag import DAG

from tests_common.test_utils.dag import create_scheduler_dag

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context


class MockNotifier(BaseNotifier):
    """MockNotifier class for testing"""

    template_fields = ("message",)
    template_ext = (".txt",)

    def __init__(self, message: str | None = "This is a test message"):
        super().__init__()
        self.message = message

    def notify(self, context: Context) -> None:
        pass


def _make_serialized_dag(dag_id: str):
    """Build a real SerializedDAG, which is what `airflow dags test` passes to callbacks."""
    with DAG(dag_id=dag_id, schedule=None, start_date=datetime(2026, 1, 1)) as dag:
        EmptyOperator(task_id="task")
    return create_scheduler_dag(dag)


class TestBaseNotifier:
    def test_render_message_with_message(self):
        with DAG("test_render_message_with_message") as dag:
            EmptyOperator(task_id="test_id")

        notifier = MockNotifier(message="Hello {{ dag.dag_id }}")
        context: Context = {"dag": dag}
        notifier.render_template_fields(context)
        assert notifier.message == "Hello test_render_message_with_message"

    def test_render_message_with_template(self, caplog):
        with DAG("test_render_message_with_template") as dag:
            EmptyOperator(task_id="test_id")
        notifier = MockNotifier(message="test.txt")
        context: Context = {"dag": dag}
        with pytest.raises(jinja2.exceptions.TemplateNotFound):
            notifier.render_template_fields(context)

    def test_render_message_with_template_works(self, caplog):
        with DAG("test_render_message_with_template_works") as dag:
            EmptyOperator(task_id="test_id")
        notifier = MockNotifier(message="notifier/test_notifier.txt")
        context: Context = {"dag": dag}
        notifier.render_template_fields(context)
        assert notifier.message == "Hello test_render_message_with_template_works"

    def test_notifier_call_with_passed_context(self, caplog):
        with DAG("test_render_message_with_template_works") as dag:
            EmptyOperator(task_id="test_id")
        notifier = MockNotifier(message="Hello {{ dag.dag_id }}")
        notifier.notify = MagicMock()
        context: Context = {"dag": dag}
        notifier(context)
        notifier.notify.assert_called_once_with({"dag": dag, "message": "Hello {{ dag.dag_id }}"})
        assert notifier.message == "Hello {{ dag.dag_id }}"

    def test_notifier_call_with_prepared_context(self, caplog):
        with DAG("test_render_message_with_template_works"):
            EmptyOperator(task_id="test_id")
        notifier = MockNotifier(message="task: {{ task_list[0] }}")
        notifier.notify = MagicMock()
        notifier(None, ["some_task"], None, None, None)
        notifier.notify.assert_called_once_with(
            {
                "dag": None,
                "task_list": ["some_task"],
                "blocking_task_list": None,
                "blocking_tis": None,
                "message": "task: {{ task_list[0] }}",
            }
        )
        assert notifier.message == "task: {{ task_list[0] }}"

    def test_render_template_fields_with_serialized_dag(self):
        serialized_dag = _make_serialized_dag("serialized_dag_id")
        notifier = MockNotifier(message="Dag {{ dag.dag_id }} failed")
        context: Context = {"dag": serialized_dag}
        notifier.render_template_fields(context)
        assert notifier.message == "Dag serialized_dag_id failed"

    def test_notifier_call_with_serialized_dag_and_no_template_fields(self):
        class _BareNotifier(BaseNotifier):
            template_fields = ()
            template_ext = ()

            def notify(self, context: Context) -> None:
                pass

        notifier = _BareNotifier()
        notifier.notify = MagicMock()
        context: Context = {"dag": _make_serialized_dag("bare_serialized_dag")}
        notifier(context)
        notifier.notify.assert_called_once()


class _Payload:
    template_fields = ("text",)

    def __init__(self, text: str):
        self.text = text


class _PayloadNotifier(BaseNotifier):
    template_fields = ("message", "payload")

    def __init__(self, message: str, payload: _Payload | None = None, context=None):
        super().__init__(context)
        self.message = message
        self.payload = payload
        self.received: list = []

    def notify(self, context: Context) -> None:
        self.received.append((self.message, self.payload.text if self.payload else None))


class _SharedLog:
    """Records what each (copied) notifier sent; shared by reference, not copied."""

    def __init__(self):
        self.messages: list[str] = []


class _LoggingNotifier(BaseNotifier):
    template_fields = ("message",)

    def __init__(self, message: str, sent: _SharedLog, context=None):
        super().__init__(context)
        self.message = message
        self.sent = sent

    def notify(self, context: Context) -> None:
        self.sent.messages.append(self.message)

    async def async_notify(self, context: Context) -> None:
        self.sent.messages.append(self.message)


class TestBaseNotifierRendersFromCopy:
    def test_repeated_calls_do_not_render_previous_output(self):
        sent = _SharedLog()
        notifier = _LoggingNotifier("{{ params.x }}", sent)
        for _ in range(2):
            notifier({"params": {"x": "{{ 7 * 7 }}"}})
        assert sent.messages == ["{{ 7 * 7 }}", "{{ 7 * 7 }}"]

    def test_call_leaves_template_fields_as_written(self):
        sent = _SharedLog()
        notifier = _LoggingNotifier("Hello {{ params.x }}", sent)
        notifier({"params": {"x": "world"}})
        assert sent.messages == ["Hello world"]
        assert notifier.message == "Hello {{ params.x }}"

    def test_nested_templated_object_is_not_modified(self):
        payload = _Payload("{{ params.x }}")
        notifier = _PayloadNotifier("{{ params.x }}", payload)
        for _ in range(2):
            notifier({"params": {"x": "{{ 7 * 7 }}"}})
        assert notifier.received == [("{{ 7 * 7 }}", "{{ 7 * 7 }}")] * 2
        assert payload.text == "{{ params.x }}"
        assert notifier.payload is payload

    def test_await_renders_from_copy(self):
        sent = _SharedLog()
        notifier = _LoggingNotifier("{{ params.x }}", sent, context={"params": {"x": "{{ 7 * 7 }}"}})

        async def run_twice():
            await notifier
            await notifier

        asyncio.run(run_twice())
        assert sent.messages == ["{{ 7 * 7 }}", "{{ 7 * 7 }}"]
        assert notifier.message == "{{ params.x }}"


class TestRenderNotifier:
    def test_renders_a_copy_with_the_notifiers_own_fields_in_the_context(self):
        notifier = MockNotifier("hello {{ run_id }}")

        given: Context = {"run_id": "world"}

        rendered, context = render_notifier(notifier, given)

        assert rendered.message == "hello world"
        assert context["message"] == "hello {{ run_id }}"
        assert notifier.message == "hello {{ run_id }}"
        assert "message" not in given


class _Body:
    template_fields = ("body",)

    def __init__(self, body):
        self.body = body


class _Wrapper:
    template_fields = ("inner",)

    def __init__(self, inner):
        self.inner = inner


class _NestedNotifier(BaseNotifier):
    template_fields = ("message", "payload")

    def __init__(self, message, payload):
        super().__init__()
        self.message = message
        self.payload = payload

    def notify(self, context):
        pass


@pytest.mark.parametrize("payload_first", [False, True])
class TestNestedLiteralsInContext:
    def _make(self, message, payload, payload_first):
        if payload_first:
            _NestedNotifier.template_fields = ("payload", "message")
        else:
            _NestedNotifier.template_fields = ("message", "payload")
        return _NestedNotifier(message, payload)

    @pytest.fixture(autouse=True)
    def _restore_fields(self):
        yield
        _NestedNotifier.template_fields = ("message", "payload")

    @pytest.mark.parametrize(
        ("payload", "expression"),
        [
            pytest.param(_Body(literal("raw {{ x }}")), "payload.body", id="direct"),
            pytest.param([_Body(literal("raw {{ x }}"))], "payload[0].body", id="in-list"),
            pytest.param({"k": _Body(literal("raw {{ x }}"))}, "payload.k.body", id="in-dict"),
            pytest.param(_Wrapper(_Body(literal("raw {{ x }}"))), "payload.inner.body", id="two-levels"),
        ],
    )
    def test_template_reads_literal_value_of_nested_object(self, payload, expression, payload_first):
        notifier = self._make("{{ " + expression + " }}", payload, payload_first)
        rendered, _ = render_notifier(notifier, {})
        assert rendered.message == "raw {{ x }}"

    def test_nested_literal_is_not_rendered_as_template(self, payload_first):
        notifier = self._make("m", _Body(literal("{{ 1 + 1 }}")), payload_first)
        rendered, _ = render_notifier(notifier, {})
        assert rendered.payload.body == "{{ 1 + 1 }}"


class _Report:
    template_fields = ("title", "body")

    def __init__(self, title, body):
        self.title = title
        self.body = body

    def __str__(self):
        return f"report {self.title}"


class TestNestedLiteralsInContextLiveView:
    @pytest.mark.parametrize(
        ("fields", "expected"),
        [
            pytest.param(("payload", "message"), "2024-01-01 report|raw {{ x }}", id="payload-first"),
            pytest.param(("message", "payload"), "{{ ds }} report|raw {{ x }}", id="payload-last"),
        ],
    )
    def test_templated_field_of_mixed_object_is_live(self, fields, expected, monkeypatch):
        monkeypatch.setattr(_NestedNotifier, "template_fields", fields)
        payload = _Report("{{ ds }} report", literal("raw {{ x }}"))
        notifier = _NestedNotifier("{{ payload.title }}|{{ payload.body }}", payload)
        rendered, _ = render_notifier(notifier, {"ds": "2024-01-01"})
        assert rendered.message == expected

    def test_view_prints_as_the_original(self):
        payload = _Report("t", literal("raw"))
        notifier = _NestedNotifier("{{ payload }}", payload)
        rendered, _ = render_notifier(notifier, {})
        assert rendered.message == "report t"

    def test_view_is_read_only(self):
        notifier = _NestedNotifier("m", _Report("t", literal("raw")))
        notifier._update_context(context := {})
        with pytest.raises(AttributeError, match="read-only"):
            context["payload"].title = "x"


class _Rows:
    template_fields = ("title",)

    def __init__(self, title, data):
        self.title = title
        self.data = data

    def __iter__(self):
        return iter(self.data)

    def __len__(self):
        return len(self.data)

    def __getitem__(self, key):
        return self.data[key]

    def __contains__(self, key):
        return key in self.data


class TestNestedLiteralsInContextSpecialMethods:
    @pytest.mark.parametrize(
        ("template", "expected"),
        [
            pytest.param("{% for r in payload %}{{ r }},{% endfor %}", "x,y,", id="iter"),
            pytest.param("{{ payload | length }}", "2", id="len"),
            pytest.param("{{ payload['x'] }}", "1", id="getitem"),
            pytest.param("{{ 'y' in payload }}", "True", id="contains"),
            pytest.param("{{ payload.title }}", "raw {{ x }}", id="attribute"),
        ],
    )
    def test_view_forwards_special_methods_of_the_type(self, template, expected):
        payload = _Rows(literal("raw {{ x }}"), {"x": "1", "y": "2"})
        rendered, _ = render_notifier(_NestedNotifier(template, payload), {})
        assert rendered.message == expected

    def test_view_does_not_define_methods_the_type_lacks(self):
        notifier = _NestedNotifier("m", _Report("t", literal("raw")))
        notifier._update_context(context := {})
        with pytest.raises(TypeError):
            len(context["payload"])

    @pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, lambda v: pickle.loads(pickle.dumps(v))])
    def test_view_can_be_copied_and_pickled(self, clone):
        notifier = _NestedNotifier("m", _Rows(literal("raw"), {"x": "1"}))
        notifier._update_context(context := {})
        assert clone(context["payload"]).title == "raw"


class TestNestedLiteralsInContextIsolation:
    def test_notifier_is_left_as_written(self):
        payload = _Body(literal("raw"))
        notifier = _NestedNotifier("{{ payload.body }}", payload)
        render_notifier(notifier, {})
        notifier({})
        assert isinstance(payload.body, type(literal("raw")))
        assert notifier.payload is payload

    def test_object_without_literal_keeps_identity(self):
        payload = _Body("{{ x }}")
        notifier = _NestedNotifier("m", payload)
        notifier._update_context(context := {})
        assert context["payload"] is payload

    def test_cyclic_object_does_not_recurse_forever(self):
        payload = _Body(literal("raw"))
        payload.self_ref = payload
        payload.template_fields = ("body", "self_ref")
        notifier = _NestedNotifier("{{ payload.self_ref.body }}", payload)
        rendered, _ = render_notifier(notifier, {})
        assert rendered.message == "raw"
