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

from types import SimpleNamespace
from unittest import mock
from unittest.mock import patch

import pytest
import requests
from requests.auth import AuthBase

from airflow.models.dag import DAG
from airflow.providers.common.compat.sdk import AirflowException, AirflowSensorTimeout, TaskDeferred, timezone
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.triggers.http import HttpSensorTrigger
from airflow.sensors.base import PokeReturnValue

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

pytestmark = pytest.mark.db_test


DEFAULT_DATE = timezone.datetime(2015, 1, 1)
DEFAULT_DATE_ISO = DEFAULT_DATE.isoformat()
TEST_DAG_ID = "unit_test_dag"


class RecordingAuth(AuthBase):
    """Mark the request it authenticates and record the response its hook is given."""

    instances: list[RecordingAuth] = []

    def __init__(self, login=None, password=None):
        self.responses: list[requests.Response] = []
        self.instances.append(self)

    def __call__(self, request):
        request.headers["X-Test-Auth"] = "applied"
        request.register_hook("response", self.record_response)
        return request

    def record_response(self, response, **kwargs):
        self.responses.append(response)


class TestHttpSensor:
    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_poke_exception(self, mock_session_send, create_task_of_operator):
        """
        Exception occurs in poke function should not be ignored.
        """
        response = requests.Response()
        response.status_code = 200
        mock_session_send.return_value = response

        def resp_check(_):
            raise AirflowException("AirflowException raised here!")

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_poke_exception",
            task_id="http_sensor_poke_exception",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            response_check=resp_check,
            poke_interval=1,
        )
        with pytest.raises(AirflowException, match="AirflowException raised here!"):
            task.execute(context={})

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_poke_xcom_value(self, mock_session_send, create_task_of_operator):
        """
        XCom value can be generated via response_check
        """
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"data": "somedata"}'
        response.headers["Content-Type"] = "application/json"
        mock_session_send.return_value = response

        def resp_check(rsp):
            return PokeReturnValue(is_done=True, xcom_value=rsp.json()["data"])

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_poke_exception",
            task_id="http_sensor_poke_exception",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            response_check=resp_check,
            poke_interval=1,
        )
        assert task.execute(context={}) == "somedata"

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_poke_continues_for_http_500_with_extra_options_check_response_false(
        self,
        mock_session_send,
        create_task_of_operator,
    ):
        def resp_check(_):
            return False

        response = requests.Response()
        response.status_code = 500
        response.reason = "Internal Server Error"
        response._content = b"Internal Server Error"
        mock_session_send.return_value = response

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_poke_for_code_500",
            task_id="http_sensor_poke_for_code_500",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            method="HEAD",
            response_check=resp_check,
            extra_options={"check_response": False},
            poke_interval=1,
        )

        with pytest.raises(AirflowSensorTimeout):
            task.execute(context={})

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_head_method(self, mock_session_send, create_task_of_operator):
        def resp_check(_):
            return True

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_head_method",
            task_id="http_sensor_head_method",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            method="HEAD",
            response_check=resp_check,
            poke_interval=1,
        )

        task.execute(context={})

        received_request = mock_session_send.call_args.args[1]

        prep_request = requests.Request("HEAD", "https://www.httpbin.org", {}).prepare()

        assert prep_request.url == received_request.url
        assert prep_request.method, received_request.method

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_poke_context(self, mock_session_send, dag_maker, create_task_instance_of_operator):
        response = requests.Response()
        response.status_code = 200
        mock_session_send.return_value = response

        def resp_check(_, logical_date):
            if logical_date == DEFAULT_DATE:
                return True
            raise AirflowException("AirflowException raised here!")

        task_instance = create_task_instance_of_operator(
            HttpSensor,
            dag_id="http_sensor_poke_exception",
            task_id="http_sensor_poke_exception",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            response_check=resp_check,
            poke_interval=1,
        )

        dag_maker.dag.get_task(task_instance.task_id).execute(task_instance.get_template_context())

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_logging_head_error_request(self, mock_session_send, create_task_of_operator):
        def resp_check(_):
            return True

        response = requests.Response()
        response.status_code = 404
        response.reason = "Not Found"
        response._content = b"This endpoint doesn't exist"
        mock_session_send.return_value = response

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_head_error",
            task_id="http_sensor_head_error",
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            method="HEAD",
            response_check=resp_check,
            poke_interval=1,
        )

        with mock.patch("airflow.providers.http.hooks.http.HttpHook.log", autospec=True) as mock_log:
            with pytest.raises(AirflowSensorTimeout):
                task.execute(None)

            assert mock_log.error.called
            calls = [
                mock.call("HTTP error: %s", "Not Found"),
                mock.call("This endpoint doesn't exist"),
                mock.call("HTTP error: %s", "Not Found"),
                mock.call("This endpoint doesn't exist"),
            ]
            mock_log.error.assert_has_calls(calls)

    @patch("airflow.providers.http.hooks.http.Session.send", autospec=True)
    def test_response_error_codes_allowlist(self, mock_session_send, create_task_of_operator):
        allowed_error_response_gen = iter(
            [
                (503, "Service Unavailable"),
                (503, "Service Unavailable"),
                (503, "Service Unavailable"),
                (404, "Not Found"),
                (499, "Allowed Non-standard Error Code"),
            ]
        )

        def mocking_allowed_error_responses(*_, **__):
            try:
                error_code, error_reason = next(allowed_error_response_gen)
            except StopIteration:
                return mock.DEFAULT

            error_response = requests.Response()
            error_response.status_code = error_code
            error_response.reason = error_reason

            return error_response

        def resp_check(_):
            return True

        final_response = requests.Response()
        final_response.status_code = 500
        final_response.reason = "Internal Server Error"

        mock_session_send.side_effect = mocking_allowed_error_responses
        mock_session_send.return_value = final_response

        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_response_error_codes_allowlist",
            task_id="http_sensor_response_error_codes_allowlist",
            response_error_codes_allowlist=["404", "499", "503"],
            http_conn_id="http_default",
            endpoint="",
            request_params={},
            method="GET",
            response_check=resp_check,
            poke_interval=1,
        )
        with pytest.raises(AirflowException, match="500:Internal Server Error"):
            task.execute(context={})

    def test_each_poke_authenticates_with_its_own_auth_type_instance(
        self, requests_mock, create_task_of_operator, monkeypatch
    ):
        monkeypatch.setattr(RecordingAuth, "instances", [])
        monkeypatch.setenv("AIRFLOW_CONN_HTTP_CONN", "http://www.example.com")
        polled = requests_mock.get(
            "http://www.example.com/status",
            [{"status_code": 404, "reason": "Not Found"}, {"status_code": 200}],
        )
        task = create_task_of_operator(
            HttpSensor,
            dag_id="http_sensor_auth_type",
            task_id="http_sensor_auth_type",
            http_conn_id="http_conn",
            endpoint="status",
            method="GET",
            auth_type=RecordingAuth,
            poke_interval=1,
        )

        assert task.poke(context={}) is False
        assert task.poke(context={}) is True

        assert [request.headers["X-Test-Auth"] for request in polled.request_history] == ["applied"] * 2
        first, second = RecordingAuth.instances
        assert [response.status_code for response in first.responses] == [404]
        assert [response.status_code for response in second.responses] == [200]

    def test_http_conn_id_is_templated(self):
        sensor = HttpSensor(
            task_id="test_http_sensor",
            endpoint="/health",
            http_conn_id="{{ conn_id }}",
        )
        assert "http_conn_id" in sensor.template_fields
        sensor.render_template_fields({"conn_id": "http_staging"})
        assert sensor.http_conn_id == "http_staging"


class FakeSession:
    def __init__(self):
        self.response = requests.Response()
        self.response.status_code = 200
        self.response._content = "apache/airflow".encode("ascii", "ignore")
        self.proxies = None
        self.stream = None
        self.verify = False
        self.cert = None

    def send(self, *args, **kwargs):
        return self.response

    def prepare_request(self, request):
        if "date" in request.params:
            self.response._content += ("/" + request.params["date"]).encode("ascii", "ignore")
        return self.response

    def merge_environment_settings(self, _url, **kwargs):
        return kwargs

    def mount(self, prefix, adapter):
        pass


class TestHttpOpSensor:
    @mock.patch("airflow.providers.http.hooks.http.Session", FakeSession)
    def test_get(self):
        op = HttpOperator(
            task_id="get_op",
            method="GET",
            endpoint="/search",
            data={"client": "ubuntu", "q": "airflow"},
            headers={},
        )
        op.execute({})

    @mock.patch("airflow.providers.http.hooks.http.Session", FakeSession)
    def test_get_response_check(self):
        op = HttpOperator(
            task_id="get_op",
            method="GET",
            endpoint="/search",
            data={"client": "ubuntu", "q": "airflow"},
            response_check=lambda response: "apache/airflow" in response.text,
            headers={},
        )
        op.execute({})

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 3.0+")
    @mock.patch("airflow.providers.http.hooks.http.Session", FakeSession)
    def test_sensor(self, run_task):
        sensor = HttpSensor(
            task_id="http_sensor_check",
            http_conn_id="http_default",
            endpoint="/search",
            request_params={"client": "ubuntu", "q": "airflow", "date": "{{ds}}"},
            headers={},
            response_check=lambda response: f"apache/airflow/{DEFAULT_DATE:%Y-%m-%d}" in response.text,
            poke_interval=5,
            timeout=15,
        )
        run_task(sensor, logical_date=DEFAULT_DATE)

        assert run_task.state == "success"
        assert run_task.error is None

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
    @mock.patch("airflow.providers.http.hooks.http.Session", FakeSession)
    def test_sensor_af2(self):
        dag = DAG(TEST_DAG_ID, schedule=None)
        sensor = HttpSensor(
            task_id="http_sensor_check",
            http_conn_id="http_default",
            endpoint="/search",
            request_params={"client": "ubuntu", "q": "airflow", "date": "{{ds}}"},
            headers={},
            response_check=lambda response: f"apache/airflow/{DEFAULT_DATE:%Y-%m-%d}" in response.text,
            poke_interval=5,
            timeout=15,
            dag=dag,
        )
        sensor.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)


class TestHttpSensorAsync:
    @mock.patch("airflow.providers.http.sensors.http.HttpSensor.defer", autospec=True)
    @mock.patch(
        "airflow.providers.http.sensors.http.HttpSensor.poke",
        return_value=True,
        autospec=True,
    )
    def test_execute_finished_before_deferred(
        self,
        mock_poke,
        mock_defer,
    ):
        """
        Asserts that a task is not deferred when task is already finished
        """

        task = HttpSensor(task_id="run_now", endpoint="test-endpoint", deferrable=True)

        task.execute({})
        assert not mock_defer.called

    @mock.patch(
        "airflow.providers.http.sensors.http.HttpSensor.poke",
        return_value=False,
        autospec=True,
    )
    def test_execute_is_deferred(self, mock_poke, time_machine):
        """
        Asserts that a task is deferred and a HttpTrigger will be fired
        when the HttpSensor is executed in deferrable mode.
        """

        time_machine.move_to(DEFAULT_DATE, tick=False)
        task = HttpSensor(task_id="run_now", endpoint="test-endpoint", deferrable=True)
        context = {"ti": SimpleNamespace(start_date=DEFAULT_DATE)}

        with pytest.raises(TaskDeferred) as exc:
            task.execute(context)

        assert isinstance(exc.value.trigger, HttpSensorTrigger), "Trigger is not a HttpTrigger"
        assert exc.value.trigger.should_return_response is False

    @mock.patch(
        "airflow.providers.http.sensors.http.HttpSensor.poke",
        return_value=False,
        autospec=True,
    )
    def test_execute_defers_when_response_check_is_not_none(self, mock_poke, time_machine):
        """A response_check must not force the sensor back onto the synchronous path."""
        time_machine.move_to(DEFAULT_DATE, tick=False)
        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=lambda response: "httpbin" in response.text,
            poke_interval=42,
            deferrable=True,
        )
        context = {"ti": SimpleNamespace(start_date=DEFAULT_DATE)}
        with pytest.raises(TaskDeferred) as exc:
            task.execute(context)
        assert isinstance(exc.value.trigger, HttpSensorTrigger)
        assert exc.value.trigger.initial_delay == 42
        assert exc.value.trigger.should_return_response is True
        assert exc.value.timeout.total_seconds() == task.timeout

    @mock.patch(
        "airflow.providers.http.sensors.http.HttpSensor.poke",
        return_value=PokeReturnValue(is_done=True, xcom_value="payload"),
        autospec=True,
    )
    def test_execute_returns_xcom_when_first_poke_succeeds(self, mock_poke):
        """Immediate success must keep the sync-mode contract of returning the xcom value."""
        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=lambda response: PokeReturnValue(is_done=True, xcom_value=response.text),
            deferrable=True,
        )
        assert task.execute({}) == "payload"

    @staticmethod
    def _make_event(text: str = "httpbin rocks") -> dict:
        from airflow.providers.http.triggers.http import HttpResponseSerializer

        response = requests.Response()
        response.status_code = 200
        response._content = text.encode()
        response.url = "http://test-endpoint"
        return {"status": "success", "response": HttpResponseSerializer.serialize(response)}

    def test_execute_complete_response_check_fails_defers_again(self, time_machine):
        time_machine.move_to(DEFAULT_DATE, tick=False)
        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=lambda response: "other" in response.text,
            poke_interval=42,
            timeout=300,
            deferrable=True,
        )
        context = {"ti": SimpleNamespace(start_date=DEFAULT_DATE)}
        time_machine.shift(120)
        with pytest.raises(TaskDeferred) as exc:
            task.execute_complete(context=context, event=self._make_event())
        assert isinstance(exc.value.trigger, HttpSensorTrigger)
        # Re-deferring must keep the poke_interval pacing instead of refiring immediately.
        assert exc.value.trigger.initial_delay == 42
        assert exc.value.timeout.total_seconds() == 180

    def test_execute_complete_response_check_receives_response(self):
        seen = {}

        def response_check(response):
            seen["text"] = response.text
            seen["status_code"] = response.status_code
            return True

        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=response_check,
            deferrable=True,
        )
        task.execute_complete(context={}, event=self._make_event("payload"))
        assert seen == {"text": "payload", "status_code": 200}

    def test_execute_complete_response_check_poke_return_value(self):
        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=lambda response: PokeReturnValue(is_done=True, xcom_value=response.text),
            deferrable=True,
        )
        assert task.execute_complete(context={}, event=self._make_event("payload")) == "payload"

    def test_execute_complete_legacy_event_with_response_check_raises(self):
        """An in-flight trigger from an older provider version cannot satisfy response_check."""
        task = HttpSensor(
            task_id="run_now",
            endpoint="test-endpoint",
            response_check=lambda response: True,
            deferrable=True,
        )
        with pytest.raises(ValueError, match="does not contain the HTTP response"):
            task.execute_complete(context={}, event=True)  # type: ignore[arg-type]

    def test_execute_complete_legacy_event_without_response_check(self):
        task = HttpSensor(task_id="run_now", endpoint="test-endpoint", deferrable=True)
        assert task.execute_complete(context={}, event=True) is None  # type: ignore[arg-type]

    @mock.patch("airflow.providers.http.sensors.http.HttpSensor.defer", autospec=True)
    @mock.patch(
        "airflow.sdk.bases.sensor.BaseSensorOperator.execute"
        if AIRFLOW_V_3_0_PLUS
        else "airflow.sensors.base.BaseSensorOperator.execute",
        autospec=True,
    )
    def test_execute_not_defer_when_auth_type_is_not_none(self, mock_execute, mock_defer):
        task = HttpSensor(
            task_id="run_now", endpoint="test-endpoint", auth_type=RecordingAuth, deferrable=True
        )
        task.execute({})
        mock_execute.assert_called_once()
        mock_defer.assert_not_called()
