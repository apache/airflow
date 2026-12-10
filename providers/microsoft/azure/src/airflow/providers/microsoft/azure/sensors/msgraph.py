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

from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import (
    AirflowSensorTimeout,
    BaseSensorOperator,
    timezone,
)
from airflow.providers.common.compat.standard.triggers import TimeDeltaTrigger
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.providers.microsoft.azure.operators.msgraph import build_start_trigger_args, execute_callable
from airflow.providers.microsoft.azure.triggers.msgraph import (
    MSGraphTrigger,
    ResponseSerializer,
    failure_from_event,
)

if TYPE_CHECKING:
    from io import BytesIO

    from msgraph_core import APIVersion

    from airflow.sdk import Context


class MSGraphSensor(BaseSensorOperator):
    """
    A Microsoft Graph API sensor which allows you to poll an async REST call to the Microsoft Graph API.

    :param url: The url being executed on the Microsoft Graph API (templated).
    :param response_type: The expected return type of the response as a string. Possible value are: `bytes`,
        `str`, `int`, `float`, `bool` and `datetime` (default is None).
    :param method: The HTTP method being used to do the REST call (default is GET).
    :param conn_id: The HTTP Connection ID to run the operator against (templated).
    :param proxies: A dict defining the HTTP proxies to be used (default is None).
    :param scopes: The scopes to be used (default is ["https://graph.microsoft.com/.default"]).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as `v1.0` or `beta`.
    :param event_processor: Function which checks the response from MS Graph API (default is the
        `default_event_processor` method) and returns a boolean.  When the result is True, the sensor
        will stop poking, otherwise it will continue until it's True or times out.
    :param result_processor: Function to further process the response from MS Graph API
        (default is lambda: response, context: response).  When the response returned by the
        `KiotaRequestAdapterHook` are bytes, then those will be base64 encoded into a string.
    :param serializer: Class which handles response serialization (default is ResponseSerializer).
        Bytes will be base64 encoded into a string, so it can be stored as an XCom.
    :param start_from_trigger: Start the task directly from the triggerer, without first running it on a
        worker (default is False).  This requires Airflow 3.4 or later, and arguments which only hold plain
        values: when an argument is an ``XComArg``, a callable or a file-like object, the task starts on a
        worker as usual.  The templated fields are then rendered by the triggerer.
    """

    template_fields: Sequence[str] = (
        "url",
        "response_type",
        "path_parameters",
        "url_template",
        "query_parameters",
        "headers",
        "data",
        "conn_id",
    )

    def __init__(
        self,
        url: str,
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        url_template: str | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | BytesIO | None = None,
        conn_id: str = KiotaRequestAdapterHook.default_conn_name,
        proxies: dict | None = None,
        scopes: str | list[str] | None = None,
        api_version: APIVersion | str | None = None,
        event_processor: Callable[[Any, Context], bool] = lambda e, **context: e.get("status") == "Succeeded",
        result_processor: Callable[[Any, Context], Any] = lambda result, **context: result,
        serializer: type[ResponseSerializer] = ResponseSerializer,
        retry_delay: timedelta | float = 60,
        start_from_trigger: bool = False,
        **kwargs,
    ):
        super().__init__(retry_delay=retry_delay, **kwargs)
        self.url = url
        self.response_type = response_type
        self.path_parameters = path_parameters
        self.url_template = url_template
        self.method = method
        self.query_parameters = query_parameters
        self.headers = headers
        self.data = data
        self.conn_id = conn_id
        self.proxies = proxies
        self.scopes = scopes
        self.api_version = api_version
        self.event_processor = event_processor
        self.result_processor = result_processor
        self.serializer = serializer()
        # The scheduler defers the task itself here, and it only knows the timeout it is handed.
        self.start_trigger_args = (
            build_start_trigger_args(
                self._build_trigger(),
                next_method=self.execute_complete.__name__,
                timeout=timedelta(seconds=self.timeout),
            )
            if start_from_trigger
            else None
        )
        self.start_from_trigger = self.start_trigger_args is not None

    def execute(self, context: Context):
        self._defer_request(timezone.utcnow().timestamp(), self.timeout)

    def retry_execute(self, context: Context, sensor_started_at: float | None = None, **kwargs) -> Any:
        started_at = self._started_at(context, sensor_started_at)
        remaining = max(self._remaining_timeout(started_at), self.retry_delay.total_seconds())
        self._defer_request(started_at, remaining)

    def _defer_request(self, started_at: float, remaining: float) -> None:
        self.defer(
            trigger=self._build_trigger(),
            method_name=self.execute_complete.__name__,
            kwargs={"sensor_started_at": started_at},
            timeout=timedelta(seconds=remaining),
        )

    def _build_trigger(self) -> MSGraphTrigger:
        """Build the trigger which polls once, with the arguments as they are now."""
        return MSGraphTrigger(
            url=self.url,
            response_type=self.response_type,
            path_parameters=self.path_parameters,
            url_template=self.url_template,
            method=self.method,
            query_parameters=self.query_parameters,
            headers=self.headers,
            data=self.data,
            conn_id=self.conn_id,
            proxies=self.proxies,
            scopes=self.scopes,
            api_version=self.api_version,
            serializer=type(self.serializer),
            rendered=True,
        )

    @staticmethod
    def _started_at(context: Context, sensor_started_at: float | None) -> float:
        if sensor_started_at is not None:
            return sensor_started_at
        # The first poll of a task the scheduler deferred brings no sensor_started_at: the scheduler
        # set the start of the try when it deferred the task.
        if start_date := getattr(context.get("ti"), "start_date", None):
            return start_date.timestamp()
        return timezone.utcnow().timestamp()

    def _remaining_timeout(self, started_at: float) -> float:
        return self.timeout - max(timezone.utcnow().timestamp() - started_at, 0)

    def execute_complete(
        self,
        context: Context,
        event: dict[Any, Any] | None = None,
        sensor_started_at: float | None = None,
    ) -> Any:
        """
        Execute callback when MSGraphSensor finishes execution.

        This method gets executed automatically when MSGraphTrigger completes its execution.
        """
        self.log.debug("context: %s", context)

        if event:
            self.log.debug("%s completed with %s: %s", self.task_id, event.get("status"), event)

            if event.get("status") == "failure":
                raise failure_from_event(event)

            response = event.get("response")

            self.log.debug("response: %s", response)

            if response:
                response = self.serializer.deserialize(response)

                self.log.debug("deserialize response: %s", response)

                is_done = execute_callable(
                    self.event_processor,
                    response,
                    context,
                    "event_processor signature has changed, event parameter should be defined before context!",
                )

                self.log.debug("is_done: %s", is_done)

                if is_done:
                    result = execute_callable(
                        self.result_processor,
                        response,
                        context,
                        "result_processor signature has changed, result parameter should be defined before context!",
                    )

                    self.log.debug("processed response: %s", result)

                    return result

                started_at = self._started_at(context, sensor_started_at)
                remaining = self._remaining_timeout(started_at)
                if remaining <= 0:
                    raise AirflowSensorTimeout(
                        f"Sensor has timed out; run duration of {self.timeout - remaining} seconds "
                        f"exceeds the specified timeout of {self.timeout}."
                    )
                self.defer(
                    trigger=TimeDeltaTrigger(min(self.retry_delay, timedelta(seconds=remaining))),
                    method_name=self.retry_execute.__name__,
                    kwargs={"sensor_started_at": started_at},
                    timeout=timedelta(seconds=remaining) + self.retry_delay,
                )

        return None
