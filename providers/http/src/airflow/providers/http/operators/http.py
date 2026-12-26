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
from typing import TYPE_CHECKING, Any

from aiohttp import BasicAuth
from requests import PreparedRequest, Response

from airflow.providers.common.compat.sdk import (
    AirflowException,
    BaseHook,
    BaseOperator,
    conf,
    determine_kwargs,
)
from airflow.providers.http.exceptions import HttpErrorException
from airflow.providers.http.triggers.http import HttpResponseSerializer, HttpTrigger, serialize_auth_type
from airflow.utils.helpers import merge_dicts

if TYPE_CHECKING:
    from requests.auth import AuthBase

    from airflow.providers.http.hooks.http import HttpHook
    from airflow.sdk import Context

# Idempotent methods per RFC 9110 §9.2.2 (formerly RFC 7231).
# PUT and DELETE are idempotent even though they are not safe; PATCH is not idempotent.
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE"})
HTTP_DEFERRABLE_DOCS = "https://airflow.apache.org/docs/apache-airflow-providers-http/stable/deferrable.html"


class HttpOperator(BaseOperator):
    """
    Calls an endpoint on an HTTP system to execute an action.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:HttpOperator`

        For deferrable-mode idempotency caveats, see:
        :ref:`howto/deferrable:HttpOperator`

    :param http_conn_id: The :ref:`http connection<howto/connection:http>` to run
        the operator against. (templated)
    :param endpoint: The relative part of the full url. (templated)
    :param method: The HTTP method to use, default = "POST"
    :param data: The data to pass. POST-data in POST/PUT and params
        in the URL for a GET request. (templated)
    :param headers: The HTTP headers to be added to the request
    :param pagination_function: A callable that generates the parameters used to call the API again,
        based on the previous response. Typically used when the API is paginated and returns for e.g a
        cursor, a 'next page id', or a 'next page URL'. When provided, the Operator will call the API
        repeatedly until this callable returns None. The result of the Operator will become by default a
        list of Response.text objects (instead of a single response object). Same with the other injected
        functions (like response_check, response_filter, ...) which will also receive a list of Response
        objects. This function receives a Response object form previous call, and should return a nested
        dictionary with the following optional keys: `endpoint`, `data`, `headers` and `extra_options.
        Those keys will be merged and/or override the parameters provided into the HttpOperator declaration.
        Parameters are merged when they are both a dictionary (e.g.: HttpOperator.headers will be merged
        with the `headers` dict provided by this function). When merging, dict items returned by this
        function will override initial ones (e.g: if both HttpOperator.headers and `headers` have a 'cookie'
        item, the one provided by `headers` is kept). Parameters are simply overridden when any of them are
        string (e.g.: HttpOperator.endpoint is overridden by `endpoint`).
    :param max_pages: Stop after this many responses have been accumulated, including the
        first request. ``None`` (default) keeps requesting until ``pagination_function``
        returns a falsy value. When the cap is reached and the callback still requests
        another page, the operator logs a warning and returns the pages already fetched.
        It does not fail the task and it does not issue that further request. A listing
        that ends exactly on the cap (the callback returns a falsy value) does not warn.
        The same cap is applied in deferrable mode. Ignored when ``pagination_function``
        is not set. Built-in callbacks live in
        :mod:`airflow.providers.http.pagination`.
    :param response_check: A check against the 'requests' response object.
        The callable takes the response object as the first positional argument
        and optionally any number of keyword arguments available in the context dictionary.
        It should return True for 'pass' and False otherwise. If a pagination_function
        is provided, this function will receive a list of response objects instead of a
        single response object.
    :param response_filter: A function allowing you to manipulate the response
        text. e.g response_filter=lambda response: json.loads(response.text).
        The callable takes the response object as the first positional argument
        and optionally any number of keyword arguments available in the context dictionary.
        If a pagination_function is provided, this function will receive a list of response
        object instead of a single response object.
    :param extra_options: Extra options for the 'requests' library, see the
        'requests' documentation (options to modify timeout, ssl, etc.)
    :param log_response: Log the response (default: False)
    :param auth_type: The auth type for the service
    :param tcp_keep_alive: Enable TCP Keep Alive for the connection.
    :param tcp_keep_alive_idle: The TCP Keep Alive Idle parameter (corresponds to ``socket.TCP_KEEPIDLE``).
    :param tcp_keep_alive_count: The TCP Keep Alive count parameter (corresponds to ``socket.TCP_KEEPCNT``)
    :param tcp_keep_alive_interval: The TCP Keep Alive interval parameter (corresponds to
        ``socket.TCP_KEEPINTVL``)
    :param deferrable: Run operator in the deferrable mode
    :param warn_on_non_idempotent: When True (default), log a warning if deferrable
        mode is used with a method outside the RFC 9110 §9.2.2 idempotent set.
        Set False to silence the warning when a duplicate request is acceptable.
        See :ref:`howto/deferrable:HttpOperator`.
    :param retry_args: Arguments which define the retry behaviour.
        See Tenacity documentation at https://github.com/jd/tenacity
    """

    conn_id_field = "http_conn_id"
    template_fields: Sequence[str] = (
        "endpoint",
        "data",
        "headers",
        "http_conn_id",
    )
    template_fields_renderers = {"headers": "json", "data": "py"}
    template_ext: Sequence[str] = ()
    ui_color = "#f4a460"

    def __init__(
        self,
        *,
        endpoint: str | None = None,
        method: str = "POST",
        data: dict[str, Any] | str | None = None,
        headers: dict[str, str] | None = None,
        pagination_function: Callable[..., Any] | None = None,
        max_pages: int | None = None,
        response_check: Callable[..., bool] | None = None,
        response_filter: Callable[..., Any] | None = None,
        extra_options: dict[str, Any] | None = None,
        request_kwargs: dict[str, Any] | None = None,
        http_conn_id: str = "http_default",
        log_response: bool = False,
        auth_type: type[AuthBase] | type[BasicAuth] | None = None,
        tcp_keep_alive: bool = True,
        tcp_keep_alive_idle: int = 120,
        tcp_keep_alive_count: int = 20,
        tcp_keep_alive_interval: int = 30,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        warn_on_non_idempotent: bool = True,
        retry_args: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.http_conn_id = http_conn_id
        self.method = method
        self.endpoint = endpoint
        self.headers = headers or {}
        self.data = data or {}
        self.pagination_function = pagination_function
        if max_pages is not None and (
            isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1
        ):
            raise ValueError("max_pages must be a positive integer or None")
        self.max_pages = max_pages
        self.response_check = response_check
        self.response_filter = response_filter
        self.extra_options = extra_options or {}
        self.log_response = log_response
        self.auth_type = auth_type
        self.tcp_keep_alive = tcp_keep_alive
        self.tcp_keep_alive_idle = tcp_keep_alive_idle
        self.tcp_keep_alive_count = tcp_keep_alive_count
        self.tcp_keep_alive_interval = tcp_keep_alive_interval
        self.deferrable = deferrable
        self.warn_on_non_idempotent = warn_on_non_idempotent
        self.retry_args = retry_args
        self.request_kwargs = request_kwargs or {}

    @property
    def hook(self) -> HttpHook:
        """Get Http Hook based on connection type."""
        conn_id = getattr(self, self.conn_id_field)
        self.log.debug("Get connection for %s", conn_id)
        conn = BaseHook.get_connection(conn_id)

        hook = conn.get_hook(
            hook_params=dict(
                method=self.method,
                auth_type=self.auth_type,
                tcp_keep_alive=self.tcp_keep_alive,
                tcp_keep_alive_idle=self.tcp_keep_alive_idle,
                tcp_keep_alive_count=self.tcp_keep_alive_count,
                tcp_keep_alive_interval=self.tcp_keep_alive_interval,
            )
        )
        return hook

    def execute(self, context: Context) -> Any:
        if self.deferrable:
            self._warn_if_deferrable_non_idempotent_method()
            self.execute_async(context=context)
        else:
            return self.execute_sync(context=context)

    def _warn_if_deferrable_non_idempotent_method(self) -> None:
        """Log once per attempt when a deferrable request may be re-sent on Triggerer restart."""
        if not self.warn_on_non_idempotent:
            return
        method = (self.method or "").upper()
        if method in IDEMPOTENT_METHODS:
            return
        self.log.warning(
            "HttpOperator with deferrable=True and method=%s may send duplicate "
            "requests if the Triggerer restarts. Deferrable mode executes the request in "
            "the Triggerer, which may be re-run on restart. Use only with idempotent methods "
            "or use HttpSensor/EventSensor for polling. Set warn_on_non_idempotent=False to "
            "silence this warning. See %s",
            self.method,
            HTTP_DEFERRABLE_DOCS,
        )

    def execute_sync(self, context: Context) -> Any:
        self.log.info("Calling HTTP method")
        if self.retry_args:
            response = self.hook.run_with_advanced_retry(
                self.retry_args,
                self.endpoint,
                self.data,
                self.headers,
                self.extra_options,
                **self.request_kwargs,
            )
        else:
            response = self.hook.run(
                self.endpoint,
                self.data,
                self.headers,
                self.extra_options,
                **self.request_kwargs,
            )
        response = self.paginate_sync(response=response)
        return self.process_response(context=context, response=response)

    def paginate_sync(self, response: Response) -> Response | list[Response]:
        if not self.pagination_function:
            return response

        all_responses = [response]
        while True:
            next_page_params = self._next_page_or_stop(response, page_count=len(all_responses))
            if not next_page_params:
                break
            if self.retry_args:
                response = self.hook.run_with_advanced_retry(
                    self.retry_args,
                    **self._merge_next_page_parameters(next_page_params),
                )
            else:
                response = self.hook.run(**self._merge_next_page_parameters(next_page_params))
            all_responses.append(response)
        return all_responses

    def execute_async(self, context: Context) -> None:
        self.defer(
            trigger=HttpTrigger(
                http_conn_id=self.http_conn_id,
                auth_type=serialize_auth_type(self._resolve_auth_type()),
                method=self.method,
                endpoint=self.endpoint,
                headers=self.headers,
                data=self.data,
                extra_options=self.extra_options,
            ),
            method_name="execute_complete",
        )

    def _resolve_auth_type(self) -> type[AuthBase] | type[BasicAuth] | None:
        """
        Resolve the authentication type for the HTTP request.

        If auth_type is not explicitly set, attempt to infer it from the connection configuration.
        For connections with login/password, default to BasicAuth.

        :return: The resolved authentication type class, or None if no auth is needed.
        """
        if self.auth_type is not None:
            return self.auth_type

        try:
            conn = BaseHook.get_connection(self.http_conn_id)
            if conn.login or conn.password:
                return BasicAuth
        except Exception as e:
            self.log.warning("Failed to resolve auth type from connection: %s", e)

        return None

    def process_response(self, context: Context, response: Response | list[Response]) -> Any:
        """Process the response."""
        make_default_response: Callable = self._default_response_maker(response=response)

        if self.log_response:
            self.log.info(make_default_response())
        if self.response_check:
            kwargs = determine_kwargs(self.response_check, [response], context)
            if not self.response_check(response, **kwargs):
                raise AirflowException("Response check returned False.")
        if self.response_filter:
            kwargs = determine_kwargs(self.response_filter, [response], context)
            return self.response_filter(response, **kwargs)
        return make_default_response()

    @staticmethod
    def _default_response_maker(response: Response | list[Response]) -> Callable:
        """
        Create a default response maker function based on the type of response.

        :param response: The response object or list of response objects.
        :return: A function that returns response text(s).
        """
        if isinstance(response, Response):
            response_object = response  # Makes mypy happy
            return lambda: response_object.text

        response_list: list[Response] = response  # Makes mypy happy
        return lambda: [entry.text for entry in response_list]

    def execute_complete(
        self, context: Context, event: dict, paginated_responses: None | list[Response] = None
    ):
        """
        Execute callback when the trigger fires; returns immediately.

        Relies on trigger to throw an exception, otherwise it assumes execution was successful.
        """
        if event["status"] == "success":
            response = HttpResponseSerializer.deserialize(event["response"])
            if response.request is None:
                # The trigger event does not carry the request. Restore the method this
                # operator sent, so a pagination_function can check it as on the sync path.
                request = PreparedRequest()
                request.method = self.method.upper()
                request.url = response.url
                response.request = request
            return self.paginate_async(
                context=context, response=response, previous_responses=paginated_responses
            )
        message = f"Unexpected error in the operation: {event['message']}"
        # No status: the failure had no response, or the trigger runs an older provider version.
        if (http_status_code := event.get("http_status_code")) is not None:
            raise HttpErrorException(
                message, http_status_code=http_status_code, retry_after=event.get("retry_after")
            )
        raise AirflowException(message)

    def paginate_async(
        self, context: Context, response: Response, previous_responses: None | list[Response] = None
    ):
        if not self.pagination_function:
            return self.process_response(context=context, response=response)

        all_responses = previous_responses or []
        all_responses.append(response)

        next_page_params = self._next_page_or_stop(response, page_count=len(all_responses))
        if not next_page_params:
            return self.process_response(context=context, response=all_responses)
        self.defer(
            trigger=HttpTrigger(
                http_conn_id=self.http_conn_id,
                auth_type=serialize_auth_type(self._resolve_auth_type()),
                method=self.method,
                **self._merge_next_page_parameters(next_page_params),
            ),
            method_name="execute_complete",
            kwargs={"paginated_responses": all_responses},
        )

    def _next_page_or_stop(self, response: Response, *, page_count: int) -> dict[str, Any] | None:
        """
        Return parameters for the next page, or None when pagination must stop.

        A falsy ``pagination_function`` result ends the walk, as before. When
        ``page_count`` has already reached ``max_pages`` and the callback still
        requests another page, log a warning and do not request it. The pages
        already fetched are what the operator returns.
        """
        if self.pagination_function is None:
            return None
        next_page_params = self.pagination_function(response)
        if not next_page_params:
            return None
        if self.max_pages is not None and page_count >= self.max_pages:
            self.log.warning(
                "HttpOperator reached max_pages=%s with further pages available. "
                "Returning the %s page(s) already fetched and not requesting another page.",
                self.max_pages,
                page_count,
            )
            return None
        return next_page_params

    def _merge_next_page_parameters(self, next_page_params: dict) -> dict:
        """
        Merge initial request parameters with next page parameters.

        Merge initial requests parameters with the ones for the next page, generated by
        the pagination function. Items in the 'next_page_params' overrides those defined
        in the previous request.

        :param next_page_params: A dictionary containing the parameters for the next page.
        :return: A dictionary containing the merged parameters.
        """
        data: str | dict | None = None  # makes mypy happy
        next_page_data_param = next_page_params.get("data")
        if isinstance(self.data, dict) and isinstance(next_page_data_param, dict):
            data = merge_dicts(self.data, next_page_data_param)
        else:
            data = next_page_data_param or self.data

        return dict(
            endpoint=next_page_params.get("endpoint") or self.endpoint,
            data=data,
            headers=merge_dicts(self.headers, next_page_params.get("headers", {})),
            extra_options=merge_dicts(self.extra_options, next_page_params.get("extra_options", {})),
            **self.request_kwargs,
        )
