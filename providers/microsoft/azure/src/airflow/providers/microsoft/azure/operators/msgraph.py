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

import warnings
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import suppress
from functools import cached_property
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    TypedDict,
    cast,
)

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import XCOM_RETURN_KEY, TaskDeferred, conf
from airflow.providers.common.compat.standard.operators import BaseAsyncOperator
from airflow.providers.microsoft.azure.exceptions import MSGraphPageNotInTaskStateStoreError
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.providers.microsoft.azure.triggers.msgraph import (
    MSGraphTrigger,
    ResponseSerializer,
    failure_from_event,
)
from airflow.providers.microsoft.azure.version_compat import (
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.triggers.base import StartTriggerArgs

if TYPE_CHECKING:
    from datetime import timedelta
    from io import BytesIO

    from msgraph_core import APIVersion

    from airflow.sdk import Context
    from airflow.sdk.execution_time.context import TaskStateStoreAccessor
    from airflow.sdk.types import Logger

# Keys in the task state store of a durable MSGraphAsyncOperator.
_CURSOR_KEY = "msgraph_cursor"
_PAGE_KEY_PREFIX = "msgraph_page_"
_COMPLETED_KEY = "msgraph_completed"
# The version of the kept pages and their cursor. 15.3.0rc1 kept the pages unwrapped, under a cursor without
# a version; a cursor of another version is not read back, its pages go and the pagination starts again.
_CURSOR_VERSION = 1


class _PaginationCursor(TypedDict):
    """Where a durable MSGraphAsyncOperator continues: the next link and the number of pages kept."""

    version: int
    url: str
    query_parameters: dict[str, Any] | None
    pages: int


class _KeptPages:
    """
    The pages a durable MSGraphAsyncOperator keeps in the task state store, accessed from an event loop.

    They are stored under the same keys and in the same form as the pages of a deferred task, so a retry
    can continue from the pages of an earlier try whichever way that try ran.
    """

    def __init__(self, task_state_store: TaskStateStoreAccessor, log: Logger):
        self._task_state_store = task_state_store
        self._log = log
        self._count = 0

    async def load(self) -> tuple[_PaginationCursor | None, list[Any]]:
        """
        Return where to continue and the results of the pages kept by an earlier try.

        When a page is gone, or was kept by an earlier version of the provider, the pages are removed and
        there is nothing to continue from, which is logged.
        """
        cursor = cast("_PaginationCursor | None", await self._task_state_store.aget(_CURSOR_KEY))
        if cursor is None:
            return None, []
        self._count = cursor["pages"]
        if cursor.get("version") != _CURSOR_VERSION:
            self._log.info(
                "Removing the pages kept by an earlier version of the provider, "
                "starting again from the first page."
            )
            await self.remove()
            return None, []
        results = []
        for page in range(self._count):
            kept = await self._task_state_store.aget(f"{_PAGE_KEY_PREFIX}{page}")
            if not isinstance(kept, dict) or "result" not in kept:
                self._log.warning(
                    "Page %s is no longer in the task state store, starting again from the first page.",
                    page + 1,
                )
                await self.remove()
                return None, []
            results.append(kept["result"])
        return cursor, results

    async def add(self, result: Any, next_url: str, next_query_parameters: dict[str, Any] | None) -> None:
        """Keep a page, then the cursor that counts it, so a crash in between only fetches it again."""
        await self._task_state_store.aset(f"{_PAGE_KEY_PREFIX}{self._count}", {"result": result})
        self._count += 1
        cursor: _PaginationCursor = {
            "version": _CURSOR_VERSION,
            "url": next_url,
            "query_parameters": next_query_parameters,
            "pages": self._count,
        }
        await self._task_state_store.aset(_CURSOR_KEY, cast("dict[str, Any]", cursor))

    async def remove(self) -> None:
        """Delete the pages and the cursor by their keys, see ``MSGraphAsyncOperator._remove_pages``."""
        if not self._count:
            return
        for page in range(self._count):
            await self._task_state_store.adelete(f"{_PAGE_KEY_PREFIX}{page}")
        await self._task_state_store.adelete(_CURSOR_KEY)
        self._count = 0


def _is_plain_data(value: Any) -> bool:
    if isinstance(value, dict):
        return all(isinstance(key, str) and _is_plain_data(item) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return all(_is_plain_data(item) for item in value)
    return value is None or isinstance(value, (str, int, float, bool))


def build_start_trigger_args(
    trigger: MSGraphTrigger, next_method: str, timeout: timedelta | None = None
) -> StartTriggerArgs | None:
    """
    Build the arguments which start a task from the triggerer with the given trigger, when that is possible.

    The trigger is the one the task would defer to on a worker, built from its arguments before they are
    rendered, so both paths send the same first request.  The triggerer renders the templated fields of
    that trigger itself, and it only gets what the serialized Dag holds: it never resolves an ``XComArg``,
    and a callable or a file-like object cannot be serialized.  None is returned in those cases, and on
    Airflow before 3.4, so the task starts on a worker instead.  Before 3.4 the XComs of an earlier try
    are not cleared for a task the scheduler deferred, and the operator would read them back.

    :param trigger: The trigger which sends the first request.
    :param next_method: The method of the task which handles the event of the trigger.
    :param timeout: How long the trigger may run before the task times out (default is None).
    """
    if not AIRFLOW_V_3_4_PLUS:
        return None

    trigger_cls, trigger_kwargs = trigger.serialize()
    trigger_kwargs["api_version"] = KiotaRequestAdapterHook.resolve_api_version_from_value(
        trigger_kwargs["api_version"]
    )
    # This trigger is the one the triggerer renders, unlike the ones a worker defers afterwards.
    trigger_kwargs["rendered"] = False

    if not _is_plain_data(trigger_kwargs):
        return None

    return StartTriggerArgs(
        trigger_cls=trigger_cls,
        trigger_kwargs=trigger_kwargs,
        next_method=next_method,
        timeout=timeout,
    )


def default_event_handler(event: dict[Any, Any] | None = None, **context) -> Any:
    if event:
        if event.get("status") == "failure":
            raise failure_from_event(event)

        return event.get("response")


def execute_callable(
    func: Callable[[dict[Any, Any] | None, Context], Any] | Callable[[dict[Any, Any] | None, Any], Any],
    value: Any,
    context: Context,
    message: str,
) -> Any:
    try:
        with warnings.catch_warnings():
            with suppress(AttributeError, ImportError):
                from airflow.utils.context import (  # type: ignore[attr-defined]
                    AirflowContextDeprecationWarning,
                )

                warnings.filterwarnings("ignore", category=AirflowContextDeprecationWarning)
            warnings.simplefilter("ignore", category=DeprecationWarning)
            warnings.simplefilter("ignore", category=UserWarning)
            return func(value, **context)  # type: ignore
    except TypeError:
        warnings.warn(
            message,
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return func(context, value)  # type: ignore


class MSGraphAsyncOperator(BaseAsyncOperator):
    """
    A Microsoft Graph API operator which allows you to execute REST call to the Microsoft Graph API.

    https://learn.microsoft.com/en-us/graph/use-the-api

    The requests are awaited on the worker, unless ``deferrable`` is set or Airflow is older than 3.2, in
    which case they are sent from the triggerer.

        .. seealso::
            For more information on how to use this operator, take a look at the guide:
            :ref:`howto/operator:MSGraphAsyncOperator`

    :param url: The url being executed on the Microsoft Graph API (templated).
    :param response_type: The expected return type of the response as a string. Possible value are: `bytes`,
        `str`, `int`, `float`, `bool` and `datetime` (default is None).
    :param method: The HTTP method being used to do the REST call (default is GET).
    :param conn_id: The HTTP Connection ID to run the operator against (templated).
    :param key: The key under which a deferred task keeps the pages it already processed as an `XCom`
        ("return_value" is default).  Not used when the requests are awaited on the worker.
    :param timeout: The HTTP timeout being used by the `KiotaRequestAdapter` (default is None).
        When no timeout is specified or set to None then there is no HTTP timeout on each request.
    :param proxies: A dict defining the HTTP proxies to be used (default is None).
    :param scopes: The scopes to be used (default is ["https://graph.microsoft.com/.default"]).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as `v1.0` or `beta`.
    :param result_processor: Function to further process the response from MS Graph API
        (default is lambda: response, context: response).  When the response returned by the
        `KiotaRequestAdapterHook` are bytes, then those will be base64 encoded into a string.
    :param event_handler: Function to process the event returned from `MSGraphTrigger`.  By default, when the
        event returned by the `MSGraphTrigger` has a failed status, an AirflowException is being raised with
        the message from the event, otherwise the response from the event payload is returned.  A throttled
        request's failure event also holds its ``status_code`` and ``retry_after``, and is raised as a
        ThrottledRequestError.  Only a deferred task has such an event, so a task with an event_handler
        defers.
    :param serializer: Class which handles response serialization (default is ResponseSerializer).
        Bytes will be base64 encoded into a string, so it can be stored as an XCom.
    :param durable: Keep progress in the task state store, so that a retry, for instance after a worker
        crash, resumes instead of starting over (default is False). Every processed page is kept with the
        link to the next one, so the retry continues at the page it stopped at. The result of a request
        that is not a GET is kept too, so the retry returns it instead of sending the request again. A
        crash between a response and its write to the store still repeats that one request. The pages
        are removed from the store once the result is returned. Pages are stored as they are, so pages
        larger than the store's ``max_value_storage_bytes`` need a state store backend that offloads
        large values. Needs Airflow 3.3 or later.
    :param start_from_trigger: Start the task directly from the triggerer, without first running it on a
        worker (default is False).  This requires Airflow 3.4 or later, and arguments which only hold plain
        values: when an argument is an ``XComArg``, a callable or a file-like object, or when ``durable`` is
        set, the task starts on a worker, which defers it.  The templated fields are then rendered by the
        triggerer.
    :param deferrable: Send the requests from the triggerer instead of awaiting them on the worker.  The
        default is ``[operators] default_deferrable``, which is False unless configured.  The task always
        defers when an ``event_handler`` or ``start_from_trigger`` is given, on Airflow before 3.2, which
        has no async operators, and when it is ``durable`` on Airflow 3.3, which cannot access the task state
        store asynchronously (below 3.3, ``durable`` has no effect).
    """

    # Durable execution implemented directly against task_state_store, without ResumableJobMixin.
    __supports_durable_execution: ClassVar[bool] = True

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
        *,
        url: str,
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        url_template: str | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | BytesIO | None = None,
        conn_id: str = KiotaRequestAdapterHook.default_conn_name,
        key: str = XCOM_RETURN_KEY,
        timeout: float | None = None,
        proxies: dict | None = None,
        scopes: str | list[str] | None = None,
        api_version: APIVersion | str | None = None,
        pagination_function: Callable[[MSGraphAsyncOperator, dict, Context], tuple[str, dict]] | None = None,
        result_processor: Callable[[Any, Context], Any] = lambda result, **context: result,
        event_handler: Callable[[dict[Any, Any] | None, Context], Any] | None = None,
        serializer: type[ResponseSerializer] = ResponseSerializer,
        durable: bool = False,
        start_from_trigger: bool = False,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        if durable and not AIRFLOW_V_3_3_PLUS:
            warnings.warn("`durable` has no effect on Airflow versions below 3.3.", UserWarning, stacklevel=2)
            durable = False
        self.url = url
        self.response_type = response_type
        self.path_parameters = path_parameters
        self.url_template = url_template
        self.method = method
        self.query_parameters = query_parameters
        self.headers = headers
        self.data = data
        self.conn_id = conn_id
        self.key = key
        self.timeout = timeout
        self.proxies = proxies
        self.scopes = scopes
        self.api_version = api_version
        self.pagination_function = pagination_function or self.paginate
        self.result_processor = result_processor
        self.event_handler = event_handler or default_event_handler
        self.serializer: ResponseSerializer = serializer()
        self.durable = durable
        self.deferrable = (
            deferrable
            or start_from_trigger
            or event_handler is not None
            or not AIRFLOW_V_3_2_PLUS
            or (durable and not AIRFLOW_V_3_4_PLUS)
        )
        # A durable task resumes from the task state store in execute, which a task the scheduler
        # deferred never runs.
        self.start_trigger_args = (
            build_start_trigger_args(self._build_trigger(), next_method=self.execute_complete.__name__)
            if start_from_trigger and not durable
            else None
        )
        self.start_from_trigger = self.start_trigger_args is not None

    @property
    def is_async(self) -> bool:
        return not self.deferrable

    @cached_property
    def hook(self) -> KiotaRequestAdapterHook:
        return KiotaRequestAdapterHook(
            conn_id=self.conn_id,
            timeout=self.timeout,
            proxies=self.proxies,
            scopes=self.scopes,
            api_version=self.api_version,
        )

    def execute(self, context: Context) -> Any:
        if self.is_async:
            # Not BaseAsyncOperator.execute: the hook caches its request adapter, which has to be closed
            # on the event loop it was used on.
            return self.hook.run_sync(self.aexecute(context))
        return self._execute_deferrable(context)

    async def aexecute(self, context: Context) -> Any:
        """
        Request and process every page on the running event loop.

        The hook's request adapter is left open, as other code on the event loop may still be using it.
        """
        url, query_parameters = self.url, self.query_parameters
        results: list[Any] = []
        kept_pages = None

        if task_state_store := self.get_task_state_store(context):
            if completed := await task_state_store.aget(_COMPLETED_KEY):
                self.log.info("Returning the result of the request completed by an earlier try.")
                return cast("dict[str, Any]", completed)["result"]
            kept_pages = _KeptPages(task_state_store, self.log)
            cursor, kept_results = await kept_pages.load()
            if cursor:
                url, query_parameters = cursor["url"], cursor["query_parameters"]
                self.log.info("Resuming at page %s: %s", cursor["pages"] + 1, url)
                await self.hook.assert_allowed_host(url)
                for result in kept_results:
                    self.append_result(results=results, result=result)
        elif self.durable:
            self._warn_no_task_state_store()

        async for page, next_url, next_query_parameters in self._iter_pages(context, url, query_parameters):
            result = self._process_response(page, context)
            if next_url:
                if kept_pages:
                    await kept_pages.add(result, next_url, next_query_parameters)
                self.append_result(results=results, result=result)
            elif results:
                self.append_result(results=results, result=result)
            else:
                results = result

        if task_state_store and kept_pages:
            # Written before the pages go, so a crash in between does not resend the request.
            if self.method.upper() != "GET":
                await task_state_store.aset(_COMPLETED_KEY, {"result": results})
            await kept_pages.remove()
        return results

    async def _iter_pages(
        self, context: Context, url: str, query_parameters: dict[str, Any] | None
    ) -> AsyncIterator[tuple[Any, str | None, dict[str, Any] | None]]:
        """Yield every page as the trigger would have returned it, with the link to the next one."""
        page: Any = None
        next_link: tuple[Any, dict[str, Any] | None] = (None, None)

        def paginate(
            response: Any, query_parameters: dict[str, Any] | None
        ) -> tuple[Any, dict[str, Any] | None]:
            # The hook resolves the next link right before it yields the response.
            nonlocal page, next_link
            if query_parameters is not None:
                self.query_parameters = query_parameters
            page = self.serializer.deserialize(self.serializer.serialize(response))
            next_link = self._get_next_link(page, context)
            return next_link

        async for _ in self.hook.iter_paginated_run(
            url=url,
            response_type=self.response_type,
            path_parameters=self.path_parameters,
            method=self.method,
            query_parameters=query_parameters,
            headers=self.headers,
            data=self.data,
            pagination_function=paginate,
        ):
            yield page, *next_link

    def _execute_deferrable(self, context: Context) -> Any:
        if task_state_store := self.get_task_state_store(context):
            if completed := task_state_store.get(_COMPLETED_KEY):
                self.log.info("Returning the result of the request completed by an earlier try.")
                return cast("dict[str, Any]", completed)["result"]
            if cursor := self.get_cursor(task_state_store):
                if cursor.get("version") != _CURSOR_VERSION:
                    self.log.info(
                        "Removing the pages kept by an earlier version of the provider, "
                        "starting again from the first page."
                    )
                    self._remove_pages(task_state_store, cursor)
                else:
                    self.log.info("Resuming at page %s: %s", cursor["pages"] + 1, cursor["url"])
                    self.defer_to_next_link(
                        url=cursor["url"],
                        query_parameters=cursor["query_parameters"],
                        method_name=self.execute_complete.__name__,
                    )
        elif self.durable:
            self._warn_no_task_state_store()

        self.defer(trigger=self._build_trigger(), method_name=self.execute_complete.__name__)

    def _warn_no_task_state_store(self) -> None:
        self.log.warning("task_state_store not available in context, crash recovery is disabled for this run")

    def _build_trigger(self) -> MSGraphTrigger:
        """Build the trigger which sends the first request, with the arguments as they are now."""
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
            timeout=self.timeout,
            proxies=self.proxies,
            scopes=self.scopes,
            api_version=self.api_version,
            serializer=type(self.serializer),
            rendered=True,
        )

    def execute_complete(
        self,
        context: Context,
        event: dict[Any, Any] | None = None,
        query_parameters: dict[str, Any] | None = None,
    ) -> Any:
        """
        Execute callback when MSGraphTrigger finishes execution.

        This method gets executed automatically when MSGraphTrigger completes its execution.

        :param query_parameters: The query parameters the completed page was requested with, passed
            back by :meth:`trigger_next_link`.  The operator is rebuilt from the serialized Dag on
            every page, so without them ``self.query_parameters`` would still describe the first page.
        """
        self.log.debug("context: %s", context)

        if query_parameters is not None:
            self.query_parameters = query_parameters

        if event:
            self.log.debug("%s completed with %s: %s", self.task_id, event.get("status"), event)

            response = execute_callable(
                self.event_handler,  # type: ignore
                event,
                context,
                "event_handler signature has changed, event parameter should be defined before context!",
            )

            self.log.debug("response: %s", response)

            task_state_store = self.get_task_state_store(context)
            # A durable task reads its kept pages only once no next page defers: an intermediate
            # page only adds itself to the store, see push_page.
            results = [] if task_state_store else self.pull_xcom(context=context)

            if response:
                response = self.serializer.deserialize(response)

                self.log.debug("deserialize response: %s", response)

                result = self._process_response(response, context)

                try:
                    self.trigger_next_link(
                        response=response, method_name=self.execute_complete.__name__, context=context
                    )
                except TaskDeferred as exception:
                    if task_state_store:
                        self.push_page(task_state_store, result=result, deferred=exception)
                    else:
                        self.append_result(
                            results=results,
                            result=result,
                            append_result_as_list_if_absent=True,
                        )
                        self.push_xcom(context=context, value=results)
                    raise exception

                if task_state_store:
                    results = self.pull_pages(task_state_store)
                if results:
                    self.append_result(results=results, result=result)
                else:
                    results = result
            elif task_state_store:
                results = self.pull_pages(task_state_store)
            if task_state_store:
                self._clean_up(task_state_store, results=results)
            return results
        return None

    def _process_response(self, response: Any, context: Context) -> Any:
        result = execute_callable(
            self.result_processor,
            response,
            context,
            "result_processor signature has changed, result parameter should be defined before context!",
        )
        self.log.debug("processed response: %s", result)
        return result

    def get_task_state_store(self, context: Context) -> TaskStateStoreAccessor | None:
        """Return the task state store when this task is durable and the store is available."""
        return context.get("task_state_store") if self.durable else None

    @staticmethod
    def get_cursor(task_state_store: TaskStateStoreAccessor) -> _PaginationCursor | None:
        return cast("_PaginationCursor | None", task_state_store.get(_CURSOR_KEY))

    def _get_cursor_of_this_version(
        self, task_state_store: TaskStateStoreAccessor
    ) -> _PaginationCursor | None:
        """
        Return the cursor the kept pages can be read back with, or none when no page is kept.

        The pages kept by an earlier version of the provider are not read back: an unwrapped page of
        15.3.0rc1 that happens to be a dict with a ``result`` key would pass for a wrapped one. They go,
        with their cursor, so the next try starts again from the first page.
        """
        cursor = self.get_cursor(task_state_store)
        if cursor is None or cursor.get("version") == _CURSOR_VERSION:
            return cursor
        self._remove_pages(task_state_store, cursor)
        raise MSGraphPageNotInTaskStateStoreError(
            "The pages were kept by an earlier version of the provider, so the next try starts again from "
            "the first page."
        )

    def pull_pages(self, task_state_store: TaskStateStoreAccessor) -> list[Any]:
        """
        Return the results of the pages processed so far, kept in the task state store.

        A page is kept wrapped in a dict, so a page whose result is ``None`` is told apart from a page
        that is gone, for instance because it expired under ``[state_store] default_retention_days``.
        A missing page removes the pages and the cursor, so the next try starts again from the first page
        instead of returning results with a hole in them.
        """
        results: list[Any] = []
        cursor = self._get_cursor_of_this_version(task_state_store)
        for page in range(cursor["pages"] if cursor else 0):
            kept = task_state_store.get(f"{_PAGE_KEY_PREFIX}{page}")
            if not isinstance(kept, dict) or "result" not in kept:
                self._remove_pages(task_state_store, cursor)
                raise MSGraphPageNotInTaskStateStoreError(
                    f"Page {page + 1} is no longer in the task state store, so the next try starts again from "
                    "the first page."
                )
            self.append_result(results=results, result=cast("dict[str, Any]", kept)["result"])
        return results

    def push_page(
        self, task_state_store: TaskStateStoreAccessor, result: Any, deferred: TaskDeferred
    ) -> None:
        """
        Keep the result of a processed page and the link to the next one in the task state store.

        The page goes in before the cursor that counts it, so a crash in between only fetches that page
        again.
        """
        cursor = self._get_cursor_of_this_version(task_state_store)
        page = cursor["pages"] if cursor else 0
        task_state_store.set(f"{_PAGE_KEY_PREFIX}{page}", {"result": result})
        task_state_store.set(
            _CURSOR_KEY,
            {
                "version": _CURSOR_VERSION,
                "url": deferred.trigger.url,
                "query_parameters": (deferred.kwargs or {}).get("query_parameters"),
                "pages": page + 1,
            },
        )

    def _clean_up(self, task_state_store: TaskStateStoreAccessor, results: Any) -> None:
        """
        Remove the pages and the cursor from the task state store once the result is returned.

        A non GET result is written before the pages go, so a crash in between does not resend the request.
        """
        if self.method.upper() != "GET":
            task_state_store.set(_COMPLETED_KEY, {"result": results})
        self._remove_pages(task_state_store, self.get_cursor(task_state_store))

    @staticmethod
    def _remove_pages(task_state_store: TaskStateStoreAccessor, cursor: _PaginationCursor | None) -> None:
        """
        Delete the pages and the cursor by their keys.

        ``task_state_store.clear()`` would delete every key of the task instance, including keys a
        ``result_processor`` or a subclass wrote.
        """
        if cursor is None:
            return
        for page in range(cursor["pages"]):
            task_state_store.delete(f"{_PAGE_KEY_PREFIX}{page}")
        task_state_store.delete(_CURSOR_KEY)

    @classmethod
    def append_result(
        cls,
        results: list[Any],
        result: Any,
        append_result_as_list_if_absent: bool = False,
    ) -> list[Any]:
        if isinstance(results, list):
            if isinstance(result, list):
                results.extend(result)
            else:
                results.append(result)
        else:
            if append_result_as_list_if_absent:
                if isinstance(result, list):
                    return result
                return [result]
            return result
        return results

    def pull_xcom(self, context: Context | dict[str, Any]) -> list:
        map_index = context["ti"].map_index
        value = list(
            context["ti"].xcom_pull(
                key=self.key,
                task_ids=self.task_id,
                dag_id=self.dag_id,
                map_indexes=map_index,
            )
            or []
        )

        if map_index:
            self.log.info(
                "Pulled XCom with task_id '%s' and dag_id '%s' and key '%s' and map_index %s: %s",
                self.task_id,
                self.dag_id,
                self.key,
                map_index,
                value,
            )
        else:
            self.log.info(
                "Pulled XCom with task_id '%s' and dag_id '%s' and key '%s': %s",
                self.task_id,
                self.dag_id,
                self.key,
                value,
            )

        return value

    def push_xcom(self, context: Any, value) -> None:
        self.log.debug("do_xcom_push: %s", self.do_xcom_push)
        if self.do_xcom_push:
            self.log.info(
                "Pushing XCom with task_id '%s' and dag_id '%s' and key '%s': %s",
                self.task_id,
                self.dag_id,
                self.key,
                value,
            )
            context["ti"].xcom_push(key=self.key, value=value)

    @staticmethod
    def paginate(
        operator: MSGraphAsyncOperator, response: dict, **context
    ) -> tuple[Any, dict[str, Any] | None]:
        return KiotaRequestAdapterHook.default_pagination(
            response=response,
            url=operator.url,
            query_parameters=operator.query_parameters,
        )

    def _get_next_link(self, response: Any, context: Context) -> tuple[Any, dict[str, Any] | None]:
        """Return the url and the query parameters of the page after ``response``, if there is one."""
        if not isinstance(response, dict):
            return None, None
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", category=DeprecationWarning)
                warnings.filterwarnings("ignore", category=UserWarning)
                url, query_parameters = self.pagination_function(self, response, **context)  # type: ignore
        except TypeError:
            warnings.warn(
                "pagination_function signature has changed, context parameter should be a kwargs argument!",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
            url, query_parameters = self.pagination_function(self, response, context)  # type: ignore

        self.log.debug("url: %s", url)
        self.log.debug("query_parameters: %s", query_parameters)
        return url, query_parameters

    def trigger_next_link(self, response, method_name: str, context: Context) -> None:
        url, query_parameters = self._get_next_link(response, context)
        if url:
            self.defer_to_next_link(url=url, query_parameters=query_parameters, method_name=method_name)

    def defer_to_next_link(self, url: str, query_parameters: dict[str, Any] | None, method_name: str) -> None:
        self.defer(
            trigger=MSGraphTrigger(
                url=url,
                method=self.method,
                path_parameters=self.path_parameters,
                query_parameters=query_parameters,
                headers=self.headers,
                data=self.data,
                response_type=self.response_type,
                conn_id=self.conn_id,
                timeout=self.timeout,
                proxies=self.proxies,
                scopes=self.scopes,
                api_version=self.api_version,
                serializer=type(self.serializer),
                pagination_link=True,
                rendered=True,
            ),
            method_name=method_name,
            kwargs={"query_parameters": query_parameters},
        )
