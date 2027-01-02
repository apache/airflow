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

import json
import logging
import re
from collections.abc import Callable
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import tenacity
from requests import Response

from airflow.models import Connection
from airflow.providers.common.compat.sdk import TaskDeferred
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.pagination import (
    cursor_pagination,
    keyset_pagination,
    next_link_pagination,
    offset_pagination,
    page_number_pagination,
)
from airflow.providers.http.triggers.http import HttpResponseSerializer

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS

BASE = "https://api.example.com"
EVENTS = ("997", "998", "999", "1000", "1001", "1002")
ORDERS = list(range(1, 8))


def _warned(caplog, prefix: str) -> bool:
    """
    Return whether a warning starting with ``prefix`` was logged.

    ``caplog`` is the structlog capture from Airflow 3.1 and pytest's own fixture before
    that, which the compat test jobs run against.
    """
    if AIRFLOW_V_3_1_PLUS:
        return {"event": re.compile(re.escape(prefix)), "log_level": "warning"} in caplog
    return any(
        record.levelno == logging.WARNING and record.getMessage().startswith(prefix)
        for record in caplog.records
    )


def _query(request) -> dict[str, list[str]]:
    return parse_qs(urlparse(request.url).query, keep_blank_values=True)


def _query_int(request, name: str, default: int) -> int:
    raw = _query(request).get(name)
    if not raw or raw[0] == "":
        return default
    return int(raw[0])


def _json_body(payload_for: Callable[..., Any]) -> Callable[..., str]:
    def _respond(request, context):
        context.status_code = 200
        context.headers["Content-Type"] = "application/json"
        return json.dumps(payload_for(request))

    return _respond


def _orders_payload(request, *, served_page_size: int | None = None) -> dict[str, Any]:
    offset = _query_int(request, "offset", 0)
    limit = _query_int(request, "limit", 3)
    if offset > 30:
        raise AssertionError(f"offset pagination did not advance (offset={offset})")
    window = ORDERS[offset : offset + min(limit, served_page_size or limit)]
    return {"orders": window, "has_more": offset + len(window) < len(ORDERS)}


_EVENTS_CALLS = {"count": 0}


def _events_payload(request) -> dict[str, Any]:
    limit = _query_int(request, "limit", 2)
    after = _query(request).get("after")
    _EVENTS_CALLS["count"] += 1
    calls = _EVENTS_CALLS["count"]
    if calls > 12:
        raise AssertionError("keyset pagination did not stop")
    if after is not None and after[0] == "":
        raise AssertionError("an empty cursor was sent")
    matched = [event_id for event_id in EVENTS if after is None or int(event_id) >= int(after[0])]
    return {"events": [{"id": event_id} for event_id in matched[:limit]]}


def _walk(endpoint: str, pager, *, data: dict[str, Any] | None = None, limit: int = 10) -> list[Response]:
    """Follow a pagination callback the way ``HttpOperator`` merges ``endpoint`` and ``data``."""
    initial = dict(data or {})
    request_endpoint, request_data = endpoint, initial
    responses: list[Response] = []
    for _ in range(limit):
        response = requests.get(f"{BASE}{request_endpoint}", params=request_data, timeout=5)
        responses.append(response)
        nxt = pager(response)
        if not nxt:
            return responses
        request_endpoint = nxt.get("endpoint") or endpoint
        request_data = {**initial, **(nxt.get("data") or {})}
    raise AssertionError(f"pagination did not stop after {limit} requests")


def _distinct_ids(responses: list[Response], key: str) -> list[Any]:
    seen: list[Any] = []
    for response in responses:
        for row in response.json()[key]:
            row_id = row["id"] if isinstance(row, dict) else row
            if row_id not in seen:
                seen.append(row_id)
    return seen


def _get(requests_mock, url: str, payload: Any) -> Response:
    requests_mock.get(url, json=payload)
    return requests.get(url, timeout=5)


def _post(requests_mock, url: str, payload: Any) -> Response:
    requests_mock.post(url, json=payload)
    return requests.post(url, timeout=5)


ODATA_USERS = [{"id": n} for n in range(1, 6)]


def _odata_payload(request) -> dict[str, Any]:
    skip = int(_query(request).get("$skiptoken", ["0"])[0])
    window = ODATA_USERS[skip : skip + 2]
    payload: dict[str, Any] = {"@odata.context": "users", "value": window}
    if skip + 2 < len(ODATA_USERS):
        payload["@odata.nextLink"] = f"{BASE}/v1.0/users?$skiptoken={skip + 2}"
    return payload


# Every helper with a full page that asks for another one, and the parameter it pages with.
HELPERS_WITH_MORE = [
    pytest.param(offset_pagination(page_size=2), [1, 2], "offset", id="offset"),
    pytest.param(page_number_pagination(page_size=2), [1, 2], "page", id="page_number"),
    pytest.param(
        cursor_pagination(param="cursor", cursor_path="next"), {"next": "c2"}, "cursor", id="cursor"
    ),
    pytest.param(
        keyset_pagination(param="after", field="id", page_size=2),
        [{"id": 1}, {"id": 2}],
        "after",
        id="keyset",
    ),
]


def _serialized_page(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    response = Response()
    response.status_code = 200
    response.url = url
    response.encoding = "utf-8"
    response.headers["Content-Type"] = "application/json"
    response._content = json.dumps(payload).encode()
    return {
        "context": {},
        "event": {"status": "success", "response": HttpResponseSerializer.serialize(response)},
    }


class TestOffsetPagination:
    def test_walks_until_has_more_is_false(self, requests_mock):
        requests_mock.get(re.compile(rf"{BASE}/orders"), text=_json_body(_orders_payload))
        pager = offset_pagination(page_size=3, records_key="orders", has_more_key="has_more")
        responses = _walk("/orders", pager, data={"offset": 0, "limit": 3})
        assert _distinct_ids(responses, "orders") == ORDERS
        assert len(responses) == 3

    def test_same_response_yields_the_same_next_page(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/orders?offset=4&limit=2", {"orders": [5, 6]})
        first = offset_pagination(page_size=2, records_key="orders")
        second = offset_pagination(page_size=2, records_key="orders")
        assert first(response) == {"data": {"offset": 6, "limit": 2}}
        assert second(response) == first(response)

    def test_short_page_stops_without_has_more(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/orders?offset=0&limit=3", {"orders": [1]})
        assert offset_pagination(page_size=3, records_key="orders")(response) is None

    def test_has_more_true_overrides_a_short_page_and_advances_by_records(self, requests_mock):
        # The API caps the page at 2 although 100 were requested, and says there is more.
        response = _get(
            requests_mock, f"{BASE}/orders?offset=0&limit=100", {"orders": [1, 2], "has_more": True}
        )
        pager = offset_pagination(page_size=100, records_key="orders", has_more_key="has_more")
        assert pager(response) == {"data": {"offset": 2, "limit": 100}}

    def test_has_more_false_stops_a_full_page(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/orders", {"orders": [1, 2], "has_more": False})
        assert offset_pagination(page_size=2, records_key="orders", has_more_key="has_more")(response) is None

    def test_walks_an_api_that_caps_the_page_size(self, requests_mock):
        requests_mock.get(
            re.compile(rf"{BASE}/orders"),
            text=_json_body(lambda request: _orders_payload(request, served_page_size=2)),
        )
        pager = offset_pagination(page_size=100, records_key="orders", has_more_key="has_more")
        responses = _walk("/orders", pager, data={"offset": 0, "limit": 100})
        assert _distinct_ids(responses, "orders") == ORDERS
        assert [_query_int(r.request, "offset", 0) for r in responses] == [0, 2, 4, 6]

    def test_empty_page_with_has_more_true_stops_and_warns(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/orders", {"orders": [], "has_more": True})
        pager = offset_pagination(page_size=2, records_key="orders", has_more_key="has_more")
        with caplog.at_level(logging.WARNING):
            assert pager(response) is None
        assert _warned(caplog, "Stopping pagination: the page is empty although has_more is true")

    def test_dotted_records_and_has_more_paths(self, requests_mock):
        response = _get(
            requests_mock, f"{BASE}/orders", {"data": {"orders": [1]}, "meta": {"has_more": True}}
        )
        pager = offset_pagination(page_size=5, records_key="data.orders", has_more_key="meta.has_more")
        assert pager(response) == {"data": {"offset": 1, "limit": 5}}

    def test_missing_offset_starts_at_zero(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/orders", [1, 2])
        assert offset_pagination(page_size=2)(response) == {"data": {"offset": 2, "limit": 2}}

    def test_page_size_must_be_positive(self):
        with pytest.raises(ValueError, match="page_size"):
            offset_pagination(page_size=0)


class TestPageNumberPagination:
    def test_reads_the_page_from_the_response_url(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/customers?page=3&page_size=2", {"customers": [1, 2]})
        nxt = page_number_pagination(page_size=2, records_key="customers")(response)
        assert nxt == {"data": {"page": 4, "page_size": 2}}

    def test_missing_page_param_uses_first_page(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/customers", [1, 2])
        assert page_number_pagination(page_size=2)(response)["data"]["page"] == 2

    def test_has_more_true_overrides_a_short_page(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/customers?page=1", {"customers": [1], "more": True})
        pager = page_number_pagination(page_size=10, records_key="customers", has_more_key="more")
        assert pager(response) == {"data": {"page": 2, "page_size": 10}}

    def test_walks_a_short_last_page(self, requests_mock):
        customers = list(range(1, 6))

        def payload(request):
            page = _query_int(request, "page", 1)
            page_size = _query_int(request, "page_size", 2)
            start = (page - 1) * page_size
            return {"customers": customers[start : start + page_size]}

        requests_mock.get(re.compile(rf"{BASE}/customers"), text=_json_body(payload))
        pager = page_number_pagination(page_size=2, records_key="customers")
        responses = _walk("/customers", pager, data={"page": 1, "page_size": 2})
        assert _distinct_ids(responses, "customers") == customers
        assert len(responses) == 3


class TestCursorPagination:
    def test_walks_a_cursor_returned_in_the_body(self, requests_mock):
        pages = {
            None: {"items": [{"id": 1}, {"id": 2}], "next_cursor": "c2"},
            "c2": {"items": [{"id": 3}], "next_cursor": "c3"},
            "c3": {"items": [{"id": 4}], "next_cursor": None},
        }

        def payload(request):
            cursor = _query(request).get("cursor")
            return pages[cursor[0] if cursor else None]

        requests_mock.get(re.compile(rf"{BASE}/items"), text=_json_body(payload))
        responses = _walk("/items", cursor_pagination(param="cursor", cursor_path="next_cursor"))
        assert _distinct_ids(responses, "items") == [1, 2, 3, 4]

    def test_dotted_cursor_path(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/items", {"meta": {"next": 42}})
        assert cursor_pagination(param="after", cursor_path="meta.next")(response) == {"data": {"after": 42}}

    @pytest.mark.parametrize("cursor", [None, "", [], {}, True])
    def test_missing_or_unusable_cursor_stops(self, requests_mock, cursor):
        response = _get(requests_mock, f"{BASE}/items", {"next_cursor": cursor})
        assert cursor_pagination(param="cursor", cursor_path="next_cursor")(response) is None

    def test_has_more_false_stops_even_with_a_cursor(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/items", {"next_cursor": "c2", "has_more": False})
        pager = cursor_pagination(param="cursor", cursor_path="next_cursor", has_more_key="has_more")
        assert pager(response) is None

    def test_repeated_cursor_stops_and_warns(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/items?cursor=c2", {"next_cursor": "c2"})
        with caplog.at_level(logging.WARNING):
            assert cursor_pagination(param="cursor", cursor_path="next_cursor")(response) is None
        assert _warned(caplog, "Stopping pagination: the response returned the cursor already requested")


class TestKeysetPagination:
    @pytest.mark.parametrize(("numeric", "expected"), [(None, 1000), (True, 1000), (False, "999")])
    def test_numeric_comparison(self, requests_mock, numeric, expected):
        # "999" > "1000" as text, so a string max never moves past the page that contains both.
        response = _get(requests_mock, f"{BASE}/events", {"events": [{"id": "999"}, {"id": "1000"}]})
        pager = keyset_pagination(
            param="after", field="id", page_size=2, records_key="events", numeric=numeric
        )
        assert pager(response)["data"]["after"] == expected

    def test_default_keeps_non_integer_values_as_they_are(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/events", {"events": [{"id": "a1"}, {"id": "b2"}]})
        pager = keyset_pagination(param="after", field="id", page_size=2, records_key="events")
        assert pager(response)["data"]["after"] == "b2"

    def test_descending_listing_sends_the_minimum(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/events", {"events": [{"id": 10}, {"id": 9}]})
        pager = keyset_pagination(
            param="before", field="id", page_size=2, records_key="events", descending=True
        )
        assert pager(response) == {"data": {"before": 9, "limit": 2}}

    def test_walks_a_newest_first_listing(self, requests_mock):
        ids = list(range(10, 0, -1))

        def payload(request):
            before = _query_int(request, "before", 11)
            return {"events": [{"id": i} for i in ids if i < before][: _query_int(request, "limit", 3)]}

        requests_mock.get(re.compile(rf"{BASE}/events"), text=_json_body(payload))
        pager = keyset_pagination(
            param="before", field="id", page_size=3, records_key="events", descending=True
        )
        responses = _walk("/events", pager, data={"limit": 3})
        assert _distinct_ids(responses, "events") == ids

    def test_ascending_on_a_newest_first_listing_warns(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/events?after=10", {"events": [{"id": 10}, {"id": 9}]})
        pager = keyset_pagination(param="after", field="id", page_size=2, records_key="events")
        with caplog.at_level(logging.WARNING):
            assert pager(response) is None
        assert _warned(caplog, "Stopping pagination: the cursor did not advance (after=10)")

    def test_never_sends_an_empty_cursor(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/events", {"events": [{"id": ""}, {"id": None}]})
        pager = keyset_pagination(param="after", field="id", page_size=2, records_key="events")
        with caplog.at_level(logging.WARNING):
            assert pager(response) is None
        assert _warned(caplog, "Stopping pagination: no record on the page has a usable 'id' value")

    def test_values_that_cannot_be_compared_stop_and_warn(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/events", {"events": [{"id": 1}, {"id": "x"}]})
        pager = keyset_pagination(param="after", field="id", page_size=2, records_key="events")
        with caplog.at_level(logging.WARNING):
            assert pager(response) is None
        assert _warned(caplog, "Stopping pagination: the 'id' values on the page cannot be compared")

    @pytest.mark.parametrize(
        ("numeric", "expected_ids"),
        [
            (None, list(EVENTS)),
            (True, list(EVENTS)),
            (False, ["997", "998", "999", "1000"]),
        ],
    )
    def test_walk_string_ids(self, requests_mock, caplog, numeric, expected_ids):
        _EVENTS_CALLS["count"] = 0
        requests_mock.get(re.compile(rf"{BASE}/events"), text=_json_body(_events_payload))
        pager = keyset_pagination(
            param="after", field="id", page_size=2, records_key="events", numeric=numeric
        )
        with caplog.at_level(logging.WARNING):
            responses = _walk("/events", pager, data={"limit": 2})
        assert _distinct_ids(responses, "events") == expected_ids
        stopped_early = _warned(caplog, "Stopping pagination: the cursor did not advance (after=999)")
        assert stopped_early is (numeric is False)


class TestNextLinkPagination:
    def test_relative_link_becomes_endpoint_and_data(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds", {"page": {"next": "/feeds?cursor=2"}})
        assert next_link_pagination(path="page.next")(response) == {
            "endpoint": "/feeds",
            "data": {"cursor": "2"},
        }

    def test_link_without_query_has_no_data(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds", {"page": {"next": "/feeds/page/2"}})
        assert next_link_pagination(path="page.next")(response) == {"endpoint": "/feeds/page/2"}

    def test_repeated_query_parameters_are_kept(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds", {"next": "/feeds?tag=a&tag=b&tag=c&page=2"})
        assert next_link_pagination(path="next")(response)["data"] == {"tag": ["a", "b", "c"], "page": "2"}

    def test_other_host_is_refused(self, requests_mock, caplog):
        response = _get(requests_mock, f"{BASE}/feeds", {"page": {"next": "https://evil.invalid/steal"}})
        with caplog.at_level(logging.WARNING):
            assert next_link_pagination(path="page.next")(response) is None
        assert _warned(caplog, "Stopping pagination: ignoring a next-page URL on another host (evil.invalid)")

    def test_protocol_relative_other_host_is_refused(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds", {"page": {"next": "//evil.invalid/steal"}})
        assert next_link_pagination(path="page.next")(response) is None

    def test_base_path_is_not_doubled(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/v2/feeds", {"page": {"next": "/v2/feeds?cursor=2"}})
        pager = next_link_pagination(path="page.next", base_path="/v2")
        assert pager(response) == {"endpoint": "/feeds", "data": {"cursor": "2"}}

    def test_base_path_does_not_strip_a_longer_segment(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/v20/feeds", {"page": {"next": "/v20/feeds?cursor=2"}})
        pager = next_link_pagination(path="page.next", base_path="/v2")
        assert pager(response) == {"endpoint": "/v20/feeds", "data": {"cursor": "2"}}

    def test_self_link_stops(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds?cursor=2", {"page": {"next": "/feeds?cursor=2"}})
        assert next_link_pagination(path="page.next")(response) is None

    def test_null_next_link_stops(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/feeds", {"page": {"next": None}})
        assert next_link_pagination(path="page.next")(response) is None


class TestPositionMustBeReadable:
    """The helpers read the position from ``response.url``; a request that cannot carry it must fail."""

    @pytest.mark.parametrize(("pager", "payload", "param"), HELPERS_WITH_MORE)
    def test_non_get_request_raises(self, requests_mock, pager, payload, param):
        response = _post(requests_mock, f"{BASE}/rows", payload)
        with pytest.raises(
            ValueError, match=r"only work on GET requests, but this request was sent with POST"
        ):
            pager(response)

    def test_next_link_non_get_request_raises(self, requests_mock):
        response = _post(requests_mock, f"{BASE}/feeds", {"next": "/feeds?cursor=2"})
        with pytest.raises(ValueError, match="only work on GET requests"):
            next_link_pagination(path="next")(response)

    def test_next_link_without_query_is_followed_on_post(self, requests_mock):
        response = _post(requests_mock, f"{BASE}/search", {"next": "/search/page/2"})
        assert next_link_pagination(path="next")(response) == {"endpoint": "/search/page/2"}

    def test_non_get_last_page_does_not_raise(self, requests_mock):
        """Nothing loops when there is no next page, so a single-page POST still succeeds."""
        response = _post(requests_mock, f"{BASE}/rows", [1])
        assert offset_pagination(page_size=2)(response) is None

    @pytest.mark.parametrize(("pager", "payload", "param"), HELPERS_WITH_MORE)
    def test_repeated_paging_parameter_raises(self, requests_mock, pager, payload, param):
        # endpoint="rows?<param>=1" plus the helper's data puts the parameter twice on the URL.
        response = _get(requests_mock, f"{BASE}/rows?{param}=1&{param}=2", payload)
        with pytest.raises(ValueError, match=rf"query parameter '{param}' appears 2 times"):
            pager(response)

    def test_page_param_in_endpoint_raises_instead_of_repeating_page_two(self, requests_mock):
        requests_mock.get(re.compile(rf"{BASE}/orders"), text=_json_body(lambda request: {"orders": [1, 2]}))
        with pytest.raises(ValueError, match="query parameter 'page' appears 2 times"):
            _walk("/orders?page=1", page_number_pagination(page_size=2, records_key="orders"))
        assert len(requests_mock.request_history) == 2


class TestKeyPaths:
    def test_odata_next_link_is_followed(self, requests_mock):
        requests_mock.get(re.compile(rf"{BASE}/v1\.0/users"), text=_json_body(_odata_payload))
        pager = next_link_pagination(path="@odata.nextLink", base_path="")
        responses = _walk("/v1.0/users", pager)
        assert [row["id"] for r in responses for row in r.json()["value"]] == [1, 2, 3, 4, 5]
        assert len(responses) == 3

    def test_literal_dotted_key_wins_over_nesting(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/items", {"meta.next": "flat", "meta": {"next": "nested"}})
        assert cursor_pagination(param="c", cursor_path="meta.next")(response) == {"data": {"c": "flat"}}

    def test_dotted_key_below_another_key(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/items", {"page": {"odata.next": "c2"}})
        assert cursor_pagination(param="c", cursor_path="page.odata.next")(response) == {"data": {"c": "c2"}}

    def test_sequence_of_keys(self, requests_mock):
        response = _get(
            requests_mock,
            f"{BASE}/orders",
            {"d.v": {"rows": [1, 2]}, "@odata.more": True},
        )
        pager = offset_pagination(page_size=5, records_key=("d.v", "rows"), has_more_key=["@odata.more"])
        assert pager(response) == {"data": {"offset": 2, "limit": 5}}

    def test_sequence_does_not_split_on_dots(self, requests_mock):
        response = _get(requests_mock, f"{BASE}/items", {"meta": {"next": "c2"}})
        assert cursor_pagination(param="c", cursor_path=("meta.next",))(response) is None

    @pytest.mark.parametrize("bad", [None, 3, ("meta", ""), ("meta", 1), ()])
    def test_invalid_key_paths_are_rejected(self, bad):
        with pytest.raises(ValueError, match="cursor_path"):
            cursor_pagination(param="c", cursor_path=bad)


@mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_EXAMPLE="http://www.example.com")
class TestHttpOperatorWithHelpers:
    @pytest.fixture(autouse=True)
    def _connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_default", conn_type="http", host="test:8080/", extra='{"bearer": "test"}'
            )
        )
        create_connection_without_db(
            Connection(conn_id="http_with_base_path", conn_type="http", host="http://api.example.com/v2")
        )

    def test_sync_max_pages_stops_and_warns(self, requests_mock, caplog):
        def payload(request):
            offset = _query_int(request, "offset", 0)
            if offset > 20:
                raise AssertionError("max_pages did not stop the sync loop")
            return {"rows": [offset, offset + 1], "has_more": True}

        requests_mock.get(re.compile(r"http://www\.example\.com/rows"), text=_json_body(payload))
        operator = HttpOperator(
            task_id="capped",
            method="GET",
            endpoint="/rows",
            data={"offset": 0, "limit": 2},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=offset_pagination(page_size=2, records_key="rows", has_more_key="has_more"),
            max_pages=2,
            response_filter=lambda responses: [
                row for response in responses for row in response.json()["rows"]
            ],
        )
        with caplog.at_level(logging.WARNING):
            result = operator.execute({})

        assert result == [0, 1, 2, 3]
        assert len(requests_mock.request_history) == 2
        assert _warned(caplog, "HttpOperator reached max_pages=2 with further pages available")

    def test_default_post_method_raises_instead_of_looping(self, requests_mock):
        """``HttpOperator`` defaults to POST, where ``data`` goes in the body and the offset never advances."""
        requests_mock.post(
            re.compile(r"http://www\.example\.com/orders"),
            text=_json_body(lambda request: {"orders": [1, 2], "has_more": True}),
        )
        operator = HttpOperator(
            task_id="default_post",
            endpoint="/orders",
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=offset_pagination(page_size=2, records_key="orders", has_more_key="has_more"),
        )
        with pytest.raises(ValueError, match="sent with POST"):
            operator.execute({})
        assert len(requests_mock.request_history) == 1

    def test_paging_parameter_in_endpoint_raises(self, requests_mock):
        requests_mock.get(
            re.compile(r"http://www\.example\.com/orders"),
            text=_json_body(lambda request: {"orders": [1, 2]}),
        )
        operator = HttpOperator(
            task_id="page_in_endpoint",
            method="GET",
            endpoint="/orders?page=1",
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=page_number_pagination(page_size=2, records_key="orders"),
        )
        with pytest.raises(ValueError, match="query parameter 'page' appears 2 times"):
            operator.execute({})
        assert len(requests_mock.request_history) == 2

    def test_odata_next_link(self, requests_mock):
        requests_mock.get(
            re.compile(r"http://www\.example\.com/v1\.0/users"),
            text=_json_body(
                lambda request: {
                    key: (
                        value.replace(BASE, "http://www.example.com") if key == "@odata.nextLink" else value
                    )
                    for key, value in _odata_payload(request).items()
                }
            ),
        )
        operator = HttpOperator(
            task_id="odata",
            method="GET",
            endpoint="/v1.0/users",
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=next_link_pagination(path="@odata.nextLink"),
            response_filter=lambda responses: [row["id"] for r in responses for row in r.json()["value"]],
        )
        assert operator.execute({}) == [1, 2, 3, 4, 5]

    def test_sync_does_not_warn_when_the_listing_ends_on_the_cap(self, requests_mock, caplog):
        requests_mock.get(
            re.compile(r"http://www\.example\.com/rows"),
            text=_json_body(lambda request: {"rows": [1], "has_more": False}),
        )
        operator = HttpOperator(
            task_id="exact_cap",
            method="GET",
            endpoint="/rows",
            data={"offset": 0, "limit": 2},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=offset_pagination(page_size=2, records_key="rows", has_more_key="has_more"),
            max_pages=1,
        )
        with caplog.at_level(logging.WARNING):
            result = operator.execute({})
        assert json.loads(result[0]) == {"rows": [1], "has_more": False}
        assert not _warned(caplog, "HttpOperator reached max_pages")

    def test_fresh_callback_each_page_keeps_advancing(self, requests_mock):
        """A new factory per page must read the offset from the response, not from a counter."""
        requests_mock.get(re.compile(r"http://www\.example\.com/orders"), text=_json_body(_orders_payload))

        def pagination_function(response):
            return offset_pagination(page_size=3, records_key="orders", has_more_key="has_more")(response)

        operator = HttpOperator(
            task_id="fresh",
            method="GET",
            endpoint="/orders",
            data={"offset": 0, "limit": 3},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=pagination_function,
            response_filter=lambda responses: _distinct_ids(responses, "orders"),
        )
        assert operator.execute({}) == ORDERS
        offsets = [_query_int(request, "offset", 0) for request in requests_mock.request_history]
        assert offsets == [0, 3, 6]

    @pytest.mark.parametrize(
        ("numeric", "expected_ids"),
        [(None, list(EVENTS)), (False, ["997", "998", "999", "1000"])],
    )
    def test_keyset_string_ids(self, requests_mock, numeric, expected_ids):
        _EVENTS_CALLS["count"] = 0
        requests_mock.get(re.compile(r"http://www\.example\.com/events"), text=_json_body(_events_payload))
        operator = HttpOperator(
            task_id="events",
            method="GET",
            endpoint="/events",
            data={"limit": 2},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=keyset_pagination(
                param="after", field="id", page_size=2, records_key="events", numeric=numeric
            ),
            response_filter=lambda responses: _distinct_ids(responses, "events"),
        )
        assert operator.execute({}) == expected_ids

    def test_next_link_replaces_operator_data_instead_of_repeating_it(self, requests_mock):
        """The operator's ``data`` and the link's query must not both be sent."""

        def payload(request):
            query = _query(request)
            for name in ("offset", "limit", "status"):
                if len(query.get(name, [])) != 1:
                    raise AssertionError(f"{name} sent {query.get(name)} in {request.url}")
            offset = int(query["offset"][0])
            window = ORDERS[offset : offset + 3]
            nxt = f"/orders?offset={offset + 3}&limit=3&status=open" if offset + 3 < len(ORDERS) else None
            return {"orders": window, "next": nxt}

        requests_mock.get(re.compile(r"http://www\.example\.com/orders"), text=_json_body(payload))
        operator = HttpOperator(
            task_id="next_link_with_data",
            method="GET",
            endpoint="/orders",
            data={"offset": 0, "limit": 3, "status": "open"},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=next_link_pagination(path="next"),
            max_pages=10,
            response_filter=lambda responses: _distinct_ids(responses, "orders"),
        )
        assert operator.execute({}) == ORDERS
        assert [_query(request)["offset"] for request in requests_mock.request_history] == [
            ["0"],
            ["3"],
            ["6"],
        ]

    def test_next_link_still_sends_operator_data_the_link_does_not_carry(self, requests_mock):
        def payload(request):
            if _query(request).get("cursor") == ["2"]:
                return {"items": [{"id": "b"}], "next": None}
            return {"items": [{"id": "a"}], "next": "/items?cursor=2"}

        requests_mock.get(re.compile(r"http://www\.example\.com/items"), text=_json_body(payload))
        operator = HttpOperator(
            task_id="next_link_extra_data",
            method="GET",
            endpoint="/items",
            data={"status": "open"},
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=next_link_pagination(path="next"),
            response_filter=lambda responses: _distinct_ids(responses, "items"),
        )
        assert operator.execute({}) == ["a", "b"]
        assert _query(requests_mock.request_history[1]) == {"status": ["open"], "cursor": ["2"]}

    def test_other_host_next_link_does_not_leave_the_connection(self, requests_mock, caplog):
        requests_mock.get(
            re.compile(r"http://www\.example\.com/feeds"),
            text=_json_body(
                lambda request: {"items": [{"id": "t1"}], "page": {"next": "http://evil.invalid/steal"}}
            ),
        )
        operator = HttpOperator(
            task_id="trap",
            method="GET",
            endpoint="/feeds",
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=next_link_pagination(path="page.next"),
            response_filter=lambda responses: _distinct_ids(responses, "items"),
        )
        with caplog.at_level(logging.WARNING):
            assert operator.execute({}) == ["t1"]
        assert len(requests_mock.request_history) == 1
        assert _warned(caplog, "Stopping pagination: ignoring a next-page URL on another host (evil.invalid)")

    def test_connection_base_path_is_not_doubled(self, requests_mock):
        def payload(request):
            if urlparse(request.url).path != "/v2/feeds":
                raise AssertionError(f"endpoint was doubled: {request.url}")
            if _query(request).get("cursor") == ["2"]:
                return {"items": [{"id": "f3"}], "page": {"next": None}}
            return {"items": [{"id": "f1"}, {"id": "f2"}], "page": {"next": "/v2/feeds?cursor=2"}}

        requests_mock.get(re.compile(r"http://api\.example\.com/"), text=_json_body(payload))
        operator = HttpOperator(
            task_id="base_path",
            method="GET",
            endpoint="/feeds",
            http_conn_id="http_with_base_path",
            pagination_function=next_link_pagination(path="page.next", base_path="/v2"),
            response_filter=lambda responses: _distinct_ids(responses, "items"),
        )
        assert operator.execute({}) == ["f1", "f2", "f3"]
        assert [urlparse(request.url).path for request in requests_mock.request_history] == [
            "/v2/feeds",
            "/v2/feeds",
        ]

    @pytest.mark.parametrize("max_pages", [0, -1, True, 1.5, "2"])
    def test_max_pages_rejects_non_positive_integers(self, max_pages):
        with pytest.raises(ValueError, match="max_pages"):
            HttpOperator(task_id="bad_cap", max_pages=max_pages)

    @mock.patch.object(HttpHook, "run_with_advanced_retry", autospec=True)
    def test_max_pages_bounds_the_retry_loop(self, mock_run):
        response = Response()
        response.status_code = 200
        response._content = b"{}"
        mock_run.return_value = response

        def pagination_function(response: Response) -> dict:
            return {"endpoint": "/more"}

        operator = HttpOperator(
            task_id="retry_cap",
            method="GET",
            endpoint="/",
            http_conn_id="HTTP_EXAMPLE",
            pagination_function=pagination_function,
            max_pages=2,
            retry_args={
                "wait": tenacity.wait_none(),
                "stop": tenacity.stop_after_attempt(2),
                "retry": tenacity.retry_if_exception_type(Exception),
            },
        )
        result = operator.execute({})
        assert mock_run.call_count == 2
        assert result == ["{}", "{}"]

    def test_deferrable_max_pages_returns_every_accumulated_page(self, caplog):
        """The resume that hits the cap must return, and the assertion must see every page.

        ``execute_complete`` used to ignore the list built by ``paginate_async`` and return
        only the latest response (#72388). A test that only catches ``TaskDeferred`` never
        runs that assertion.
        """

        def pagination_function(response: Response) -> dict:
            return {"endpoint": "/page"}

        operator = HttpOperator(
            task_id="defer_cap",
            method="GET",
            endpoint="/page",
            deferrable=True,
            pagination_function=pagination_function,
            max_pages=2,
            response_filter=lambda responses: [entry.json()["n"] for entry in responses],
        )

        with caplog.at_level(logging.WARNING), pytest.raises(TaskDeferred) as first:
            operator.execute_complete(**_serialized_page("http://test:8080/page", {"n": 1}))
        assert len(first.value.kwargs["paginated_responses"]) == 1

        with caplog.at_level(logging.WARNING):
            result = operator.execute_complete(
                **_serialized_page("http://test:8080/page", {"n": 2}),
                paginated_responses=first.value.kwargs["paginated_responses"],
            )
        assert result == [1, 2]
        assert _warned(caplog, "HttpOperator reached max_pages=2 with further pages available")

    def test_deferrable_post_raises_instead_of_looping(self):
        """The trigger event does not carry the request, so the operator restores the method it sent."""
        operator = HttpOperator(
            task_id="defer_post",
            endpoint="/orders",
            deferrable=True,
            pagination_function=offset_pagination(page_size=2, records_key="orders", has_more_key="has_more"),
        )
        with pytest.raises(ValueError, match="sent with POST"):
            operator.execute_complete(
                **_serialized_page("http://www.example.com/orders", {"orders": [1, 2], "has_more": True})
            )

    def test_deferrable_response_carries_the_operator_method(self):
        seen: list[str | None] = []

        def pagination_function(response: Response) -> None:
            seen.append(response.request.method if response.request else None)

        operator = HttpOperator(
            task_id="defer_method",
            method="get",
            endpoint="/orders",
            deferrable=True,
            pagination_function=pagination_function,
        )
        operator.execute_complete(**_serialized_page("http://www.example.com/orders", {"orders": []}))
        assert seen == ["GET"]

    def test_deferrable_fresh_callback_advances_from_the_response_url(self):
        """Each resume builds a new callback, so the next offset has to come from ``response.url``."""

        def pagination_function(response: Response):
            return offset_pagination(page_size=2, records_key="orders", has_more_key="has_more")(response)

        def resume(operator: HttpOperator, url: str, orders: list[int], has_more: bool, previous=None):
            kwargs = _serialized_page(url, {"orders": orders, "has_more": has_more})
            if previous is not None:
                kwargs["paginated_responses"] = previous
            try:
                result = operator.execute_complete(**kwargs)
            except TaskDeferred as deferred:
                return deferred, None
            return None, result

        def build() -> HttpOperator:
            return HttpOperator(
                task_id="defer_fresh",
                method="GET",
                endpoint="/orders",
                data={"offset": 0, "limit": 2},
                deferrable=True,
                pagination_function=pagination_function,
                response_filter=lambda responses: _distinct_ids(responses, "orders"),
            )

        deferred, result = resume(build(), "http://www.example.com/orders?offset=0&limit=2", [1, 2], True)
        assert result is None
        assert deferred.trigger.data["offset"] == 2
        previous = deferred.kwargs["paginated_responses"]

        # A rebuilt operator does not keep a counter from the previous attempt.
        deferred, result = resume(
            build(), "http://www.example.com/orders?offset=2&limit=2", [3, 4], True, previous
        )
        assert result is None
        assert deferred.trigger.data["offset"] == 4
        previous = deferred.kwargs["paginated_responses"]

        deferred, result = resume(
            build(), "http://www.example.com/orders?offset=4&limit=2", [5], False, previous
        )
        assert deferred is None
        assert result == [1, 2, 3, 4, 5]
