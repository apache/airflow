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
"""
Stateless ``pagination_function`` factories for ``HttpOperator``.

Each factory returns a callback ``(response) -> dict | None`` for the
``pagination_function`` argument of
:class:`~airflow.providers.http.operators.http.HttpOperator`. The next page is
derived only from that response (JSON body and the query string of
``response.url``). Deferrable runs rebuild the task between pages, so a counter
closed over by the callback would reset and request the same page again.

The factories do not apply a page cap. Pass ``max_pages`` to ``HttpOperator``
so the limit also covers a hand-written callback.

``HttpHook`` sends ``data`` as query parameters for GET and as a body
otherwise, so these helpers only work on GET listings. ``HttpOperator``
defaults to POST: set ``method="GET"``. The one exception is
:func:`next_link_pagination` when the next link has no query string. A callback
raises ``ValueError`` instead of requesting another page when the request was
not a GET, or when the paging parameter appears more than once in the query
string (for example because ``endpoint`` already carries it), since in both
cases the position read from ``response.url`` would never advance.

Every ``*_key`` and ``*_path`` argument is a dotted path (``meta.next_cursor``)
or a sequence of keys (``("meta", "next_cursor")``). A dotted path first looks
up the remaining path as one key, so ``"@odata.nextLink"`` finds the OData
next link; use the sequence form for a key with a dot below another key.

When a walk ends because the response contradicts what the helper expects (a
cursor that does not advance on a full page, an empty page that says it has
more), the callback logs a warning, so a partial result is visible in the task
log rather than looking like a complete one.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from typing import Any
from urllib.parse import parse_qsl, urljoin, urlparse

from requests import Response

log = logging.getLogger(__name__)

PaginationCallback = Callable[[Response], dict[str, Any] | None]
KeyPath = str | Sequence[str]

__all__ = [
    "cursor_pagination",
    "keyset_pagination",
    "next_link_pagination",
    "offset_pagination",
    "page_number_pagination",
]


def offset_pagination(
    *,
    offset_param: str = "offset",
    limit_param: str = "limit",
    page_size: int = 100,
    records_key: KeyPath = "",
    has_more_key: KeyPath = "",
) -> PaginationCallback:
    """
    Return a callback that advances an offset query parameter.

    The next offset is the offset on ``response.url`` plus the number of records
    on the page, so an API that serves fewer records than ``page_size`` does not
    skip any. When ``has_more_key`` is set and present in the body, it alone
    decides whether another page is requested; otherwise a page with fewer than
    ``page_size`` records is the last one. An empty page always ends the walk.

    :param offset_param: Query parameter that carries the offset.
    :param limit_param: Query parameter that carries the page size.
    :param page_size: Number of records requested per page.
    :param records_key: Dotted path or sequence of keys of the record list when the body is an object.
        Empty when the body itself is the list.
    :param has_more_key: Optional dotted path or sequence of keys of a boolean field that is false on the last page.
    """
    offset_param = _require_name("offset_param", offset_param)
    limit_param = _require_name("limit_param", limit_param)
    page_size = _require_page_size(page_size)
    records_key = _key_path("records_key", records_key, allow_empty=True)
    has_more_key = _key_path("has_more_key", has_more_key, allow_empty=True)

    def next_page(response: Response) -> dict[str, Any] | None:
        payload = response.json()
        records = _records(payload, records_key)
        if not _has_next_page(payload, records, page_size=page_size, has_more_key=has_more_key):
            return None
        _require_advancing_request(response, offset_param)
        current = _int_query(response.url, offset_param, default=0)
        return {"data": {offset_param: current + len(records), limit_param: page_size}}

    return next_page


def page_number_pagination(
    *,
    page_param: str = "page",
    limit_param: str = "page_size",
    page_size: int = 100,
    records_key: KeyPath = "",
    has_more_key: KeyPath = "",
    first_page: int = 1,
) -> PaginationCallback:
    """
    Return a callback that advances a page-number query parameter.

    When ``page_param`` is absent from ``response.url``, the current page is
    ``first_page``. The end of the listing is detected as in
    :func:`offset_pagination`.

    :param page_param: Query parameter that carries the page number.
    :param limit_param: Query parameter that carries the page size.
    :param page_size: Number of records requested per page.
    :param records_key: Dotted path or sequence of keys of the record list when the body is an object.
        Empty when the body itself is the list.
    :param has_more_key: Optional dotted path or sequence of keys of a boolean field that is false on the last page.
    :param first_page: Page number used when the request URL has no page parameter.
    """
    page_param = _require_name("page_param", page_param)
    limit_param = _require_name("limit_param", limit_param)
    page_size = _require_page_size(page_size)
    first_page = _require_int("first_page", first_page)
    records_key = _key_path("records_key", records_key, allow_empty=True)
    has_more_key = _key_path("has_more_key", has_more_key, allow_empty=True)

    def next_page(response: Response) -> dict[str, Any] | None:
        payload = response.json()
        records = _records(payload, records_key)
        if not _has_next_page(payload, records, page_size=page_size, has_more_key=has_more_key):
            return None
        _require_advancing_request(response, page_param)
        current = _int_query(response.url, page_param, default=first_page)
        return {"data": {page_param: current + 1, limit_param: page_size}}

    return next_page


def cursor_pagination(
    *,
    param: str,
    cursor_path: KeyPath,
    has_more_key: KeyPath = "",
) -> PaginationCallback:
    """
    Return a callback that sends the next cursor returned in the JSON body.

    For APIs that answer ``{"items": [...], "next_cursor": "abc"}`` and expect
    ``?cursor=abc`` on the next request. The walk ends when the cursor is
    missing, null or empty, or when ``has_more_key`` is set, present and false.
    A cursor equal to the one already on ``response.url`` would repeat the page,
    so it ends the walk with a warning.

    :param param: Query parameter that carries the cursor.
    :param cursor_path: Dotted path or sequence of keys of the next cursor in the JSON body
        (``meta.next_cursor``).
    :param has_more_key: Optional dotted path or sequence of keys of a boolean field that is false on the last page.
    """
    param = _require_name("param", param)
    cursor_path = _key_path("cursor_path", cursor_path, allow_empty=False)
    has_more_key = _key_path("has_more_key", has_more_key, allow_empty=True)

    def next_page(response: Response) -> dict[str, Any] | None:
        payload = response.json()
        if _has_more(payload, has_more_key) is False:
            return None
        cursor = _dig(payload, cursor_path)
        if cursor is None or isinstance(cursor, (dict, list, bool)) or str(cursor) == "":
            return None
        _require_advancing_request(response, param)
        if _query_value(response.url, param) == str(cursor):
            log.warning(
                "Stopping pagination: the response returned the cursor already requested (%s=%s).",
                param,
                cursor,
            )
            return None
        return {"data": {param: cursor}}

    return next_page


def keyset_pagination(
    *,
    param: str,
    field: str,
    limit_param: str = "limit",
    page_size: int = 100,
    records_key: KeyPath = "",
    has_more_key: KeyPath = "",
    numeric: bool | None = None,
    descending: bool = False,
) -> PaginationCallback:
    """
    Return a callback that sends the largest (or smallest) value of a record field.

    For APIs that return records sorted by ``field`` and accept the last value
    seen (``?after=1000``). The listing is ascending by default, so the
    next cursor is the maximum value on the page; set ``descending=True`` for a
    newest-first listing, where it is the minimum (``?before=...``).

    ``numeric`` controls how values are compared. ``None`` (default) compares them
    as integers when every value on the page is an integer or a decimal string,
    and as they are otherwise. ``True`` always compares as integers and skips
    values that are not; ``False`` always compares as they are, so ``"999"`` sorts
    above ``"1000"``.

    The end of the listing is detected as in :func:`offset_pagination`. A cursor
    that does not move past the one already on ``response.url`` would repeat the
    page, so it ends the walk with a warning; so does a page with no usable value.

    :param param: Query parameter that carries the cursor.
    :param field: Record field the cursor is taken from.
    :param limit_param: Query parameter that carries the page size.
    :param page_size: Number of records requested per page.
    :param records_key: Dotted path or sequence of keys of the record list when the body is an object.
        Empty when the body itself is the list.
    :param has_more_key: Optional dotted path or sequence of keys of a boolean field that is false on the last page.
    :param numeric: Compare values as integers (``True``), as they are (``False``), or
        detect it from the page (``None``).
    :param descending: The listing is sorted by ``field`` in descending order.
    """
    param = _require_name("param", param)
    field = _require_name("field", field)
    limit_param = _require_name("limit_param", limit_param)
    page_size = _require_page_size(page_size)
    records_key = _key_path("records_key", records_key, allow_empty=True)
    has_more_key = _key_path("has_more_key", has_more_key, allow_empty=True)
    if numeric is not None and not isinstance(numeric, bool):
        raise ValueError("numeric must be a bool or None")
    if not isinstance(descending, bool):
        raise ValueError("descending must be a bool")

    def next_page(response: Response) -> dict[str, Any] | None:
        payload = response.json()
        records = _records(payload, records_key)
        if not _has_next_page(payload, records, page_size=page_size, has_more_key=has_more_key):
            return None
        _require_advancing_request(response, param)
        values = _field_values(records, field, numeric=numeric)
        if not values:
            log.warning(
                "Stopping pagination: no record on the page has a usable %r value for the cursor.", field
            )
            return None
        try:
            nxt = min(values) if descending else max(values)
        except TypeError:
            log.warning(
                "Stopping pagination: the %r values on the page cannot be compared with each other.", field
            )
            return None
        if _query_value(response.url, param) == str(nxt):
            log.warning(
                "Stopping pagination: the cursor did not advance (%s=%s) on a page that is not the last. "
                "Check the sort order (descending=%s) and numeric=%s.",
                param,
                nxt,
                descending,
                numeric,
            )
            return None
        return {"data": {param: nxt, limit_param: page_size}}

    return next_page


def next_link_pagination(
    *,
    path: KeyPath,
    base_path: str = "",
) -> PaginationCallback:
    """
    Return a callback that follows a next-page URL stored in the JSON body.

    ``path`` is a dotted path (``page.next``) or a sequence of keys. A key that
    contains a dot, such as OData's ``@odata.nextLink``, is found as it is. The link's path becomes the next
    ``endpoint`` and its query parameters become the next ``data``. The operator
    merges that ``data`` over its own, so a parameter the link carries replaces
    the operator's value instead of being sent twice. A parameter of the
    operator's ``data`` that the link does not carry is still sent: put only
    parameters that every page needs there, or put the initial query in
    ``endpoint``.

    A next link without a query string is followed whatever the request method,
    since the path alone names the next page. A link with one needs GET.

    The request stays on the connection host, so connection credentials are not
    sent to another host. A next URL whose host differs from ``response.url`` is
    ignored with a warning: a payload must not redirect a credentialed client at
    an arbitrary host.

    If the connection host already includes a path (``https://api.example.com/v2``)
    and the next URL repeats it (``/v2/feeds``), pass ``base_path="/v2"``.
    Otherwise the hook appends ``/v2`` again and calls ``/v2/v2/feeds``.

    :param path: Dotted path or sequence of keys of the next-page URL in the JSON body
        (``page.next``, ``@odata.nextLink``).
    :param base_path: Path prefix already present on the connection host, stripped
        from the next URL so the endpoint is not doubled.
    """
    path = _key_path("path", path, allow_empty=False)
    if not isinstance(base_path, str):
        raise ValueError("base_path must be a string")
    stripped = base_path.strip().strip("/")
    prefix = f"/{stripped}" if stripped else ""

    def next_page(response: Response) -> dict[str, Any] | None:
        nxt = _dig(response.json(), path)
        if not isinstance(nxt, str) or not nxt.strip():
            return None
        current = urlparse(response.url)
        resolved = urljoin(response.url, nxt.strip())
        if resolved == response.url:
            return None
        target = urlparse(resolved)
        if target.netloc.casefold() != current.netloc.casefold():
            log.warning(
                "Stopping pagination: ignoring a next-page URL on another host (%s); the response host is %s.",
                target.netloc,
                current.netloc,
            )
            return None
        if target.query:
            _require_advancing_request(response, None)
        endpoint = target.path or "/"
        if prefix and (endpoint == prefix or endpoint.startswith(f"{prefix}/")):
            endpoint = endpoint[len(prefix) :] or "/"
        if not endpoint.startswith("/"):
            endpoint = f"/{endpoint}"
        result: dict[str, Any] = {"endpoint": endpoint}
        if params := _query_params(target.query):
            result["data"] = params
        return result

    return next_page


def _require_name(name: str, value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _key_path(name: str, value: KeyPath, *, allow_empty: bool) -> str | tuple[str, ...]:
    """Validate a dotted path or a sequence of keys; a sequence is returned as a tuple."""
    if isinstance(value, str):
        path: str | tuple[str, ...] = value
    elif isinstance(value, Sequence) and all(isinstance(part, str) and part for part in value):
        path = tuple(value)
    else:
        raise ValueError(f"{name} must be a dotted string or a sequence of non-empty string keys")
    if not path and not allow_empty:
        raise ValueError(f"{name} must not be empty")
    return path


def _require_advancing_request(response: Response, param: str | None) -> None:
    """
    Raise when the next position cannot be read back from ``response.url``.

    The helpers are stateless: the position of the page just served is read from
    the query string of ``response.url``. With a method other than GET the hook
    sends ``data`` in the body, so the URL never carries the position; with the
    paging parameter repeated, the first occurrence (from ``endpoint``) wins.
    Either way every page would request the same next page and nothing would end
    the walk.
    """
    method = getattr(getattr(response, "request", None), "method", None)
    if method and method.upper() != "GET":
        raise ValueError(
            f"The pagination helpers only work on GET requests, but this request was sent with {method}: "
            "HttpHook sends data in the body for other methods, so the next page would never advance. "
            'Set method="GET" on HttpOperator (its default is POST), or write a pagination_function '
            "for an API that pages through the request body."
        )
    if param is None:
        return
    occurrences = sum(
        1 for key, _ in parse_qsl(urlparse(response.url).query, keep_blank_values=True) if key == param
    )
    if occurrences > 1:
        raise ValueError(
            f"The query parameter {param!r} appears {occurrences} times on the request URL, so the helper "
            "cannot tell which page was served and would request the same page forever. "
            f"Remove {param!r} from endpoint and pass its first value in the operator's data instead."
        )


def _require_page_size(page_size: int) -> int:
    if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1:
        raise ValueError("page_size must be a positive integer")
    return page_size


def _require_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    return value


def _records(payload: Any, records_key: str | tuple[str, ...]) -> list[Any]:
    rows = _dig(payload, records_key) if records_key else payload
    return rows if isinstance(rows, list) else []


def _has_more(payload: Any, has_more_key: str | tuple[str, ...]) -> bool | None:
    """Return the boolean ``has_more_key`` field, or ``None`` when it is not configured or not present."""
    if not has_more_key:
        return None
    value = _dig(payload, has_more_key)
    return value if isinstance(value, bool) else None


def _has_next_page(
    payload: Any, records: list[Any], *, page_size: int, has_more_key: str | tuple[str, ...]
) -> bool:
    more = _has_more(payload, has_more_key)
    if not records:
        if more:
            log.warning("Stopping pagination: the page is empty although %s is true.", has_more_key)
        return False
    if more is not None:
        return more
    return len(records) >= page_size


def _dig(payload: Any, path: str | tuple[str, ...]) -> Any:
    """
    Return the value at ``path`` in ``payload``, or ``None`` when it is not there.

    A tuple is a sequence of literal keys. A dotted string is split on dots, but
    at each level the remaining path is first looked up as one key, so a key that
    contains dots (``@odata.nextLink``) is found without escaping.
    """
    if isinstance(path, tuple):
        node = payload
        for key in path:
            if not isinstance(node, dict) or key not in node:
                return None
            node = node[key]
        return node
    parts = path.split(".")
    node = payload
    for index, part in enumerate(parts):
        if not isinstance(node, dict):
            return None
        rest = ".".join(parts[index:])
        if rest in node:
            return node[rest]
        if part not in node:
            return None
        node = node[part]
    return node


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("+-").isdigit():
        return int(value)
    return None


def _field_values(records: list[Any], field: str, *, numeric: bool | None) -> list[Any]:
    raw = [
        item[field]
        for item in records
        if isinstance(item, dict) and item.get(field) is not None and str(item[field]) != ""
    ]
    if numeric is False:
        return raw
    as_ints = [_as_int(value) for value in raw]
    if numeric is True:
        return [value for value in as_ints if value is not None]
    if raw and all(value is not None for value in as_ints):
        return as_ints
    return raw


def _query_value(url: str, name: str) -> str | None:
    for key, value in parse_qsl(urlparse(url).query, keep_blank_values=True):
        if key == name:
            return value
    return None


def _query_params(query: str) -> dict[str, str | list[str]]:
    params: dict[str, str | list[str]] = {}
    for key, value in parse_qsl(query, keep_blank_values=True):
        if key not in params:
            params[key] = value
        elif isinstance(existing := params[key], list):
            existing.append(value)
        else:
            params[key] = [existing, value]
    return params


def _int_query(url: str, name: str, *, default: int) -> int:
    raw = _query_value(url, name)
    if raw in (None, ""):
        return default
    try:
        return int(raw)
    except ValueError:
        return default
