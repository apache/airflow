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

import base64
import gzip
import json
import math
import os
import re
import ssl
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any
from urllib.parse import quote, unquote, urlparse

import httpx2
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from airflow.providers.common.compat.sdk import AirflowConfigException

_COMPAT_MAJOR_RE = re.compile(r"^[1-9]\d*$", re.ASCII)
_USERINFO_FALLBACK_RE = re.compile(r"(://)[^/?#]*@")
_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
_TRUE_STRINGS = frozenset({"true", "1", "yes", "y", "on"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "n", "off"})


class SearchError(Exception):
    """Base error raised by :class:`SearchHttpClient`."""


class SearchNotFoundError(SearchError):
    """Raised when a search backend returns HTTP 404 for an index pattern."""


class SearchBulkWriteError(SearchError):
    """Raised when a ``/_bulk`` upload fails at HTTP or item level."""

    def __init__(self, message: str, errors: list[dict[str, Any]]) -> None:
        self.errors = errors
        super().__init__(message)


class _RetryableHttpStatusError(Exception):
    def __init__(self, response: httpx2.Response) -> None:
        self.response = response
        super().__init__(f"HTTP {response.status_code}")


def _format_host_port(hostname: str, port: int | None) -> str:
    formatted_host = f"[{hostname}]" if ":" in hostname and not hostname.startswith("[") else hostname
    if port is not None:
        return f"{formatted_host}:{port}"
    return formatted_host


def strip_userinfo(url: str) -> str:
    """Return ``url`` with any ``user:password@`` userinfo removed."""
    if not isinstance(url, str):
        return url
    try:
        parsed = urlparse(url)
        port = parsed.port
    except ValueError:
        return _USERINFO_FALLBACK_RE.sub(r"\1", url)
    if not parsed.username and not parsed.password:
        return url
    if not parsed.hostname:
        return _USERINFO_FALLBACK_RE.sub(r"\1", url)
    netloc = _format_host_port(parsed.hostname, port)
    return parsed._replace(netloc=netloc).geturl()


def format_url(host: str) -> str:
    """Ensure ``host`` has an ``http`` or ``https`` scheme and a non-empty hostname."""
    if "://" in host:
        parsed_url = urlparse(host)
        if parsed_url.scheme not in ("http", "https"):
            raise ValueError(f"Unsupported URL scheme {parsed_url.scheme!r}; expected 'http' or 'https'.")
    else:
        host = "http://" + host
        parsed_url = urlparse(host)

    try:
        _ = parsed_url.port
    except ValueError as err:
        raise ValueError(f"'{strip_userinfo(host)}' is not a valid URL.") from err

    if not parsed_url.netloc or not parsed_url.hostname:
        raise ValueError(f"'{strip_userinfo(host)}' is not a valid URL.")

    return host


def _is_unset(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _coerce_bool(value: Any, *, key_name: str = "value") -> bool:
    """Convert config strings, ints, or bools to ``bool`` so string ``'False'`` is never truthy."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in _TRUE_STRINGS:
            return True
        if normalized in _FALSE_STRINGS:
            return False
    raise AirflowConfigException(f"Invalid boolean value for {key_name}: {value!r}")


def _coerce_float(value: Any, *, default: float, key_name: str = "timeout") -> float:
    """Convert a finite positive timeout config value to ``float``."""
    if _is_unset(value):
        return default
    if isinstance(value, bool):
        raise AirflowConfigException(f"Invalid float value for {key_name}: {value!r}")
    try:
        parsed = float(value)
    except (TypeError, ValueError) as err:
        raise AirflowConfigException(f"Invalid float value for {key_name}: {value!r}") from err
    if not math.isfinite(parsed) or parsed <= 0:
        raise AirflowConfigException(f"Value for {key_name} must be a finite positive number; got {value!r}")
    return parsed


def _coerce_int(value: Any, *, default: int, key_name: str = "max_retries") -> int:
    """Convert a non-negative integer config value to ``int``."""
    if _is_unset(value):
        return default
    if isinstance(value, bool):
        raise AirflowConfigException(f"Invalid integer value for {key_name}: {value!r}")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as err:
        raise AirflowConfigException(f"Invalid integer value for {key_name}: {value!r}") from err
    if parsed < 0:
        raise AirflowConfigException(f"Value for {key_name} must be non-negative; got {value!r}")
    return parsed


def _validate_header_token(value: str, *, key_name: str) -> str:
    if "\r" in value or "\n" in value:
        raise AirflowConfigException(f"Invalid {key_name}: control characters are not allowed")
    return value


def _encode_api_key(api_key: Any) -> str:
    if isinstance(api_key, (tuple, list)) and len(api_key) == 2:
        raw = f"{api_key[0]}:{api_key[1]}"
        return base64.b64encode(raw.encode("utf-8")).decode("ascii")
    if isinstance(api_key, str):
        _validate_header_token(api_key, key_name="api_key")
        if ":" in api_key:
            return base64.b64encode(api_key.encode("utf-8")).decode("ascii")
        return api_key
    raise AirflowConfigException(
        f"Invalid api_key format: expected str or 2-tuple, got {type(api_key).__name__}"
    )


def _build_auth(
    opts: Mapping[str, Any],
    *,
    username: str | None,
    password: str | None,
    url_username: str | None,
    url_password: str | None,
) -> tuple[httpx2.Auth | None, dict[str, str]]:
    headers: dict[str, str] = {}
    api_key = opts.get("api_key")
    if api_key:
        headers["Authorization"] = f"ApiKey {_encode_api_key(api_key)}"
        return None, headers

    bearer_auth = opts.get("bearer_auth")
    if bearer_auth:
        if not isinstance(bearer_auth, str):
            raise AirflowConfigException(
                f"Invalid bearer_auth format: expected str, got {type(bearer_auth).__name__}"
            )
        headers["Authorization"] = f"Bearer {_validate_header_token(bearer_auth, key_name='bearer_auth')}"
        return None, headers

    basic = opts.get("basic_auth") or opts.get("http_auth")
    if basic:
        if isinstance(basic, (tuple, list)) and len(basic) == 2:
            return httpx2.BasicAuth(str(basic[0]), str(basic[1])), headers
        if isinstance(basic, str):
            _validate_header_token(basic, key_name="basic_auth")
            if ":" in basic:
                user, pwd = basic.split(":", 1)
                return httpx2.BasicAuth(user, pwd), headers
            # Base64 has no colon; a colon-less string is an already-encoded credential per provider.yaml.
            headers["Authorization"] = f"Basic {basic}"
            return None, headers
        raise AirflowConfigException(
            f"Invalid basic_auth format: expected str or 2-tuple, got {type(basic).__name__}"
        )

    if username or password:
        return httpx2.BasicAuth(username or "", password or ""), headers

    if url_username is not None or url_password is not None:
        return httpx2.BasicAuth(unquote(url_username or ""), unquote(url_password or "")), headers

    return None, headers


def _build_ssl_verify(opts: Mapping[str, Any], *, default_verify_certs: bool) -> ssl.SSLContext | bool:
    raw_verify = opts.get("verify_certs")
    if not _is_unset(raw_verify):
        verify_certs = _coerce_bool(raw_verify, key_name="verify_certs")
    else:
        verify_certs = default_verify_certs

    if not verify_certs:
        return False

    ca_certs = str(opts.get("ca_certs") or "").strip()
    raw_assert_hostname = opts.get("ssl_assert_hostname")
    disable_hostname_check = not _is_unset(raw_assert_hostname) and not _coerce_bool(
        raw_assert_hostname, key_name="ssl_assert_hostname"
    )
    if ca_certs or disable_hostname_check:
        if ca_certs and os.path.isdir(ca_certs):
            ctx = ssl.create_default_context(capath=ca_certs)
        else:
            ctx = ssl.create_default_context(cafile=ca_certs or None)
        if disable_hostname_check:
            ctx.check_hostname = False
        return ctx

    return True


def _validate_index_pattern(index: str) -> str:
    cleaned = index.strip()
    if not cleaned:
        raise ValueError("Search index pattern must not be empty.")
    if any(ch in cleaned for ch in ("/", "\\", "?", "#")):
        raise ValueError(f"Invalid search index pattern: {index!r}")
    if cleaned in (".", ".."):
        raise ValueError(f"Invalid search index pattern: {index!r}")
    return cleaned


class SearchHttpClient:
    """Minimal ``httpx2`` client covering ``POST /{index}/_search`` and ``POST /_bulk``."""

    def __init__(
        self,
        host: str,
        *,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        client_kwargs: Mapping[str, Any] | None = None,
        default_verify_certs: bool = True,
        es_compat_with: str | None = None,
        transport: httpx2.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        opts = dict(client_kwargs or {})
        formatted_host = format_url(host)
        parsed = urlparse(formatted_host)

        raw_use_ssl = opts.get("use_ssl")
        use_ssl = False if _is_unset(raw_use_ssl) else _coerce_bool(raw_use_ssl, key_name="use_ssl")
        scheme = "https" if parsed.scheme == "https" or use_ssl else "http"
        resolved_port = port if port is not None else parsed.port
        netloc = _format_host_port(str(parsed.hostname), resolved_port)
        base_path = parsed.path.rstrip("/")
        self.base_url = f"{scheme}://{netloc}{base_path}"

        auth, auth_headers = _build_auth(
            opts,
            username=username,
            password=password,
            url_username=parsed.username,
            url_password=parsed.password,
        )
        verify = _build_ssl_verify(opts, default_verify_certs=default_verify_certs)

        raw_compress = opts.get("http_compress")
        self.http_compress = (
            False if _is_unset(raw_compress) else _coerce_bool(raw_compress, key_name="http_compress")
        )
        if self.http_compress:
            auth_headers["Accept-Encoding"] = "gzip"

        compat = (es_compat_with or "").strip()
        if compat and not _COMPAT_MAJOR_RE.match(compat):
            raise AirflowConfigException(
                "[elasticsearch] es_compat_with must be a positive integer major version "
                f"(e.g. '7', '8', '9'); got {es_compat_with!r}."
            )
        if compat:
            self._json_mime = f"application/vnd.elasticsearch+json; compatible-with={compat}"
            self._ndjson_mime = f"application/vnd.elasticsearch+x-ndjson; compatible-with={compat}"
        else:
            self._json_mime = "application/json"
            self._ndjson_mime = "application/x-ndjson"

        raw_timeout = opts["timeout"] if not _is_unset(opts.get("timeout")) else opts.get("request_timeout")
        timeout_seconds = _coerce_float(raw_timeout, default=30.0, key_name="timeout")
        self._max_retries = _coerce_int(opts.get("max_retries"), default=3, key_name="max_retries")

        if not _is_unset(opts.get("retry_on_timeout")):
            self._retry_on_timeout = _coerce_bool(opts["retry_on_timeout"], key_name="retry_on_timeout")
        elif not _is_unset(opts.get("retry_timeout")):
            self._retry_on_timeout = _coerce_bool(opts["retry_timeout"], key_name="retry_timeout")
        else:
            self._retry_on_timeout = True

        self._sleep = sleep
        self._client = httpx2.Client(
            base_url=self.base_url,
            auth=auth,
            headers=auth_headers,
            verify=verify,
            timeout=httpx2.Timeout(timeout_seconds),
            transport=transport,
        )

    def _should_retry(self, exc: BaseException) -> bool:
        if isinstance(exc, _RetryableHttpStatusError):
            return True
        if isinstance(exc, httpx2.TimeoutException):
            return self._retry_on_timeout
        return isinstance(exc, httpx2.TransportError)

    def _post(
        self,
        path: str,
        *,
        content: bytes,
        content_type: str,
        params: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        headers = {
            "Accept": self._json_mime,
            "Content-Type": content_type,
        }
        payload = content
        if self.http_compress:
            payload = gzip.compress(content)
            headers["Content-Encoding"] = "gzip"

        retrying = Retrying(
            stop=stop_after_attempt(1 + self._max_retries),
            wait=wait_exponential(multiplier=0.5, min=0.5, max=10.0),
            retry=retry_if_exception(self._should_retry),
            sleep=self._sleep,
            reraise=True,
        )

        def _send() -> httpx2.Response:
            response = self._client.post(path, content=payload, headers=headers, params=params)
            if response.status_code in _RETRYABLE_STATUS_CODES:
                raise _RetryableHttpStatusError(response)
            return response

        try:
            return retrying(_send)
        except _RetryableHttpStatusError as err:
            return err.response
        except httpx2.HTTPError as err:
            raise SearchError(f"Request to {path} failed: {err}") from err

    def search(
        self,
        *,
        index: str,
        body: Mapping[str, Any],
        preference: str | None = None,
        source_includes: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Execute ``POST /{index}/_search`` and return the parsed JSON body."""
        validated_index = _validate_index_pattern(index)
        payload = dict(body)
        if source_includes is not None:
            payload["_source"] = list(source_includes)

        params = {"preference": preference} if preference else None
        path = f"/{quote(validated_index, safe=',*')}/_search"
        content = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        response = self._post(path, content=content, content_type=self._json_mime, params=params)

        if response.status_code == 404:
            raise SearchNotFoundError(
                f"Index pattern {validated_index!r} not found (HTTP 404): {response.text[:200]}"
            )
        if response.status_code >= 400:
            raise SearchError(
                f"Search failed on {validated_index!r} (HTTP {response.status_code}): {response.text[:200]}"
            )
        try:
            parsed_body = response.json()
        except ValueError as err:
            raise SearchError(
                f"Search on {validated_index!r} returned non-JSON response: {response.text[:200]}"
            ) from err
        if not isinstance(parsed_body, dict):
            raise SearchError(
                f"Search on {validated_index!r} returned unexpected JSON type {type(parsed_body).__name__}"
            )
        return parsed_body

    def bulk_index(self, *, target_index: str, documents: Sequence[Mapping[str, Any]]) -> None:
        """Index ``documents`` into ``target_index`` via ``POST /_bulk`` NDJSON."""
        if not documents:
            return

        action_line = json.dumps({"index": {"_index": target_index}}, separators=(",", ":"))
        lines: list[str] = []
        for doc in documents:
            lines.append(action_line)
            lines.append(json.dumps(doc, separators=(",", ":")))
        ndjson_bytes = ("\n".join(lines) + "\n").encode("utf-8")

        response = self._post("/_bulk", content=ndjson_bytes, content_type=self._ndjson_mime)
        if response.status_code >= 400:
            raise SearchBulkWriteError(
                f"Bulk index to {target_index!r} failed (HTTP {response.status_code})",
                errors=[{"status": response.status_code, "body": response.text[:200]}],
            )

        try:
            body = response.json()
        except ValueError as err:
            raise SearchBulkWriteError(
                f"Bulk index to {target_index!r} returned non-JSON response",
                errors=[{"status": response.status_code, "body": response.text[:200]}],
            ) from err
        if not isinstance(body, dict):
            raise SearchBulkWriteError(
                f"Bulk index to {target_index!r} returned unexpected JSON type {type(body).__name__}",
                errors=[{"status": response.status_code, "body": response.text[:200]}],
            )
        if body.get("errors"):
            failed_items = [
                item["index"]
                for item in body.get("items", [])
                if isinstance(item, dict) and isinstance(item.get("index"), dict) and "error" in item["index"]
            ]
            raise SearchBulkWriteError(
                f"Bulk upload failed for {len(failed_items)} log(s)",
                errors=failed_items,
            )

    def close(self) -> None:
        """Close the underlying ``httpx2.Client`` connection pool."""
        self._client.close()
