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
"""PyPI metadata lookups for in-container constraints generation."""

from __future__ import annotations

import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from threading import local
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import requests

MAX_ATTEMPTS = 4
logger = logging.getLogger(__name__)
_worker = local()


@contextmanager
def open_pypi_executor(max_workers: int) -> Iterator[ThreadPoolExecutor]:
    """Reuse a session per worker and close all sessions after the workers finish."""
    import requests

    sessions: list[requests.Session] = []

    def init_worker() -> None:
        _worker.session = requests.Session()
        sessions.append(_worker.session)

    try:
        with ThreadPoolExecutor(max_workers=max_workers, initializer=init_worker) as executor:
            yield executor
    finally:
        for session in sessions:
            session.close()


def fetch_pypi_metadata(distribution: str) -> requests.Response:
    import requests
    from urllib3.exceptions import InvalidHeader
    from urllib3.util import Retry

    client = getattr(_worker, "session", requests)
    url = f"https://pypi.org/pypi/{distribution}/json"
    attempt = 1
    while True:
        retry_after = None
        try:
            response = client.get(url, timeout=60)
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:
            # Requests wraps both TLS handshake EOFs and permanent certificate errors in SSLError.
            if attempt == MAX_ATTEMPTS or (
                isinstance(exc, requests.exceptions.SSLError)
                and "UNEXPECTED_EOF_WHILE_READING" not in str(exc)
            ):
                raise
            reason = type(exc).__name__
        else:
            if attempt == MAX_ATTEMPTS or response.status_code not in (429, 500, 502, 503, 504):
                return response
            reason = f"HTTP {response.status_code}"
            if header := response.headers.get("Retry-After"):
                with suppress(InvalidHeader):
                    retry_after = Retry().parse_retry_after(header)

        delay = min(30, retry_after) if retry_after is not None else 2 ** (attempt - 1) + random.random()
        logger.warning(
            "PyPI lookup for %s failed (%s), retrying in %.1fs (attempt %d/%d)",
            distribution,
            reason,
            delay,
            attempt + 1,
            MAX_ATTEMPTS,
        )
        time.sleep(delay)
        attempt += 1
