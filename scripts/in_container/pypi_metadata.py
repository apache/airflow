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

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import local
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import requests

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

    client = getattr(_worker, "session", requests)
    return client.get(f"https://pypi.org/pypi/{distribution}/json", timeout=60)
