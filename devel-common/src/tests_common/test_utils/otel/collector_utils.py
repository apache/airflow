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
"""Helpers for reaching the OTel collector of the breeze integration and reading the metrics it exposes."""

from __future__ import annotations

import logging
import socket
import time
from collections import defaultdict

import requests

log = logging.getLogger(__name__)

# The otel-collector is assigned a fixed container_name in the compose file,
# so the name is the same in every worktree.
OTEL_COLLECTOR_HOST = "breeze-otel-collector"
# OTLP http receiver.
OTEL_COLLECTOR_PORT = 4318
# Prometheus exporter that exposes the received metrics.
OTEL_COLLECTOR_METRICS_PORT = 8889


def wait_for_otel_collector(host: str, port: int, timeout: int = 120) -> None:
    """
    Wait for the OTel collector to be reachable before running tests.

    This prevents flaky test failures caused by transient DNS resolution issues
    (e.g., 'Temporary failure in name resolution' for breeze-otel-collector).

    Note: If the collector is not reachable after timeout, logs a warning but
    does not fail - allows tests to run and fail naturally if needed.
    """
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            # Test DNS resolution and TCP connectivity
            with socket.create_connection((host, port), timeout=5):
                pass
            log.info("OTel collector at %s:%d is reachable.", host, port)
            return
        except (socket.gaierror, TimeoutError, OSError) as e:
            last_error = e
            log.debug(
                "OTel collector at %s:%d not reachable: %s. Retrying...",
                host,
                port,
                e,
            )
            time.sleep(2)
    log.warning(
        "OTel collector at %s:%d is not reachable after %ds. Last error: %s. "
        "Tests will proceed but may fail if collector is required.",
        host,
        port,
        timeout,
        last_error,
    )


def process_collector_metrics(collector_metrics: str, service_name: str) -> dict[str, list[float]]:
    """
    Parse the metrics the collector exposes for ``service_name`` into ``{metric_name: [values]}``.

    Names are kept exactly as the collector renders them, so a histogram's ``_count``, ``_sum``
    and ``_bucket`` are separate names.
    """
    values: dict[str, list[float]] = defaultdict(list)
    for line in collector_metrics.splitlines():
        name, _, rest = line.strip().partition("{")
        # The collector renders the service name as the ``job`` attribute.
        if not rest or f'job="{service_name}"' not in rest:
            continue
        values[name].append(float(rest.rsplit(" ", 1)[1]))
    return values


def read_metrics_from_collector(service_name: str) -> dict[str, list[float]]:
    """Fetch the metrics the collector exposes for ``service_name`` and build a dictionary with them."""
    collector_metrics = requests.get(
        f"http://{OTEL_COLLECTOR_HOST}:{OTEL_COLLECTOR_METRICS_PORT}/metrics", timeout=10
    ).text
    return process_collector_metrics(collector_metrics, service_name)
