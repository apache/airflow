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
Settings of the Calendar Manager provider.

The provider's settings, in the ``[calendarmanager]`` section of the Airflow configuration (or the matching
``AIRFLOW__CALENDARMANAGER__<OPTION>`` environment variables). Read on every call, so a change applies without
re-importing anything.
"""

from __future__ import annotations

SECTION = "calendarmanager"


def get(option: str, fallback: str = "") -> str:
    from airflow.providers.common.compat.sdk import conf

    return (conf.get(SECTION, option, fallback=fallback) or "").strip()


def data_dir() -> str:
    """``[calendarmanager] data_dir``: a directory every Airflow component mounts, or empty."""
    return get("data_dir")


def store() -> str:
    """``[calendarmanager] store``: ``database``, ``files``, or empty to choose from ``data_dir``."""
    return get("store").lower()


def refresh_seconds() -> str:
    """``[calendarmanager] refresh_seconds``: how often a process re-reads the saved schedules."""
    return get("refresh_seconds", "5")
