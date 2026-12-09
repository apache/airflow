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
"""What the Python sidecar process gives its jobs, and the shape of what they give back."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import attrs
from pydantic import BaseModel

if TYPE_CHECKING:
    from airflow.sdk.bases.xcom import BaseXCom

SidecarCallHandler = Callable[[Any], BaseModel]
"""The function that runs one call, and returns its reply."""


@attrs.define
class SidecarContext:
    """
    The state of one Python sidecar process, which all its jobs share.

    A job that keeps state between calls, such as a cache, keeps it on a field here, so that the state lives
    and dies with the process. A restarted sidecar starts from a new context.
    """

    xcom: type[BaseXCom]
    """The XCom backend of the task."""
