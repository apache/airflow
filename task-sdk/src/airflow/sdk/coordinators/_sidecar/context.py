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
"""What the Python sidecar process gives the handlers of its jobs."""

from __future__ import annotations

from typing import TYPE_CHECKING

import attrs

if TYPE_CHECKING:
    from airflow.sdk.bases.xcom import BaseXCom


@attrs.define
class SidecarContext:
    """
    The state of one Python sidecar process, which all its jobs share.

    A job that keeps state between calls, such as a cache, keeps it on a field here, so that the state lives
    and dies with the process. A restarted sidecar starts from a new context.
    """

    _xcom: type[BaseXCom] | None = None

    @property
    def xcom(self) -> type[BaseXCom]:
        """
        The XCom backend of the task.

        :raises RuntimeError: in a sidecar that runs no XCom job, such as the one of a Dag file parse.
        """
        if self._xcom is None:
            raise RuntimeError("This Python sidecar has no XCom backend")
        return self._xcom
