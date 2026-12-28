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

from typing import TYPE_CHECKING, TypeVar

import attrs

if TYPE_CHECKING:
    from airflow.dag_processing.bundles.base import BundleParseContext
    from airflow.sdk.coordinators._sidecar.jobs.parse import SidecarReply

ReplyT = TypeVar("ReplyT", bound="SidecarReply")


@attrs.define(kw_only=True)
class PostParseContext:
    """What the steps know besides the data of the Dag they run on."""

    bundle_name: str
    dag_file_rel_path: str
    bundle_config: BundleParseContext | None = None
    sidecar_results: dict[str, SidecarReply] = attrs.field(factory=dict)
    """What the Python sidecar answered the requests of the Dag with, by location."""

    def sidecar_result(self, location: str, reply_type: type[ReplyT]) -> ReplyT:
        """
        Return the answer of the Python sidecar to the request that the Dag made at *location*.

        :raises KeyError: when no step of the Dag asked for it.
        :raises TypeError: when the answer is not a *reply_type*.
        """
        try:
            result = self.sidecar_results[location]
        except KeyError:
            raise KeyError(f"No Python sidecar request at {location}") from None
        if not isinstance(result, reply_type):
            raise TypeError(
                f"The Python sidecar answered the request at {location} with a {type(result).__name__}, "
                f"not a {reply_type.__name__}"
            )
        return result
