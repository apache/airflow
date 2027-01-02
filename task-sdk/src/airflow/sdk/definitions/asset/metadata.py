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

from typing import TYPE_CHECKING

import attrs

if TYPE_CHECKING:
    from pydantic.types import JsonValue

    from airflow.sdk.definitions.asset import Asset, AssetAlias

__all__ = ["Metadata"]


@attrs.define(init=True)
class Metadata:
    """Metadata to attach to an AssetEvent."""

    asset: Asset
    extra: dict[str, JsonValue] = attrs.field(factory=dict)
    alias: AssetAlias | None = None
    partition_keys: str | list[str] | None = None

    def __attrs_post_init__(self) -> None:
        # Alias events carry no partition key, so the keys would be dropped without an error.
        if self.alias is not None and self.partition_keys is not None:
            raise TypeError(
                "partition_keys cannot be combined with alias; "
                "partition keys can only be attached to a concrete asset."
            )
