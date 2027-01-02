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

from typing import Annotated
from uuid import UUID

from pydantic import Field, RootModel

from airflow.api_fastapi.common.types import DecodedJsonValue
from airflow.api_fastapi.core_api.base import BaseModel


class XComResponse(BaseModel):
    """XCom schema for responses with fields that are needed for Runtime."""

    key: str
    value: DecodedJsonValue
    """The returned XCom value in a JSON-compatible format."""


class GetXComSliceFilterParams(BaseModel):
    """Class to house slice params."""

    start: int | None = None
    stop: int | None = None
    step: int | None = None
    include_prior_dates: bool = False
    previous_iteration: bool = False


class GetXcomFilterParams(BaseModel):
    """
    Optional query params of Get XCom, selecting which value to read.

    ``map_index`` reads one task instance, and ``offset`` one value of a mapped
    task by position. Without them, the read returns the task's result: an
    unmapped task's value, or a mapped task's values as a list, as the slice
    endpoint returns them.

    With ``include_prior_dates``, an omitted ``map_index`` reads -1 instead,
    since the slice mixes earlier runs' values.
    """

    map_index: int | None = None
    include_prior_dates: bool = False
    offset: int | None = None
    previous_iteration: bool = False
    # The producer's region and pass, named explicitly instead of resolved from the reader's.
    region_id: UUID | None = None
    region_index: int | None = None


class XComSequenceIndexResponse(RootModel):
    """XCom schema with minimal structure for index-based access."""

    root: DecodedJsonValue


class XComSequenceSliceResponse(RootModel):
    """XCom schema with minimal structure for slice-based access."""

    root: list[DecodedJsonValue]


#: Most keys one request may name: bounds the query and the response the API server builds for it.
MAX_XCOM_KEYS_PER_REQUEST = 1024


class XComKeysRequest(BaseModel):
    """Request body for fetching multiple XCom values by key list in a single query."""

    keys: Annotated[list[str], Field(max_length=MAX_XCOM_KEYS_PER_REQUEST)]
