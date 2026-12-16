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

from uuid import UUID

from pydantic import JsonValue, RootModel

from airflow.api_fastapi.core_api.base import BaseModel


class XComResponse(BaseModel):
    """XCom schema for responses with fields that are needed for Runtime."""

    key: str
    value: JsonValue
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

    ``try_number`` reads the value the task pushed in that attempt, current or
    archived, instead of its current attempt.
    """

    map_index: int | None = None
    include_prior_dates: bool = False
    offset: int | None = None
    previous_iteration: bool = False
    # The producer's region and pass, named explicitly instead of resolved from the reader's.
    region_id: UUID | None = None
    region_index: int | None = None
    try_number: int | None = None


class XComSequenceIndexResponse(RootModel):
    """XCom schema with minimal structure for index-based access."""

    root: JsonValue


class XComSequenceSliceResponse(RootModel):
    """XCom schema with minimal structure for slice-based access."""

    root: list[JsonValue]
