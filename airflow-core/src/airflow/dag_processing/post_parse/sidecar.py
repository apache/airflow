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
What the steps of a Dag file ask the parse-time Python sidecar, and how its answers get back to each Dag.

The Dag processor collects the requests of every Dag in the file, drops the ones that differ only in where
they sit, and sends the rest in one call. A step then reads its answer with ``PostParseContext.sidecar_result``.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import attrs
from pydantic import ValidationError

from airflow.sdk.coordinators._sidecar.jobs.parse import RequestError
from airflow.serialization.lang_sdk.helpers import describe_validation_error

if TYPE_CHECKING:
    from collections.abc import Sequence

    from airflow.dag_processing.post_parse.steps import RawDagStep
    from airflow.sdk.coordinators._sidecar.jobs.parse import SidecarReply, SidecarRequest
    from airflow.serialization.serialized_objects import LazyDeserializedDAG


@attrs.define
class DagRequests:
    """What the steps ask the Python sidecar about one Dag, and every value of it that they cannot ask about."""

    by_location: dict[str, SidecarRequest] = attrs.field(factory=dict, init=False)
    errors: list[str] = attrs.field(factory=list, init=False)

    def add(self, request_type: type[SidecarRequest], location: str, value: Any) -> None:
        """
        Ask about the *value* that the runtime wrote at *location*, a JSON pointer from the ``dag`` object.

        A *value* that does not have the fields of *request_type* is an error of the Dag.
        """
        try:
            request = request_type.model_validate(
                {**value, "location": location} if isinstance(value, dict) else value
            )
        except ValidationError as e:
            self.errors.append(describe_validation_error(e, request_type.subject, location))
            return
        if location in self.by_location:
            self.errors.append(f"Two Python sidecar requests point at {location}")
            return
        self.by_location[location] = request


@attrs.define
class SidecarBatch:
    """What the steps ask about each Dag of a file, in the order of the Dags, to send in one call."""

    _dag_requests: list[DagRequests] = attrs.field(factory=list, init=False)
    _requests: list[SidecarRequest] = attrs.field(factory=list, init=False)
    _index_by_identity: dict[str, int] = attrs.field(factory=dict, init=False)
    _result_indexes: list[dict[str, int]] = attrs.field(factory=list, init=False)

    @property
    def requests(self) -> list[SidecarRequest]:
        """The requests to send, without the ones that differ only in their location."""
        return list(self._requests)

    def add_dag_requests(self, requests: DagRequests) -> None:
        self._dag_requests.append(requests)
        indexes: dict[str, int] = {}
        for location, request in requests.by_location.items():
            identity = _get_identity(request)
            if identity not in self._index_by_identity:
                self._index_by_identity[identity] = len(self._requests)
                self._requests.append(request)
            indexes[location] = self._index_by_identity[identity]
        self._result_indexes.append(indexes)

    def get_dag_results(
        self, position: int, results: Sequence[SidecarReply | RequestError]
    ) -> dict[str, SidecarReply]:
        """
        Return the answers to the Dag at this *position* in the file, by location.

        :param results: the answer to each of ``requests``, in their order.
        :raises ValueError: naming each value of the Dag that a step or the sidecar refused.
        """
        if len(results) != len(self._requests):
            raise ValueError(f"Expected {len(self._requests)} sidecar results, got {len(results)}")
        dag = self._dag_requests[position]
        answers: dict[str, SidecarReply] = {}
        errors = list(dag.errors)
        for location, index in self._result_indexes[position].items():
            request, result = dag.by_location[location], results[index]
            if isinstance(result, RequestError):
                errors.append(f"Invalid {request.subject} at {location}: {result.error}")
            else:
                answers[location] = result
        if errors:
            raise ValueError("\n".join(errors))
        return answers


def _get_identity(request: SidecarRequest) -> str:
    return json.dumps(request.model_dump(mode="json", exclude={"location"}), sort_keys=True)


def collect_requests(dags: Sequence[LazyDeserializedDAG], steps: Sequence[RawDagStep]) -> SidecarBatch:
    """Collect what the *steps* ask of the sidecar for every Dag, which is nothing for most files."""
    batch = SidecarBatch()
    for dag in dags:
        requests = DagRequests()
        for step in steps:
            try:
                step.collect_sidecar_requests(dag.data, requests)
            except Exception as e:
                requests.errors.append(f"{type(e).__name__}: {e}")
        batch.add_dag_requests(requests)
    return batch
