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
Steps the Dag processor runs on each Dag a language SDK serialized, before it is stored.

A step changes the raw Dag data before it is validated, or checks and adjusts the Dag after. To add work that
every language needs, add a step to one of the tuples here instead of editing the processor.
"""

from __future__ import annotations

from airflow.dag_processing.post_parse.context import PostParseContext
from airflow.dag_processing.post_parse.sidecar import DagRequests, SidecarBatch, collect_requests
from airflow.dag_processing.post_parse.steps import (
    POST_VALIDATE_STEPS,
    PRE_VALIDATE_STEPS,
    RawDagStep,
    SerializedDagStep,
    run_steps,
)

__all__ = [
    "POST_VALIDATE_STEPS",
    "PRE_VALIDATE_STEPS",
    "DagRequests",
    "PostParseContext",
    "RawDagStep",
    "SerializedDagStep",
    "SidecarBatch",
    "collect_requests",
    "run_steps",
]
