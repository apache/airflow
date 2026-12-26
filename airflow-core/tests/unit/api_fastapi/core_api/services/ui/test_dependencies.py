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

import sys
from itertools import pairwise

import pytest

from airflow.api_fastapi.core_api.services.ui.dependencies import extract_single_connected_component


@pytest.mark.parametrize("node_id", ["0", "c"], ids=["deep-chain", "separate-component"])
def test_filter_graph_with_deep_dependency_chain(node_id):
    chain = [{"id": str(i)} for i in range(sys.getrecursionlimit() + 1)]
    chain_edges = [{"source_id": a["id"], "target_id": b["id"]} for a, b in pairwise(chain)]
    cycle = [{"id": name} for name in ("c", "a", "b")]
    cycle_edges = [
        {"source_id": "a", "target_id": "b"},
        {"source_id": "b", "target_id": "c"},
        {"source_id": "c", "target_id": "a"},
    ]

    graph = extract_single_connected_component(node_id, chain + cycle, chain_edges + cycle_edges)

    if node_id == "0":
        assert graph == {"nodes": chain, "edges": chain_edges}
    else:
        assert graph == {"nodes": cycle, "edges": cycle_edges}
