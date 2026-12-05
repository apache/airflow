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

import json

import pytest

from airflow.providers.common.compat.openlineage.facet import TagsRunFacet, TagsRunFacetFields


def test_tags_survive_run_facet_merge():
    event = pytest.importorskip("openlineage.client.event_v2")
    serde = pytest.importorskip("openlineage.client.serde")
    utils = pytest.importorskip("airflow.providers.openlineage.utils.utils")
    workload = TagsRunFacet(
        tags=[TagsRunFacetFields(key="airflow.workload.pod.name", value="actual-pod", source="KPO")]
    )
    custom = TagsRunFacet(tags=[TagsRunFacetFields(key="team", value="analytics", source="custom")])

    merged = utils.merge_run_facets({"tags": workload}, {"tags": custom})
    run = event.Run(runId="00000000-0000-4000-8000-000000000000", facets=merged)

    assert json.loads(serde.Serde.to_json(run))["facets"]["tags"]["tags"] == [
        {"key": "airflow.workload.pod.name", "value": "actual-pod", "source": "KPO"},
        {"key": "team", "value": "analytics", "source": "custom"},
    ]


def test_tags_are_detached_from_adapter_inputs():
    serde = pytest.importorskip("openlineage.client.serde")
    adapter = pytest.importorskip("airflow.providers.openlineage.plugins.adapter")
    tags = TagsRunFacet(tags=[TagsRunFacetFields(key="team", value="analytics", source="custom")])

    run = adapter.OpenLineageAdapter._build_run(
        run_id="00000000-0000-4000-8000-000000000000", run_facets={"tags": tags}
    )
    run.facets["tags"].tags[0].value = "redacted"

    assert json.loads(serde.Serde.to_json(run))["facets"]["tags"]["tags"][0]["value"] == "redacted"
    assert tags.tags[0].value == "analytics"
