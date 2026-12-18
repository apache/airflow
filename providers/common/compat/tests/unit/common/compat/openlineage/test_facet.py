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

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Job, Run, RunEvent, RunState
from openlineage.client.serde import Serde
from openlineage.client.transport.file import FileConfig, FileTransport

from airflow.providers.common.compat.openlineage.facet import TagsRunFacet, TagsRunFacetFields
from airflow.providers.openlineage.plugins.adapter import OpenLineageAdapter
from airflow.providers.openlineage.utils.utils import merge_run_facets


def test_tags_survive_run_facet_merge():
    workload = TagsRunFacet(
        tags=[TagsRunFacetFields(key="airflow.workload.pod.name", value="actual-pod", source="KPO")]
    )
    custom = TagsRunFacet(tags=[TagsRunFacetFields(key="team", value="analytics", source="custom")])

    merged = merge_run_facets({"tags": workload}, {"tags": custom})
    run = Run(runId="00000000-0000-4000-8000-000000000000", facets=merged)

    assert json.loads(Serde.to_json(run))["facets"]["tags"]["tags"] == [
        {"key": "airflow.workload.pod.name", "value": "actual-pod", "source": "KPO"},
        {"key": "team", "value": "analytics", "source": "custom"},
    ]


def test_tags_are_detached_from_adapter_inputs(tmp_path, monkeypatch):
    config_path = tmp_path / "openlineage.json"
    config_path.write_text("{}")
    monkeypatch.setenv("OPENLINEAGE_CONFIG", str(config_path))
    events_path = tmp_path / "events.jsonl"
    client = OpenLineageClient(
        transport=FileTransport(FileConfig(log_file_path=str(events_path), append=True)),
        config={"tags": {"run": {"configured": "present"}}},
    )
    tags = TagsRunFacet(tags=[TagsRunFacetFields(key="team", value="analytics", source="custom")])
    facets = {"tags": tags}
    run_event = RunEvent(
        eventType=RunState.COMPLETE,
        eventTime="2024-01-01T00:00:00+00:00",
        run=Run(runId="00000000-0000-4000-8000-000000000000", facets=facets),
        job=Job(namespace="ns", name="job"),
    )
    try:
        OpenLineageAdapter(client).emit(run_event)
    finally:
        client.close()

    payload = json.loads(events_path.read_text())
    assert payload["eventType"] == "COMPLETE"
    emitted_tags = payload["run"]["facets"]["tags"]["tags"]
    assert {"key": "team", "value": "analytics", "source": "custom"} in emitted_tags
    assert {"key": "configured", "value": "present", "source": "USER"} in emitted_tags
    assert any(tag["key"] == "openlineage_client_version" for tag in emitted_tags)
    assert facets["tags"] is tags
    assert [(tag.key, tag.value, tag.source) for tag in tags.tags] == [("team", "analytics", "custom")]
