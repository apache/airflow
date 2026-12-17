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
import os
from contextlib import contextmanager

import pytest
from openlineage.client import OpenLineageClient
from openlineage.client.transport.file import FileConfig, FileTransport


@pytest.fixture
def create_file_transport_client(tmp_path):
    @contextmanager
    def create_client(config):
        config_path = tmp_path / "openlineage.json"
        config_path.write_text("{}")
        os.environ["OPENLINEAGE_CONFIG"] = str(config_path)
        events_path = tmp_path / "events.jsonl"
        client = OpenLineageClient(
            transport=FileTransport(FileConfig(log_file_path=str(events_path), append=True)),
            config=config,
        )

        def read_events():
            return [json.loads(line) for line in events_path.read_text().splitlines()]

        try:
            yield client, read_events
        finally:
            client.close()

    return create_client
