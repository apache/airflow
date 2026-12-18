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
"""A Dag scheduled on an asset watcher, whose own log the remote logging tests read back."""

from __future__ import annotations

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import DAG, Asset, AssetWatcher

# The tests create this file in the triggerer's container, and the watcher logs that it found and deleted it.
WATCHED_FILE = "/tmp/asset_watcher_logs_e2e"

watched_asset = Asset(
    "asset_watcher_logs_e2e",
    watchers=[
        AssetWatcher(
            name="asset_watcher_logs_e2e",
            trigger=FileDeleteTrigger(filepath=WATCHED_FILE, poke_interval=1),
        )
    ],
)

with DAG(
    "example_asset_watcher_logs",
    schedule=[watched_asset],
    tags=["asset-watcher-logs"],
):
    EmptyOperator(task_id="empty")
