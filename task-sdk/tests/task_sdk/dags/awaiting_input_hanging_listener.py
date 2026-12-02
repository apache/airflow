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
"""A task that parks to wait for input, with a listener that never returns from the park."""

from __future__ import annotations

import os
import time
from datetime import timedelta
from pathlib import Path

from airflow.listeners import hookimpl
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.exceptions import TaskAwaitingInput
from airflow.sdk.listener import get_listener_manager


class ParkingOperator(BaseOperator):
    def execute(self, context):
        raise TaskAwaitingInput(method_name="execute_complete", timeout=timedelta(hours=1))

    def on_kill(self):
        Path(os.environ["ON_KILL_MARKER"]).touch()


class HangingListener:
    @hookimpl
    def on_task_instance_awaiting_input(self, previous_state, task_instance):
        time.sleep(30)


get_listener_manager().add_listener(HangingListener())

with DAG(dag_id="awaiting_input_hanging_listener"):
    ParkingOperator(task_id="park")
