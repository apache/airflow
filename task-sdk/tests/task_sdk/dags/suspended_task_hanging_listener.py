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
"""Tasks that defer or are rescheduled, with a listener that never returns before the task process stops."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.listeners import hookimpl
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.exceptions import AirflowRescheduleException
from airflow.sdk.listener import get_listener_manager

# Tests that parse the whole folder also register the listener; it only hangs after these tasks.
_suspending = False


class MarkOnKillOperator(BaseOperator):
    def on_kill(self):
        Path(os.environ["ON_KILL_MARKER"]).touch()


class DeferringOperator(MarkOnKillOperator):
    def execute(self, context):
        global _suspending
        _suspending = True
        self.defer(trigger=TimeDeltaTrigger(timedelta(hours=1)), method_name="execute_complete")


class ReschedulingOperator(MarkOnKillOperator):
    def execute(self, context):
        global _suspending
        _suspending = True
        raise AirflowRescheduleException(datetime.now(tz=UTC) + timedelta(hours=1))


class HangingListener:
    @hookimpl
    def before_stopping(self, component):
        if _suspending:
            time.sleep(30)


get_listener_manager().add_listener(HangingListener())

with DAG(dag_id="suspended_task_hanging_listener"):
    DeferringOperator(task_id="defer")
    ReschedulingOperator(task_id="reschedule")
