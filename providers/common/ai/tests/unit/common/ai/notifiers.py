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
"""Real notifiers for tests of the Human-in-the-loop pauses: they are copied and rendered as in a task."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from airflow.providers.common.compat.notifier import BaseNotifier


class RecordingNotifier(BaseNotifier):
    """Keep each rendered ``message`` in ``sent`` instead of delivering it."""

    template_fields: Sequence[str] = ("subject", "message")

    def __init__(self, *, subject: str | None = None, message: str = "{{ task.subject }}: {{ task.body }}"):
        super().__init__()
        self.subject = subject
        self.message = message
        self.sent: list[str] = []

    def notify(self, context):
        self.sent.append(self.message)


class CallbackNotifier(BaseNotifier):
    """Run ``callback(context)`` as the delivery, so a test can record a notification or fail it."""

    def __init__(self, callback: Callable[[Any], Any]):
        super().__init__()
        self.callback = callback

    def notify(self, context):
        self.callback(context)
