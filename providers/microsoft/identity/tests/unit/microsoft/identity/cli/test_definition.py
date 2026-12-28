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

from airflow.providers.microsoft.identity.cli.definition import get_microsoft_identity_cli_commands
from airflow.providers.microsoft.identity.get_provider_info import get_provider_info


def test_cli_commands_are_declared():
    assert get_provider_info()["cli"] == [
        "airflow.providers.microsoft.identity.cli.definition.get_microsoft_identity_cli_commands"
    ]
    assert get_microsoft_identity_cli_commands() == []
