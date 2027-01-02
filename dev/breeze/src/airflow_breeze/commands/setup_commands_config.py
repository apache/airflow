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

SETUP_COMMANDS: dict[str, str | list[str]] = {
    "name": "Setup",
    "commands": [
        "autocomplete",
        "add-worktree",
        "self-upgrade",
        "cleanup",
        "config",
        "check-all-params-in-groups",
        "regenerate-command-images",
        "synchronize-local-mounts",
        "command-hash-export",
        "version",
    ],
}
SETUP_PARAMETERS: dict[str, list[dict[str, str | list[str]]]] = {
    "breeze setup check-all-params-in-groups": [
        {
            "name": "Check all params in groups flags",
            "options": [
                "--command",
            ],
        }
    ],
    "breeze setup self-upgrade": [
        {
            "name": "Self-upgrade flags",
            "options": [
                "--use-current-airflow-sources",
            ],
        }
    ],
    "breeze setup add-worktree": [],
    "breeze setup autocomplete": [
        {
            "name": "Setup autocomplete flags",
            "options": [
                "--force",
            ],
        },
    ],
    "breeze setup config": [
        {
            "name": "Config flags",
            "options": [
                "--python",
                "--backend",
                "--postgres-version",
                "--mysql-version",
                "--terminal-multiplexer",
                "--auth-manager",
                "--llm-model",
                "--cheatsheet",
                "--asciiart",
                "--colour",
                "--worktree-isolation",
                "--podman",
            ],
        },
    ],
    "breeze setup regenerate-command-images": [
        {
            "name": "Image regeneration option",
            "options": [
                "--force",
                "--command",
                "--check-only",
            ],
        },
    ],
    "breeze setup synchronize-local-mounts": [],
    "breeze setup version": [],
}
