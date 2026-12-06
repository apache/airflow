#!/usr/bin/env python3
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
from pathlib import Path

from common_prek_utils import AIRFLOW_PROVIDERS_ROOT_PATH, AIRFLOW_ROOT_PATH, run_command

if __name__ not in ("__main__", "__mp_main__"):
    raise SystemExit(
        "This file is intended to be executed as an executable program. You cannot use it as a module."
        f"To run this script, run the ./{__file__} command"
    )

if __name__ == "__main__":
    www = (
        AIRFLOW_PROVIDERS_ROOT_PATH
        / "calendarmanager"
        / "src"
        / "airflow"
        / "providers"
        / "calendarmanager"
        / "plugins"
        / "www"
    )
    relative = www.relative_to(AIRFLOW_ROOT_PATH)
    files = [
        file[len(relative.as_posix()) + 1 :] for file in sys.argv[1:] if Path(file).is_relative_to(relative)
    ]
    run_command(["pnpm", "install", "--frozen-lockfile", "--config.confirmModulesPurge=false"], cwd=www)
    if files:
        run_command(["pnpm", "eslint", "--fix", *files], cwd=www)
        run_command(["pnpm", "prettier", "--write", *files], cwd=www)
    run_command(["pnpm", "tsc", "--noEmit"], cwd=www)
