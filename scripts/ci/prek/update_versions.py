#!/usr/bin/env python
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
# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import re
from pathlib import Path

from common_prek_utils import AIRFLOW_ROOT_PATH, read_airflow_version


def update_version(pattern: re.Pattern, v: str, file_path: Path):
    print(f"Checking {pattern} in {file_path}")
    with file_path.open("r+") as f:
        file_content = f.read()
        if not pattern.search(file_content):
            raise RuntimeError(f"Pattern {pattern!r} doesn't found in {file_path!r} file")
        new_content = pattern.sub(rf"\g<1>{v}\g<2>", file_content)
        if file_content == new_content:
            return
        print("    Updated.")
        f.seek(0)
        f.truncate()
        f.write(new_content)


REPLACEMENTS: dict[str, list[str]] = {
    r"^(FROM apache\/airflow:(?:slim-)?).*($)": ["docker-stack-docs/docker-examples/extending/*/Dockerfile"],
    r"(apache\/airflow:)[^-]*(\-)": ["docker-stack-docs/entrypoint.rst", "docker-stack-docs/testing.rst"],
    r"^(export AIRFLOW_VERSION=\"?)[^\"\n]*(\"?)$": [
        "docker-stack-docs/docker-examples/customizing/add-build-essential-custom.sh",
        "docker-stack-docs/docker-examples/customizing/custom-sources.sh",
        "docker-stack-docs/docker-examples/customizing/pypi-dev-runtime-deps.sh",
        "docker-stack-docs/docker-examples/customizing/pypi-extras-and-deps.sh",
        "docker-stack-docs/docker-examples/customizing/pypi-selected-version.sh",
        "docker-stack-docs/docker-examples/customizing/selected-extras.sh",
        "docker-stack-docs/docker-examples/restricted/restricted_environments.sh",
    ],
    r"(`apache/airflow:(?:slim-)?)[0-9].*?((?:-pythonX.Y)?`)": ["docker-stack-docs/README.md"],
    r"(\(Assuming Airflow version `).*(`\))": ["docker-stack-docs/README.md"],
    r"(^version = \").*(\"$)": [
        "pyproject.toml",
        "airflow-core/pyproject.toml",
        "airflow-alias/pyproject.toml",
    ],
    r"(^.*\"apache-airflow-core==).*(\",$)": ["pyproject.toml", "airflow-alias/pyproject.toml"],
}


if __name__ == "__main__":
    version = read_airflow_version()
    print(f"Current version: {version}")
    for regexp, globs in REPLACEMENTS.items():
        for glob in globs:
            text_pattern = re.compile(regexp, flags=re.MULTILINE)
            files = list(AIRFLOW_ROOT_PATH.glob(glob))
            if not files:
                print(f"ERROR! No files matched on {glob}")
            for file in files:
                update_version(text_pattern, version, file)
