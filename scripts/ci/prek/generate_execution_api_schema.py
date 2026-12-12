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
"""Generate the Execution API OpenAPI schema and print JSON to stdout.

Run with the working directory at the repo root. With no arguments this prints
the newest version, which ``check_execution_api_versions.py`` compares.
``--version YYYY-MM-DD`` prints one version. ``--all`` prints every version,
keyed by date.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--version", metavar="YYYY-MM-DD", help="Print this version only.")
    group.add_argument("--all", action="store_true", help="Print every version, keyed by date.")
    return parser.parse_args(argv)


def _fetch_schema(client, version: str) -> dict:
    response = client.get(f"http://localhost/openapi.json?version={version}")
    response.raise_for_status()
    return response.json()


def generate_schema(version: str | None, *, all_versions: bool) -> dict:
    """Return one OpenAPI document, or a mapping of version to document."""
    # Keep this import compatible with the target branch: the version check runs this
    # generator against both checkouts.
    os.environ["_AIRFLOW__AS_LIBRARY"] = "1"
    sys.path.insert(0, str(Path("airflow-core/src").resolve()))

    import httpx2

    from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI

    api = InProcessExecutionAPI()
    versions = [str(value) for value in api.app.versions.version_values]
    if not versions:
        raise SystemExit("Execution API has no versions.")
    client = httpx2.Client(transport=api.transport)
    try:
        if all_versions:
            return {item: _fetch_schema(client, item) for item in versions}
        chosen = version or versions[0]
        if chosen not in versions:
            raise SystemExit(f"Unknown Execution API version: {chosen}")
        return _fetch_schema(client, chosen)
    finally:
        client.close()


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    print(json.dumps(generate_schema(args.version, all_versions=args.all)))


if __name__ == "__main__":
    main()
