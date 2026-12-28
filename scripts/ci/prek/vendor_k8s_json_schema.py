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
#   "requests==2.32.3",
# ]
# ///
from __future__ import annotations

import json
import time
from collections.abc import Iterator

import requests
from common_prek_utils import AIRFLOW_ROOT_PATH

K8S_DEFINITIONS = (
    "https://raw.githubusercontent.com/yannh/kubernetes-json-schema"
    "/master/v1.31.0-standalone-strict/_definitions.json"
)
VALUES_SCHEMA_FILE = AIRFLOW_ROOT_PATH / "chart/values.schema.json"
REQUEST_TIMEOUT_SECONDS = 30
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 1
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


def find_refs(props: dict) -> Iterator[str]:
    for value in props.values():
        if "$ref" in value:
            yield value["$ref"]

        if "items" in value:
            if "$ref" in value["items"]:
                yield value["items"]["$ref"]

        if "properties" in value:
            yield from find_refs(value["properties"])


def get_remote_schema(url: str) -> dict:
    for attempt in range(MAX_RETRIES + 1):
        try:
            response = requests.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == MAX_RETRIES:
                raise
        else:
            if response.status_code not in RETRYABLE_STATUS_CODES:
                response.raise_for_status()
                return response.json()
            if attempt == MAX_RETRIES:
                response.raise_for_status()

        time.sleep(RETRY_BACKOFF_SECONDS * 2**attempt)

    raise RuntimeError("Unreachable retry state")


def main() -> None:
    with open(VALUES_SCHEMA_FILE) as f:
        schema = json.load(f)

    schema["definitions"] = {
        k: v for k, v in schema.get("definitions", {}).items() if not k.startswith("io.k8s")
    }

    defs = get_remote_schema(K8S_DEFINITIONS)

    refs = set(find_refs(schema["properties"]))

    for _ in range(15):
        starting_refs = refs
        for ref in refs:
            ref_id = ref.split("/")[-1]
            remote_def = defs["definitions"].get(ref_id)
            if remote_def:
                schema["definitions"][ref_id] = remote_def
        refs = set(find_refs(schema["definitions"]))
        if refs == starting_refs:
            break
    else:
        raise SystemExit("Wasn't able to find all nested references in 15 cycles")

    schema["definitions"] = dict(sorted(schema["definitions"].items()))

    with open(VALUES_SCHEMA_FILE, "w") as f:
        json.dump(schema, f, indent=4)
        f.write("\n")


if __name__ == "__main__":
    main()
