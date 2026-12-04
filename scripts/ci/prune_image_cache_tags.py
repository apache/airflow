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
"""
Prune the image-input-keyed build cache tags of a branch's CI and PROD images.

Builds write their registry cache both to ``cache-<platform>`` and to ``cache-<platform>-<key>``,
where the key hashes the inputs of the lower image layers (breeze's ``IMAGE_CACHE_KEY_INPUTS``).
Every change to those inputs leaves a keyed tag behind; this keeps the newest few per image and
platform and deletes the package versions of the rest. A version that carries any other tag - the
plain cache tag can point at the same manifest - is never deleted.

Run by ``.github/workflows/refresh-image-registry-cache.yml`` with ``gh`` authenticated through
``GH_TOKEN``, which needs ``packages: write`` and admin access of the repository to the packages.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import urllib.parse
from typing import Any

KEYED_CACHE_TAG = re.compile(r"^cache-(?P<platform>linux-(?:amd64|arm64))-[0-9a-f]{12}$")


def select_versions_to_delete(versions: list[dict[str, Any]], keep: int) -> list[dict[str, Any]]:
    """Return the package versions holding only keyed cache tags beyond the newest ``keep`` per platform."""
    kept_per_platform: dict[str, int] = {}
    to_delete = []
    for version in sorted(versions, key=lambda v: v["updated_at"], reverse=True):
        tags = version.get("metadata", {}).get("container", {}).get("tags", [])
        matches = [KEYED_CACHE_TAG.match(tag) for tag in tags]
        if not tags or not all(matches):
            continue
        platforms = {match["platform"] for match in matches if match}
        if len(platforms) != 1:
            continue
        platform = platforms.pop()
        kept_per_platform[platform] = kept_per_platform.get(platform, 0) + 1
        if kept_per_platform[platform] > keep:
            to_delete.append(version)
    return to_delete


def get_package_path(owner: str, package: str) -> str:
    return f"/orgs/{owner}/packages/container/{urllib.parse.quote(package, safe='')}"


def list_versions(owner: str, package: str) -> list[dict[str, Any]] | None:
    result = subprocess.run(
        ["gh", "api", "--paginate", "--slurp", f"{get_package_path(owner, package)}/versions?per_page=100"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        print(f"Cannot list the versions of {package} - skipping it: {result.stderr.strip()}")
        return None
    return [version for page in json.loads(result.stdout) for version in page]


def delete_version(owner: str, package: str, version_id: int) -> bool:
    result = subprocess.run(
        ["gh", "api", "--method", "DELETE", f"{get_package_path(owner, package)}/versions/{version_id}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 0:
        return True
    # Overlapping refresh runs of main prune at the same time; the other one got there first.
    if "HTTP 404" in result.stderr:
        print(f"Version {version_id} of {package} is already deleted.")
        return True
    print(f"Cannot delete version {version_id} of {package}: {result.stderr.strip()}")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--repository", required=True, help="owner/name, e.g. apache/airflow")
    parser.add_argument("--branch", required=True)
    parser.add_argument("--python-versions", required=True, help='a JSON list, e.g. \'["3.10", "3.11"]\'')
    parser.add_argument("--keep", type=int, default=3, help="keyed cache tags to keep per platform")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    owner, name = args.repository.lower().split("/", 1)
    failed = False
    for image_type in ("ci", "prod"):
        for python in json.loads(args.python_versions):
            package = f"{name}/{args.branch}/{image_type}/python{python}"
            versions = list_versions(owner, package)
            if versions is None:
                continue
            for version in select_versions_to_delete(versions, args.keep):
                tags = ", ".join(version["metadata"]["container"]["tags"])
                print(f"{'Would delete' if args.dry_run else 'Deleting'} {package} {tags}")
                if not args.dry_run and not delete_version(owner, package, version["id"]):
                    failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
