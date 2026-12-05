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

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

from common_prek_utils import AIRFLOW_ROOT_PATH

# NOTE!. This script is executed from a node environment created by prek hook, and this environment
# Cannot have additional Python dependencies installed. We should not import any of the libraries
# here that are not available in stdlib! You should not import common_prek_utils.py here because
# they are importing rich library which is not available in the node environment.

PROVIDERS_ROOT = AIRFLOW_ROOT_PATH / "providers"
PROVIDERS_PATHS = {
    "fab": {
        "root": PROVIDERS_ROOT / "fab",
        "www": PROVIDERS_ROOT / "fab" / "src" / "airflow" / "providers" / "fab" / "www",
        "dist": PROVIDERS_ROOT / "fab" / "src" / "airflow" / "providers" / "fab" / "www" / "static" / "dist",
        "hash": PROVIDERS_ROOT / "fab" / "www-hash.txt",
    },
    "calendarmanager": {
        "root": PROVIDERS_ROOT / "calendarmanager",
        "www": PROVIDERS_ROOT
        / "calendarmanager"
        / "src"
        / "airflow"
        / "providers"
        / "calendarmanager"
        / "plugins"
        / "www",
        "dist": PROVIDERS_ROOT
        / "calendarmanager"
        / "src"
        / "airflow"
        / "providers"
        / "calendarmanager"
        / "plugins"
        / "www"
        / "dist",
        "hash": PROVIDERS_ROOT / "calendarmanager" / "www-hash.txt",
    },
    "edge": {
        "root": PROVIDERS_ROOT / "edge3",
        "www": PROVIDERS_ROOT / "edge3" / "src" / "airflow" / "providers" / "edge3" / "plugins" / "www",
        "dist": PROVIDERS_ROOT
        / "edge3"
        / "src"
        / "airflow"
        / "providers"
        / "edge3"
        / "plugins"
        / "www"
        / "dist",
        "hash": PROVIDERS_ROOT / "edge3" / "www-hash.txt",
    },
    "ai": {
        "root": PROVIDERS_ROOT / "common" / "ai",
        "www": PROVIDERS_ROOT
        / "common"
        / "ai"
        / "src"
        / "airflow"
        / "providers"
        / "common"
        / "ai"
        / "plugins"
        / "www",
        "dist": PROVIDERS_ROOT
        / "common"
        / "ai"
        / "src"
        / "airflow"
        / "providers"
        / "common"
        / "ai"
        / "plugins"
        / "www"
        / "dist",
        "hash": PROVIDERS_ROOT / "common" / "ai" / "www-hash.txt",
    },
}


SKIPPED_DIRECTORY_NAMES = frozenset({"node_modules", ".pnpm-store"})


def get_directory_hash(directory: Path) -> str:
    sha = hashlib.sha256()
    for root, directory_names, file_names in os.walk(directory):
        directory_names[:] = sorted(name for name in directory_names if name not in SKIPPED_DIRECTORY_NAMES)
        for file_name in sorted(file_names):
            if not file_name.startswith("."):
                sha.update((Path(root) / file_name).read_bytes())
    return sha.hexdigest()


if __name__ not in ("__main__", "__mp_main__"):
    raise SystemExit(
        "This file is intended to be executed as an executable program. You cannot use it as a module."
        f"To run this script, run the ./{__file__} command"
    )

INTERNAL_SERVER_ERROR = "500 Internal Server Error"


def compile_assets(provider_name: str):
    if provider_name not in PROVIDERS_PATHS:
        raise ValueError(
            f"Provider '{provider_name}' is not supported. Supported providers: {list(PROVIDERS_PATHS.keys())}"
        )
    provider_paths = PROVIDERS_PATHS[provider_name]
    www_directory = provider_paths["www"]
    dist_directory = provider_paths["dist"]
    provider_paths["hash"].parent.mkdir(exist_ok=True, parents=True)
    if dist_directory.exists():
        old_hash = provider_paths["hash"].read_text().strip() if provider_paths["hash"].exists() else ""
        new_hash = get_directory_hash(www_directory)
        if new_hash == old_hash:
            print(f"The '{www_directory}' directory has not changed! Skip regeneration.")
            return
        print(f"The directory has changed, regenerating assets in {www_directory}.")
        print("Old hash: " + old_hash)
        print("New hash: " + new_hash)
    else:
        shutil.rmtree(dist_directory, ignore_errors=True)
    env = os.environ.copy()
    env["FORCE_COLOR"] = "true"
    for try_num in range(3):
        print(f"### Trying to install {provider_name} dependencies: attempt: {try_num + 1} ###")
        result = subprocess.run(
            ["pnpm", "install", "--frozen-lockfile", "--config.confirmModulesPurge=false"],
            cwd=os.fspath(www_directory),
            text=True,
            check=False,
            capture_output=True,
        )
        if result.returncode == 0:
            break
        if try_num == 2 or INTERNAL_SERVER_ERROR not in result.stderr + result.stdout:
            print(result.stdout + "\n" + result.stderr)
            sys.exit(result.returncode)
    subprocess.check_call(["pnpm", "build"], cwd=os.fspath(www_directory), env=env)
    new_hash = get_directory_hash(www_directory)
    provider_paths["hash"].write_text(new_hash + "\n")
    print(f"Assets compiled successfully. New hash: {new_hash}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compile provider assets for the specified provider.")
    parser.add_argument(
        "provider",
        type=str,
        help="The name of the provider whose assets should be compiled.",
        choices=list(PROVIDERS_PATHS.keys()),
    )
    args = parser.parse_args()
    compile_assets(args.provider)
