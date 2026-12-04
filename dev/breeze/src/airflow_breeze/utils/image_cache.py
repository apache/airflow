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
"""Key the registry build cache by what the lower image layers are built from."""

from __future__ import annotations

import hashlib
from functools import cache
from pathlib import Path

from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

# What the base, OS-dependencies and other slow lower layers of the images are built from. Dependency
# files are left out on purpose: they change many times a day and only affect the upper layers, which
# every cache write under the same key brings up to date. `refresh-image-registry-cache.yml` refreshes
# `main`'s cache when one of these changes, and a test keeps its list equal to this one.
IMAGE_CACHE_KEY_INPUTS: tuple[str, ...] = (
    "Dockerfile",
    "Dockerfile.ci",
    "scripts/docker",
    "dev/breeze/src/airflow_breeze/files/hardened_python_image_digests.json",
    "dev/breeze/src/airflow_breeze/files/hardened_os_deps_image_digests.json",
)


@cache
def compute_image_cache_key(root: Path = AIRFLOW_ROOT_PATH) -> str:
    """Return a short hash of the image cache key inputs in the tree at ``root``."""
    digest = hashlib.sha256()
    for input_path in IMAGE_CACHE_KEY_INPUTS:
        path = root / input_path
        files = (
            sorted(p for p in path.rglob("*") if p.is_file() and "__pycache__" not in p.parts)
            if path.is_dir()
            else [path]
        )
        for file in files:
            digest.update(f"{file.relative_to(root).as_posix()}\n".encode())
            digest.update(file.read_bytes() if file.is_file() else b"<missing>")
            digest.update(b"\n")
    return digest.hexdigest()[:12]
