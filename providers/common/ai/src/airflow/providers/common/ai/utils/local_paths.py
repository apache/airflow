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
"""Keep a path under a local-disk root from leaving it through a symlink."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from fsspec.implementations.local import LocalFileSystem

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem


def is_inside_local_root(fs: AbstractFileSystem, root: str, path: str) -> bool:
    """
    Whether ``path`` stays inside ``root`` once symlinks are resolved, for a root on local disk.

    Checked by filesystem, not scheme: a root written as a plain path has no scheme but is
    still on the worker's disk, where a symlink under it could point anywhere. Object stores
    have no symlinks, so any other root is not checked here.
    """
    if not isinstance(fs, LocalFileSystem):
        return True
    real_root = os.path.realpath(root)
    return os.path.commonpath([real_root, os.path.realpath(path)]) == real_root
