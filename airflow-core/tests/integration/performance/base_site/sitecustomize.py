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
Point the base side's processes at the base checkout's sources; loaded only by that side.

The editable installs put this checkout's ``src`` folders on ``sys.path``. Adding the base checkout's ones in
front of them would double the folders that every import of the ``airflow`` and ``airflow.providers``
namespace packages scans, which slowed the base side's imports by about 600 ms per process. Each of this
checkout's ``src`` folders is swapped for the base checkout's instead, so both sides scan as many folders.
``devel-common`` stays: the harness helpers in ``tests_common`` come from this checkout.
"""

from __future__ import annotations

import os
import sys


def remap_sources_to_base_checkout() -> None:
    remap = os.environ.get("PERF_TEST__BASE_REMAP")
    if not remap:
        return
    checkout, base = remap.split("=", 1)
    kept = os.path.join(checkout, "devel-common") + os.sep
    remapped = []
    for entry in sys.path:
        base_entry = base + entry[len(checkout) :]
        is_checkout_source = (
            entry.startswith(checkout + os.sep)
            and not entry.startswith(base + os.sep)
            and not entry.startswith(kept)
            and entry.endswith(os.sep + "src")
        )
        remapped.append(base_entry if is_checkout_source and os.path.isdir(base_entry) else entry)
    sys.path[:] = remapped


remap_sources_to_base_checkout()
