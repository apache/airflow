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
"""How a ``run_code`` snippet calls a tool that is marked ``sequential``."""

from __future__ import annotations

from importlib.metadata import version

from packaging.version import Version

# pydantic-ai-harness 0.82.0 made sequential tools ``async def`` in the sandbox. Before it they are
# plain functions, and the provider still supports those releases.
AWAIT_SEQUENTIAL = "await " if Version(version("pydantic-ai-harness")) >= Version("0.82.0") else ""
