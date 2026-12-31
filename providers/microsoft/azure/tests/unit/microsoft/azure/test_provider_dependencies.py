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

from importlib import metadata

from packaging.requirements import Requirement


def test_deprecated_oracle_extra_installs_compatibility_provider():
    """The implementation alone cannot resolve legacy Oracle imports in existing Dags."""
    requirements = map(Requirement, metadata.requires("apache-airflow-providers-microsoft-azure") or [])
    oracle = {
        req.name: req.specifier
        for req in requirements
        if req.marker and req.marker.evaluate({"extra": "oracle"})
    }
    shim = oracle["apache-airflow-providers-oracle"]
    assert "4.7.1" not in shim
    assert "4.8.0" in shim
