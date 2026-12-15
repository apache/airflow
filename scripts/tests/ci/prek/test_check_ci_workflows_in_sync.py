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

import pytest
from check_ci_workflows_in_sync import (
    AMD,
    AMD_ONLY_CI_PASSED_NAME,
    AMD_ONLY_CI_PASSED_NAME_REPLACEMENT,
    ARM,
    normalize,
)


def test_real_workflows_are_in_sync():
    assert normalize(ARM.read_text(), side="arm") == normalize(AMD.read_text(), side="amd")


def test_arm_rejects_amd_only_ci_passed_name():
    arm_text = ARM.read_text().replace(AMD_ONLY_CI_PASSED_NAME_REPLACEMENT, AMD_ONLY_CI_PASSED_NAME)
    with pytest.raises(SystemExit, match="AMD-only ci-passed name block"):
        normalize(arm_text, side="arm")


def test_amd_requires_amd_only_ci_passed_name():
    amd_text = AMD.read_text().replace(AMD_ONLY_CI_PASSED_NAME, AMD_ONLY_CI_PASSED_NAME_REPLACEMENT)
    with pytest.raises(SystemExit, match="missing its expected ci-passed name block"):
        normalize(amd_text, side="amd")
