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
from ci.prek import generate_execution_api_schema as generator


def test_default_prints_the_newest_version_only():
    args = generator.parse_args([])
    assert args.version is None
    assert args.all is False


def test_all_flag_is_accepted():
    args = generator.parse_args(["--all"])
    assert args.all is True
    assert args.version is None


def test_version_flag_keeps_a_single_document():
    args = generator.parse_args(["--version", "2026-10-30"])
    assert args.version == "2026-10-30"
    assert args.all is False


def test_version_and_all_cannot_be_combined():
    with pytest.raises(SystemExit):
        generator.parse_args(["--all", "--version", "2026-10-30"])
