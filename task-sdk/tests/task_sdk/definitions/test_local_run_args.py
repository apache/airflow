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

from airflow.sdk.definitions._internal.local_run_args import (
    build_run_parser,
    options_from_args,
)
from airflow.sdk.exceptions import LocalRunUsageError


def test_script_rejects_explicit_empty_conf():
    args = build_run_parser("pipeline.py").parse_args(["--conf", ""])
    with pytest.raises(LocalRunUsageError, match="not valid JSON"):
        options_from_args(args)


def test_help_of_a_dag_file_run_as_a_script_says_the_options_are_experimental():
    assert "(Experimental)" in build_run_parser("pipeline.py").format_help()
