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

import os

import pytest
from eval_harness import repo
from eval_harness.exceptions import EvalSetupError


def test_run_git_reports_the_failed_command_with_gits_error(monkeypatch, tmp_path):
    monkeypatch.setattr(repo, "REPO_ROOT", tmp_path)
    env = {**os.environ, "GIT_CEILING_DIRECTORIES": str(tmp_path.parent)}

    with pytest.raises(
        EvalSetupError, match=r"(?s)^'git read-tree HEAD \.\.\.' failed:\nfatal: not a git repository"
    ):
        repo.run_git(["read-tree", "HEAD"], env)
