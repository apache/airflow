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

from unittest import mock

import install_airflow_and_providers as m
import pytest


def test_providers_constraints_mode_is_read_from_providers_env_var(monkeypatch):
    monkeypatch.setenv("DEFAULT_CONSTRAINTS_BRANCH", "constraints-main")
    monkeypatch.setenv("MOUNT_SOURCES", "selected")
    monkeypatch.setenv("AIRFLOW_CONSTRAINTS_MODE", "constraints")
    monkeypatch.setenv("PROVIDERS_CONSTRAINTS_MODE", "constraints-no-providers")

    ctx = m.install_airflow_and_providers.make_context("install_airflow_and_providers", [])

    assert ctx.params["airflow_constraints_mode"] == "constraints"
    assert ctx.params["providers_constraints_mode"] == "constraints-no-providers"


def _build_installation_spec(airflow_distribution):
    return m.InstallationSpec(
        airflow_distribution=airflow_distribution,
        airflow_core_distribution=None,
        airflow_constraints_location=None,
        airflow_task_sdk_distribution=None,
        airflow_ctl_distribution=None,
        airflow_ctl_constraints_location=None,
        compile_ui_assets=False,
        mount_ui_dist=False,
        provider_distributions=["/dist/apache_airflow_providers_celery-4.0.1-py3-none-any.whl"],
        provider_constraints_location=None,
    )


@pytest.mark.parametrize(
    ("airflow_distribution", "expect_cap"),
    [
        pytest.param("apache-airflow==2.11.1", True, id="airflow-2"),
        pytest.param("apache-airflow[pydantic]==2.11.1", True, id="airflow-2-with-extras"),
        pytest.param("apache-airflow==3.0.6", True, id="airflow-3-0"),
        pytest.param("apache-airflow==3.1.8", True, id="airflow-3-1"),
        pytest.param("apache-airflow==3.2.0", False, id="airflow-3-2"),
        pytest.param("apache-airflow==3.10.0", False, id="airflow-3-10"),
        pytest.param(None, False, id="no-airflow"),
    ],
)
@mock.patch.object(m, "run_command", autospec=True)
def test_cryptography_is_capped_only_when_installing_airflow_older_than_3_2(
    mock_run_command, airflow_distribution, expect_cap
):
    m._install_airflow_and_optionally_providers_together(
        _build_installation_spec(airflow_distribution), github_actions=False
    )

    install_cmd = mock_run_command.call_args.args[0]
    assert ("cryptography<51" in install_cmd) is expect_cap
