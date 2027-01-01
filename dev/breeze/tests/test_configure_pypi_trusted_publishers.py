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

import argparse
import importlib.util
import shlex
import sys
from pathlib import Path

import pytest

MODULE_PATH = Path(__file__).resolve().parents[2] / "configure_pypi_trusted_publishers.py"

AMAZON = "apache-airflow-providers-amazon"
GOOGLE = "apache-airflow-providers-google"
HTTP = "apache-airflow-providers-http"
ORACLE = "apache-airflow-providers-oracle"
SUSPENDED = "apache-airflow-providers-suspended"


@pytest.fixture
def script(tmp_path, monkeypatch):
    module_name = "test_configure_pypi_trusted_publishers_module"
    spec = importlib.util.spec_from_file_location(module_name, MODULE_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module_name, module)
    spec.loader.exec_module(module)
    for folder, name, state in [
        ("providers/amazon", AMAZON, "ready"),
        ("providers/google", GOOGLE, "ready"),
        ("providers/http", HTTP, "ready"),
        ("providers/suspended", SUSPENDED, "suspended"),
        ("deprecated-providers/oracle", ORACLE, "ready"),
    ]:
        provider_yaml = tmp_path / folder / "provider.yaml"
        provider_yaml.parent.mkdir(parents=True)
        provider_yaml.write_text(f"package-name: {name}\nstate: {state}\n")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    return module


def _publisher(
    repository: str = "apache/airflow",
    workflow: str = "publish-providers-to-pypi.yml",
    environment: str = "providers-pypi",
) -> str:
    return f"Repository: {repository}\nWorkflow: {workflow}\nEnvironment name: {environment}"


@pytest.mark.parametrize(
    ("publishers", "expected"),
    [
        pytest.param([], False, id="no-publishers"),
        pytest.param([_publisher()], True, id="match"),
        pytest.param([_publisher(workflow="other.yml"), _publisher()], True, id="match-after-another"),
        pytest.param([_publisher("Apache/Airflow", environment="Providers-PyPI")], True, id="ignores-case"),
        pytest.param(
            [_publisher(environment="staging"), _publisher(workflow="other.yml")],
            False,
            id="values-spread-over-two-publishers",
        ),
        pytest.param([_publisher(repository="apache/airflow-site")], False, id="repository-prefix"),
        pytest.param([_publisher(workflow="old-publish-providers-to-pypi.yml")], False, id="workflow-suffix"),
        pytest.param([_publisher(environment="providers-pypi-test")], False, id="environment-prefix"),
        pytest.param([_publisher(environment="(Any)")], False, id="any-environment"),
        pytest.param(["Email: release@example.com\nSubject: (Any)"], False, id="other-publisher-kind"),
    ],
)
def test_is_publisher_listed(script, publishers, expected):
    assert script.is_publisher_listed(publishers) is expected


def test_deprecated_provider_is_found_only_when_requested(script):
    assert script.find_distributions([], None) == [AMAZON, GOOGLE, HTTP]
    assert script.find_distributions([ORACLE, AMAZON], None) == [AMAZON, ORACLE]


@pytest.mark.parametrize(
    ("only", "remaining"),
    [
        pytest.param([], [GOOGLE, HTTP], id="all"),
        pytest.param([AMAZON, GOOGLE], [GOOGLE], id="only-last-one-left"),
        pytest.param([ORACLE, GOOGLE, AMAZON], [GOOGLE, ORACLE], id="only-with-deprecated"),
    ],
)
def test_resume_after_rate_limit_selects_only_the_remaining(script, monkeypatch, only, remaining):
    def configure(page, name, report):
        if name == GOOGLE:
            raise script.RateLimited(None)

    monkeypatch.setattr(script, "configure", configure)
    args = argparse.Namespace(
        only=only, rate_limit_wait=0.0, max_rate_limit_retries=0, max_wait=0.0, delay=0.0
    )
    names = script.find_distributions(only, None)
    stopped_at = script.process(None, names, script.Report(), args)
    assert stopped_at == GOOGLE

    resume = argparse.ArgumentParser()
    resume.add_argument("--only", nargs="+", default=[])
    resume.add_argument("--start-from")
    resumed = resume.parse_args(shlex.split(script.build_resume_options(names, stopped_at, only)))

    assert script.find_distributions(resumed.only, resumed.start_from) == remaining
