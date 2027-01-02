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
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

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


class FakePublisherForm:
    """The publisher form; every locator chain on it leads back to the form."""

    def __init__(self, submit):
        self.click = submit
        self.first = self

    def filter(self, has):
        return self

    def locator(self, _selector):
        return self

    def fill(self, _value):
        pass


class FakePyPIPage:
    """
    The publishing page of a project, as PyPI shows it to Playwright.

    While a password is due, PyPI answers with its prompt at the same URL and drops a submitted form.
    """

    def __init__(self, password_due: bool, due_after_first_submit: bool = False, status: int = 200):
        self.url = ""
        self.password_due = password_due
        self.due_after_first_submit = due_after_first_submit
        self.status = status
        self.shows_prompt = False
        self.publishers: list[str] = []
        self.submissions = 0

    def goto(self, url):
        self.url = url
        self.shows_prompt = self.password_due
        return SimpleNamespace(status=200 if self.shows_prompt else self.status, headers={})

    def give_password(self, _message):
        assert self.shows_prompt
        self.password_due = False

    def submit(self):
        self.submissions += 1
        if self.due_after_first_submit and self.submissions == 1:
            self.password_due = True
        self.shows_prompt = self.password_due
        if not self.shows_prompt:
            self.publishers.append(_publisher())

    def locator(self, selector):
        if selector == "form[action='/account/reauthenticate/']":
            return SimpleNamespace(count=lambda: int(self.shows_prompt))
        if selector == "form":
            if self.shows_prompt:
                raise TimeoutError("no publisher form on the password prompt")
            return FakePublisherForm(self.submit)
        texts = self.publishers if "publisher-list" in selector else []
        return SimpleNamespace(all_inner_texts=lambda: texts, inner_text=lambda: "")

    @contextmanager
    def expect_response(self, _predicate):
        yield SimpleNamespace(value=SimpleNamespace(status=200, headers={}))

    def wait_for_load_state(self, _state):
        pass


@pytest.mark.parametrize(
    ("page", "passwords", "submissions"),
    [
        pytest.param(FakePyPIPage(password_due=False), 0, 1, id="no-prompt"),
        pytest.param(FakePyPIPage(password_due=True), 1, 1, id="prompt-on-opening"),
        pytest.param(
            FakePyPIPage(password_due=False, due_after_first_submit=True), 1, 2, id="prompt-on-submitting"
        ),
    ],
)
def test_publisher_is_added_after_the_password_prompt(script, page, passwords, submissions):
    report = script.Report()
    with mock.patch.object(script.console, "input", autospec=True, side_effect=page.give_password) as prompt:
        script.configure(page, AMAZON, report)

    assert report.added == [AMAZON]
    assert prompt.call_count == passwords
    assert page.submissions == submissions


def test_project_of_another_owner_is_reported_after_the_password_prompt(script):
    page = FakePyPIPage(password_due=True, status=404)
    report = script.Report()
    with mock.patch.object(script.console, "input", autospec=True, side_effect=page.give_password):
        script.configure(page, AMAZON, report)

    assert report.failed == {AMAZON: "HTTP 404: are you an owner of the project?"}
    assert page.submissions == 0
