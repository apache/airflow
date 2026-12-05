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

import glob
import os
import re
import shutil
from functools import cache
from pathlib import Path

import pytest
import requests
from python_on_whales import DockerException, docker

from docker_tests.command_utils import run_command
from docker_tests.constants import AIRFLOW_ROOT_PATH

DOCKER_EXAMPLES_DIR = AIRFLOW_ROOT_PATH / "docker-stack-docs" / "docker-examples"
QUARANTINED_DOCKER_EXAMPLES: dict[str, str] = {
    # You could temporarily disable check for specific Dockerfile
    # In this case you need to provide a relative path with the reason, e.g:
    # "extending/add-build-essential-extend/Dockerfile": "https://github.com/apache/airflow/issues/XX",
}


@cache
def get_latest_airflow_image():
    response = requests.get(
        "https://pypi.org/pypi/apache-airflow/json", headers={"User-Agent": "Python requests"}
    )
    response.raise_for_status()
    latest_released_version = response.json()["info"]["version"]
    return f"apache/airflow:{latest_released_version}"


@pytest.mark.skipif(
    os.environ.get("CI") == "true",
    reason="Skipping the script builds on CI! They take very long time to build.",
)
@pytest.mark.parametrize("script_file", glob.glob(f"{DOCKER_EXAMPLES_DIR}/**/*.sh", recursive=True))
def test_shell_script_example(script_file):
    # The examples build on the floating base image tag unless BASE_IMAGE is set - set it to the pinned
    # image (`breeze` builds use it) to build them on the base the CI passed on.
    run_command(["bash", script_file])


def get_floating_base_image(dockerfile_content: str) -> str:
    """Return the default BASE_IMAGE of a Dockerfile without its digest - the newest image of that tag."""
    match = re.search(r'^ARG BASE_IMAGE="([^"]+)"$', dockerfile_content, re.MULTILINE)
    if not match:
        raise ValueError("The Dockerfile has no default BASE_IMAGE")
    return match.group(1).split("@", 1)[0]


# Option combinations users build the user Dockerfile with, taken from the documented examples in
# docker-stack-docs. Each one is a full image build, so the list is kept short: one entry per distinct
# path through the Dockerfile. CI builds them only in canary runs - see the "Build the user Dockerfile"
# job in .github/workflows/additional-prod-image-tests.yml, whose matrix lists the same ids.
USER_DOCKERFILE_BUILDS: dict[str, tuple[dict[str, str], dict[str, str]]] = {
    # The plain "download the Dockerfile to an empty directory and docker build ." path - the image we publish.
    "default": ({}, {}),
    # Extras and PyPI packages on top of the defaults (customizing/pypi-extras-and-deps.sh).
    "extras-and-python-deps": (
        {
            "ADDITIONAL_AIRFLOW_EXTRAS": "microsoft-mssql,apache-hdfs",
            "ADDITIONAL_PYTHON_DEPS": "oauth2client",
        },
        {},
    ),
    # A package compiled in the build stage against dev headers, with only its runtime library in the
    # final image - the reason the build is multi-stage (customizing/add-build-essential-custom.sh).
    "compiled-deps-with-apt-deps": (
        {
            "ADDITIONAL_DEV_APT_DEPS": "libopenmpi-dev",
            "ADDITIONAL_PYTHON_DEPS": "mpi4py==4.1.1",
            "ADDITIONAL_RUNTIME_APT_DEPS": "openmpi-common",
        },
        {},
    ),
    # The slim image: no extras and the constraints without providers (build.rst).
    "slim-no-providers-constraints": (
        {"AIRFLOW_EXTRAS": "", "AIRFLOW_CONSTRAINTS_MODE": "constraints-no-providers"},
        {},
    ),
    # docker-context-files passed with --build-context: a requirements.txt and a pip.conf
    # (customizing/own-requirements.sh, customizing/custom-pip.sh). cowsay is in no Airflow constraints
    # file, so finding it in the image proves the requirements.txt was installed.
    "docker-context-files": (
        {},
        {
            "requirements.txt": "cowsay==6.1\n",
            "pip.conf": "[global]\nverbose = 2\n",
        },
    ),
    # The floating tag of the default base image, as the documented examples use it: the newest
    # mirrored base, before the pinned digest moves to it - catches dhi.io changes users would hit.
    "floating-base-image": (
        {"BASE_IMAGE": get_floating_base_image((AIRFLOW_ROOT_PATH / "Dockerfile.PROD").read_text())},
        {},
    ),
    # INSTALL_DISTRIBUTIONS_FROM_CONTEXT without --build-context: must fail rather than install from PyPI.
    "missing-docker-context-files": ({"INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "true"}, {}),
    # The alternative to the hardened base: the Docker Official Image "python" (build-advanced.rst),
    # whose OS steps differ from the hardened ones - so the default build does not cover it.
    "official-base-image": (
        {"AIRFLOW_IMAGE_FLAVOR": "official", "BASE_IMAGE": "python:3.14-slim-trixie"},
        {},
    ),
}


# Builds that must fail, with a part of the error they must report.
USER_DOCKERFILE_BUILD_FAILURES: dict[str, str] = {
    "missing-docker-context-files": "--build-context docker-context-files=<folder>",
}

# What each build must have put into the image, checked with the image's Python.
USER_DOCKERFILE_BUILD_CHECKS: dict[str, str] = {
    "extras-and-python-deps": (
        "import importlib.metadata as m; "
        "m.version('apache-airflow-providers-microsoft-mssql'); "
        "m.version('apache-airflow-providers-apache-hdfs'); "
        "m.version('oauth2client')"
    ),
    "docker-context-files": "import importlib.metadata as m; assert m.version('cowsay') == '6.1', m.version('cowsay')",
}


@pytest.mark.skipif(
    os.environ.get("CI") == "true" and os.environ.get("RUN_USER_DOCKERFILE_BUILDS") != "true",
    reason="Skipping the user Dockerfile builds on CI outside of canary runs! They take very long time to build.",
)
@pytest.mark.parametrize("build_id", list(USER_DOCKERFILE_BUILDS))
def test_user_dockerfile_builds_in_an_empty_directory(build_id, tmp_path, capfd):
    # The user Dockerfile must be standalone - see ADR 0023 - so it is built with nothing else in its context.
    build_args, context_files = USER_DOCKERFILE_BUILDS[build_id]
    context_dir = tmp_path / "context"
    context_dir.mkdir()
    shutil.copy(AIRFLOW_ROOT_PATH / "Dockerfile", context_dir / "Dockerfile")
    build_contexts = {}
    if context_files:
        docker_context_files_dir = tmp_path / "docker-context-files"
        docker_context_files_dir.mkdir()
        for name, content in context_files.items():
            (docker_context_files_dir / name).write_text(content)
        build_contexts["docker-context-files"] = docker_context_files_dir
    image_name = f"airflow-user-dockerfile-{build_id}"
    if expected_error := USER_DOCKERFILE_BUILD_FAILURES.get(build_id):
        with pytest.raises(DockerException) as error:
            docker.build(
                context_path=context_dir,
                tags=image_name,
                build_args=build_args,
                build_contexts=build_contexts,
                load=True,
            )
        # python_on_whales streams the build output instead of keeping it on the exception.
        assert expected_error in capfd.readouterr().err
        return
    try:
        assert docker.build(
            context_path=context_dir,
            tags=image_name,
            build_args=build_args,
            build_contexts=build_contexts,
            load=True,
        )
        if check := USER_DOCKERFILE_BUILD_CHECKS.get(build_id):
            docker.run(image_name, ["python", "-c", check], remove=True)
    finally:
        docker.image.remove(image_name, force=True)


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param(
            'ARG X=1\nARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.14.10-debian13-dev@sha256:abc"\n',
            "ghcr.io/apache/airflow/base/python:3.14.10-debian13-dev",
            id="pinned",
        ),
        pytest.param('ARG BASE_IMAGE="python:3.14-slim-trixie"\n', "python:3.14-slim-trixie", id="tag-only"),
    ],
)
def test_get_floating_base_image(content, expected):
    assert get_floating_base_image(content) == expected


def test_get_floating_base_image_needs_a_default():
    with pytest.raises(ValueError, match="no default BASE_IMAGE"):
        get_floating_base_image("ARG BASE_IMAGE\n")


def test_floating_base_image_canary_follows_dockerfile_prod():
    floating = USER_DOCKERFILE_BUILDS["floating-base-image"][0]["BASE_IMAGE"]

    assert f'ARG BASE_IMAGE="{floating}@sha256:' in (AIRFLOW_ROOT_PATH / "Dockerfile.PROD").read_text()


def docker_examples(directory: Path, xfails: dict[str, str] | None = None):
    xfails = xfails or {}
    result = []
    for filepath in sorted(directory.rglob("**/Dockerfile")):
        markers = []
        rel_path = filepath.relative_to(directory).as_posix()
        if xfail_reason := xfails.get(rel_path):
            markers.append(pytest.mark.xfail(reason=xfail_reason))
        result.append(pytest.param(filepath, rel_path, marks=markers, id=rel_path))
    return result


@pytest.mark.parametrize(
    ("dockerfile", "relative_path"),
    docker_examples(DOCKER_EXAMPLES_DIR, xfails=QUARANTINED_DOCKER_EXAMPLES),
)
def test_dockerfile_example(dockerfile, relative_path, tmp_path):
    image_name = relative_path.lower().replace("/", "-")
    content = Path(dockerfile).read_text()
    test_image = os.environ.get("TEST_IMAGE")
    if test_image:
        # Source-built images carry constraints from the same checkout as their providers.
        content = content.replace(
            "https://raw.githubusercontent.com/apache/airflow/"
            "constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_MAJOR_MINOR}.txt",
            "${HOME}/constraints.txt",
        )
    else:
        test_image = get_latest_airflow_image()

    test_image_file = tmp_path / image_name
    test_image_file.write_text(re.sub(r"FROM apache/airflow:.*", rf"FROM {test_image}", content))
    try:
        image = docker.build(
            context_path=Path(dockerfile).parent,
            tags=image_name,
            file=test_image_file,
            load=True,  # Load image to docker daemon
        )
        assert image
    finally:
        docker.image.remove(image_name, force=True)


def test_source_image_uses_its_own_constraints(monkeypatch, mocker, tmp_path):
    monkeypatch.setenv("TEST_IMAGE", "airflow-ci:test")
    build = mocker.patch.object(docker, "build", autospec=True)
    mocker.patch.object(docker.image, "remove", autospec=True)
    relative_path = "extending/slim-with-providers/Dockerfile"

    test_dockerfile_example(DOCKER_EXAMPLES_DIR / relative_path, relative_path, tmp_path)

    content = build.call_args.kwargs["file"].read_text()
    assert '--constraint "${HOME}/constraints.txt"' in content
