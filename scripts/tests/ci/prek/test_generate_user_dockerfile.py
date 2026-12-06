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

import re
import subprocess
import textwrap

import pytest
from ci.prek.generate_user_dockerfile import (
    DOCKERFILE_PROD_PATH,
    GENERATED_NOTICE,
    USER_DOCKERFILE_PATH,
    InvariantError,
    MarkerError,
    check_docker_context_files_args_fail,
    check_dockerfiles,
    check_multi_stage,
    check_shell_scripts,
    check_standalone,
    extract_user_dockerfile,
    is_marker_line,
    parse_dockerfile,
)

LICENSE = "# syntax=docker/dockerfile:1.4\n# Licensed ...\n# under the License.\n"


def _dockerfile(body: str) -> str:
    return LICENSE + textwrap.dedent(body)


class TestExtractUserDockerfile:
    def test_skip_and_replace_blocks(self):
        prod = _dockerfile(
            """\
            ARG KEPT=1
            # [START user-dockerfile-skip]
            ARG CI_ONLY=1
            # [END user-dockerfile-skip]
            # [START user-dockerfile-replace]
            FROM ${CI_IMAGE} as build
            # [WITH user-dockerfile]
            # # A comment for users
            # FROM ${BASE_IMAGE} as build
            # [END user-dockerfile-replace]
            RUN echo
            """
        )

        assert extract_user_dockerfile(prod) == LICENSE + GENERATED_NOTICE + textwrap.dedent(
            """\
            ARG KEPT=1
            # A comment for users
            FROM ${BASE_IMAGE} as build
            RUN echo
            """
        )

    def test_indented_markers_inside_inlined_scripts(self):
        prod = _dockerfile(
            """\
            COPY <<"EOF" /script.sh
            if true; then
                echo kept
                # [START user-dockerfile-skip]
                echo ci-only
                # [END user-dockerfile-skip]
            fi
            EOF
            """
        )

        result = extract_user_dockerfile(prod)

        assert "    echo kept\nfi\n" in result
        assert "ci-only" not in result

    def test_replace_block_can_only_add_lines(self):
        prod = _dockerfile(
            """\
            # [START user-dockerfile-replace]
            # [WITH user-dockerfile]
            # FROM scratch as docker-context-files
            # [END user-dockerfile-replace]
            """
        )

        assert extract_user_dockerfile(prod).endswith("FROM scratch as docker-context-files\n")

    def test_collapses_empty_lines_left_by_skipped_blocks(self):
        prod = _dockerfile(
            """\
            ARG A=1

            # [START user-dockerfile-skip]
            ARG B=1
            # [END user-dockerfile-skip]

            ARG C=1
            """
        )

        assert "ARG A=1\n\nARG C=1\n" in extract_user_dockerfile(prod)

    @pytest.mark.parametrize(
        ("body", "message"),
        [
            pytest.param("# [START user-dockerfile-skip]\n", "Unterminated", id="unterminated"),
            pytest.param("# [END user-dockerfile-skip]\n", "without", id="end-without-start"),
            pytest.param(
                "# [START user-dockerfile-skip]\n# [START user-dockerfile-skip]\n",
                "inside another",
                id="nested",
            ),
            pytest.param("# [WITH user-dockerfile]\n", "without", id="with-without-replace"),
            pytest.param(
                "# [START user-dockerfile-replace]\n# [END user-dockerfile-replace]\n",
                "without",
                id="replace-without-with",
            ),
            pytest.param(
                "# [START user-dockerfile-replace]\n# [WITH user-dockerfile]\nARG X=1\n"
                "# [END user-dockerfile-replace]\n",
                "must be comments",
                id="uncommented-user-line",
            ),
            pytest.param("# [START user-dockerfile]\n", "unknown marker", id="unknown-marker"),
        ],
    )
    def test_malformed_markers(self, body, message):
        with pytest.raises(MarkerError, match=message):
            extract_user_dockerfile(LICENSE + body)

    def test_requires_license_header(self):
        with pytest.raises(MarkerError, match="license header"):
            extract_user_dockerfile("ARG A=1\n")


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("# [START user-dockerfile-skip]\n", True),
        ("    # [END user-dockerfile-replace]\n", True),
        ("# [WITH user-dockerfile]\n", True),
        ("# [START Dockerfile]\n", False),
        ("# a comment\n", False),
    ],
)
def test_is_marker_line(line, expected):
    assert is_marker_line(line) is expected


class TestParseDockerfile:
    def test_rejects_text_that_is_not_an_instruction(self):
        with pytest.raises(InvariantError, match="Not a Dockerfile instruction"):
            parse_dockerfile("FROM scratch as a\nThis is not a comment\n")

    def test_rejects_an_empty_continuation_line(self):
        with pytest.raises(InvariantError, match="empty line continues"):
            parse_dockerfile("FROM scratch as a\nENV A=1 \\\n\n")

    def test_rejects_unnamed_stages(self):
        with pytest.raises(InvariantError, match="must be named"):
            parse_dockerfile("FROM scratch\n")


SCRIPTS_STAGE = """\
FROM scratch as scripts
COPY <<"EOF" /install_os_dependencies.sh
#!/usr/bin/env bash
function get_runtime_apt_deps() {
    RUNTIME_APT_DEPS="curl libgeos-dev"
}
EOF
"""
BUILD_STAGES = """\
FROM ${BASE_IMAGE} as dev-os-deps
COPY --from=scripts install_os_dependencies.sh /scripts/docker/
RUN bash /scripts/docker/install_os_dependencies.sh dev
FROM dev-os-deps as airflow-build-image
RUN pip install apache-airflow
"""
FINAL_STAGES = """\
FROM ${BASE_IMAGE} as runtime-os-deps
RUN bash /scripts/docker/install_os_dependencies.sh runtime
FROM runtime-os-deps as main
COPY --from=airflow-build-image --chown=airflow:0 \\
     "${AIRFLOW_USER_HOME_DIR}/.local" "${AIRFLOW_USER_HOME_DIR}/.local"
"""
VALID_DOCKERFILE = SCRIPTS_STAGE + BUILD_STAGES + FINAL_STAGES


class TestCheckStandalone:
    def test_valid_dockerfile(self):
        check_standalone(VALID_DOCKERFILE)

    @pytest.mark.parametrize(
        ("extra", "message"),
        [
            pytest.param("COPY requirements.txt /\n", "copies files from the build context", id="context"),
            pytest.param("ADD https://example.com/x /x\n", "ADD is not allowed", id="add"),
            pytest.param("COPY --from=later / /\nFROM scratch as later\n", "not a stage", id="later-stage"),
            pytest.param("COPY --from=scripts missing.sh /\n", "no heredoc creates it", id="missing-script"),
        ],
    )
    def test_violations(self, extra, message):
        with pytest.raises(InvariantError, match=message):
            check_standalone(VALID_DOCKERFILE + extra)

    def test_allowed_context_copies(self):
        copy = "COPY --chown=airflow:0 ${AIRFLOW_SOURCES_FROM} ${AIRFLOW_SOURCES_TO}"

        check_standalone(VALID_DOCKERFILE + copy + "\n", allowed_context_copies=(copy,))


class TestCheckMultiStage:
    def test_valid_dockerfile(self):
        check_multi_stage(VALID_DOCKERFILE)

    @pytest.mark.parametrize(
        ("dockerfile", "message"),
        [
            pytest.param(SCRIPTS_STAGE, "must be a multi-stage build", id="single-stage"),
            pytest.param(
                SCRIPTS_STAGE + FINAL_STAGES, "has no 'airflow-build-image' stage", id="no-build-stage"
            ),
            pytest.param(
                SCRIPTS_STAGE + BUILD_STAGES + "FROM airflow-build-image as main\n",
                "must not be built on top of",
                id="final-on-build-stage",
            ),
            pytest.param(
                VALID_DOCKERFILE + "RUN apt-get install -y build-essential\n",
                "installs build tools",
                id="build-essential-in-final",
            ),
            pytest.param(
                VALID_DOCKERFILE + "RUN bash /scripts/docker/install_os_dependencies.sh dev\n",
                "installs the build tools",
                id="dev-os-deps-in-final",
            ),
            pytest.param(
                VALID_DOCKERFILE + "COPY --from=airflow-build-image /usr/bin/gcc /usr/bin/gcc\n",
                "only the installed packages",
                id="copy-tools-from-build-stage",
            ),
            pytest.param(
                VALID_DOCKERFILE.replace("curl libgeos-dev", "curl libpq-dev"),
                "runtime apt dependencies",
                id="dev-package-in-runtime-deps",
            ),
            pytest.param(
                VALID_DOCKERFILE.replace("RUN bash /scripts/docker/install_os_dependencies.sh dev\n", ""),
                "must install the build tools",
                id="no-build-tools-in-build-stage",
            ),
            pytest.param(VALID_DOCKERFILE + "FROM main as extra\n", "must be 'main'", id="main-not-last"),
        ],
    )
    def test_violations(self, dockerfile, message):
        with pytest.raises(InvariantError, match=message):
            check_multi_stage(dockerfile)

    def test_prod_may_copy_the_airflow_sources(self):
        copy = 'COPY --from=airflow-build-image --chown=airflow:0 "${AIRFLOW_SOURCES_TO}" "${AIRFLOW_SOURCES_TO}"\n'

        check_multi_stage(VALID_DOCKERFILE + copy, prod=True)
        with pytest.raises(InvariantError, match="only the installed packages"):
            check_multi_stage(VALID_DOCKERFILE + copy)


def test_check_shell_scripts_finds_invalid_python():
    dockerfile = 'FROM scratch as scripts\nCOPY <<"EOF" /broken.py\ndef broken(:\nEOF\n'

    with pytest.raises(InvariantError, match="not valid Python"):
        check_shell_scripts(dockerfile)


def test_check_shell_scripts_finds_invalid_bash():
    dockerfile = 'FROM scratch as scripts\nCOPY <<"EOF" /broken.sh\nif true; then\nEOF\n'

    with pytest.raises(InvariantError, match="not valid bash"):
        check_shell_scripts(dockerfile)


class TestRepositoryDockerfiles:
    def test_user_dockerfile_is_generated_from_dockerfile_prod(self):
        assert USER_DOCKERFILE_PATH.read_text() == extract_user_dockerfile(DOCKERFILE_PROD_PATH.read_text())

    def test_both_dockerfiles_keep_the_invariants(self):
        check_dockerfiles(DOCKERFILE_PROD_PATH.read_text(), USER_DOCKERFILE_PATH.read_text())

    def test_user_dockerfile_reads_nothing_from_the_build_context(self):
        stages = parse_dockerfile(USER_DOCKERFILE_PATH.read_text()).stages

        assert [stage.name for stage in stages] == [
            "scripts",
            "dev-os-deps",
            "airflow-build-image",
            "runtime-os-deps",
            "main",
        ]
        copies = [i for stage in stages for i in stage.instructions if i.startswith(("COPY", "ADD"))]
        assert all("<<" in copy or "--from=" in copy for copy in copies)

    @pytest.mark.parametrize(
        ("env", "fails"),
        [
            pytest.param({}, False, id="not-passed"),
            pytest.param({"DOCKER_CONTEXT_FILES": "./docker-context-files"}, True, id="docker-context-files"),
            pytest.param({"INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "true"}, True, id="install-from-context"),
        ],
    )
    def test_user_dockerfile_fails_on_the_docker_context_files_args(self, env, fails):
        stage = next(
            stage
            for stage in parse_dockerfile(USER_DOCKERFILE_PATH.read_text()).stages
            if stage.name == "dev-os-deps"
        )
        check = next(i for i in stage.instructions if i.startswith("RUN ") and "DOCKER_CONTEXT_FILES" in i)

        result = subprocess.run(
            ["sh", "-c", check.removeprefix("RUN ")],
            env={
                "DOCKER_CONTEXT_FILES": "",
                "INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "",
                **env,
                "PATH": "/usr/bin:/bin",
            },
            capture_output=True,
            text=True,
            check=False,
        )

        assert (result.returncode != 0) is fails
        if fails:
            assert "not supported by this Dockerfile since Airflow 3.5.0" in result.stderr

    def test_dockerfile_prod_keeps_installing_from_docker_context_files(self):
        prod = DOCKERFILE_PROD_PATH.read_text()

        assert 'ARG DOCKER_CONTEXT_FILES="Dockerfile.PROD"' in prod
        with pytest.raises(InvariantError, match="DOCKER_CONTEXT_FILES"):
            check_docker_context_files_args_fail(prod)

    def test_user_dockerfile_leaves_out_ci_and_legacy_only_parts(self):
        user_dockerfile = USER_DOCKERFILE_PATH.read_text()

        for ci_only in (
            "DEV_OS_DEPS_IMAGE",
            "RUNTIME_OS_DEPS_IMAGE",
            "AIRFLOW_SOURCES_FROM",
            "ARG UPGRADE_RANDOM_INDICATOR_STRING",
            "function install_nodejs",
            "OS_DEPENDENCIES_MARKER",
            "/filter_ci_install_set.py",
            "/install_airflow.py",
        ):
            assert ci_only not in user_dockerfile, ci_only

    def test_user_dockerfile_takes_mariadb_and_postgres_clients_from_the_base_image_repositories(self):
        user_dockerfile = USER_DOCKERFILE_PATH.read_text()

        for third_party_repository in (
            "/install_mysql.sh",
            "/install_postgres.sh",
            "/keys/mariadb.asc",
            "/keys/postgres.asc",
        ):
            assert third_party_repository not in user_dockerfile, third_party_repository
        assert "/install_mssql.sh" in user_dockerfile

    def test_user_dockerfile_keeps_only_the_documented_build_args(self):
        build_args = {
            match.group(1)
            for match in re.finditer(r"^ARG (\w+)", USER_DOCKERFILE_PATH.read_text(), re.MULTILINE)
        }

        assert build_args == {
            "ADDITIONAL_AIRFLOW_EXTRAS",
            "ADDITIONAL_DEV_APT_DEPS",
            "ADDITIONAL_PYTHON_DEPS",
            "ADDITIONAL_RUNTIME_APT_DEPS",
            "AIRFLOW_EXTRAS",
            "AIRFLOW_HOME",
            "AIRFLOW_IMAGE_FLAVOR",
            "AIRFLOW_PIP_VERSION",
            "AIRFLOW_UID",
            "AIRFLOW_USER_HOME_DIR",
            "AIRFLOW_UV_VERSION",
            "AIRFLOW_VERSION",
            "BASE_IMAGE",
            "DOCKER_CONTEXT_FILES",
            "INSTALL_DISTRIBUTIONS_FROM_CONTEXT",
        }
