#!/usr/bin/env python
#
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
"""
Generate the user-facing ``Dockerfile`` from ``Dockerfile.PROD`` and check both of them.

``Dockerfile.PROD`` is the source of truth that CI, Breeze and releases build the reference images
from. The user ``Dockerfile`` is an extract of it, driven by comment markers in ``Dockerfile.PROD``
(including the scripts inlined into it from ``scripts/docker/``):

* ``# [START user-dockerfile-skip]`` ... ``# [END user-dockerfile-skip]`` - left out of the user
  Dockerfile, markers included.
* ``# [START user-dockerfile-replace]`` <Dockerfile.PROD lines> ``# [WITH user-dockerfile]``
  <commented user lines> ``# [END user-dockerfile-replace]`` - the Dockerfile.PROD lines are left out
  and the commented lines after ``[WITH user-dockerfile]`` are uncommented into the user Dockerfile.

Markers may be indented, cannot be nested and must be balanced. Both files are then checked for the
invariants described in ``dev/breeze/doc/adr/0023-generate-user-dockerfile-from-dockerfile-prod.md``:
they are standalone (the default build needs no file from the build context besides, for
``Dockerfile.PROD``, the file itself) and multi-stage (the final image is built without the build
tools that the build stage installs).
"""

from __future__ import annotations

import re
import subprocess
import sys
from dataclasses import dataclass, field

from common_prek_utils import AIRFLOW_ROOT_PATH

DOCKERFILE_PROD_PATH = AIRFLOW_ROOT_PATH / "Dockerfile.PROD"
USER_DOCKERFILE_PATH = AIRFLOW_ROOT_PATH / "Dockerfile"

SKIP_START = "# [START user-dockerfile-skip]"
SKIP_END = "# [END user-dockerfile-skip]"
REPLACE_START = "# [START user-dockerfile-replace]"
REPLACE_WITH = "# [WITH user-dockerfile]"
REPLACE_END = "# [END user-dockerfile-replace]"
MARKERS = (SKIP_START, SKIP_END, REPLACE_START, REPLACE_WITH, REPLACE_END)
MARKER_PATTERN = re.compile(r"^\s*# \[(START|END|WITH) user-dockerfile(-skip|-replace)?\]\s*$")

LICENSE_LAST_LINE = "# under the License.\n"
GENERATED_NOTICE = """#
# THIS FILE IS GENERATED FROM "Dockerfile.PROD" BY THE "generate-user-dockerfile" PREK HOOK.
# DO NOT EDIT IT BY HAND - CHANGE "Dockerfile.PROD" (AND THE SCRIPTS IN "scripts/docker/") INSTEAD.
"""

# The stages of the default build. The final image is built from "main", which must not inherit from
# the build stage - it only copies the installed packages from it.
BUILD_STAGE = "airflow-build-image"
FINAL_STAGE = "main"
# What only the build stage may install: compilers, build tools and development headers.
BUILD_TOOLS_PATTERN = re.compile(
    r"(?<![\w.-])(build-essential|gcc|g\+\+|cpp|make|rustup|rustc|cargo|lib[\w.+-]+-dev|[\w.+-]+-dev)(?![\w.+-])"
)
# -dev packages the published final image has always shipped. Listed one by one, so that adding another
# build tool or header package to the final image is a deliberate change of this list.
ALLOWED_RUNTIME_DEV_PACKAGES = frozenset({"libgeos-dev"})
# What the final image may copy from the build stage: the installed packages and the constraints,
# plus - in Dockerfile.PROD only - the Airflow sources that CI installs the image from.
ALLOWED_COPIES_FROM_BUILD_STAGE = (
    '"${AIRFLOW_USER_HOME_DIR}/.local"',
    '"${AIRFLOW_USER_HOME_DIR}/constraints.txt"',
)
PROD_ONLY_COPY_FROM_BUILD_STAGE = '"${AIRFLOW_SOURCES_TO}"'


class MarkerError(ValueError):
    """The user-dockerfile markers in Dockerfile.PROD are malformed."""


class InvariantError(ValueError):
    """A Dockerfile breaks one of the invariants of the reference image Dockerfiles."""


def is_marker_line(line: str) -> bool:
    return bool(MARKER_PATTERN.match(line))


def _uncomment(line: str, indent: str, line_number: int) -> str:
    body = line[len(indent) :] if line.startswith(indent) else line.lstrip()
    if body.rstrip("\n") == "#":
        return indent + "\n" if indent and body.endswith("\n") else "\n"
    if not body.startswith("# "):
        raise MarkerError(
            f"Line {line_number}: the lines after {REPLACE_WITH!r} must be comments starting with '# ', "
            f"got {line!r}"
        )
    return indent + body[2:]


def extract_user_dockerfile(prod_content: str) -> str:
    """Return the user Dockerfile for the given Dockerfile.PROD content."""
    result: list[str] = []
    state = "copy"
    replace_indent = ""
    for line_number, line in enumerate(prod_content.splitlines(keepends=True), start=1):
        stripped = line.strip()
        if is_marker_line(line):
            if stripped not in MARKERS:
                raise MarkerError(f"Line {line_number}: unknown marker {stripped!r}")
            if stripped == SKIP_START:
                if state != "copy":
                    raise MarkerError(f"Line {line_number}: {SKIP_START!r} inside another marker block")
                state = "skip"
            elif stripped == SKIP_END:
                if state != "skip":
                    raise MarkerError(f"Line {line_number}: {SKIP_END!r} without {SKIP_START!r}")
                state = "copy"
            elif stripped == REPLACE_START:
                if state != "copy":
                    raise MarkerError(f"Line {line_number}: {REPLACE_START!r} inside another marker block")
                state = "replace-prod"
                replace_indent = line[: len(line) - len(line.lstrip())]
            elif stripped == REPLACE_WITH:
                if state != "replace-prod":
                    raise MarkerError(f"Line {line_number}: {REPLACE_WITH!r} without {REPLACE_START!r}")
                state = "replace-user"
            elif stripped == REPLACE_END:
                if state != "replace-user":
                    raise MarkerError(
                        f"Line {line_number}: {REPLACE_END!r} without {REPLACE_START!r} and {REPLACE_WITH!r}"
                    )
                state = "copy"
            continue
        if state == "copy":
            result.append(line)
        elif state == "replace-user":
            result.append(_uncomment(line, replace_indent, line_number))
    if state != "copy":
        raise MarkerError(f"Unterminated marker block at the end of the file (state: {state})")
    content = "".join(result)
    if LICENSE_LAST_LINE not in content:
        raise MarkerError(
            f"Dockerfile.PROD must contain the license header ending with {LICENSE_LAST_LINE!r}"
        )
    content = content.replace(LICENSE_LAST_LINE, LICENSE_LAST_LINE + GENERATED_NOTICE, 1)
    # Skipped blocks leave runs of empty lines behind - keep at most one.
    return re.sub(r"\n{3,}", "\n\n", content)


@dataclass
class Stage:
    name: str
    base: str
    instructions: list[str] = field(default_factory=list)


@dataclass
class ParsedDockerfile:
    stages: list[Stage]
    heredocs: dict[str, str]


DOCKERFILE_INSTRUCTIONS = frozenset(
    {
        "ADD",
        "ARG",
        "CMD",
        "COPY",
        "ENTRYPOINT",
        "ENV",
        "EXPOSE",
        "FROM",
        "HEALTHCHECK",
        "LABEL",
        "ONBUILD",
        "RUN",
        "SHELL",
        "STOPSIGNAL",
        "USER",
        "VOLUME",
        "WORKDIR",
    }
)
HEREDOC_START = re.compile(r'^COPY <<"?(\w+)"? (\S+)\s*$')


def parse_dockerfile(content: str) -> ParsedDockerfile:
    """
    Split a Dockerfile into stages of logical instructions.

    Continuation lines are joined, comment lines dropped and the bodies of COPY heredocs collected
    by their destination path. Good enough for the Dockerfiles of this repository - not a general parser.
    """
    stages: list[Stage] = []
    heredocs: dict[str, str] = {}
    lines = content.splitlines()
    index = 0
    current: list[str] = []
    while index < len(lines):
        line = lines[index]
        index += 1
        heredoc = HEREDOC_START.match(line) if not current else None
        if heredoc:
            terminator, destination = heredoc.groups()
            body: list[str] = []
            while index < len(lines) and lines[index] != terminator:
                body.append(lines[index])
                index += 1
            if index == len(lines):
                raise InvariantError(f"The heredoc for {destination} is not terminated with {terminator}")
            index += 1
            heredocs[destination] = "\n".join(body) + "\n"
            if stages:
                stages[-1].instructions.append(line)
            continue
        if line.lstrip().startswith("#") or (not line.strip() and not current):
            continue
        if line.rstrip().endswith("\\"):
            if index < len(lines) and not lines[index].strip():
                raise InvariantError(f"An empty line continues the instruction: {line.strip()!r}")
            current.append(line.rstrip()[:-1])
            continue
        current.append(line)
        instruction = " ".join(part.strip() for part in current)
        current = []
        if instruction.split(maxsplit=1)[0] not in DOCKERFILE_INSTRUCTIONS:
            raise InvariantError(f"Not a Dockerfile instruction: {instruction!r}")
        from_match = re.match(r"^FROM\s+(\S+)\s+(?:as|AS)\s+(\S+)", instruction)
        if from_match:
            stages.append(Stage(name=from_match.group(2), base=from_match.group(1)))
        elif instruction.startswith("FROM "):
            raise InvariantError(f"Every stage must be named: {instruction!r}")
        elif stages:
            stages[-1].instructions.append(instruction)
    return ParsedDockerfile(stages=stages, heredocs=heredocs)


def _get_stage_chain(stages_by_name: dict[str, Stage], name: str) -> list[Stage]:
    chain = []
    while name in stages_by_name:
        stage = stages_by_name[name]
        chain.append(stage)
        name = stage.base
    return chain


def check_standalone(content: str, *, allowed_context_copies: tuple[str, ...] = ()) -> None:
    """
    Check that the default build of the Dockerfile needs no file from the build context.

    Every COPY must take its files from a stage defined earlier in the file or from a heredoc. The only
    exception are the ``allowed_context_copies`` - COPY instructions whose source build arg defaults to
    the Dockerfile itself.
    """
    parsed = parse_dockerfile(content)
    defined: list[str] = []
    for stage in parsed.stages:
        for instruction in stage.instructions:
            if instruction.startswith("ADD "):
                raise InvariantError(f"ADD is not allowed - use COPY: {instruction!r}")
            if not instruction.startswith("COPY "):
                continue
            if "<<" in instruction:
                continue
            from_match = re.search(r"--from=(\S+)", instruction)
            if from_match:
                if from_match.group(1) not in defined:
                    raise InvariantError(
                        f"Stage {stage.name!r} copies from {from_match.group(1)!r}, which is not a stage "
                        f"defined before it, so the build would pull it as an image: {instruction!r}"
                    )
                continue
            if instruction not in allowed_context_copies:
                raise InvariantError(
                    f"Stage {stage.name!r} copies files from the build context, so the Dockerfile is not "
                    f"standalone: {instruction!r}"
                )
        defined.append(stage.name)
    scripts = {destination.lstrip("/") for destination in parsed.heredocs}
    for stage in parsed.stages:
        for instruction in stage.instructions:
            copy_from_scripts = re.match(r"^COPY --from=scripts (.+) \S+$", instruction)
            if not copy_from_scripts:
                continue
            for raw_source in copy_from_scripts.group(1).split():
                if raw_source.startswith("--"):
                    continue
                source = raw_source.strip("/")
                if source not in scripts and not any(script.startswith(f"{source}/") for script in scripts):
                    raise InvariantError(
                        f"Stage {stage.name!r} copies {source!r} from the scripts stage, but no heredoc "
                        f"creates it: {instruction!r}"
                    )


def check_multi_stage(content: str, *, prod: bool = False) -> None:
    """
    Check that the final image is built in a separate stage from the build tools.

    The final stage must neither inherit from the build stage nor install build tools - it only copies
    the installed packages from the build stage.
    """
    parsed = parse_dockerfile(content)
    stages_by_name = {stage.name: stage for stage in parsed.stages}
    if len(parsed.stages) < 2:
        raise InvariantError("The Dockerfile must be a multi-stage build")
    for required in (BUILD_STAGE, FINAL_STAGE):
        if required not in stages_by_name:
            raise InvariantError(f"The Dockerfile has no {required!r} stage")
    if parsed.stages[-1].name != FINAL_STAGE:
        raise InvariantError(f"The last stage must be {FINAL_STAGE!r}, so that it is the default target")
    final_chain = _get_stage_chain(stages_by_name, FINAL_STAGE)
    if any(stage.name == BUILD_STAGE for stage in final_chain):
        raise InvariantError(f"The {FINAL_STAGE!r} stage must not be built on top of {BUILD_STAGE!r}")
    build_chain = _get_stage_chain(stages_by_name, BUILD_STAGE)
    if not any(
        "install_os_dependencies.sh dev" in instruction
        for stage in build_chain
        for instruction in stage.instructions
    ):
        raise InvariantError(f"The {BUILD_STAGE!r} stage must install the build tools (dev OS dependencies)")
    allowed_copies = ALLOWED_COPIES_FROM_BUILD_STAGE + ((PROD_ONLY_COPY_FROM_BUILD_STAGE,) if prod else ())
    for stage in final_chain:
        for instruction in stage.instructions:
            if not instruction.startswith("RUN ") and not instruction.startswith("COPY "):
                continue
            if "install_os_dependencies.sh dev" in instruction:
                raise InvariantError(f"Stage {stage.name!r} installs the build tools: {instruction!r}")
            if instruction.startswith("RUN ") and re.search(r"apt-get install|apt install", instruction):
                tools = BUILD_TOOLS_PATTERN.findall(instruction)
                if tools:
                    raise InvariantError(
                        f"Stage {stage.name!r} installs build tools {tools}: {instruction!r}"
                    )
            if f"--from={BUILD_STAGE}" in instruction:
                source = instruction.split()[-2]
                if source not in allowed_copies:
                    raise InvariantError(
                        f"Stage {stage.name!r} copies {source} from {BUILD_STAGE!r} - only the installed "
                        f"packages may be copied: {instruction!r}"
                    )
    runtime_deps = parsed.heredocs.get("/install_os_dependencies.sh", "")
    runtime_function = re.search(
        r"function get_runtime_apt_deps\(\) \{\n(.*?)\n\}\n", runtime_deps, re.DOTALL
    )
    if not runtime_function:
        raise InvariantError("install_os_dependencies.sh must define get_runtime_apt_deps")
    tools = [
        tool
        for tool in BUILD_TOOLS_PATTERN.findall(runtime_function.group(1))
        if tool not in ALLOWED_RUNTIME_DEV_PACKAGES
    ]
    if tools:
        raise InvariantError(f"The runtime apt dependencies of the final image include build tools: {tools}")


def check_shell_scripts(content: str) -> None:
    """Check that every script inlined into the Dockerfile is still valid bash or Python."""
    parsed = parse_dockerfile(content)
    for destination, body in parsed.heredocs.items():
        if destination.endswith(".py"):
            try:
                compile(body, destination, "exec")
            except SyntaxError as error:
                raise InvariantError(
                    f"The inlined script {destination} is not valid Python: {error}"
                ) from error
            continue
        if not destination.endswith(".sh") and not body.startswith("#!/usr/bin/env bash"):
            continue
        result = subprocess.run(["bash", "-n"], input=body, text=True, capture_output=True, check=False)
        if result.returncode != 0:
            raise InvariantError(
                f"The inlined script {destination} is not valid bash: {result.stderr.strip()}"
            )


PROD_ALLOWED_CONTEXT_COPIES = (
    "COPY --chown=${AIRFLOW_UID}:0 ${DOCKER_CONTEXT_FILES} /docker-context-files",
    "COPY --chown=airflow:0 ${AIRFLOW_SOURCES_FROM} ${AIRFLOW_SOURCES_TO}",
)


def check_prod_context_copies_default_to_itself(content: str) -> None:
    """The context COPY instructions of Dockerfile.PROD must default to Dockerfile.PROD, the one file always there."""
    for arg in ("DOCKER_CONTEXT_FILES", "AIRFLOW_SOURCES_FROM"):
        defaults = re.findall(rf'^ARG {arg}="([^"]*)"', content, re.MULTILINE)
        if defaults != ["Dockerfile.PROD"]:
            raise InvariantError(
                f'{arg} must default to "Dockerfile.PROD" in Dockerfile.PROD, got {defaults}'
            )


# The build args of the earlier user Dockerfiles that installed from local packages. Ignoring them would
# silently build an image without those packages.
DOCKER_CONTEXT_FILES_ARGS = ("DOCKER_CONTEXT_FILES", "INSTALL_DISTRIBUTIONS_FROM_CONTEXT")


def check_docker_context_files_args_fail(content: str) -> None:
    """The user Dockerfile must fail - not ignore - the docker-context-files build args of its earlier versions."""
    for stage in parse_dockerfile(content).stages:
        if all(f'ARG {arg}=""' in stage.instructions for arg in DOCKER_CONTEXT_FILES_ARGS) and any(
            instruction.startswith("RUN ")
            and all(f"${{{arg}}}" in instruction for arg in DOCKER_CONTEXT_FILES_ARGS)
            and "exit 1" in instruction
            for instruction in stage.instructions
        ):
            return
    raise InvariantError(
        f"The user Dockerfile must declare {' and '.join(DOCKER_CONTEXT_FILES_ARGS)} and fail when either "
        "is passed"
    )


def check_dockerfiles(prod_content: str, user_content: str) -> None:
    if (
        not prod_content.startswith("# syntax=")
        or user_content.splitlines()[0] != prod_content.splitlines()[0]
    ):
        raise InvariantError("Both Dockerfiles must start with the same '# syntax=' parser directive")
    check_standalone(prod_content, allowed_context_copies=PROD_ALLOWED_CONTEXT_COPIES)
    check_prod_context_copies_default_to_itself(prod_content)
    check_multi_stage(prod_content, prod=True)
    check_standalone(user_content)
    check_multi_stage(user_content)
    check_shell_scripts(user_content)
    check_docker_context_files_args_fail(user_content)
    if any(marker in user_content for marker in ("user-dockerfile-skip]", "user-dockerfile-replace]")):
        raise InvariantError("The user Dockerfile still contains user-dockerfile markers")


def main() -> int:
    prod_content = DOCKERFILE_PROD_PATH.read_text()
    try:
        user_content = extract_user_dockerfile(prod_content)
        check_dockerfiles(prod_content, user_content)
    except (MarkerError, InvariantError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    if not USER_DOCKERFILE_PATH.exists() or USER_DOCKERFILE_PATH.read_text() != user_content:
        USER_DOCKERFILE_PATH.write_text(user_content)
        print(f"Regenerated {USER_DOCKERFILE_PATH.relative_to(AIRFLOW_ROOT_PATH)} from Dockerfile.PROD")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
