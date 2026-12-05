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

import hashlib
import re

from airflow_breeze.global_constants import (
    HARDENED_OS_DEPS_IMAGE_DIGESTS,
    HARDENED_OS_DEPS_IMAGE_REPOSITORY,
    HARDENED_PYTHON_IMAGE_MIRROR,
    OS_DEPS_IMAGE_TYPES,
    OsDepsImageType,
    get_os_deps_image_tag,
)
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

INSTALL_OS_DEPENDENCIES_SCRIPT_PATH = AIRFLOW_ROOT_PATH / "scripts" / "docker" / "install_os_dependencies.sh"
OS_DEPS_DATABASE_CLIENT_SCRIPTS = ("common.sh", "install_mysql.sh", "install_mssql.sh", "install_postgres.sh")
# Set on the published multi-platform index, for the upgrade check to copy into the pin.
OS_DEPS_IMAGE_INPUTS_HASH_ANNOTATION = "org.apache.airflow.os-deps.inputs-hash"
# Part of the inputs hash, and so of every content tag: bump it when the images already published have
# to be built and published again for a reason their inputs do not show. 2: the inputs hash annotation,
# which images published before it lack, and which the upgrade check needs to pin an image.
OS_DEPS_IMAGE_FORMAT_VERSION = 2


def extract_dockerfile_stage(dockerfile_content: str, target: str) -> str:
    """Return the text of one stage of a Dockerfile, from its FROM line to the next stage."""
    match = re.search(
        rf"^FROM \S+ as {re.escape(target)}\n.*?(?=^FROM |\Z)", dockerfile_content, re.MULTILINE | re.DOTALL
    )
    if not match:
        raise ValueError(f"The Dockerfile has no stage named {target!r}")
    return match.group(0)


def get_os_deps_image_build_args(
    image_type: OsDepsImageType, python_tag: str, python_digest: str
) -> dict[str, str]:
    """
    Return the build args of an OS-dependencies image built on a mirrored base image tag.

    They must give the installation the same environment the CI and PROD builds give it, or the
    marker install_os_dependencies.sh writes would not match there and the installation would run again.
    Those builds pass the Python patchlevel they are pinned to - the one in the base image tag - and
    the database clients of their default parameters, which the images install too.
    """
    # The build params import this module to look up the pins.
    from airflow_breeze.params.build_ci_params import BuildCiParams
    from airflow_breeze.params.build_prod_params import BuildProdParams

    build_args = {
        "BASE_IMAGE": f"{HARDENED_PYTHON_IMAGE_MIRROR}:{python_tag}@{python_digest}",
        "AIRFLOW_PYTHON_VERSION": python_tag.split("-", 1)[0],
    }
    if image_type.dockerfile == "Dockerfile":
        prod_params = BuildProdParams()
        build_args.update(
            {
                "AIRFLOW_IMAGE_FLAVOR": "hardened",
                "INSTALL_MYSQL_CLIENT": prod_params.install_mysql_client,
                "INSTALL_MYSQL_CLIENT_TYPE": prod_params.install_mysql_client_type,
                "INSTALL_MSSQL_CLIENT": prod_params.install_mssql_client,
                "INSTALL_POSTGRES_CLIENT": prod_params.install_postgres_client,
            }
        )
    else:
        build_args["INSTALL_MYSQL_CLIENT_TYPE"] = BuildCiParams().install_mysql_client_type
    return build_args


def compute_os_deps_image_inputs_hash(image_type: OsDepsImageType, build_args: dict[str, str]) -> str:
    """Hash what an OS-dependencies image is built from apart from its base image, whose tag it gets."""
    inputs = hashlib.sha256()
    inputs.update(f"format={OS_DEPS_IMAGE_FORMAT_VERSION}\n".encode())
    scripts_dir = INSTALL_OS_DEPENDENCIES_SCRIPT_PATH.parent
    # The same files the marker in install_os_dependencies.sh hashes: a change to any of them must
    # produce a new image, not only a reinstall on top of the pinned one.
    for path in [
        INSTALL_OS_DEPENDENCIES_SCRIPT_PATH,
        *(scripts_dir / name for name in OS_DEPS_DATABASE_CLIENT_SCRIPTS),
        *sorted((scripts_dir / "keys").glob("*")),
    ]:
        inputs.update(f"{path.relative_to(scripts_dir)}\n".encode())
        inputs.update(path.read_bytes())
    dockerfile_content = (AIRFLOW_ROOT_PATH / image_type.dockerfile).read_text()
    inputs.update(extract_dockerfile_stage(dockerfile_content, image_type.target).encode())
    for name, value in sorted(build_args.items()):
        if name != "BASE_IMAGE":
            inputs.update(f"{name}={value}\n".encode())
    return inputs.hexdigest()


def get_pinned_os_deps_image(image_type: str, python: str) -> str | None:
    """
    Return the pinned OS-dependencies image of an installation type, or None if there is none to use.

    A pin is used only while this tree would build the same image. The pins move only in the upgrade PR,
    so after a change to the OS-dependency scripts or Dockerfile stages they lag behind - and running
    the changed installation on top of the old image would only test additions and redo every
    installer on its own earlier result, which not all of them survive. Such a build installs on
    BASE_IMAGE instead, as a PR changing those files does.
    """
    tag = get_os_deps_image_tag(image_type, python)
    pin = HARDENED_OS_DEPS_IMAGE_DIGESTS.get(tag)
    if not pin:
        return None
    os_deps_image_type = next(t for t in OS_DEPS_IMAGE_TYPES if t.name == image_type)
    python_tag = tag.removeprefix(f"{image_type}-")
    # The base image digest is not part of the hash.
    build_args = get_os_deps_image_build_args(os_deps_image_type, python_tag, "")
    if pin.get("inputs_hash") != compute_os_deps_image_inputs_hash(os_deps_image_type, build_args):
        console_print(
            f"[warning]The pinned {HARDENED_OS_DEPS_IMAGE_REPOSITORY}:{tag} was built from other "
            "OS-dependency scripts or Dockerfile stages than these - installing them on the base image. "
            "Run 'breeze ci upgrade' after the next OS-dependencies images build to move the pin.[/]"
        )
        return None
    return f"{HARDENED_OS_DEPS_IMAGE_REPOSITORY}:{tag}@{pin['digest']}"
