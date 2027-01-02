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

from __future__ import annotations

import asyncio
import json
import os
import shlex
import subprocess
import threading
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import TYPE_CHECKING, Any

import airflow_google_provider_resource_cleanup.constants as c
import google.auth
from google.auth.transport.requests import Request

if TYPE_CHECKING:
    from google.auth.credentials import Credentials

GOOGLE_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

NOT_FOUND_STDERR_MARKERS = (
    "not_found",
    "not found",
    "does not exist",
    "matched no objects or buckets",
    "returned error: 404",
)

_google_credentials: Credentials | None = None
_google_credentials_lock = threading.Lock()


def run_command(cmd: str, log_prefix: str = ""):
    print(f'{log_prefix}Executing the command: "{cmd}"...')
    os.system(cmd)


async def run_command_async(
    cmd: str,
    log_prefix: str = "",
    *,
    env: dict[str, str] | None = None,
    check: bool = False,
    ignore_not_found: bool = False,
) -> bool | None:
    print(f'{log_prefix}Executing the command: "{cmd}"...')
    process = await asyncio.create_subprocess_shell(
        cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    stdout, stderr = await process.communicate()
    print(f"{log_prefix}Command exited with code: {process.returncode}")
    stdout_text = (stdout or b"").decode().strip()
    stderr_text = (stderr or b"").decode().strip()
    if stdout_text:
        print(f"{log_prefix}Stdout:\n{stdout_text}")
    if stderr_text:
        print(f"{log_prefix}Stderr:\n{stderr_text}")
    if process.returncode:
        if (
            ignore_not_found
            and process.returncode != 127  # the shell's "command not found"
            and any(marker in stderr_text.lower() for marker in NOT_FOUND_STDERR_MARKERS)
        ):
            print(f"{log_prefix}Resource no longer exists.")
            return False
        if check:
            raise subprocess.CalledProcessError(
                process.returncode,
                cmd,
                output=stdout_text,
                stderr=stderr_text,
            )

    return None


def get_resources_file(
    system_tests_project, resource_type: str | None = None, resource_file_path: Path | None = None
):
    if resource_file_path:
        return Path(resource_file_path)

    if resource_type is None:
        resources_file = c.RESOURCES_FOLDER / system_tests_project / "resources.json"
    else:
        resources_file = c.RESOURCES_FOLDER / system_tests_project / f"{resource_type}.json"

    return resources_file


def init_directories():
    directories = [c.RESOURCES_FOLDER, c.OUTPUT_FOLDER]
    for directory in directories:
        ensure_path(directory)


def ensure_path(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)


JsonData = dict[str, Any] | list[Any]


def load_json(file_path: Path) -> JsonData:
    with file_path.open() as file:
        return json.load(file)


def load_project_configuration(project_id) -> dict[str, Any]:
    config_file = c.CONFIG_FOLDER / f"{project_id}.json"
    data = load_json(config_file)
    if not isinstance(data, dict):
        raise TypeError(f'Expected project configuration "{config_file}" to be a JSON object.')
    return data


def check_white_list(resource: dict, config: GCPProjectConfig, silent: bool = False) -> bool:
    asset_type = resource.get("assetType", "N/a")

    if asset_type in c.DO_NOT_DELETE_ASSET_TYPES:
        if not silent:
            print(f'The asset type: "{asset_type}" is protected. Ignoring!')
        return False

    name = resource.get("name", "N/a")

    protected_resources = config.protected_resources.get(asset_type, [])
    if name in protected_resources:
        if not silent:
            print(f'The resource: "{name}" is protected. Ignoring!')
        return False

    labels = resource.get("labels", {})
    if labels:
        for label_key, label_value in labels.items():
            if label_key in c.DO_NOT_DELETE_LABELS or label_value in c.DO_NOT_DELETE_LABELS:
                if not silent:
                    print(
                        f'The label: "{label_key}={label_value}" is protected for resource "{name}". Ignoring!'
                    )
                return False

    return True


def get_aiplatform_client_options(resource: dict):
    location = resource.get("location")
    api_endpoint = f"{location}-aiplatform.googleapis.com"
    client_options = {"api_endpoint": api_endpoint}
    return client_options


def get_resource_path(resource: dict) -> str:
    raw_name = resource.get("name")
    if not isinstance(raw_name, str):
        raise TypeError("Resource name must be a string.")
    _, name = raw_name.split("googleapis.com/")
    return name


def _extract_project_id(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    candidate = value.strip().split("/")[-1]
    # Several gcloud/REST delete APIs reject numeric project numbers and "_" wildcards.
    if not candidate or candidate == "_" or candidate.isdigit():
        return None
    return candidate


def resolve_project_id(resource: dict, project_id: str | None = None) -> str | None:
    path_parts = get_resource_path(resource).split("/")
    if path_parts[0] == "projects" and len(path_parts) >= 2:
        extracted_project = _extract_project_id(path_parts[1])
        if extracted_project:
            return extracted_project
    return _extract_project_id(resource.get("project")) or _extract_project_id(project_id)


def build_project_flag(resource: dict, project_id: str | None = None) -> str:
    resolved_project_id = resolve_project_id(resource, project_id=project_id)
    return f" --project={resolved_project_id}" if resolved_project_id else ""


def resolve_resource_path(resource: dict, project_id: str | None = None) -> str:
    path = get_resource_path(resource)
    path_parts = path.split("/")
    if len(path_parts) >= 2 and path_parts[0] == "projects" and path_parts[1].isdigit():
        resolved_project_id = _extract_project_id(resource.get("project")) or _extract_project_id(project_id)
        if resolved_project_id:
            path_parts[1] = resolved_project_id
            return "/".join(path_parts)
    return path


def get_resource_name_for_compute(resource: dict) -> str:
    resource_path = resource.get("name")
    if not isinstance(resource_path, str):
        raise TypeError("Resource name must be a string.")
    return resource_path.replace("//compute.googleapis.com/", "")


def _get_access_token() -> str:
    global _google_credentials

    with _google_credentials_lock:
        if _google_credentials is None:
            _google_credentials, _ = google.auth.default(scopes=[GOOGLE_CLOUD_PLATFORM_SCOPE])
        if not _google_credentials.valid:
            _google_credentials.refresh(Request())
        if not _google_credentials.token:
            raise RuntimeError("Google credentials did not provide an access token.")
        return _google_credentials.token


async def curl(
    url: str,
    method: str = "DELETE",
    log_prefix: str = "",
    data: dict[str, Any] | None = None,
    *,
    check: bool = True,
    ignore_not_found: bool = True,
) -> bool | None:
    access_token = await asyncio.to_thread(_get_access_token)
    quota_project_id = getattr(_google_credentials, "quota_project_id", None)
    env = os.environ.copy()
    env["GOOGLE_OAUTH_ACCESS_TOKEN"] = access_token
    command = [
        "curl",
        "--fail",
        "--silent",
        "--show-error",
        "--http1.1",
        "--retry",
        "5",
        "--retry-delay",
        "5",
        "--retry-max-time",
        "120",
        "-X",
        shlex.quote(method),
        '-H "Authorization: Bearer $GOOGLE_OAUTH_ACCESS_TOKEN"',
        '-H "Content-Type: application/json; charset=utf-8"',
    ]
    if isinstance(quota_project_id, str) and quota_project_id:
        command.extend(("-H", shlex.quote(f"x-goog-user-project: {quota_project_id}")))
    if data is not None:
        command.extend(("--data", shlex.quote(json.dumps(data))))
    command.append(shlex.quote(url))

    cmd = " ".join(command)
    return await run_command_async(
        cmd,
        log_prefix,
        env=env,
        check=check,
        ignore_not_found=ignore_not_found,
    )


def dump_json(file_path: Path, data: JsonData) -> None:
    with file_path.open("w") as file:
        json.dump(data, file)


@dataclass
class GCPProjectConfig:
    """
    JSON config representation for a GCP project.

    Example::

        {
            "project_id": "",
            "protected_resources": {
                "<asset_type>": ["<resource_name>", "<resource_name>"],
                "storage.googleapis.com/Bucket": ["//storage.googleapis.com/example-system-test-bucket"],
            },
        }

    :param project_id: The ID of the GCP project.
    :param protected_resources: Asset types mapped to resource names that should not be deleted.
    :param default_location: The default GCP location to use for resources.
    """

    project_id: str
    protected_resources: dict[str, list[str]] = field(default_factory=dict)
    default_location: str = "us-central1"

    @classmethod
    def load_from_file(cls, project_id, config_path: Path | None = None):
        file = Path(config_path) if config_path else c.CONFIG_FOLDER / f"{project_id}.json"
        if not file.exists():
            cfg = GCPProjectConfig(project_id=project_id)
            ensure_path(file.parent)
            dump_json(file, asdict(cfg))
            return cfg

        data = load_json(file)
        if not isinstance(data, dict):
            raise TypeError(f'Expected project configuration "{file}" to be a JSON object.')
        allowed_keys = {field_.name for field_ in fields(cls)}
        unknown_keys = sorted(set(data) - allowed_keys)
        if unknown_keys:
            raise ValueError(
                f'Unexpected key(s) in project configuration "{file}": {", ".join(unknown_keys)}. '
                f"Supported keys are: {', '.join(sorted(allowed_keys))}."
            )

        config_data = data.copy()
        config_data.pop("project_id", None)  # The CLI project ID always wins over the config file value.
        return GCPProjectConfig(project_id=project_id, **config_data)


def get_auxiliary_asset_data_item(
    project_id, asset_type="vertex_ai_raycluster", config_path: Path | None = None
):
    cfg = GCPProjectConfig.load_from_file(project_id, config_path=config_path)
    return {
        "assetType": asset_type,
        "project": project_id,
        "location": cfg.default_location,
    }


def provide_auxiliary_asset_resource_file(
    project_id,
    asset_type,
    resource_file_path: Path | None = None,
    config_path: Path | None = None,
):
    resources_file = get_resources_file(project_id, asset_type, resource_file_path=resource_file_path)
    ensure_path(resources_file.parent)
    dump_json(
        resources_file,
        [get_auxiliary_asset_data_item(project_id, asset_type, config_path=config_path)],
    )
