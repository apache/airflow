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
import shutil
from pathlib import Path

from packaging.version import Version

from airflow_breeze.global_constants import (
    get_airflow_mypy_version,
    get_airflow_version,
    get_airflowctl_version,
    get_java_sdk_version,
    get_task_sdk_version,
    get_ts_sdk_version,
)
from airflow_breeze.utils.console import Output, get_console
from airflow_breeze.utils.helm_chart_utils import chart_version
from airflow_breeze.utils.packages import get_provider_distributions_metadata, get_short_package_name
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.publish_docs_helpers import pretty_format_path

PROCESS_TIMEOUT = 15 * 60

GENERATED_PATH = AIRFLOW_ROOT_PATH / "generated"


class DocsPublisher:
    """Documentation builder for Airflow Docs Publishing."""

    def __init__(self, package_name: str, output: Output | None, verbose: bool):
        self.package_name = package_name
        self.output = output
        self.verbose = verbose

    @property
    def is_versioned(self):
        """Is current documentation package versioned?"""
        # Disable versioning. This documentation does not apply to any released product and we can update
        # it as needed, i.e. with each new package of providers.
        return self.package_name not in ("apache-airflow-providers", "docker-stack")

    @property
    def _build_dir(self) -> str:
        if self.is_versioned:
            version = "stable"
            return f"{GENERATED_PATH}/_build/docs/{self.package_name}/{version}"
        return f"{GENERATED_PATH}/_build/docs/{self.package_name}"

    @property
    def _current_version(self):
        if not self.is_versioned:
            msg = (
                "This documentation package is not versioned. "
                "Make sure to add version in `provider.yaml` for the package."
            )
            raise RuntimeError(msg)

        # Read version from stable.txt file
        stable_txt_path = f"{GENERATED_PATH}/_build/docs/{self.package_name}/stable.txt"
        if os.path.exists(stable_txt_path):
            with open(stable_txt_path) as f:
                return f.read().strip()

        # Fallback to reading from source files if stable.txt doesn't exist
        if self.package_name == "apache-airflow":
            return get_airflow_version()
        if self.package_name.startswith("apache-airflow-providers-"):
            provider = get_provider_distributions_metadata().get(get_short_package_name(self.package_name))
            return provider["versions"][0]
        if self.package_name == "task-sdk":
            return get_task_sdk_version()
        if self.package_name == "ts-sdk":
            return get_ts_sdk_version()
        if self.package_name == "helm-chart":
            return chart_version()
        if self.package_name == "apache-airflow-ctl":
            return get_airflowctl_version()
        if self.package_name == "apache-airflow-mypy":
            return get_airflow_mypy_version()
        if self.package_name == "java-sdk":
            return get_java_sdk_version()
        raise SystemExit(f"Unsupported package: {self.package_name}")

    @property
    def _publish_dir(self) -> str:
        if self.is_versioned:
            return f"docs-archive/{self.package_name}/{self._current_version}"
        return f"docs-archive/{self.package_name}"

    def _comparable_version(self, version: str) -> Version:
        """Parse a documentation version for comparison."""
        # Java SDK snapshots precede the corresponding final release.
        if self.package_name == "java-sdk" and version.endswith("-SNAPSHOT"):
            version = version.removesuffix("-SNAPSHOT") + ".dev0"
        return Version(version)

    def publish(self, override_versioned: bool, airflow_site_dir: str):
        """Copy documentation packages files to airflow-site repository."""
        get_console(output=self.output).print(f"Publishing docs for {self.package_name}")
        # Nothing staged for this package: skip before _publish_dir resolves a version
        # that may not be resolvable, and before an existing output dir is deleted below
        # with nothing to replace it.
        if not os.path.exists(self._build_dir):
            get_console(output=self.output).print(f"Build directory {self._build_dir} does not exist!")
            get_console(output=self.output).print()
            return 0, f"Skipping {self.package_name}: Build directory does not exist"

        output_dir = os.path.join(airflow_site_dir, self._publish_dir)
        stable_path = Path(output_dir).parent / "stable.txt"
        update_stable = False
        current_version = None
        published_version = None
        if self.is_versioned:
            current_version = self._current_version
            incoming = self._comparable_version(current_version)
            if stable_path.exists():
                published_version = stable_path.read_text(encoding="utf-8").strip()
                update_stable = incoming >= self._comparable_version(published_version)
            else:
                update_stable = True

        pretty_source = pretty_format_path(self._build_dir, os.getcwd())
        pretty_target = pretty_format_path(output_dir, airflow_site_dir)
        get_console(output=self.output).print(f"Copy directory: {pretty_source} => {pretty_target}")
        if os.path.exists(output_dir):
            if self.is_versioned:
                if override_versioned:
                    get_console(output=self.output).print(f"Overriding previously existing {output_dir}! ")
                else:
                    get_console(output=self.output).print(
                        f"Skipping previously existing {output_dir}! "
                        f"Delete it manually if you want to regenerate it!"
                    )
                    get_console(output=self.output).print()
                    return 1, f"Skipping {self.package_name}: Previously existing directory"
            # Delete the existing directory when replacement is allowed.
            shutil.rmtree(output_dir)

        shutil.copytree(self._build_dir, output_dir)
        if self.is_versioned:
            if update_stable:
                stable_path.write_text(f"{current_version}\n", encoding="utf-8")
            else:
                get_console(output=self.output).print(
                    f"Keeping stable version {published_version}; published {current_version} "
                    "only to its versioned directory."
                )
        get_console(output=self.output).print()
        return 0, f"Docs published: {self.package_name}"
