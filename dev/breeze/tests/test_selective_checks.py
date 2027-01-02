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

import json
import re
import subprocess
from typing import Any
from unittest.mock import Mock, patch

import pytest
import requests
from rich.console import Console

from airflow_breeze.global_constants import (
    ALLOWED_ELASTICSEARCH_VERSIONS,
    ALLOWED_KUBERNETES_VERSIONS,
    ALLOWED_OPENSEARCH_VERSIONS,
    ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS,
    CI_AMD_PLATFORM,
    CI_ARM_PLATFORM,
    COMMITTERS,
    CURRENT_PYTHON_MAJOR_MINOR_VERSIONS,
    DEFAULT_KUBERNETES_VERSION,
    DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
    FILES_FOR_REBUILD_CHECK,
    JAVA_SDK_VERSION,
    NUMBER_OF_CORE_SLICES,
    NUMBER_OF_CORE_SLICES_ON_RUNS_ON,
    NUMBER_OF_LOW_DEP_SLICES,
    PROVIDERS_COMPATIBILITY_TESTS_MATRIX,
    GithubEvents,
    all_helm_test_packages,
    get_airflow_version,
    get_provider_split_test_types,
)
from airflow_breeze.utils.fork_compare import UpstreamFileError
from airflow_breeze.utils.functools_cache import clearable_cache
from airflow_breeze.utils.packages import (
    get_available_distributions,
    get_provider_distributions_metadata,
    get_provider_root_path,
)
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.provider_dependencies import get_provider_dependencies
from airflow_breeze.utils.selective_checks import (
    ALL_CI_SELECTIVE_TEST_TYPES,
    CANARY_LABEL,
    CI_FILE_GROUP_MATCHES,
    COMPONENT_BRANCH_OUTPUTS,
    FULL_TESTS_NEEDED_LABEL,
    IMPORT_GRAPH_NARROWING_LABEL,
    LONG_RUNNING_TEST_PROVIDERS,
    PROVIDERS_WITH_PROCESS_GLOBAL_TEST_SIDE_EFFECTS,
    FileGroupForCi,
    SelectiveChecks,
    _find_test_helper_importers,
    _get_test_list_as_json,
    _get_test_type_description,
    _imports_module,
    _split_list,
)

ANSI_COLORS_MATCHER = re.compile(r"(?:\x1B[@-_]|[\x80-\x9F])[0-?]*[ -/]*[@-~]")

ALL_DOCS_SELECTED_FOR_BUILD = ""
ALL_PROVIDERS_AFFECTED = ""

ALL_KUBERNETES_VERSIONS_AS_STRING = " ".join(ALLOWED_KUBERNETES_VERSIONS)
ALL_KUBERNETES_VERSIONS_AS_LIST = "[" + ", ".join([f"'{v}'" for v in ALLOWED_KUBERNETES_VERSIONS]) + "]"
ALL_PYTHON_VERSIONS_AS_STRING = " ".join(ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS)
ALL_PYTHON_VERSIONS_AS_LIST = "[" + ", ".join([f"'{v}'" for v in ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS]) + "]"
CURRENT_PYTHON_VERSIONS_AS_LIST = (
    "[" + ", ".join([f"'{v}'" for v in CURRENT_PYTHON_MAJOR_MINOR_VERSIONS]) + "]"
)

DEFAULT_HELM_K8S_VERSION = ALLOWED_KUBERNETES_VERSIONS[0].lstrip("v")
LAST_HELM_K8S_VERSION = ALLOWED_KUBERNETES_VERSIONS[-1].lstrip("v")
DEFAULT_HELM_K8S_VERSIONS_JSON = json.dumps([DEFAULT_HELM_K8S_VERSION])
ALL_HELM_K8S_VERSIONS_JSON = json.dumps(
    [DEFAULT_HELM_K8S_VERSION]
    if DEFAULT_HELM_K8S_VERSION == LAST_HELM_K8S_VERSION
    else [DEFAULT_HELM_K8S_VERSION, LAST_HELM_K8S_VERSION]
)

PYTHON_K8S_COMBO_LENGTH = max(len(ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS), len(ALLOWED_KUBERNETES_VERSIONS))
PYTHON_VERSIONS_MAX = (ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS * 2)[:PYTHON_K8S_COMBO_LENGTH]
KUBERNETES_VERSIONS_MAX = (ALLOWED_KUBERNETES_VERSIONS * 2)[:PYTHON_K8S_COMBO_LENGTH]

ZIP_PYTHON_AND_KUBERNETES_VERSIONS_AS_STRING = " ".join(
    [f"{t[0]}-{t[1]}" for t in zip(PYTHON_VERSIONS_MAX, KUBERNETES_VERSIONS_MAX)]
)
ZIP_PYTHON_AND_KUBERNETES_VERSIONS_AS_LIST = (
    "[" + ", ".join([f"'{t[0]}-{t[1]}'" for t in zip(PYTHON_VERSIONS_MAX, KUBERNETES_VERSIONS_MAX)]) + "]"
)


ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON = json.dumps(
    _get_test_list_as_json(_split_list(sorted(ALL_CI_SELECTIVE_TEST_TYPES.split()), NUMBER_OF_CORE_SLICES))
)

ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON = json.dumps(
    [
        {
            "description": "-amazon,celer...standard",
            "test_types": "Providers[-amazon,celery,google,standard] "
            "Providers[amazon] Providers[celery] Providers[google] Providers[standard]",
        }
    ]
)

LIST_OF_ALL_PROVIDER_TESTS = [
    f"Providers[{provider}]" for provider in get_available_distributions(include_not_ready=True)
]

LIST_OF_ALL_PROVIDER_TESTS_ON_RUNS_ON = [
    test_type
    for provider in get_available_distributions(include_not_ready=True)
    for test_type in get_provider_split_test_types(provider)
]

LIST_OF_ALL_PROVIDER_TESTS_AS_JSON = json.dumps(
    _get_test_list_as_json(_split_list(sorted(LIST_OF_ALL_PROVIDER_TESTS), 5))
)


ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,flynt,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)

ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED = "identity"

ALL_SKIPPED_COMMITS_IF_ONLY_UI_OPENAPI_CHANGED = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,flynt,identity,ktlint,"
    "lint-helm-chart,mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,"
    "mypy-airflow-e2e-tests,mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,"
    "mypy-kubernetes-tests,mypy-scripts,mypy-shared-configuration,mypy-shared-dagnode,"
    "mypy-shared-listeners,mypy-shared-logging,mypy-shared-module_loading,"
    "mypy-shared-observability,mypy-shared-plugins_manager,mypy-shared-providers_discovery,"
    "mypy-shared-secrets_backend,mypy-shared-secrets_masker,mypy-shared-serialization,"
    "mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,"
    "mypy-task-sdk-integration-tests,regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema"
)

ALL_SKIPPED_COMMITS_IF_NO_UI = (
    "check-ts-sdk-supervisor-schema,identity,ktlint,mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)
ALL_SKIPPED_COMMITS_IF_NO_HELM_TESTS = (
    "check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema"
)

ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS = (
    "check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)

# API source/test change with NO OpenAPI spec change: the full matrix is no longer
# forced. airflow-core Python changed (so mypy-airflow-core + flynt run); no
# provider.yaml, helm, or UI files changed, so those checks stay skipped.
ALL_SKIPPED_COMMITS_IF_ONLY_API_SOURCE_CHANGED = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,"
    "mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)

ALL_SKIPPED_COMMITS_IF_NO_PROVIDERS_AND_UI = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)

ALL_SKIPPED_COMMITS_IF_NO_PROVIDERS = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)


ALL_SKIPPED_COMMITS_IF_NO_PROVIDERS_UI_AND_HELM_TESTS = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)

ALL_SKIPPED_COMMITS_IF_NO_CODE_PROVIDERS_AND_HELM_TESTS = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,flynt,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema"
)

ALL_SKIPPED_COMMITS_IF_NOT_IMPORTANT_FILES_CHANGED = (
    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,flynt,identity,ktlint,lint-helm-chart,"
    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
    "mypy-scripts,"
    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
)


All_SKIPPED_COMMITS_IF_NON_MAIN_BRANCH = (
    "check-airflow-provider-compatibility,check-airflow-providers-bug-report-template,"
    "check-extra-packages-references,check-provider-yaml-valid,"
    "compile-fab-assets,generate-openapi-spec-fab,identity,"
    "lint-helm-chart,validate-operators-init"
)


# commit that is neutral - allows to keep pyproject.toml-changing PRS neutral for unit tests
NEUTRAL_COMMIT = "938f0c1f3cc4cbe867123ee8aa9f290f9f18100a"


def escape_ansi_colors(line):
    return ANSI_COLORS_MATCHER.sub("", line)


@clearable_cache
def get_rich_console() -> Console:
    return Console(color_system="truecolor", force_terminal=True)


def print_in_color(s: Any = ""):
    get_rich_console().print(s)


def get_outputs_from_stderr(stderr: str) -> dict[str, str]:
    escaped_stderr = escape_ansi_colors(stderr)
    return dict(line.split("=", 1) for line in escaped_stderr.splitlines() if "=" in line)


def assert_outputs_are_printed(expected_outputs: dict[str, str], stderr: str):
    received_output_as_dict = get_outputs_from_stderr(stderr)
    for expected_key, expected_value in expected_outputs.items():
        if expected_value is None:
            if expected_key in received_output_as_dict:
                print_in_color(f"\n[red]ERROR: The '{expected_key}' should not be present in:[/]")
                print_in_color(received_output_as_dict)
                print_in_color("\n")
                assert expected_key is not None

        else:
            received_value = received_output_as_dict.get(expected_key)
            if received_value != expected_value:
                if received_value is not None:
                    print_in_color(f"\n[red]ERROR: The key '{expected_key}' has unexpected value:")
                    print(
                        received_value,
                    )
                    print_in_color("Expected value:\n")
                    print(expected_value)
                    print_in_color("\nOutput received:")
                    print_in_color(received_output_as_dict)
                    print_in_color()
                    assert received_value == expected_value, f"Correct value for {expected_key!r}"
                else:
                    print_in_color(
                        f"\n[red]ERROR: The key '{expected_key}' missing but it is expected. Expected value:"
                    )
                    print_in_color(expected_value)
                    print_in_color("\nOutput received:")
                    print(received_output_as_dict)
                    print_in_color()
                    print(received_output_as_dict)
                    print_in_color()
                    assert received_value is not None


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        (
            pytest.param(
                ("INTHEWILD.md",),
                {
                    "selected-providers-list-as-string": None,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "false",
                    "run-amazon-tests": "false",
                    "docs-build": "false",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": None,
                    "providers-test-types-list-as-strings-in-json": None,
                    "individual-providers-test-types-list-as-strings-in-json": None,
                    "run-mypy-providers": "false",
                },
                id="No tests on simple change",
            )
        ),
        (
            pytest.param(
                ("pyproject.toml",),
                {
                    "ci-image-build": "true",
                },
                id="CI image build and when pyproject.toml change",
            )
        ),
        (
            pytest.param(
                ("airflow-core/src/airflow/api/file.py",),
                {
                    "full-tests-needed": "false",
                    "selected-providers-list-as-string": "common.compat fab",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "run-api-tests": "true",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_ONLY_API_SOURCE_CHANGED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "API...Always", "test_types": "API Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "common.compat,fab", "test_types": "Providers[common.compat,fab]"}]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "common.compat...fab",
                                "test_types": "Providers[common.compat] Providers[fab]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "false",
                },
                id="API source change (no spec) runs API + fab only, not the full matrix",
            )
        ),
        (
            pytest.param(
                ("airflow-core/src/airflow/api_fastapi/file.py",),
                {
                    "full-tests-needed": "false",
                    "selected-providers-list-as-string": "common.compat fab",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "run-api-tests": "true",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_ONLY_API_SOURCE_CHANGED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "API...Always", "test_types": "API Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "common.compat,fab", "test_types": "Providers[common.compat,fab]"}]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "common.compat...fab",
                                "test_types": "Providers[common.compat] Providers[fab]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "false",
                },
                id="fastapi source change (no spec) runs API + fab only, not the full matrix",
            )
        ),
        (
            pytest.param(
                ("airflow-core/tests/unit/api/file.py",),
                {
                    "full-tests-needed": "false",
                    "selected-providers-list-as-string": "common.compat fab",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "run-api-tests": "true",
                    "docs-build": "false",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_ONLY_API_SOURCE_CHANGED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "API...Always", "test_types": "API Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "common.compat,fab", "test_types": "Providers[common.compat,fab]"}]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "common.compat...fab",
                                "test_types": "Providers[common.compat] Providers[fab]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "false",
                },
                id="API test change (no spec) runs API + fab only, not the full matrix",
            )
        ),
        (
            pytest.param(
                ("airflow-core/src/airflow/serialization/python.py",),
                {
                    "selected-providers-list-as-string": None,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        _get_test_list_as_json(
                            _split_list(sorted(["Always", "Core", "Serialization"]), NUMBER_OF_CORE_SLICES)
                        )
                    ),
                    "providers-test-types-list-as-strings-in-json": None,
                    "individual-providers-test-types-list-as-strings-in-json": None,
                    "run-mypy-providers": "false",
                    "skip-providers-tests": "true",
                },
                id="Only Serialization tests",
            )
        ),
        (
            pytest.param(
                (
                    "airflow-core/src/airflow/api/file.py",
                    "providers/postgres/tests/unit/postgres/file.py",
                ),
                {
                    "full-tests-needed": "false",
                    "selected-providers-list-as-string": "amazon common.compat common.sql fab google "
                    "microsoft.azure openlineage pgvector postgres",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "true",
                    "run-api-tests": "true",
                    "docs-build": "true",
                    "skip-prek-hooks": (
                        "check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,"
                        "mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "API...Always", "test_types": "API Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "amazon...google",
                                "test_types": "Providers[amazon] "
                                "Providers[cncf.kubernetes,common.compat,common.sql,fab,microsoft.azure,openlineage,pgvector,postgres] "
                                "Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                },
                id="API source + provider change runs API + affected providers, not the full matrix",
            )
        ),
        (
            pytest.param(
                ("providers/apache/beam/tests/unit/apache/beam/file.py",),
                {
                    "selected-providers-list-as-string": "apache.beam common.compat google",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "false",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                    "run-kubernetes-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam,c...google",
                                "test_types": "Providers[apache.beam,common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam...google",
                                "test_types": "Providers[apache.beam] "
                                "Providers[common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                },
                id="Selected Providers and docs should run",
            )
        ),
        (
            pytest.param(
                ("providers/apache/beam/tests/unit/apache/beam/file.py",),
                {
                    "selected-providers-list-as-string": "apache.beam common.compat google",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "false",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                    "run-kubernetes-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam,c...google",
                                "test_types": "Providers[apache.beam,common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam...google",
                                "test_types": "Providers[apache.beam] "
                                "Providers[common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                    "skip-providers-tests": "false",
                },
                id="Selected Providers should run when system tests are modified",
            )
        ),
        (
            pytest.param(
                (
                    "providers/apache/beam/tests/system/apache/beam/file.py",
                    "providers/apache/beam/tests/unit/apache/beam/file.py",
                ),
                {
                    "selected-providers-list-as-string": "apache.beam common.compat google",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                    "run-kubernetes-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam,c...google",
                                "test_types": "Providers[apache.beam,common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam...google",
                                "test_types": "Providers[apache.beam] "
                                "Providers[common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                    "skip-providers-tests": "false",
                },
                id="Selected Providers and docs should run when both system tests and tests are modified",
            )
        ),
        (
            pytest.param(
                (
                    "providers/apache/beam/tests/system/apache/beam/file.py",
                    "providers/apache/beam/tests/unit/apache/beam/file.py",
                ),
                {
                    "selected-providers-list-as-string": "apache.beam common.compat google",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                    "run-kubernetes-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam,c...google",
                                "test_types": "Providers[apache.beam,common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "apache.beam...google",
                                "test_types": "Providers[apache.beam] "
                                "Providers[common.compat] Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                    "skip-providers-tests": "false",
                },
                id="Selected Providers and docs should run when both system tests and tests are modified for more than one provider",
            )
        ),
        (
            pytest.param(
                ("docs/file.rst",),
                {
                    "selected-providers-list-as-string": None,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-helm-tests": "false",
                    "run-unit-tests": "false",
                    "run-amazon-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE,
                    "run-kubernetes-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": None,
                    "providers-test-types-list-as-strings-in-json": None,
                    "run-mypy-providers": "false",
                },
                id="Only docs builds should run - no tests needed",
            )
        ),
        (
            pytest.param(
                ("task-sdk/src/airflow/sdk/random.py",),
                {
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-api-tests": "false",
                    "run-helm-tests": "false",
                    "run-kubernetes-tests": "false",
                    "run-unit-tests": "true",
                    "run-task-sdk-tests": "true",
                    "run-task-sdk-integration-tests": "true",
                    "docs-build": "true",
                    "full-tests-needed": "false",
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "skip-providers-tests": "false",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Task SDK source file changed - Task SDK, Core and provider tests should run",
            )
        ),
        (
            pytest.param(
                ("task-sdk-integration-tests/tests/airflow/sdk/random.py",),
                {
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-api-tests": "false",
                    "run-helm-tests": "false",
                    "run-kubernetes-tests": "false",
                    "run-unit-tests": "false",
                    "run-task-sdk-tests": "false",
                    "run-task-sdk-integration-tests": "true",
                    "docs-build": "false",
                    "full-tests-needed": "false",
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "skip-providers-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "run-mypy-providers": "false",
                },
                id="Task SDK integration tests files changed - "
                "Task SDK integration tests and prod image build should run but no other tests",
            )
        ),
        (
            pytest.param(
                ("ts-sdk/src/coordinator/runtime.ts",),
                {
                    "prod-image-build": "true",
                    "run-unit-tests": "false",
                    "run-task-sdk-tests": "false",
                    "run-task-sdk-integration-tests": "false",
                    "run-ts-sdk-e2e-tests": "true",
                    "run-go-sdk-e2e-tests": "false",
                    "full-tests-needed": "false",
                },
                id="TypeScript SDK files changed - TS SDK e2e tests and prod image build should run",
            )
        ),
        (
            pytest.param(
                ("ts-sdk/README.md",),
                {
                    "prod-image-build": "false",
                    "run-ts-sdk-e2e-tests": "false",
                    "full-tests-needed": "false",
                },
                id="TypeScript SDK README-only change - TS SDK e2e tests should be skipped",
            )
        ),
        (
            pytest.param(
                ("airflow-ctl/src/airflowctl/random.py",),
                {
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-api-tests": "false",
                    "run-helm-tests": "false",
                    "run-kubernetes-tests": "false",
                    "run-unit-tests": "true",
                    "run-airflow-ctl-tests": "true",
                    "run-airflow-ctl-integration-tests": "true",
                    "docs-build": "true",
                    "full-tests-needed": "false",
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-core,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "skip-providers-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "run-mypy-providers": "false",
                },
                id="Airflow CTL source file changed - Airflow CTL tests should run",
            )
        ),
        (
            pytest.param(
                ("airflow-ctl-tests/tests/random.py",),
                {
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-api-tests": "false",
                    "run-helm-tests": "false",
                    "run-kubernetes-tests": "false",
                    "run-unit-tests": "false",
                    "run-airflow-ctl-tests": "false",
                    "run-airflow-ctl-integration-tests": "true",
                    "docs-build": "false",
                    "full-tests-needed": "false",
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-e2e-tests,"
                        "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                        "mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                        "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                        "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                    "skip-providers-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "run-mypy-providers": "false",
                },
                id="Airflow CTL integration tests files changed - "
                "Airflow CTL integration tests and prod image build should run but no other tests",
            )
        ),
        (
            pytest.param(
                (
                    "chart/aaaa.txt",
                    "providers/postgres/tests/unit/postgres/file.py",
                ),
                {
                    "selected-providers-list-as-string": "amazon common.compat common.sql google "
                    "microsoft.azure openlineage pgvector postgres",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "true",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI,
                    "run-kubernetes-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "amazon...google",
                                "test_types": "Providers[amazon] "
                                "Providers[cncf.kubernetes,common.compat,common.sql,microsoft.azure,openlineage,pgvector,postgres] "
                                "Providers[google]",
                            }
                        ]
                    ),
                    "run-mypy-providers": "true",
                },
                id="Helm tests, providers (both upstream and downstream),"
                "kubernetes tests and docs should run",
            )
        ),
        (
            pytest.param(
                (
                    "INTHEWILD.md",
                    "chart/aaaa.txt",
                    "providers/http/tests/file.py",
                ),
                {
                    "selected-providers-list-as-string": "amazon apache.livy atlassian.jira common.ai common.compat dbt.cloud dingding discord google http informatica pagerduty",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "true",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI,
                    "run-kubernetes-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "amazon...google",
                                "test_types": "Providers[amazon] Providers[apache.livy,atlassian.jira,cncf.kubernetes,common.ai,common.compat,dbt.cloud,dingding,discord,http,informatica,pagerduty] Providers[google]",
                            }
                        ]
                    ),
                    "individual-providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "amazon...atlassian.jir",
                                "test_types": "Providers[amazon] Providers[apache.livy] Providers[atlassian.jira]",
                            },
                            {
                                "description": "common.ai...dbt.cloud",
                                "test_types": "Providers[common.ai] Providers[common.compat] Providers[dbt.cloud]",
                            },
                            {
                                "description": "dingding...discord",
                                "test_types": "Providers[dingding] Providers[discord]",
                            },
                            {
                                "description": "google...http",
                                "test_types": "Providers[google] Providers[http]",
                            },
                            {
                                "description": "informatica...pagerduty",
                                "test_types": "Providers[informatica] Providers[pagerduty]",
                            },
                        ]
                    ),
                    "run-mypy-providers": "true",
                },
                id="Helm tests, http and all relevant providers, kubernetes tests and "
                "docs should run even if unimportant files were added",
            )
        ),
        (
            pytest.param(
                (
                    "INTHEWILD.md",
                    "chart/aaaa.txt",
                    "providers/airbyte/tests/file.py",
                ),
                {
                    "selected-providers-list-as-string": "airbyte common.compat",
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI,
                    "run-kubernetes-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": json.dumps(
                        [{"description": "Always", "test_types": "Always"}]
                    ),
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "airbyte,common.compat",
                                "test_types": "Providers[airbyte,common.compat]",
                            }
                        ]
                    ),
                },
                id="Helm tests, airbyte providers, kubernetes tests and "
                "docs should run even if unimportant files were added",
            )
        ),
        (
            pytest.param(
                (
                    "INTHEWILD.md",
                    "chart/aaaa.txt",
                    "foo/other.py",
                ),
                {
                    "selected-providers-list-as-string": None,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "false",
                    "docs-build": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_PROVIDERS_AND_UI,
                    "run-amazon-tests": "false",
                    "run-kubernetes-tests": "true",
                    "upgrade-to-newer-dependencies": "false",
                    "providers-test-types-list-as-strings-in-json": None,
                    "run-mypy-providers": "false",
                },
                id="Docs should run even if unimportant files were added and prod image "
                "should be build for chart changes",
            )
        ),
        (
            pytest.param(
                ("pyproject.toml",),
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                    "all-python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
                    "python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                    "python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "true",
                    "docs-build": "true",
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "true",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run and upgrading to newer requirements as dependencies change",
            )
        ),
        pytest.param(
            ("providers/amazon/src/airflow/providers/amazon/provider.yaml",),
            {
                "selected-providers-list-as-string": "amazon apache.hive cncf.kubernetes "
                "common.ai common.compat common.messaging common.sql databricks duckdb exasol ftp google http imap "
                "microsoft.azure "
                "mongo mysql openlineage postgres salesforce ssh teradata",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "docs-build": "false",
                # no python files changed so flynt should not run
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS.replace(
                    "check-ts-sdk-supervisor-schema,", "check-ts-sdk-supervisor-schema,flynt,", 1
                ),
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "run-amazon-tests": "true",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "amazon...google",
                            "test_types": "Providers[amazon] Providers[apache.hive,cncf.kubernetes,"
                            "common.ai,common.compat,common.messaging,common.sql,databricks,duckdb,exasol,ftp,http,imap,"
                            "microsoft.azure,mongo,mysql,openlineage,postgres,salesforce,ssh,teradata] "
                            "Providers[google]",
                        }
                    ]
                ),
                "run-mypy-providers": "true",
            },
            id="Providers tests run including amazon tests if only amazon provider.yaml files changed",
        ),
        pytest.param(
            ("providers/airbyte/tests/airbyte/__init__.py",),
            {
                "selected-providers-list-as-string": "airbyte common.compat",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "run-amazon-tests": "false",
                "docs-build": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "airbyte,common.compat",
                            "test_types": "Providers[airbyte,common.compat]",
                        }
                    ]
                ),
                "run-mypy-providers": "true",
            },
            id="Providers tests run without amazon tests if no amazon file changed",
        ),
        pytest.param(
            ("providers/amazon/src/airflow/providers/amazon/file.py",),
            {
                "selected-providers-list-as-string": "amazon apache.hive cncf.kubernetes "
                "common.ai common.compat common.messaging common.sql databricks duckdb exasol ftp google http imap "
                "microsoft.azure "
                "mongo mysql openlineage postgres salesforce ssh teradata",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "run-amazon-tests": "true",
                "docs-build": "true",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_UI_AND_HELM_TESTS,
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "amazon...google",
                            "test_types": "Providers[amazon] Providers[apache.hive,cncf.kubernetes,"
                            "common.ai,common.compat,common.messaging,common.sql,databricks,duckdb,exasol,ftp,http,imap,"
                            "microsoft.azure,mongo,mysql,openlineage,postgres,salesforce,ssh,teradata] "
                            "Providers[google]",
                        }
                    ]
                ),
                "run-mypy-providers": "true",
            },
            id="Providers tests run including amazon tests if amazon provider files changed",
        ),
        pytest.param(
            (
                "airflow-core/tests/unit/always/test_project_structure.py",
                "providers/common/io/tests/operators/__init__.py",
                "providers/common/io/tests/operators/test_file_transfer.py",
            ),
            {
                "selected-providers-list-as-string": "common.compat common.io openlineage",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                # common providers feed OpenLineage e2e tests, which need the PROD image.
                "prod-image-build": "true",
                "run-openlineage-e2e-tests": "true",
                # ordinary OL PR (no canary, no "full tests needed" label): compat matrix stays off.
                "run-openlineage-e2e-compat-tests": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "run-amazon-tests": "false",
                "docs-build": "false",
                "run-kubernetes-tests": "false",
                "skip-prek-hooks": (
                    "check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                    "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                    "mypy-scripts,"
                    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                ),
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "common.compat,common.io,openl",
                            "test_types": "Providers[cncf.kubernetes,common.compat,common.io,openlineage]",
                        }
                    ]
                ),
                "run-mypy-providers": "true",
            },
            id="Only Always and common providers tests should run when only common.io and tests/always changed",
        ),
        pytest.param(
            ("providers/standard/src/airflow/providers/standard/operators/bash.py",),
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "true",
                "run-unit-tests": "true",
                "run-amazon-tests": "true",
                "docs-build": "true",
                "run-kubernetes-tests": "true",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                "run-mypy-providers": "true",
            },
            id="All tests to run when standard operator changed",
        ),
        (
            pytest.param(
                ("airflow-core/tests/unit/utils/test_cli_util.py",),
                {
                    "selected-providers-list-as-string": None,
                    "ci-image-build": "true",
                    "prod-image-build": "false",
                    "run-unit-tests": "true",
                    "full-tests-needed": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": "null",
                    "run-mypy-providers": "false",
                },
                id="Core tests only when airflow-core/tests/unit/utils/ change",
            )
        ),
        (
            pytest.param(
                ("devel-common/src/tests_common/test_utils/__init__.py",),
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-helm-tests": "true",
                    "run-unit-tests": "true",
                    "run-amazon-tests": "true",
                    "docs-build": "true",
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "testable-core-integrations": "['kerberos', 'otel', 'redis']",
                    "testable-providers-integrations": "['celery', 'cassandra', 'drill', 'elasticsearch', 'opensearch', 'tinkerpop', 'kafka', "
                    "'mongo', 'pinot', 'polaris', 'qdrant', 'redis', 'trino', 'ydb']",
                    "run-mypy-providers": "true",
                },
                id="All tests should be run when devel-common/ change",
            )
        ),
        (
            pytest.param(
                ("devel-common/src/tests_common/pytest_plugin.py",),
                {
                    "full-tests-needed": "true",
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                },
                id="All tests should be run when the tests_common pytest plugin changes",
            )
        ),
        (
            pytest.param(
                ("devel-common/src/tests_common/test_utils/mock_plugins.py",),
                {
                    "full-tests-needed": "true",
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                },
                id="All tests should be run when a test helper imported by the pytest plugin changes",
            )
        ),
        (
            pytest.param(
                ("devel-common/src/tests_common/test_utils/permissions.py",),
                {
                    "selected-providers-list-as-string": "common.compat fab",
                    "full-tests-needed": "false",
                    "run-unit-tests": "true",
                    "providers-test-types-list-as-strings-in-json": json.dumps(
                        [
                            {
                                "description": "common.compat,fab",
                                "test_types": "Providers[cncf.kubernetes,common.compat,fab]",
                            }
                        ]
                    ),
                },
                id="Only the tests importing a test helper should run when it changes",
            )
        ),
        (
            pytest.param(
                ("devel-common/src/sphinx_exts/exampleinclude.py",),
                {
                    "full-tests-needed": "false",
                    "docs-build": "true",
                    "run-unit-tests": "true",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": "null",
                },
                id="Docs build and core tests, not the full matrix, when a Sphinx extension changes",
            )
        ),
        (
            pytest.param(
                ("airflow-core/src/airflow/ui/src/index.tsx",),
                {
                    "selected-providers-list-as-string": None,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "docs-build": "false",
                    "full-tests-needed": "false",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NO_CODE_PROVIDERS_AND_HELM_TESTS,
                    "upgrade-to-newer-dependencies": "false",
                    "run-mypy-providers": "false",
                    "run-helm-tests": "false",
                    "run-ui-tests": "true",
                    "run-ui-e2e-tests": "true",
                    "run-unit-tests": "false",
                    "run-go-sdk-tests": "false",
                    "run-airflow-ctl-tests": "false",
                    "run-amazon-tests": "false",
                },
                id="Run only ui tests for PR with new UI only changes.",
            )
        ),
        pytest.param(
            ("RELEASE_NOTES.rst",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "run-amazon-tests": "false",
                "docs-build": "true",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE,
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": None,
                "providers-test-types-list-as-strings-in-json": None,
                "individual-providers-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="Run docs-build for RELEASE_NOTES.rst",
        ),
        pytest.param(
            ("chart/RELEASE_NOTES.rst",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "run-helm-tests": "true",
                "run-unit-tests": "false",
                "run-amazon-tests": "false",
                "docs-build": "true",
                "skip-prek-hooks": (
                    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,flynt,identity,ktlint,"
                    "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                    "mypy-scripts,"
                    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                ),
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": None,
                "providers-test-types-list-as-strings-in-json": None,
                "individual-providers-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="Run docs-build for chart/RELEASE_NOTES.rst",
        ),
        pytest.param(
            (".github/SECURITY.md",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "run-amazon-tests": "false",
                "docs-build": "true",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE,
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": None,
                "providers-test-types-list-as-strings-in-json": None,
                "individual-providers-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="Run docs-build for SECURITY.md",
        ),
        pytest.param(
            ("go-sdk/sdk/variable.go",),
            {
                "run-go-sdk-tests": "true",
                "run-java-sdk-e2e-tests": "false",
            },
            id="Run go tests for go-sdk and skip java e2e tests for non-java change",
        ),
        pytest.param(
            ("java-sdk/sdk/build.gradle.kts",),
            {
                "run-java-sdk-tests": "true",
                "run-java-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java unit and e2e tests for java-sdk source change",
        ),
        pytest.param(
            ("java-sdk/README.md",),
            {
                "run-java-sdk-tests": "false",
                "run-java-sdk-e2e-tests": "false",
                "prod-image-build": "false",
            },
            id="Skip java unit and e2e tests for java-sdk README-only change",
        ),
        pytest.param(
            ("airflow-e2e-tests/docker/java.yml",),
            {
                "run-java-sdk-tests": "false",
                "run-java-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java e2e tests when java compose override changes",
        ),
        pytest.param(
            ("ts-sdk/src/sdk/client.ts",),
            {
                "run-ts-sdk-tests": "true",
                "run-ts-sdk-docs": "true",
            },
            id="Run ts-sdk unit tests and build docs when the documented sources change",
        ),
        pytest.param(
            ("ts-sdk/pnpm-lock.yaml",),
            {
                "run-ts-sdk-tests": "true",
                "run-ts-sdk-docs": "false",
            },
            id="Run ts-sdk unit tests when the lock file changes",
        ),
        pytest.param(
            ("ts-sdk/docs/package.json",),
            {
                "run-ts-sdk-tests": "false",
            },
            id="Skip ts-sdk unit tests when only the docs toolchain's package.json changes",
        ),
        pytest.param(
            ("ts-sdk/docs/typedoc.config.mjs",),
            {
                "run-ts-sdk-tests": "false",
                "run-ts-sdk-docs": "true",
            },
            id="Skip ts-sdk unit tests but build docs when the docs toolchain config changes",
        ),
        pytest.param(
            ("ts-sdk/docs/index.md",),
            {
                "run-ts-sdk-tests": "false",
                "run-ts-sdk-docs": "true",
                "run-ts-sdk-e2e-tests": "false",
            },
            id="Build ts-sdk docs for a docs-only Markdown change that skips ts-sdk tests",
        ),
        pytest.param(
            ("ts-sdk/api-docs/dag-authoring-api.ts",),
            {
                "run-ts-sdk-tests": "false",
                "run-ts-sdk-docs": "true",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "false",
            },
            id="Build only ts-sdk docs when a TypeDoc category entry point changes",
        ),
        pytest.param(
            ("ts-sdk/tsconfig.json",),
            {
                "run-ts-sdk-docs": "true",
            },
            id="Build ts-sdk docs when tsconfig.json changes since docs/tsconfig.json extends it",
        ),
        pytest.param(
            ("ts-sdk/package.json",),
            {
                "run-ts-sdk-docs": "true",
            },
            id="Build ts-sdk docs when package.json changes since it pins @msgpack/msgpack",
        ),
        pytest.param(
            ("ts-sdk/README.md",),
            {
                "run-ts-sdk-tests": "false",
                "run-ts-sdk-docs": "false",
            },
            id="Skip ts-sdk unit tests and docs build for a ts-sdk README-only change",
        ),
        pytest.param(
            ("airflow-e2e-tests/java-test-bundle/src/java/org/apache/airflow/e2e/TestBundleBuilder.java",),
            {
                "run-java-sdk-tests": "false",
                "run-java-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java e2e tests when the java test-fixture bundle changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/java/coordinator.py",),
            {
                "run-java-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java e2e tests when JavaCoordinator changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/_dag_importer.py",),
            {
                "run-java-sdk-e2e-tests": "true",
                "run-ts-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java and ts e2e tests when the coordinator Dag importer changes",
        ),
        pytest.param(
            ("airflow-core/src/airflow/dag_processing/manager.py",),
            {
                "run-java-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
            },
            id="Skip java and ts e2e tests when the shared Dag processor manager changes",
        ),
        pytest.param(
            ("airflow-core/src/airflow/serialization/serialized_objects.py",),
            {
                "run-java-sdk-e2e-tests": "true",
                "run-ts-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java and ts e2e tests when the Dag serialization checks change",
        ),
        pytest.param(
            ("airflow-core/src/airflow/dag_processing/lang_sdk_processor.py",),
            {
                "run-java-sdk-e2e-tests": "true",
                "run-ts-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run java and ts e2e tests when the Lang-SDK Dag file processor changes",
        ),
        pytest.param(
            (
                "airflow-e2e-tests/java-native-bundle/src/java/org/apache/airflow/e2e/NativeBundleBuilder.java",
            ),
            {
                "run-java-sdk-tests": "false",
                "run-java-sdk-e2e-tests": "true",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only java e2e tests when the java native-Dag bundle changes",
        ),
        pytest.param(
            ("airflow-core/src/airflow/dag_processing/bundles/base.py",),
            {
                "run-java-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
            },
            id="Skip java and ts e2e tests for a Dag processing change off the native Dag path",
        ),
        pytest.param(
            ("go-sdk/sdk/variable.go",),
            {
                "run-go-sdk-tests": "true",
                "run-go-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run go unit and e2e tests for go-sdk source change",
        ),
        pytest.param(
            ("go-sdk/go.mod",),
            {
                "run-go-sdk-tests": "true",
                "run-go-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run go unit and e2e tests for go-sdk dependency change",
        ),
        pytest.param(
            ("go-sdk/README.md",),
            {
                "run-go-sdk-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "prod-image-build": "false",
            },
            id="Skip go unit and e2e tests for go-sdk README-only change",
        ),
        pytest.param(
            ("go-sdk/adr/0001-bundle-packing-options.md",),
            {
                "run-go-sdk-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "prod-image-build": "false",
            },
            id="Skip go unit and e2e tests for go-sdk ADR-only change",
        ),
        pytest.param(
            ("providers/common/ai/src/airflow/providers/common/ai/toolsets/sql.py",),
            {"run-agent-framework-tests": "true", "full-tests-needed": "false"},
            id="Run agent framework tests when a common.ai toolset changes",
        ),
        pytest.param(
            ("providers/common/ai/tests/unit/common/ai/tools/test_strands.py",),
            {"run-agent-framework-tests": "true", "full-tests-needed": "false"},
            id="Run agent framework tests when a common.ai test changes",
        ),
        pytest.param(
            ("providers/common/ai/pyproject.toml",),
            {"run-agent-framework-tests": "true", "full-tests-needed": "false"},
            id="Run agent framework tests when common.ai dependencies change",
        ),
        pytest.param(
            ("providers/common/sql/src/airflow/providers/common/sql/hooks/sql.py",),
            {"run-agent-framework-tests": "true", "full-tests-needed": "false"},
            id="Run agent framework tests when common.sql changes",
        ),
        pytest.param(
            ("uv.lock",),
            {"run-agent-framework-tests": "true", "full-tests-needed": "false"},
            id="Run agent framework tests when the lock file changes",
        ),
        pytest.param(
            ("uv.lock",),
            {
                "run-task-sdk-tests": "true",
                "ci-image-build": "true",
                "run-unit-tests": "true",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "providers-test-types-list-as-strings-in-json": "null",
                "skip-providers-tests": "true",
                "full-tests-needed": "false",
            },
            id="Run Task SDK and all core tests without provider tests when the lock file changes",
        ),
        pytest.param(
            ("providers/elasticsearch/pyproject.toml", "uv.lock"),
            {
                "upgrade-to-newer-dependencies": "true",
                "run-unit-tests": "true",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "providers-test-types-list-as-strings-in-json": "null",
                "skip-providers-tests": "true",
                "testable-providers-integrations": "['elasticsearch']",
                "full-tests-needed": "false",
            },
            id="Run all core tests without provider tests when the lock file changes with a dependency bump",
        ),
        pytest.param(
            ("uv.lock", "airflow-core/src/airflow/ui/src/pages/Dag/Dag.tsx"),
            {
                "run-unit-tests": "true",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
            },
            id="Run all core tests when the lock file changes with only UI files",
        ),
        pytest.param(
            ("providers/common/ai/docs/frameworks/strands.rst",),
            {"run-agent-framework-tests": "false"},
            id="Skip agent framework tests for a common.ai docs-only change",
        ),
        pytest.param(
            ("providers/openai/src/airflow/providers/openai/hooks/openai.py",),
            {"run-agent-framework-tests": "false"},
            id="Skip agent framework tests when another provider changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/docker/go.yml",),
            {
                "run-go-sdk-tests": "false",
                "run-go-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run go e2e tests when go compose override changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/executable/coordinator.py",),
            {
                "run-go-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run go e2e tests when ExecutableCoordinator changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/yaml-dags/yaml_s3_roundtrip.yaml",),
            {
                "run-yaml-dag-e2e-tests": "true",
                "run-go-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the YAML Dag e2e tests when the YAML Dag fixture changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/tests/airflow_e2e_tests/yaml_dag_tests/test_yaml_dag.py",),
            {
                "run-yaml-dag-e2e-tests": "true",
                "run-go-sdk-e2e-tests": "false",
            },
            id="Run only the YAML Dag e2e tests when its suite changes",
        ),
        pytest.param(
            ("go-sdk/example/bundle/yamldag/handlers.go",),
            {
                "run-yaml-dag-e2e-tests": "true",
                "run-go-sdk-e2e-tests": "true",
            },
            id="Run the YAML Dag e2e tests alongside go's when the Dag's Go handler changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/importers/yaml_importer/builder.py",),
            {
                "run-yaml-dag-e2e-tests": "true",
            },
            id="Run the YAML Dag e2e tests when the YAML importer changes",
        ),
        pytest.param(
            ("go-sdk/sdk/variable.go",),
            {
                "run-yaml-dag-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "true",
            },
            id="Skip the YAML Dag e2e tests for a go-sdk change outside the Dag's handler",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/_sidecar/jobs/xcom.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when the XCom backend job of the Python sidecar changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/_sidecar/process.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when the Python sidecar process changes",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/coordinators/_subprocess.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "true",
                "run-go-sdk-e2e-tests": "true",
                "run-ts-sdk-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run the Lang-SDK XCom e2e tests with the SDK modes when the supervisor's sidecar calls change",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/bases/xcom.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when the base XCom class changes",
        ),
        pytest.param(
            ("providers/common/io/src/airflow/providers/common/io/xcom/backend.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when the object storage XCom backend changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/docker/lang-sdk-xcom-object-storage.yml",),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when its compose override changes",
        ),
        pytest.param(
            (
                "airflow-e2e-tests/tests/airflow_e2e_tests/lang_sdk_xcom_object_storage_tests/test_lang_sdk_xcom_backend.py",
            ),
            {
                "run-lang-sdk-xcom-e2e-tests": "true",
                "run-java-sdk-e2e-tests": "false",
                "run-go-sdk-e2e-tests": "false",
                "run-ts-sdk-e2e-tests": "false",
                "prod-image-build": "true",
            },
            id="Run only the Lang-SDK XCom e2e tests when its suite changes",
        ),
        pytest.param(
            ("providers/common/io/src/airflow/providers/common/io/operators/file_transfer.py",),
            {
                "run-lang-sdk-xcom-e2e-tests": "false",
            },
            id="Skip the Lang-SDK XCom e2e tests when common.io changes outside the XCom backend",
        ),
        pytest.param(
            ("providers/openlineage/src/airflow/providers/openlineage/plugins/adapter.py",),
            {
                "run-openlineage-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e tests for openlineage provider change",
        ),
        pytest.param(
            ("providers/common/compat/src/airflow/providers/common/compat/sdk.py",),
            {
                "run-openlineage-e2e-tests": "true",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e tests for common provider change",
        ),
        pytest.param(
            ("airflow-e2e-tests/tests/airflow_e2e_tests/openlineage_tests/harness.py",),
            {
                "run-openlineage-e2e-tests": "true",
                "run-openlineage-e2e-compat-tests": "false",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e tests (not the costly compat matrix) when the OL e2e suite changes",
        ),
        pytest.param(
            ("providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",),
            {
                "run-openlineage-e2e-tests": "false",
                "run-openlineage-e2e-compat-tests": "false",
                "prod-image-build": "false",
            },
            id="Do not run OpenLineage e2e tests for unrelated provider change",
        ),
        pytest.param(
            ("airflow-e2e-tests/tests/airflow_e2e_tests/conftest.py",),
            {
                "run-openlineage-e2e-tests": "false",
                "run-openlineage-e2e-compat-tests": "true",
                "full-tests-needed": "false",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e compat tests when the shared e2e harness (conftest) changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/docker/openlineage-compat.Dockerfile",),
            {
                "run-openlineage-e2e-tests": "false",
                "run-openlineage-e2e-compat-tests": "true",
                "full-tests-needed": "false",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e compat tests when the compat Dockerfile changes",
        ),
        pytest.param(
            (".github/workflows/openlineage-e2e-compat-tests.yml",),
            {
                "run-openlineage-e2e-tests": "true",
                "run-openlineage-e2e-compat-tests": "true",
                "full-tests-needed": "true",
            },
            id="Run OpenLineage e2e compat tests when the compat workflow changes",
        ),
        pytest.param(
            ("airflow-e2e-tests/docker/openlineage-compat-db.yml",),
            {
                "run-openlineage-e2e-tests": "false",
                "run-openlineage-e2e-compat-tests": "true",
                "full-tests-needed": "false",
                "prod-image-build": "true",
            },
            id="Run OpenLineage e2e compat tests when the compat database override changes",
        ),
        pytest.param(
            ("scripts/ci/docker-compose/base.yml",),
            {
                "run-openlineage-e2e-compat-tests": "false",
                "full-tests-needed": "true",
            },
            id="Do not run OpenLineage e2e compat tests when an environment file forces full tests",
        ),
        pytest.param(
            ("airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml",),
            {
                "run-openlineage-e2e-compat-tests": "false",
                "full-tests-needed": "true",
            },
            id="Do not run OpenLineage e2e compat tests when the API contract forces full tests",
        ),
        (
            pytest.param(
                ("devel-common/pyproject.toml",),
                {
                    "run-mypy-providers": "true",
                },
                id="All mypy checks should run when devel-common/pyproject.toml changes",
            )
        ),
        (
            pytest.param(
                ("providers/amazon/src/airflow/providers/amazon/aws/log/s3_task_handler.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "true",
                    "run-remote-logging-elasticsearch-e2e-tests": "false",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="S3 remote logging changes enable only S3 e2e",
            )
        ),
        (
            pytest.param(
                ("providers/elasticsearch/src/airflow/providers/elasticsearch/log/es_task_handler.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "false",
                    "run-remote-logging-elasticsearch-e2e-tests": "true",
                    "run-remote-logging-opensearch-e2e-tests": "false",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="Elasticsearch remote logging changes enable only Elasticsearch e2e",
            )
        ),
        (
            pytest.param(
                ("providers/elasticsearch/src/airflow/providers/elasticsearch/log/es_json_formatter.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "false",
                    "run-remote-logging-elasticsearch-e2e-tests": "true",
                    "run-remote-logging-opensearch-e2e-tests": "false",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="Elasticsearch helper changes enable Elasticsearch e2e",
            )
        ),
        (
            pytest.param(
                ("providers/opensearch/src/airflow/providers/opensearch/log/os_task_handler.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "false",
                    "run-remote-logging-elasticsearch-e2e-tests": "false",
                    "run-remote-logging-opensearch-e2e-tests": "true",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="OpenSearch remote logging changes enable only OpenSearch e2e",
            )
        ),
        (
            pytest.param(
                ("providers/opensearch/src/airflow/providers/opensearch/log/os_json_formatter.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "false",
                    "run-remote-logging-elasticsearch-e2e-tests": "false",
                    "run-remote-logging-opensearch-e2e-tests": "true",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="OpenSearch helper changes enable OpenSearch e2e",
            )
        ),
        (
            pytest.param(
                ("airflow-core/src/airflow/config_templates/airflow_local_settings.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "true",
                    "run-remote-logging-elasticsearch-e2e-tests": "true",
                    "run-remote-logging-opensearch-e2e-tests": "true",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="Shared remote logging changes enable both remote logging e2e jobs",
            )
        ),
        (
            pytest.param(
                ("shared/logging/src/airflow_shared/logging/remote.py",),
                {
                    "run-remote-logging-s3-e2e-tests": "true",
                    "run-remote-logging-elasticsearch-e2e-tests": "true",
                    "run-remote-logging-opensearch-e2e-tests": "true",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                },
                id="Shared logging library changes enable both remote logging e2e jobs",
            )
        ),
        (
            pytest.param(
                ("shared/timezones/src/airflow_shared/timezones/timezone.py",),
                {
                    "ci-image-build": "true",
                    "run-unit-tests": "true",
                },
                id="Shared library python changes trigger unit tests",
            )
        ),
        (
            pytest.param(
                ("shared/logging/src/airflow_shared/logging/remote.py",),
                {
                    "skip-prek-hooks": (
                        "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                        "mypy-airflow-core,mypy-airflow-ctl,mypy-airflow-ctl-tests,"
                        "mypy-airflow-e2e-tests,mypy-dev,mypy-devel-common,mypy-docker-tests,"
                        "mypy-helm-tests,mypy-kubernetes-tests,mypy-scripts,"
                        "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,"
                        "mypy-shared-module_loading,mypy-shared-observability,"
                        "mypy-shared-plugins_manager,mypy-shared-providers_discovery,"
                        "mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                        "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,"
                        "mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                        "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                    ),
                },
                id=("Shared logging change keeps only mypy-shared-logging among the mypy-shared-* hooks"),
            )
        ),
    ],
)
def test_expected_output_pull_request_main(
    files: tuple[str, ...],
    expected_outputs: dict[str, str],
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    "hook",
    [
        "ktlint",
        "spotless",
        "regenerate-java-sdk-verification-metadata",
        "sync-java-sdk-dag-schema",
    ],
)
@pytest.mark.parametrize(
    ("files", "hook_skipped"),
    [
        pytest.param(
            ("java-sdk/sdk/build.gradle.kts",),
            False,
            id="runs when java-sdk files change",
        ),
        pytest.param(
            ("SECURITY.md",),
            True,
            id="skipped when no java-sdk files change",
        ),
        pytest.param(
            ("java-sdk/README.md",),
            True,
            id="skipped when only java-sdk docs change",
        ),
    ],
)
def test_java_sdk_gradle_hooks_only_run_for_java_sdk_changes(
    files: tuple[str, ...], hook_skipped: bool, hook: str
):
    # These hooks run the java-sdk Gradle wrapper and download through it, so selective checks
    # must skip them when only unrelated files change.
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    skipped_hooks = get_outputs_from_stderr(str(stderr))["skip-prek-hooks"].split(",")
    assert (hook in skipped_hooks) is hook_skipped


@pytest.mark.parametrize(
    ("files", "hook_skipped"),
    [
        pytest.param(
            ("airflow-core/src/airflow/serialization/serialized_objects.py",),
            False,
            id="runs when Airflow's serializer changes",
        ),
        pytest.param(
            ("airflow-core/src/airflow/serialization/schema.json",),
            False,
            id="runs when Airflow's Dag schema changes",
        ),
        pytest.param(
            ("scripts/ci/lang_sdk_serialization/compare.py",),
            False,
            id="runs when the shared conformance harness changes",
        ),
        pytest.param(
            ("SECURITY.md",),
            True,
            id="skipped when none of its inputs change",
        ),
    ],
)
def test_sync_java_sdk_dag_schema_runs_for_serializer_changes(files: tuple[str, ...], hook_skipped: bool):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    skipped_hooks = get_outputs_from_stderr(str(stderr))["skip-prek-hooks"].split(",")
    assert ("sync-java-sdk-dag-schema" in skipped_hooks) is hook_skipped


@pytest.mark.parametrize(
    ("files", "expected_sdks"),
    [
        pytest.param(("go-sdk/airflow/serialize.go",), ["go"], id="go-sdk-change"),
        pytest.param(("java-sdk/sdk/build.gradle.kts",), ["java"], id="java-sdk-change"),
        pytest.param(("ts-sdk/src/coordinator/serde.ts",), ["ts"], id="ts-sdk-change"),
        pytest.param(
            ("airflow-core/src/airflow/serialization/serialized_objects.py",),
            ["go", "java", "ts"],
            id="airflow-serializer-change",
        ),
        pytest.param(
            ("airflow-core/src/airflow/serialization/schema.json",),
            ["go", "java", "ts"],
            id="airflow-dag-schema-change",
        ),
        pytest.param(
            ("scripts/ci/lang_sdk_serialization/compare.py",),
            ["go", "java", "ts"],
            id="shared-harness-change",
        ),
        pytest.param(("go-sdk/README.md",), [], id="sdk-docs-only-change"),
        pytest.param(("SECURITY.md",), [], id="unrelated-change"),
    ],
)
def test_lang_sdk_conformance_sdks(files: tuple[str, ...], expected_sdks: list[str]):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    assert json.loads(get_outputs_from_stderr(str(stderr))["lang-sdk-conformance-sdks"]) == expected_sdks


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param(("go-sdk/AGENTS.md",), "true", id="go-sdk-agents-md"),
        pytest.param(("java-sdk/AGENTS.md",), "true", id="java-sdk-agents-md"),
        pytest.param(("ts-sdk/AGENTS.md",), "true", id="ts-sdk-agents-md"),
        pytest.param(("go-sdk/README.md",), "false", id="sdk-readme"),
    ],
)
def test_lang_sdk_agents_md_runs_scripts_tests(files: tuple[str, ...], expected: str):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    assert get_outputs_from_stderr(str(stderr))["run-scripts-tests"] == expected


@pytest.mark.parametrize(
    ("pr_labels", "docker_cache", "use_pinned_os_deps_images"),
    [
        pytest.param((), "registry", "true", id="default"),
        pytest.param(("disable image cache",), "disabled", "false", id="disable-image-cache-label"),
    ],
)
def test_disable_image_cache_label_also_stops_using_the_pinned_os_deps_images(
    pr_labels, docker_cache, use_pinned_os_deps_images
):
    stderr = SelectiveChecks(
        files=("airflow-core/src/airflow/models/dag.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
        default_branch="main",
    )
    outputs = get_outputs_from_stderr(str(stderr))
    assert outputs["docker-cache"] == docker_cache
    assert outputs["use-pinned-os-deps-images"] == use_pinned_os_deps_images


@pytest.mark.parametrize(
    ("pr_labels", "expected"),
    [
        pytest.param((), "false", id="default"),
        pytest.param(("diagnose test stalls",), "true", id="diagnose-test-stalls-label"),
    ],
)
def test_diagnose_test_stalls_label(pr_labels, expected):
    stderr = SelectiveChecks(
        files=("airflow-core/src/airflow/models/dag.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
        default_branch="main",
    )
    assert get_outputs_from_stderr(str(stderr))["diagnose-test-stalls"] == expected


@pytest.mark.parametrize(
    ("changed_file", "use_pinned_os_deps_images"),
    [
        pytest.param("scripts/docker/install_os_dependencies.sh", "false", id="install-os-dependencies"),
        pytest.param("scripts/docker/common.sh", "false", id="common"),
        pytest.param("scripts/docker/install_mysql.sh", "false", id="mysql-client"),
        pytest.param("scripts/docker/install_mssql.sh", "false", id="mssql-client"),
        pytest.param("scripts/docker/install_postgres.sh", "false", id="postgres-client"),
        pytest.param("scripts/docker/keys/postgres.asc", "false", id="keys"),
        pytest.param(
            "scripts/docker/install_airflow_when_building_images.sh", "true", id="not-a-marker-input"
        ),
    ],
)
def test_changing_os_dependencies_inputs_stops_using_the_pinned_os_deps_images(
    changed_file, use_pinned_os_deps_images
):
    stderr = SelectiveChecks(
        files=(changed_file,),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="main",
    )
    outputs = get_outputs_from_stderr(str(stderr))
    assert outputs["use-pinned-os-deps-images"] == use_pinned_os_deps_images


def test_spotless_skipped_when_only_airflow_serializer_changes():
    # Changing serialized_objects.py runs the conformance check and the Dag schema sync, but
    # spotless only formats java-sdk/ files, so it is skipped.
    stderr = SelectiveChecks(
        files=("airflow-core/src/airflow/serialization/serialized_objects.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    assert "spotless" in get_outputs_from_stderr(str(stderr))["skip-prek-hooks"].split(",")


@pytest.mark.parametrize(
    ("files", "hook_skipped"),
    [
        pytest.param(
            ("ts-sdk/src/generated/supervisor.ts",),
            False,
            id="runs when ts-sdk files change",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/execution_time/schema/schema.json",),
            True,
            id="skipped when only the supervisor schema changes",
        ),
        pytest.param(
            ("SECURITY.md",),
            True,
            id="skipped when no ts-sdk files change",
        ),
        pytest.param(
            ("ts-sdk/README.md",),
            True,
            id="skipped when only ts-sdk docs change",
        ),
        pytest.param(
            ("ts-sdk/example/README.md",),
            True,
            id="skipped when only nested ts-sdk docs change",
        ),
        pytest.param(
            ("ts-sdk/docs/package.json",),
            True,
            id="skipped when only the docs toolchain's package.json changes",
        ),
        pytest.param(
            ("ts-sdk/docs/package-lock.json",),
            True,
            id="skipped when only the docs toolchain's lock file changes",
        ),
        pytest.param(
            ("ts-sdk/docs/typedoc.config.mjs",),
            True,
            id="skipped when only the docs toolchain's config changes",
        ),
        pytest.param(
            ("ts-sdk/api-docs/dag-authoring-api.ts",),
            True,
            id="skipped when only a TypeDoc category entry point changes",
        ),
    ],
)
def test_check_ts_sdk_supervisor_schema_hook_only_runs_for_relevant_changes(
    files: tuple[str, ...], hook_skipped: bool
):
    # This hook regenerates and diffs ts-sdk/src/generated/supervisor.ts. Only ts-sdk changes
    # trigger it; regenerating after a wire-schema bump is the ts-sdk follow-up PR's job.
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    skipped_hooks = get_outputs_from_stderr(str(stderr))["skip-prek-hooks"].split(",")
    assert ("check-ts-sdk-supervisor-schema" in skipped_hooks) is hook_skipped


def test_java_sdk_version_is_emitted_as_output():
    # The lang-SDK k8s job reads this to pick the JDK for the native Java build via actions/setup-java.
    stderr = SelectiveChecks(
        files=("README.md",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch="main",
    )
    assert get_outputs_from_stderr(str(stderr))["java-sdk-version"] == JAVA_SDK_VERSION


@pytest.mark.skipif(
    not (AIRFLOW_ROOT_PATH / ".git").exists(),
    reason="This test should not run if .git folder is missing (for example by default in breeze container)",
)
@pytest.mark.parametrize(
    ("files", "commit_ref", "expected_outputs"),
    [
        (
            pytest.param(
                ("pyproject.toml",),
                "c381fdaff42bbda480eee70fb15c5b26a2a3a77d",
                {
                    "full-tests-needed": "true",
                    "all-versions": "true",
                },
                id="Full tests needed / all versions  when build-system changes in pyproject.toml",
            )
        ),
    ],
)
def test_full_test_needed_when_pyproject_toml_changes(
    files: tuple[str, ...], commit_ref: str, expected_outputs: dict[str, str]
):
    stderr = SelectiveChecks(
        files=files,
        github_event=GithubEvents.PULL_REQUEST,
        commit_ref=commit_ref,
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "github_event", "expected_outputs"),
    [
        pytest.param(
            ("README.md",),
            GithubEvents.PULL_REQUEST,
            {
                "run-unit-tests": "false",
                "ci-image-build": "false",
                "docs-build": "false",
            },
            id="Only .md file changed in PR - no tests needed",
        ),
        pytest.param(
            ("requirements.txt", "NOTICE.txt"),
            GithubEvents.PULL_REQUEST,
            {
                "run-unit-tests": "false",
                "ci-image-build": "false",
                "docs-build": "false",
            },
            id="Only .txt files changed in PR - no tests needed",
        ),
        pytest.param(
            ("README.md", "airflow-core/src/airflow/api.py"),
            GithubEvents.PULL_REQUEST,
            {
                "run-unit-tests": "true",
                "ci-image-build": "true",
            },
            id="Mixed .md and source file changed - tests needed",
        ),
    ],
)
def test_text_non_doc_files_do_not_trigger_tests(
    files: tuple[str, ...], github_event: str, expected_outputs: dict[str, str]
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=github_event,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


def test_list_splitting():
    stderr = SelectiveChecks(
        pr_labels=("full tests needed",),
        default_branch="main",
    )
    output_dict = get_outputs_from_stderr(str(stderr))
    individual_providers_test_types_list_as_string = json.loads(
        output_dict["individual-providers-test-types-list-as-strings-in-json"]
    )
    all_providers_in_sub_lists = [
        list_of_types["test_types"].split(" ")
        for list_of_types in individual_providers_test_types_list_as_string
    ]
    assert len(all_providers_in_sub_lists) == NUMBER_OF_LOW_DEP_SLICES
    assert sum([len(list_of_types) for list_of_types in all_providers_in_sub_lists]) == len(
        LIST_OF_ALL_PROVIDER_TESTS
    )


@pytest.mark.parametrize(
    (
        "github_event",
        "github_context_dict",
        "expected_core_slices",
        "expected_low_dep_slices",
        "expected_low_dep_test_types",
    ),
    [
        pytest.param(
            GithubEvents.PULL_REQUEST,
            {},
            NUMBER_OF_CORE_SLICES,
            NUMBER_OF_LOW_DEP_SLICES,
            LIST_OF_ALL_PROVIDER_TESTS,
            id="public runners",
        ),
        pytest.param(
            GithubEvents.PUSH,
            {"run_id": 42},
            NUMBER_OF_CORE_SLICES_ON_RUNS_ON,
            3,
            LIST_OF_ALL_PROVIDER_TESTS_ON_RUNS_ON,
            id="RunsOn runners",
        ),
    ],
)
def test_number_of_test_type_slices_follows_runners(
    github_event: GithubEvents,
    github_context_dict: dict[str, Any],
    expected_core_slices: int,
    expected_low_dep_slices: int,
    expected_low_dep_test_types: list[str],
):
    selective_checks = SelectiveChecks(
        pr_labels=("full tests needed",),
        default_branch="main",
        github_event=github_event,
        github_repository="apache/airflow",
        github_context_dict=github_context_dict,
    )
    core_slices = json.loads(selective_checks.core_test_types_list_as_strings_in_json)
    low_dep_slices = json.loads(selective_checks.individual_providers_test_types_list_as_strings_in_json)
    assert len(core_slices) == expected_core_slices
    assert len(low_dep_slices) == expected_low_dep_slices
    assert sorted(" ".join(s["test_types"] for s in core_slices).split()) == sorted(
        ALL_CI_SELECTIVE_TEST_TYPES.split()
    )
    assert sorted(" ".join(s["test_types"] for s in low_dep_slices).split()) == sorted(
        expected_low_dep_test_types
    )


@pytest.mark.parametrize(
    ("github_event", "github_context_dict", "expected_test_types"),
    [
        pytest.param(
            GithubEvents.PULL_REQUEST,
            {},
            [
                "Providers[-amazon,celery,google,standard]",
                "Providers[amazon]",
                "Providers[celery]",
                "Providers[google]",
                "Providers[standard]",
            ],
            id="public runners group the providers",
        ),
        pytest.param(
            GithubEvents.PUSH,
            {"run_id": 42},
            sorted(LIST_OF_ALL_PROVIDER_TESTS_ON_RUNS_ON),
            id="RunsOn runners list each provider",
        ),
    ],
)
def test_providers_test_types_follow_runners(
    github_event: GithubEvents, github_context_dict: dict[str, Any], expected_test_types: list[str]
):
    selective_checks = SelectiveChecks(
        pr_labels=("full tests needed",),
        default_branch="main",
        github_event=github_event,
        github_repository="apache/airflow",
        github_context_dict=github_context_dict,
    )
    split_slices = json.loads(selective_checks.providers_split_test_types_list_as_strings_in_json)
    assert [s["test_types"].split() for s in split_slices] == [expected_test_types]
    # The compatibility tests install an Airflow version per test type, so they always get the groups
    grouped_slices = json.loads(selective_checks.providers_test_types_list_as_strings_in_json)
    assert [s["test_types"].split() for s in grouped_slices] == [
        [
            "Providers[-amazon,celery,google,standard]",
            "Providers[amazon]",
            "Providers[celery]",
            "Providers[google]",
            "Providers[standard]",
        ]
    ]


@pytest.mark.parametrize(
    ("platform", "github_context_dict", "expected_test_types"),
    [
        pytest.param(
            CI_AMD_PLATFORM,
            {},
            ["Providers[-amazon,celery,google,standard]", "Providers[amazon,celery,google,standard]"],
            id="public AMD",
        ),
        pytest.param(
            CI_ARM_PLATFORM,
            {},
            [
                "Providers[-amazon,celery,google,ibm.db2,ibm.mq,standard]",
                "Providers[amazon,celery,google,standard]",
            ],
            id="public ARM",
        ),
        pytest.param(CI_AMD_PLATFORM, {"run_id": 42}, ["Providers"], id="RunsOn AMD"),
        pytest.param(CI_ARM_PLATFORM, {"run_id": 42}, ["Providers[-ibm.db2,ibm.mq]"], id="RunsOn ARM"),
    ],
)
def test_providers_xdist_slices_follow_runners(
    platform: str, github_context_dict: dict[str, Any], expected_test_types: list[str]
):
    selective_checks = SelectiveChecks(
        files=("airflow-core/tests/test_example.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        github_repository="apache/airflow",
        github_context_dict=github_context_dict,
        default_branch="main",
        pr_labels=("full tests needed",),
        platform=platform,
    )
    slices = json.loads(selective_checks.providers_xdist_test_types_list_as_strings_in_json)
    assert [s["test_types"] for s in slices] == expected_test_types


@patch.object(SelectiveChecks, "_is_on_runs_on", new=property(lambda self: True))
def test_individual_providers_split_the_longest_running_providers_on_runs_on():
    selective_checks = SelectiveChecks(
        files=("providers/amazon/src/airflow/providers/amazon/aws/hooks/s3.py",),
        commit_ref=NEUTRAL_COMMIT,
        default_branch="main",
        github_event=GithubEvents.PULL_REQUEST,
    )
    slices = json.loads(selective_checks.individual_providers_test_types_list_as_strings_in_json)
    assert len(slices) == 1
    assert ":" not in slices[0]["description"]
    test_types = slices[0]["test_types"].split()
    assert "Providers[amazon]" not in test_types
    assert {"Providers[amazon:hooks]", "Providers[amazon:operators]", "Providers[amazon:other]"} <= set(
        test_types
    )


@pytest.mark.parametrize(
    ("github_event", "github_context_dict", "expected_packages"),
    [
        pytest.param(GithubEvents.PULL_REQUEST, {}, all_helm_test_packages(), id="public runners"),
        pytest.param(GithubEvents.PUSH, {"run_id": 42}, ["All"], id="RunsOn runners"),
    ],
)
def test_helm_test_packages_follow_runners(
    github_event: GithubEvents, github_context_dict: dict[str, Any], expected_packages: list[str]
):
    selective_checks = SelectiveChecks(
        github_event=github_event,
        github_repository="apache/airflow",
        github_context_dict=github_context_dict,
    )
    assert json.loads(selective_checks.helm_test_packages) == expected_packages


def test_excluded_providers():
    stderr = SelectiveChecks(
        files=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert_outputs_are_printed(
        {
            "excluded-providers-as-string": json.dumps({}),
        },
        str(stderr),
    )


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        (
            pytest.param(
                ("scripts/ci/prek/file.sh",),
                {
                    # prek hooks are static checks, not tests: they must not force the full
                    # test matrix, but they still build the CI image so mypy-scripts and the
                    # image-based static checks run.
                    "full-tests-needed": "false",
                    "ci-image-build": "true",
                },
                id="prek scripts build the CI image but do not force full tests",
            )
        ),
        (
            pytest.param(
                ("scripts/docker-compose/test.yml",),
                {
                    "full-tests-needed": "true",
                },
                id="Full tests needed when docker-compose changes",
            )
        ),
        (
            pytest.param(
                ("scripts/ci/kubernetes/some_file.txt",),
                {
                    "full-tests-needed": "true",
                },
                id="Full tests needed when ci/kubernetes changes",
            )
        ),
        (
            pytest.param(
                ("scripts/in_container/script.sh",),
                {
                    "full-tests-needed": "true",
                },
                id="Full tests needed when in_container script changes",
            )
        ),
    ],
)
def test_full_test_needed_when_scripts_changes(files: tuple[str, ...], expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=files,
        github_event=GithubEvents.PULL_REQUEST,
        commit_ref=NEUTRAL_COMMIT,
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    "files",
    [
        pytest.param(
            ("scripts/ci/prek/check_provider_yaml_files.py",),
            id="provider yaml check script changed",
        ),
        pytest.param(
            ("providers/.pre-commit-config.yaml",),
            id="providers prek config changed",
        ),
        pytest.param(
            (
                "scripts/ci/prek/check_provider_yaml_files.py",
                "providers/.pre-commit-config.yaml",
            ),
            id="provider yaml check script and providers prek config changed together",
        ),
    ],
)
def test_provider_yaml_check_not_skipped_when_check_scripts_change(files: tuple[str, ...]):
    stderr = SelectiveChecks(
        files=files,
        github_event=GithubEvents.PULL_REQUEST,
        commit_ref=NEUTRAL_COMMIT,
        default_branch="main",
    )
    skip_prek_hooks = str(stderr).split("skip-prek-hooks=")[1].split("\n")[0]
    assert "check-provider-yaml-valid" not in skip_prek_hooks.split(",")


@pytest.mark.parametrize(
    "files",
    [
        pytest.param(
            ("airflow-core/src/airflow/api_fastapi/core_api/openapi/_private_ui.yaml",),
            id="private UI spec changed",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/api_fastapi/auth/managers/simple/openapi/v2-simple-auth-manager-generated.yaml",
            ),
            id="simple auth manager spec changed",
        ),
    ],
)
def test_ui_compile_hooks_not_skipped_when_ui_openapi_spec_changes(files: tuple[str, ...]):
    stderr = SelectiveChecks(
        files=files,
        github_event=GithubEvents.PULL_REQUEST,
        commit_ref=NEUTRAL_COMMIT,
        default_branch="main",
    )
    skip_prek_hooks = str(stderr).split("skip-prek-hooks=")[1].split("\n")[0]
    assert "ts-compile-lint-ui" not in skip_prek_hooks.split(",")
    assert "ts-compile-lint-simple-auth-manager-ui" not in skip_prek_hooks.split(",")


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            (".github/workflows/ci-amd.yml",),
            {"full-tests-needed": "true"},
            id="Test workflow (ci-amd) forces full tests",
        ),
        pytest.param(
            (".github/workflows/run-unit-tests.yml",),
            {"full-tests-needed": "true"},
            id="Test workflow (run-unit-tests) forces full tests",
        ),
        pytest.param(
            (".github/workflows/codeql-analysis.yml",),
            {"full-tests-needed": "false"},
            id="Non-test workflow (codeql) does not force full tests",
        ),
        pytest.param(
            (".github/workflows/publish-docs-to-s3.yml",),
            {"full-tests-needed": "false"},
            id="Non-test workflow (publish-docs-to-s3) does not force full tests",
        ),
        pytest.param(
            (".github/workflows/ci-notification.yml",),
            {"full-tests-needed": "false"},
            id="Non-test workflow (ci-notification) does not force full tests",
        ),
        pytest.param(
            (".github/workflows/scheduled-verify-improvement-proposals-wiki.yml",),
            {"full-tests-needed": "false"},
            id="Non-test workflow (improvement proposals wiki check) does not force full tests",
        ),
    ],
)
def test_non_test_workflows_do_not_force_full_tests(files: tuple[str, ...], expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=files,
        github_event=GithubEvents.PULL_REQUEST,
        commit_ref=NEUTRAL_COMMIT,
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "pr_labels", "default_branch", "expected_outputs"),
    [
        (
            pytest.param(
                ("providers/git/src/airflow/providers/git/test_file.py",),
                (),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "mysql-versions": "['8.0']",
                    "postgres-versions": "['15']",
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "kubernetes-versions": f"['{DEFAULT_KUBERNETES_VERSION}']",
                    "kubernetes-versions-list-as-string": DEFAULT_KUBERNETES_VERSION,
                    "kubernetes-combos-list-as-string": f"{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}-{DEFAULT_KUBERNETES_VERSION}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including all providers when git provider is changed"
                "(special case for now)",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md",),
                ("full tests needed", "all versions"),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-versions": "true",
                    "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                    "all-python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
                    "mysql-versions": "['8.0', '8.4']",
                    "postgres-versions": "['15', '16', '17', '18', '19']",
                    "python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                    "python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
                    "kubernetes-versions": ALL_KUBERNETES_VERSIONS_AS_LIST,
                    "kubernetes-versions-list-as-string": ALL_KUBERNETES_VERSIONS_AS_STRING,
                    "kubernetes-combos-list-as-string": ZIP_PYTHON_AND_KUBERNETES_VERSIONS_AS_STRING,
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including all providers when full tests are needed, "
                "and all versions are required.",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md",),
                ("full tests needed", "default versions only"),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "mysql-versions": "['8.0']",
                    "postgres-versions": "['15']",
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "kubernetes-versions": f"['{DEFAULT_KUBERNETES_VERSION}']",
                    "kubernetes-versions-list-as-string": DEFAULT_KUBERNETES_VERSION,
                    "kubernetes-combos-list-as-string": f"{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}-{DEFAULT_KUBERNETES_VERSION}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including all providers when full tests are needed "
                "but with single python and kubernetes if `default versions only` label is set",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md",),
                ("full tests needed",),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "mysql-versions": "['8.0']",
                    "postgres-versions": "['15']",
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "kubernetes-versions": f"['{DEFAULT_KUBERNETES_VERSION}']",
                    "kubernetes-versions-list-as-string": DEFAULT_KUBERNETES_VERSION,
                    "kubernetes-combos-list-as-string": f"{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}-{DEFAULT_KUBERNETES_VERSION}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                    "run-ui-e2e-tests": "true",
                    "run-openlineage-e2e-compat-tests": "true",
                },
                id="Everything should run including all providers when full tests are needed "
                "but with single python and kubernetes if no version label is set",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md",),
                ("full tests needed", "latest versions only"),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}']",
                    "all-python-versions-list-as-string": f"{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}",
                    "all-versions": "false",
                    "default-python-version": f"{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}",
                    "mysql-versions": "['8.4']",
                    "postgres-versions": "['19']",
                    "python-versions": f"['{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}']",
                    "python-versions-list-as-string": f"{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}",
                    "kubernetes-versions": f"['{ALLOWED_KUBERNETES_VERSIONS[-1]}']",
                    "kubernetes-versions-list-as-string": f"{ALLOWED_KUBERNETES_VERSIONS[-1]}",
                    "kubernetes-combos-list-as-string": f"{ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[-1]}-{ALLOWED_KUBERNETES_VERSIONS[-1]}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including all providers when full tests are needed "
                "but with single python and kubernetes if `latest versions only` label is set",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md",),
                (
                    "another label",
                    "full tests needed",
                ),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "kubernetes-versions": f"['{DEFAULT_KUBERNETES_VERSION}']",
                    "kubernetes-versions-list-as-string": DEFAULT_KUBERNETES_VERSION,
                    "kubernetes-combos-list-as-string": f"{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}-{DEFAULT_KUBERNETES_VERSION}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including full providers when full "
                "tests are needed even with different label set as well",
            )
        ),
        (
            pytest.param(
                (),
                ("full tests needed",),
                "main",
                {
                    "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "kubernetes-versions": f"['{DEFAULT_KUBERNETES_VERSION}']",
                    "kubernetes-versions-list-as-string": DEFAULT_KUBERNETES_VERSION,
                    "kubernetes-combos-list-as-string": f"{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}-{DEFAULT_KUBERNETES_VERSION}",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "false",
                    "docs-build": "true",
                    "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                    "full-tests-needed": "true",
                    "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "providers-test-types-list-as-strings-in-json": ALL_PROVIDERS_SELECTIVE_TEST_TYPES_AS_JSON,
                    "individual-providers-test-types-list-as-strings-in-json": LIST_OF_ALL_PROVIDER_TESTS_AS_JSON,
                    "run-mypy-providers": "true",
                },
                id="Everything should run including full providers when "
                "full tests are needed even if no files are changed",
            )
        ),
        (
            pytest.param(
                ("INTHEWILD.md", "providers/asana/tests/asana.py"),
                ("full tests needed",),
                "v2-7-stable",
                {
                    "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                    "python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                    "all-versions": "false",
                    "ci-image-build": "true",
                    "prod-image-build": "true",
                    "run-unit-tests": "true",
                    "skip-providers-tests": "true",
                    "docs-build": "true",
                    "docs-list-as-string": "apache-airflow docker-stack",
                    "full-tests-needed": "true",
                    "skip-prek-hooks": All_SKIPPED_COMMITS_IF_NON_MAIN_BRANCH,
                    "upgrade-to-newer-dependencies": "false",
                    "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                    "run-mypy-providers": "false",
                },
                id="Everything should run except Providers and lint prek "
                "when full tests are needed for non-main branch",
            )
        ),
    ],
)
def test_expected_output_full_tests_needed(
    files: tuple[str, ...],
    pr_labels: tuple[str, ...],
    default_branch: str,
    expected_outputs: dict[str, str],
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
        default_branch=default_branch,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            ("INTHEWILD.md",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "skip-providers-tests": "true",
                "docs-build": "false",
                "docs-list-as-string": None,
                "full-tests-needed": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="Nothing should run if only non-important files changed",
        ),
        pytest.param(
            (
                "chart/aaaa.txt",
                "providers/google/tests/unit/google/file.py",
            ),
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "run-helm-tests": "false",
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-unit-tests": "true",
                "skip-providers-tests": "true",
                "docs-build": "true",
                "docs-list-as-string": "apache-airflow docker-stack",
                "full-tests-needed": "false",
                "run-kubernetes-tests": "true",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "run-mypy-providers": "false",
            },
            id="No Helm tests, No providers no lint charts, should run if "
            "only chart/providers changed in non-main but PROD image should be built",
        ),
        pytest.param(
            ("providers/common/ai/src/airflow/providers/common/ai/toolsets/sql.py",),
            {"run-agent-framework-tests": "false", "skip-providers-tests": "true"},
            id="No agent framework tests on a release branch, which releases no providers",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/cli/test.py",
                "chart/aaaa.txt",
                "providers/google/tests/unit/google/file.py",
            ),
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "skip-providers-tests": "true",
                "docs-build": "true",
                "docs-list-as-string": "apache-airflow docker-stack",
                "full-tests-needed": "false",
                "run-kubernetes-tests": "true",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always...CLI", "test_types": "Always CLI"}]
                ),
                "run-mypy-providers": "false",
            },
            id="Only CLI tests and Kubernetes tests should run if cli/chart files changed in non-main branch",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/file.py",
                "providers/google/tests/unit/google/file.py",
            ),
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "skip-providers-tests": "true",
                "docs-build": "true",
                "docs-list-as-string": "apache-airflow docker-stack",
                "full-tests-needed": "false",
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "run-mypy-providers": "false",
            },
            id="All tests except Providers and helm lint prek "
            "should run if core file changed in non-main branch",
        ),
    ],
)
def test_expected_output_pull_request_v2_7(
    files: tuple[str, ...],
    expected_outputs: dict[str, str],
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="v2-7-stable",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "pr_labels", "default_branch", "expected_outputs"),
    [
        pytest.param(
            ("INTHEWILD.md",),
            (),
            "main",
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "false",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "skip-providers-tests": "true",
                "docs-build": "false",
                "docs-list-as-string": None,
                "upgrade-to-newer-dependencies": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NOT_IMPORTANT_FILES_CHANGED,
                "core-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="No tests run on push if only text non-doc files changed",
        ),
        pytest.param(
            ("INTHEWILD.md",),
            (),
            "v2-3-stable",
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "false",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "skip-providers-tests": "true",
                "docs-build": "false",
                "docs-list-as-string": None,
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="No tests run on push if only text non-doc files changed in non-main branch",
        ),
        pytest.param(
            ("airflow-core/src/airflow/api.py",),
            (),
            "main",
            {
                "selected-providers-list-as-string": ALL_PROVIDERS_AFFECTED,
                "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                "all-python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "true",
                "run-unit-tests": "true",
                "docs-build": "true",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "run-mypy-providers": "true",
                "run-ui-e2e-tests": "false",
                "run-openlineage-e2e-compat-tests": "true",
            },
            id="All tests run on push if core file changed",
        ),
    ],
)
def test_expected_output_push(
    files: tuple[str, ...],
    pr_labels: tuple[str, ...],
    default_branch: str,
    expected_outputs: dict[str, str],
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        pr_labels=pr_labels,
        default_branch=default_branch,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("selective_tests_on_push", "expected_outputs"),
    [
        pytest.param(
            False,
            {
                "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
                "full-tests-needed": "true",
            },
            id="Push runs all tests by default",
        ),
        pytest.param(
            True,
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "full-tests-needed": "false",
                "run-unit-tests": "true",
            },
            id="Push selects tests from the changed files when selective tests on push are enabled",
        ),
    ],
)
def test_selective_tests_on_push(selective_tests_on_push: bool, expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=("airflow-core/src/airflow/api.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        default_branch="v3-4-test",
        selective_tests_on_push=selective_tests_on_push,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "fork_changes_truncated", "expected_outputs"),
    [
        pytest.param(
            ("airflow-core/docs/index.rst",),
            False,
            {"full-tests-needed": "false", "all-versions": "false", "is-committer-build": "false"},
            id="Fork push of a docs change does not run everything",
        ),
        pytest.param(
            (),
            False,
            {"full-tests-needed": "false", "basic-checks-only": "true", "is-committer-build": "false"},
            id="Fork push without changes against upstream runs basic checks only",
        ),
        pytest.param(
            ("airflow-core/docs/index.rst",),
            True,
            {
                "full-tests-needed": "true",
                "all-versions": "true",
                "is-committer-build": "false",
                "run-ui-e2e-tests": "true",
            },
            id="Fork push with a truncated change set runs everything",
        ),
    ],
)
def test_expected_output_fork_push(
    files: tuple[str, ...], fork_changes_truncated: bool, expected_outputs: dict[str, str]
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        github_repository="potiuk/airflow",
        github_actor="potiuk",
        fork_push=True,
        fork_changes_truncated=fork_changes_truncated,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            ("INTHEWILD.md",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "false",
                "skip-providers-tests": "true",
                "docs-build": "false",
                "docs-list-as-string": None,
                "upgrade-to-newer-dependencies": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_NOT_IMPORTANT_FILES_CHANGED,
                "core-test-types-list-as-strings-in-json": None,
                "run-mypy-providers": "false",
            },
            id="Nothing should run if only non-important files changed",
        ),
        pytest.param(
            ("airflow-core/tests/system/any_file.py",),
            {
                "selected-providers-list-as-string": None,
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "skip-providers-tests": "true",
                "docs-build": "true",
                "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
                "skip-prek-hooks": (
                    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                    "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                    "mypy-scripts,"
                    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                ),
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always", "test_types": "Always"}]
                ),
                "run-mypy-providers": "false",
            },
            id="Only Always and docs build should run if only system tests changed",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/cli/test.py",
                "chart/aaaa.txt",
                "providers/google/tests/unit/google/file.py",
            ),
            {
                "selected-providers-list-as-string": "amazon apache.beam apache.cassandra apache.kafka "
                "cncf.kubernetes common.ai common.compat common.messaging common.sql databricks "
                "facebook google hashicorp http microsoft.azure microsoft.mssql mongo mysql "
                "openlineage oracle.oracledb postgres presto salesforce samba sftp ssh standard trino",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "true",
                "run-unit-tests": "true",
                "skip-providers-tests": "false",
                "docs-build": "true",
                "docs-list-as-string": "apache-airflow helm-chart task-sdk amazon apache.beam apache.cassandra "
                "apache.kafka cncf.kubernetes common.ai common.compat common.messaging common.sql databricks facebook google hashicorp http microsoft.azure "
                "microsoft.mssql mongo mysql openlineage oracle.oracledb postgres "
                "presto salesforce samba sftp ssh standard trino",
                "skip-prek-hooks": (
                    "check-ts-sdk-supervisor-schema,identity,ktlint,mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                    "mypy-scripts,"
                    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                ),
                "run-kubernetes-tests": "true",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": json.dumps(
                    [{"description": "Always...CLI", "test_types": "Always CLI"}]
                ),
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "amazon...standard",
                            "test_types": "Providers[amazon] Providers[apache.beam,apache.cassandra,"
                            "apache.kafka,cncf.kubernetes,common.ai,common.compat,common.messaging,common.sql,databricks,facebook,"
                            "hashicorp,http,microsoft.azure,microsoft.mssql,mongo,mysql,"
                            "openlineage,oracle.oracledb,postgres,presto,salesforce,samba,sftp,ssh,trino] "
                            "Providers[google] "
                            "Providers[standard]",
                        }
                    ]
                ),
                "run-mypy-providers": "true",
            },
            id="CLI tests and Google-related provider tests should run if cli/chart files changed but "
            "prod image should be build too and k8s tests too",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/test.py",),
            {
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "skip-providers-tests": "true",
                "docs-build": "true",
                "docs-list-as-string": "apache-airflow task-sdk",
                "skip-prek-hooks": (
                    "check-provider-yaml-valid,check-ts-sdk-supervisor-schema,identity,ktlint,lint-helm-chart,"
                    "mypy-airflow-ctl,mypy-airflow-ctl-tests,mypy-airflow-e2e-tests,"
                    "mypy-dev,mypy-devel-common,mypy-docker-tests,mypy-helm-tests,mypy-kubernetes-tests,"
                    "mypy-scripts,"
                    "mypy-shared-configuration,mypy-shared-dagnode,mypy-shared-listeners,mypy-shared-logging,"
                    "mypy-shared-module_loading,mypy-shared-observability,mypy-shared-plugins_manager,"
                    "mypy-shared-providers_discovery,mypy-shared-secrets_backend,mypy-shared-secrets_masker,"
                    "mypy-shared-serialization,mypy-shared-state,mypy-shared-template_rendering,mypy-shared-timezones,mypy-task-sdk,mypy-task-sdk-integration-tests,"
                    "regenerate-java-sdk-verification-metadata,spotless,sync-java-sdk-dag-schema,ts-compile-lint-simple-auth-manager-ui,ts-compile-lint-ui"
                ),
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "run-mypy-providers": "false",
            },
            id="Tests for all airflow core types except providers should run if model file changed",
        ),
        pytest.param(
            ("airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml",),
            {
                # The OpenAPI spec IS the API contract — changing it ripples to the UI
                # codegen and generated clients, so it still forces the full matrix.
                "full-tests-needed": "true",
                "selected-providers-list-as-string": "",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "run-helm-tests": "true",
                "run-unit-tests": "true",
                "skip-providers-tests": "false",
                "docs-build": "true",
                "docs-list-as-string": "",
                "upgrade-to-newer-dependencies": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "run-mypy-providers": "true",
            },
            id="OpenAPI spec change still forces the full matrix",
        ),
        pytest.param(
            ("airflow-core/src/airflow/api_fastapi/core_api/openapi/_private_ui.yaml",),
            {
                # Rationale on the UI_OPENAPI_FILES group in selective_checks.py. One param per
                # spec directory so each pattern of the group is pinned individually - with both
                # files in one param, dropping either pattern would still pass via the other file.
                "full-tests-needed": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_ONLY_UI_OPENAPI_CHANGED,
            },
            id="Private UI OpenAPI spec change runs the UI compile hooks without the full matrix",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/api_fastapi/auth/managers/simple/openapi/v2-simple-auth-manager-generated.yaml",
            ),
            {
                "full-tests-needed": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_IF_ONLY_UI_OPENAPI_CHANGED,
            },
            id="Simple auth manager OpenAPI spec change runs the UI compile hooks",
        ),
        pytest.param(
            (
                "airflow-core/src/airflow/assets/",
                "airflow-core/src/airflow/models/assets/",
                "task-sdk/src/airflow/sdk/definitions/asset/",
                "airflow-core/src/airflow/datasets/",
            ),
            {
                "selected-providers-list-as-string": "amazon common.compat common.io common.sql "
                "databricks dbt.cloud ftp google huggingface jdbc microsoft.azure microsoft.mssql mysql "
                "openlineage oracle.oracledb postgres sftp snowflake standard trino",
                "all-python-versions": f"['{DEFAULT_PYTHON_MAJOR_MINOR_VERSION}']",
                "all-python-versions-list-as-string": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
                "run-unit-tests": "true",
                "skip-providers-tests": "false",
                "docs-build": "false",
                "skip-prek-hooks": ALL_SKIPPED_COMMITS_ON_NO_CI_IMAGE,
                "run-kubernetes-tests": "false",
                "upgrade-to-newer-dependencies": "false",
                "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
                "providers-test-types-list-as-strings-in-json": json.dumps(
                    [
                        {
                            "description": "amazon...standard",
                            "test_types": "Providers[amazon] Providers[common.compat,common.io,common.sql,"
                            "databricks,dbt.cloud,ftp,huggingface,jdbc,microsoft.azure,microsoft.mssql,mysql,openlineage,oracle.oracledb,"
                            "postgres,sftp,snowflake,trino] Providers[google] Providers[standard]",
                        }
                    ]
                ),
                "run-mypy-providers": "false",
            },
            id="Trigger openlineage and related providers tests when Assets files changed",
        ),
    ],
)
def test_expected_output_pull_request_target(
    files: tuple[str, ...],
    expected_outputs: dict[str, str],
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST_TARGET,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    "github_event",
    [
        GithubEvents.PUSH,
        GithubEvents.PULL_REQUEST,
        GithubEvents.PULL_REQUEST_TARGET,
        GithubEvents.PULL_REQUEST_WORKFLOW,
        GithubEvents.SCHEDULE,
    ],
)
def test_no_commit_provided_trigger_full_build_for_any_event_type(github_event):
    stderr = SelectiveChecks(
        files=(),
        commit_ref="",
        github_event=github_event,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(
        {
            "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
            "all-python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
            "ci-image-build": "true",
            "prod-image-build": "true",
            "run-helm-tests": "true",
            "run-unit-tests": "true",
            "docs-build": "true",
            "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
            "upgrade-to-newer-dependencies": ("true" if github_event == GithubEvents.SCHEDULE else "false"),
            "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
            "run-mypy-providers": "true",
        },
        str(stderr),
    )


# The image cache is pushed for `python-versions`, so a narrowed list leaves the remaining
# versions with no cache and they build from scratch on every run. `refresh-image-registry-cache.yml`
# forces the label below for exactly that reason; this pins the behaviour it relies on.


def test_all_python_versions_with_all_versions_label():
    """Set on the event that would otherwise narrow: a text-only push."""
    stderr = SelectiveChecks(
        files=("INTHEWILD.md",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        pr_labels=("all versions",),
        default_branch="main",
    )
    assert_outputs_are_printed({"python-versions": CURRENT_PYTHON_VERSIONS_AS_LIST}, str(stderr))


@pytest.mark.parametrize(
    "github_event",
    [
        GithubEvents.PUSH,
        GithubEvents.SCHEDULE,
    ],
)
def test_files_provided_trigger_full_build_for_any_event_type(github_event):
    stderr = SelectiveChecks(
        files=(
            "airflow-core/src/airflow/ui/src/pages/Run/Details.tsx",
            "airflow-core/src/airflow/ui/src/router.tsx",
        ),
        commit_ref="",
        github_event=github_event,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(
        {
            "all-python-versions": ALL_PYTHON_VERSIONS_AS_LIST,
            "all-python-versions-list-as-string": ALL_PYTHON_VERSIONS_AS_STRING,
            "ci-image-build": "true",
            "prod-image-build": "true",
            "run-helm-tests": "true",
            "run-unit-tests": "true",
            "docs-build": "true",
            "skip-prek-hooks": ALL_SKIPPED_COMMITS_BY_DEFAULT_ON_ALL_TESTS_NEEDED,
            "upgrade-to-newer-dependencies": ("true" if github_event == GithubEvents.SCHEDULE else "false"),
            "core-test-types-list-as-strings-in-json": ALL_CI_SELECTIVE_TEST_TYPES_AS_JSON,
            "run-mypy-providers": "true",
        },
        str(stderr),
    )


@pytest.mark.parametrize(
    ("files", "expected_outputs", "pr_labels", "commit_ref"),
    [
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            {
                "upgrade-to-newer-dependencies": "false",
            },
            (),
            None,
            id="Regular source changed",
        ),
        pytest.param(
            ("providers/microsoft/azure/src/airflow/providers/microsoft/azure/provider.yaml",),
            {
                "upgrade-to-newer-dependencies": "false",
            },
            (),
            None,
            id="Provider.yaml changed",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            {
                "upgrade-to-newer-dependencies": "true",
            },
            ("upgrade to newer dependencies",),
            None,
            id="Regular source changed",
        ),
    ],
)
def test_upgrade_to_newer_dependencies(
    files: tuple[str, ...],
    expected_outputs: dict[str, str],
    pr_labels: tuple[str, ...],
    commit_ref: str | None,
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=commit_ref,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
        pr_labels=pr_labels,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "pr_labels", "github_event", "expected_constraints", "expected_pypi"),
    [
        pytest.param(
            ("providers/edge3/src/airflow/providers/edge3/models/edge_job.py",),
            (),
            GithubEvents.PULL_REQUEST,
            "false",
            "false",
            id="provider-source-needs-neither",
        ),
        pytest.param(
            ("airflow-core/docs/index.rst",),
            (),
            GithubEvents.PULL_REQUEST,
            "false",
            "false",
            id="docs-build-the-ci-image-only",
        ),
        pytest.param(
            ("providers/edge3/src/airflow/providers/edge3/models/edge_job.py",),
            ("area:e2e-tests",),
            GithubEvents.PULL_REQUEST,
            "true",
            "false",
            id="prod-image-needs-source-constraints-only",
        ),
        pytest.param(
            ("providers/edge3/pyproject.toml",),
            (),
            GithubEvents.PULL_REQUEST,
            "true",
            "true",
            id="provider-pyproject-resolves-against-pypi",
        ),
        pytest.param(
            ("uv.lock", "airflow-core/src/airflow/models/dag.py"),
            (),
            GithubEvents.PULL_REQUEST,
            "true",
            "true",
            id="uv-lock-resolves-against-pypi",
        ),
        pytest.param(
            ("scripts/in_container/run_generate_constraints.py",),
            (),
            GithubEvents.PULL_REQUEST,
            "true",
            "true",
            id="constraints-script-resolves-against-pypi",
        ),
        pytest.param(
            ("providers/edge3/src/airflow/providers/edge3/models/edge_job.py",),
            ("upgrade to newer dependencies",),
            GithubEvents.PULL_REQUEST,
            "true",
            "true",
            id="upgrade-label-resolves-against-pypi",
        ),
        pytest.param(
            ("providers/edge3/src/airflow/providers/edge3/models/edge_job.py",),
            ("canary",),
            GithubEvents.PULL_REQUEST,
            "true",
            "true",
            id="canary-label-resolves-against-pypi",
        ),
        pytest.param(
            ("providers/edge3/src/airflow/providers/edge3/models/edge_job.py",),
            (),
            GithubEvents.SCHEDULE,
            "true",
            "true",
            id="schedule-resolves-against-pypi",
        ),
    ],
)
def test_generate_constraints(files, pr_labels, github_event, expected_constraints, expected_pypi):
    checks = SelectiveChecks(
        files=files,
        commit_ref="HEAD",
        github_event=github_event,
        default_branch="main",
        pr_labels=pr_labels,
    )
    assert_outputs_are_printed(
        {"generate-constraints": expected_constraints, "generate-pypi-constraints": expected_pypi},
        str(checks),
    )


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            ("providers/google/docs/some_file.rst",),
            {
                "docs-list-as-string": "amazon apache.beam apache.cassandra apache.kafka "
                "cncf.kubernetes common.ai common.compat common.messaging common.sql databricks facebook google hashicorp http "
                "microsoft.azure microsoft.mssql mongo mysql openlineage oracle.oracledb "
                "postgres presto salesforce samba sftp ssh standard trino",
            },
            id="Google provider docs changed",
        ),
        pytest.param(
            ("providers/common/sql/src/airflow/providers/common/sql/common_sql_python.py",),
            {
                "docs-list-as-string": "amazon apache.arrow apache.drill apache.druid apache.hive apache.iceberg "
                "apache.impala apache.pinot clickhousedb common.ai common.compat common.sql databricks duckdb "
                "elasticsearch exasol google ibm.db2 informatica jdbc microsoft.mssql mysql odbc openlineage "
                "oracle.oracledb pgvector postgres presto slack snowflake sqlite teradata trino vertica ydb",
            },
            id="Common SQL provider package python files changed",
        ),
        pytest.param(
            ("providers/airbyte/docs/some_file.rst",),
            {
                "docs-list-as-string": "airbyte common.compat",
            },
            id="Airbyte provider docs changed",
        ),
        pytest.param(
            ("providers/airbyte/docs/some_file.rst", "airflow-core/docs/docs.rst"),
            {
                "docs-list-as-string": "apache-airflow task-sdk airbyte common.compat",
            },
            id="Airbyte provider and airflow core docs changed",
        ),
        pytest.param(
            (
                "providers/airbyte/docs/some_file.rst",
                "airflow-core/docs/docs.rst",
                "providers-summary-docs/docs.rst",
            ),
            {
                "docs-list-as-string": "apache-airflow apache-airflow-providers task-sdk airbyte common.compat",
            },
            id="Airbyte provider and airflow core and common provider docs changed",
        ),
        pytest.param(
            ("airflow-core/docs/docs.rst",),
            {
                "docs-list-as-string": "apache-airflow task-sdk",
            },
            id="Only Airflow docs changed",
        ),
        pytest.param(
            ("task-sdk/docs/index.rst",),
            {
                "docs-list-as-string": "apache-airflow task-sdk",
            },
            id="Only Task SDK docs changed",
        ),
        pytest.param(
            ("dev/mypy/docs/index.rst",),
            {
                "docs-list-as-string": "apache-airflow-mypy",
            },
            id="Only Apache Airflow Mypy docs changed",
        ),
        pytest.param(
            ("providers/celery/src/airflow/providers/celery/file.py",),
            {"docs-list-as-string": "celery cncf.kubernetes common.compat"},
            id="Celery python files changed",
        ),
        pytest.param(
            ("docs/conf.py",),
            {
                "docs-list-as-string": ALL_DOCS_SELECTED_FOR_BUILD,
            },
            id="Docs conf.py changed",
        ),
        pytest.param(
            ("airflow-core/src/airflow/test.py",),
            {
                "docs-list-as-string": "apache-airflow task-sdk",
            },
            id="Core files changed. Apache-Airflow docs should also be built",
        ),
        pytest.param(
            ("docker-stack-docs/test.rst",),
            {"docs-list-as-string": "docker-stack"},
            id="Docker stack files changed. No provider docs to build",
        ),
        pytest.param(
            ("airflow-core/src/airflow/test.py", "chart/airflow/values.yaml"),
            {
                "docs-list-as-string": "apache-airflow helm-chart task-sdk",
            },
            id="Core files and helm chart files changed. Apache Airflow and helm chart docs to build",
        ),
        pytest.param(
            ("chart/airflow/values.yaml",),
            {
                "docs-list-as-string": "helm-chart",
            },
            id="Helm chart files changed. No provider, airflow docs to build",
        ),
        pytest.param(
            ("chart/docs/airflow/values.yaml",),
            {
                "docs-list-as-string": "helm-chart",
            },
            id="Docs helm chart files changed. No provider, airflow docs to build",
        ),
    ],
)
def test_docs_filter(files: tuple[str, ...], expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            ("chart/tests/helm_tests/random_helm_test.py",),
            {
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "true",
            },
            id="Only helm test files changed",
        )
    ],
)
def test_helm_tests_trigger_ci_build(files: tuple[str, ...], expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "expected_outputs"),
    [
        pytest.param(
            ("providers/amazon/provider.yaml",),
            {
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
            },
            id="Amazon provider.yaml",
        ),
        pytest.param(
            ("providers/amazon/pyproject.toml",),
            {
                "ci-image-build": "true",
                "prod-image-build": "false",
                "run-helm-tests": "false",
            },
            id="Amazon pyproject.toml",
        ),
        pytest.param(
            ("providers/cncf/kubernetes/provider.yaml",),
            {
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "false",
            },
            id="CNCF Kubernetes provider.yaml",
        ),
        pytest.param(
            ("providers/cncf/kubernetes/pyproject.toml",),
            {
                "ci-image-build": "true",
                "prod-image-build": "true",
                "run-helm-tests": "false",
            },
            id="CNCF Kubernetes pyproject.toml",
        ),
    ],
)
def test_provider_yaml_or_pyproject_toml_changes_trigger_ci_build(
    files: tuple[str, ...], expected_outputs: dict[str, str]
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("files", "has_migrations"),
    [
        pytest.param(
            ("airflow-core/src/airflow/test.py",),
            False,
            id="No migrations",
        ),
        pytest.param(
            ("airflow-core/src/airflow/migrations/test_sql", "airflow-core/src/airflow/test.py"),
            True,
            id="With migrations",
        ),
    ],
)
def test_has_migrations(files: tuple[str, ...], has_migrations: bool):
    stderr = str(
        SelectiveChecks(
            files=files,
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.PULL_REQUEST,
            default_branch="main",
        )
    )
    assert_outputs_are_printed({"has-migrations": str(has_migrations).lower()}, str(stderr))


@pytest.mark.parametrize(
    ("files", "hook", "skipped"),
    [
        pytest.param(("uv.lock",), "mypy-task-sdk", False, id="mypy-task-sdk on lock file change"),
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            "mypy-task-sdk",
            True,
            id="mypy-task-sdk skipped without Task SDK or lock file change",
        ),
        pytest.param(("uv.lock",), "mypy-airflow-core", False, id="mypy-airflow-core on lock file change"),
    ],
)
def test_mypy_hook_skipped(files: tuple[str, ...], hook: str, skipped: bool):
    skip_prek_hooks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    ).skip_prek_hooks

    assert (hook in skip_prek_hooks.split(",")) is skipped


@pytest.mark.parametrize(
    ("labels", "expected_outputs"),
    [
        pytest.param(
            (),
            {
                "providers-compatibility-tests-matrix": json.dumps(
                    [
                        check
                        for check in PROVIDERS_COMPATIBILITY_TESTS_MATRIX
                        if check["python-version"] == DEFAULT_PYTHON_MAJOR_MINOR_VERSION
                        and check["airflow-version"] != get_airflow_version()
                    ]
                ),
            },
            id="Regular tests",
        ),
        pytest.param(
            ("all versions",),
            {
                "providers-compatibility-tests-matrix": json.dumps(
                    [
                        check
                        for check in PROVIDERS_COMPATIBILITY_TESTS_MATRIX
                        if check["airflow-version"] != get_airflow_version()
                    ]
                )
            },
            id="full tests",
        ),
    ],
)
def test_provider_compatibility_checks(labels: tuple[str, ...], expected_outputs: dict[str, str]):
    stderr = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=labels,
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@patch("airflow_breeze.utils.selective_checks.get_airflow_version", autospec=True)
def test_provider_compatibility_matrix_excludes_current_unreleased_version(mock_get_airflow_version):
    # The current branch's own version is added to the matrix by the version-bump commit before it is
    # released; it must be excluded so compat jobs don't try to pull an image/package that is not published yet.
    current_version = PROVIDERS_COMPATIBILITY_TESTS_MATRIX[-1]["airflow-version"]
    mock_get_airflow_version.return_value = current_version
    stderr = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=("all versions",),
        default_branch="main",
    )
    expected = json.dumps(
        [
            check
            for check in PROVIDERS_COMPATIBILITY_TESTS_MATRIX
            if check["airflow-version"] != current_version
        ]
    )
    assert_outputs_are_printed({"providers-compatibility-tests-matrix": expected}, str(stderr))
    assert f'"airflow-version": "{current_version}"' not in get_outputs_from_stderr(str(stderr)).get(
        "providers-compatibility-tests-matrix", ""
    )


AIRFLOW_CTL_COMPAT_SOURCE_MATRIX = [
    {
        "python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
        "airflow-version": airflow_version,
        "remove-providers": "",
        "run-unit-tests": "true",
    }
    for airflow_version in ("3.10.1", "2.11.1", "3.10.0", "3.9.1")
]
AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS = [
    {"python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION, "airflow-version": "3.9.1"},
    {"python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION, "airflow-version": "3.10.1"},
]


@pytest.mark.parametrize(
    ("files", "pr_labels", "github_event", "platform", "github_context_dict", "expected"),
    [
        pytest.param(
            (),
            (),
            GithubEvents.SCHEDULE,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="canary-runs-latest-patch-of-two-newest-minors",
        ),
        pytest.param(
            ("airflow-ctl/src/airflowctl/api/client.py",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="airflow-ctl-source-change",
        ),
        pytest.param(
            ("airflow-ctl/src/airflowctl/api/client.py",),
            ("latest versions only",),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="latest-versions-only-label-keeps-unbuilt-pythons",
        ),
        pytest.param(
            ("airflow-ctl-tests/tests/airflowctl_tests/conftest.py",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="airflow-ctl-integration-test-change",
        ),
        pytest.param(
            (".github/workflows/additional-prod-image-tests.yml",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="compat-workflow-change",
        ),
        pytest.param(
            ("airflow-core/docs/howto/docker-compose/docker-compose.yaml",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="compat-docker-compose-change",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            (FULL_TESTS_NEEDED_LABEL,),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS,
            id="full-tests-needed-label",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            [],
            id="unrelated-change",
        ),
        pytest.param(
            ("scripts/ci/docker-compose/base.yml",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            None,
            [],
            id="environment-file-forcing-full-tests",
        ),
        pytest.param(
            (),
            (),
            GithubEvents.SCHEDULE,
            CI_ARM_PLATFORM,
            None,
            [],
            id="arm-canary",
        ),
        pytest.param(
            ("airflow-ctl/src/airflowctl/api/client.py",),
            (),
            GithubEvents.PULL_REQUEST,
            CI_AMD_PLATFORM,
            {"base_ref": "airflow-ctl/v0-1-test"},
            [],
            id="airflow-ctl-component-branch",
        ),
    ],
)
@patch("airflow_breeze.utils.selective_checks.get_airflow_version", autospec=True, return_value="3.11.0")
@patch(
    "airflow_breeze.utils.selective_checks.PROVIDERS_COMPATIBILITY_TESTS_MATRIX",
    AIRFLOW_CTL_COMPAT_SOURCE_MATRIX,
)
def test_airflow_ctl_compat_tests_matrix(
    mock_get_airflow_version, files, pr_labels, github_event, platform, github_context_dict, expected
):
    checks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=github_event,
        pr_labels=pr_labels,
        default_branch="main",
        platform=platform,
        github_context_dict=github_context_dict,
    )
    assert json.loads(get_outputs_from_stderr(str(checks))["airflow-ctl-compat-tests-matrix"]) == expected


@patch("airflow_breeze.utils.selective_checks.get_airflow_version", autospec=True, return_value="3.11.0")
@patch(
    "airflow_breeze.utils.selective_checks.PROVIDERS_COMPATIBILITY_TESTS_MATRIX",
    AIRFLOW_CTL_COMPAT_SOURCE_MATRIX,
)
def test_airflow_ctl_compat_tests_matrix_builds_prod_image(mock_get_airflow_version):
    checks = SelectiveChecks(
        files=("airflow-core/docs/howto/docker-compose/docker-compose.yaml",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=(),
        default_branch="main",
    )
    assert get_outputs_from_stderr(str(checks))["prod-image-build"] == "true"


@patch("airflow_breeze.utils.selective_checks.get_airflow_version", autospec=True, return_value="3.11.0")
@patch(
    "airflow_breeze.utils.selective_checks.PROVIDERS_COMPATIBILITY_TESTS_MATRIX",
    AIRFLOW_CTL_COMPAT_SOURCE_MATRIX,
)
def test_airflow_ctl_compat_tests_matrix_runs_on_truncated_fork_push(mock_get_airflow_version):
    checks = SelectiveChecks(
        files=("airflow-core/docs/index.rst",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH,
        github_repository="potiuk/airflow",
        github_actor="potiuk",
        fork_push=True,
        fork_changes_truncated=True,
    )
    assert (
        json.loads(get_outputs_from_stderr(str(checks))["airflow-ctl-compat-tests-matrix"])
        == AIRFLOW_CTL_COMPAT_NEWEST_TWO_MINORS
    )


@patch("airflow_breeze.utils.selective_checks.get_airflow_version", autospec=True, return_value="3.10.1")
@patch(
    "airflow_breeze.utils.selective_checks.PROVIDERS_COMPATIBILITY_TESTS_MATRIX",
    AIRFLOW_CTL_COMPAT_SOURCE_MATRIX,
)
def test_airflow_ctl_compat_tests_matrix_excludes_current_unreleased_version(mock_get_airflow_version):
    checks = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.SCHEDULE,
        pr_labels=(),
        default_branch="main",
    )
    assert json.loads(get_outputs_from_stderr(str(checks))["airflow-ctl-compat-tests-matrix"]) == [
        {"python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION, "airflow-version": "3.9.1"},
        {"python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION, "airflow-version": "3.10.0"},
    ]


@pytest.mark.parametrize(
    ("files", "github_event", "pr_labels", "default_branch", "expected"),
    [
        pytest.param((), GithubEvents.SCHEDULE, (), "main", "true", id="Canary run on main"),
        pytest.param(
            (), GithubEvents.SCHEDULE, (), "v3-4-test", "false", id="Canary run on a release branch"
        ),
        pytest.param(
            ("providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",),
            GithubEvents.PULL_REQUEST,
            ("full tests needed",),
            "main",
            "true",
            id="Full tests needed label",
        ),
        pytest.param(
            (".github/workflows/test-providers-branch-tip.yml",),
            GithubEvents.PULL_REQUEST,
            (),
            "main",
            "true",
            id="Change to the branch tip workflow",
        ),
        pytest.param(
            ("providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",),
            GithubEvents.PULL_REQUEST,
            (),
            "main",
            "false",
            id="Provider change",
        ),
        pytest.param(
            ("scripts/ci/docker-compose/base.yml",),
            GithubEvents.PULL_REQUEST,
            (),
            "main",
            "false",
            id="Environment file that forces full tests",
        ),
    ],
)
def test_run_providers_branch_tip_compatibility_tests(
    files: tuple[str, ...],
    github_event: GithubEvents,
    pr_labels: tuple[str, ...],
    default_branch: str,
    expected: str,
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=github_event,
        pr_labels=pr_labels,
        default_branch=default_branch,
    )
    assert_outputs_are_printed({"run-providers-branch-tip-compatibility-tests": expected}, str(stderr))


def _build_compat_entry(airflow_version: str, remove_providers: str = "") -> dict[str, str]:
    return {
        "python-version": DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
        "airflow-version": airflow_version,
        "remove-providers": remove_providers,
        "run-unit-tests": "true",
    }


@pytest.mark.parametrize(
    ("matrix", "expected"),
    [
        pytest.param(
            [_build_compat_entry("3.3.2"), _build_compat_entry("3.4.0", remove_providers="edge3")],
            _build_compat_entry("3.4.0", remove_providers="edge3"),
            id="Latest release",
        ),
        pytest.param(
            [_build_compat_entry("3.10.1"), _build_compat_entry("3.9.4")],
            _build_compat_entry("3.10.1"),
            id="Versions compare as numbers",
        ),
        pytest.param([], {}, id="No released version"),
    ],
)
def test_providers_branch_tip_compatibility_tests_latest_release(
    matrix: list[dict[str, str]], expected: dict[str, str], monkeypatch
):
    monkeypatch.setattr("airflow_breeze.utils.selective_checks.PROVIDERS_COMPATIBILITY_TESTS_MATRIX", matrix)
    stderr = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert_outputs_are_printed(
        {"providers-branch-tip-compatibility-tests-latest-release": json.dumps(expected)}, str(stderr)
    )


@pytest.mark.parametrize(
    ("files", "expected_outputs", "default_branch", "pr_labels"),
    [
        pytest.param(
            ("README.md",),
            {
                "run-mypy-providers": "false",
            },
            "main",
            (),
            id="No mypy checks on non-python files",
        ),
        pytest.param(
            ("airflow-core/src/airflow/cli/file.py",),
            {
                "run-mypy-providers": "false",
            },
            "main",
            (),
            id="Airflow mypy checks on airflow regular files",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/file.py",),
            {
                "run-mypy-providers": "false",
            },
            "main",
            (),
            id="Airflow mypy checks on airflow files with model changes.",
        ),
        pytest.param(
            ("task-sdk/src/airflow/sdk/a_file.py",),
            {
                "run-mypy-providers": "true",
            },
            "main",
            (),
            id="Airflow mypy checks on Task SDK files (implies providers)",
        ),
        pytest.param(
            ("dev/a_package/a_file.py",),
            {
                "run-mypy-providers": "true",
            },
            "main",
            (),
            id="All mypy checks on def files changed (full tests needed are implicit)",
        ),
        pytest.param(
            ("readme.md",),
            {
                "run-mypy-providers": "true",
            },
            "main",
            ("full tests needed",),
            id="All mypy checks on full tests needed",
        ),
    ],
)
def test_mypy_matches(
    files: tuple[str, ...], expected_outputs: dict[str, str], default_branch: str, pr_labels: tuple[str, ...]
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        default_branch=default_branch,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("integration", "platform", "expected_result"),
    [
        # Test integrations disabled for all CI environments
        pytest.param(
            "mssql",
            CI_AMD_PLATFORM,
            True,
            id="mssql_disabled_on_amd",
        ),
        pytest.param(
            "localstack",
            CI_ARM_PLATFORM,
            True,
            id="localstack_disabled_on_arm",
        ),
        # Test integrations disabled only for ARM runners
        pytest.param(
            "kerberos",
            CI_ARM_PLATFORM,
            True,
            id="kerberos_disabled_on_arm",
        ),
        pytest.param(
            "drill",
            CI_ARM_PLATFORM,
            True,
            id="drill_disabled_on_arm",
        ),
        pytest.param(
            "tinkerpop",
            CI_ARM_PLATFORM,
            True,
            id="tinkerpop_disabled_on_arm",
        ),
        pytest.param(
            "pinot",
            CI_ARM_PLATFORM,
            True,
            id="pinot_disabled_on_arm",
        ),
        pytest.param(
            "trino",
            CI_ARM_PLATFORM,
            True,
            id="trino_disabled_on_arm",
        ),
        pytest.param(
            "ydb",
            CI_ARM_PLATFORM,
            True,
            id="ydb_disabled_on_arm",
        ),
        # Test integrations that are NOT disabled on AMD runners
        pytest.param(
            "kerberos",
            CI_AMD_PLATFORM,
            False,
            id="kerberos_enabled_on_amd",
        ),
        pytest.param(
            "drill",
            CI_AMD_PLATFORM,
            False,
            id="drill_enabled_on_amd",
        ),
        pytest.param(
            "tinkerpop",
            CI_AMD_PLATFORM,
            False,
            id="tinkerpop_enabled_on_amd",
        ),
        # Test an integration that is not in any disabled list
        pytest.param(
            "postgres",
            CI_AMD_PLATFORM,
            False,
            id="postgres_enabled_on_amd",
        ),
        pytest.param(
            "postgres",
            CI_ARM_PLATFORM,
            False,
            id="postgres_enabled_on_arm",
        ),
        pytest.param(
            "redis",
            CI_AMD_PLATFORM,
            False,
            id="redis_enabled_on_amd",
        ),
        pytest.param(
            "redis",
            CI_ARM_PLATFORM,
            False,
            id="redis_enabled_on_arm",
        ),
    ],
)
def test_is_disabled_integration(integration: str, platform: str, expected_result: bool):
    """Test that _is_disabled_integration correctly identifies disabled integrations."""
    selective_checks = SelectiveChecks(
        files=(),
        github_event=GithubEvents.PULL_REQUEST,
        github_repository="apache/airflow",
        github_context_dict={},
        platform=platform,
    )

    assert selective_checks._is_disabled_integration(integration) == expected_result


def test_testable_core_integrations_excludes_disabled():
    """Test that testable_core_integrations excludes disabled integrations."""
    with patch(
        "airflow_breeze.utils.selective_checks.TESTABLE_CORE_INTEGRATIONS",
        ["postgres", "kerberos"],
    ):
        # Test with AMD runner
        selective_checks_amd = SelectiveChecks(
            files=("airflow-core/tests/test_example.py",),
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.PULL_REQUEST,
            platform=CI_AMD_PLATFORM,
        )
        with patch.object(
            SelectiveChecks, "full_tests_needed", new_callable=lambda: property(lambda self: True)
        ):
            result = selective_checks_amd.testable_core_integrations
            assert "postgres" in result
            assert "kerberos" in result


def test_testable_core_integrations_excludes_arm_disabled_on_arm():
    """Test that testable_core_integrations excludes ARM-disabled integrations on ARM runners."""
    with patch(
        "airflow_breeze.utils.selective_checks.TESTABLE_CORE_INTEGRATIONS", ["postgres", "kerberos", "drill"]
    ):
        selective_checks_arm = SelectiveChecks(
            files=("airflow-core/tests/test_example.py",),
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.SCHEDULE,
            github_context_dict={"ref_name": "main"},
            platform=CI_ARM_PLATFORM,
        )
        with patch.object(
            SelectiveChecks, "full_tests_needed", new_callable=lambda: property(lambda self: True)
        ):
            result = selective_checks_arm.testable_core_integrations
            assert "postgres" in result
            assert "kerberos" not in result
            assert "drill" not in result


def test_testable_providers_integrations_excludes_disabled():
    """Test that testable_providers_integrations excludes disabled integrations."""
    with patch(
        "airflow_breeze.utils.selective_checks.TESTABLE_PROVIDERS_INTEGRATIONS",
        ["postgres", "mssql", "trino"],
    ):
        # Test with AMD runner - should exclude mssql (disabled for all CI)
        selective_checks_amd = SelectiveChecks(
            files=("providers/amazon/tests/test_example.py",),
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.PULL_REQUEST,
            platform=CI_AMD_PLATFORM,
        )
        with patch.object(
            SelectiveChecks, "full_tests_needed", new_callable=lambda: property(lambda self: True)
        ):
            result = selective_checks_amd.testable_providers_integrations
            assert "postgres" in result
            assert "trino" in result
            assert "mssql" not in result


def test_testable_providers_integrations_excludes_arm_disabled_on_arm():
    """Test that testable_providers_integrations excludes ARM-disabled integrations on ARM runners."""
    with patch(
        "airflow_breeze.utils.selective_checks.TESTABLE_PROVIDERS_INTEGRATIONS", ["postgres", "trino", "ydb"]
    ):
        selective_checks_arm = SelectiveChecks(
            files=("providers/tests/test_example.py",),
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.SCHEDULE,
            github_context_dict={"ref_name": "main"},
            platform=CI_ARM_PLATFORM,
        )
        with patch.object(
            SelectiveChecks, "full_tests_needed", new_callable=lambda: property(lambda self: True)
        ):
            result = selective_checks_arm.testable_providers_integrations
            assert "postgres" in result
            assert "trino" not in result
            assert "ydb" not in result


@pytest.mark.parametrize(
    ("changed_file", "expected_integration"),
    [
        pytest.param("airflow-core/src/airflow/security/kerberos.py", "kerberos", id="kerberos-source"),
        pytest.param("airflow-core/src/airflow/observability/stats.py", "otel", id="otel-source"),
        pytest.param("airflow-core/tests/integration/otel/test_otel.py", "otel", id="otel-integration-tests"),
        pytest.param("task-sdk/src/airflow/sdk/execution_time/task_runner.py", "otel", id="otel-task-runner"),
        pytest.param("airflow-core/src/airflow/executors/executor_loader.py", "redis", id="celery-source"),
        pytest.param(
            "airflow-core/tests/unit/api_fastapi/execution_api/test_dag_processor_client.py",
            "redis",
            id="dag-processor-isolation-fixtures",
        ),
        pytest.param(
            "airflow-core/tests/integration/dag_processing/test_api_isolation.py",
            "redis",
            id="dag-processor-isolation-tests",
        ),
        pytest.param(
            "airflow-core/src/airflow/dag_processing/manager.py", "redis", id="dag-processing-source"
        ),
        pytest.param(
            "airflow-core/src/airflow/api_fastapi/execution_api/routes/jobs.py",
            "redis",
            id="dag-processor-job-routes",
        ),
        pytest.param(
            "airflow-core/docs/security/dag-processor-api/docker-compose.yaml",
            "redis",
            id="dag-processor-isolation-compose-example",
        ),
    ],
)
def test_testable_core_integrations_gated_by_source(changed_file, expected_integration):
    """A core integration is only emitted when its corresponding core source group changed."""
    selective_checks = SelectiveChecks(
        files=(changed_file,),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    assert selective_checks.testable_core_integrations == [expected_integration]
    assert selective_checks.ci_image_build


def test_testable_core_integrations_empty_for_compose_example_on_component_branch():
    selective_checks = SelectiveChecks(
        files=("airflow-core/docs/security/dag-processor-api/docker-compose.yaml",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        github_context_dict={"base_ref": "chart/v1-2x-test"},
        platform=CI_AMD_PLATFORM,
    )
    assert selective_checks.testable_core_integrations == []


def test_testable_core_integrations_empty_when_unrelated_source():
    """Unrelated core changes emit no core integrations (no full-tests / canary trigger)."""
    selective_checks = SelectiveChecks(
        files=("airflow-core/src/airflow/models/taskinstance.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    assert selective_checks.testable_core_integrations == []


def test_testable_providers_integrations_gated_by_affected_provider():
    """A provider integration is only emitted when its owning provider is affected."""
    selective_checks = SelectiveChecks(
        files=("providers/apache/cassandra/src/airflow/providers/apache/cassandra/hooks/cassandra.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    result = selective_checks.testable_providers_integrations
    assert "cassandra" in result
    # Unrelated integrations whose providers are not affected must be absent.
    assert "mongo" not in result
    assert "ydb" not in result


@patch(
    "airflow_breeze.utils.selective_checks.PROVIDERS_INTEGRATION_SERVER_VERSIONS",
    {"elasticsearch": ["9.0.0", "8.0.0"]},
)
@patch.object(
    SelectiveChecks,
    "testable_providers_integrations",
    new=property(lambda self: ["celery", "elasticsearch"]),
)
def test_testable_providers_integrations_matrix_has_one_entry_per_server_version():
    selective_checks = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    assert json.loads(selective_checks.testable_providers_integrations_matrix) == [
        {"integration": "celery", "id": "celery"},
        {"integration": "elasticsearch", "id": "elasticsearch-9.0.0", "elasticsearch-version": "9.0.0"},
        {"integration": "elasticsearch", "id": "elasticsearch-8.0.0", "elasticsearch-version": "8.0.0"},
    ]


@pytest.mark.parametrize(
    ("changed_files", "integration", "versions"),
    [
        pytest.param(
            ("providers/elasticsearch/src/airflow/providers/elasticsearch/log/es_task_handler.py",),
            "elasticsearch",
            ALLOWED_ELASTICSEARCH_VERSIONS,
            id="elasticsearch-source",
        ),
        pytest.param(
            ("providers/elasticsearch/tests/integration/elasticsearch/log/test_es_remote_log_io.py",),
            "elasticsearch",
            ALLOWED_ELASTICSEARCH_VERSIONS,
            id="elasticsearch-integration-test",
        ),
        pytest.param(
            ("providers/elasticsearch/pyproject.toml", "uv.lock"),
            "elasticsearch",
            ALLOWED_ELASTICSEARCH_VERSIONS,
            id="elasticsearch-dependency-bump",
        ),
        pytest.param(
            ("providers/opensearch/src/airflow/providers/opensearch/log/os_task_handler.py",),
            "opensearch",
            ALLOWED_OPENSEARCH_VERSIONS,
            id="opensearch-source",
        ),
        pytest.param(
            ("providers/opensearch/pyproject.toml", "uv.lock"),
            "opensearch",
            ALLOWED_OPENSEARCH_VERSIONS,
            id="opensearch-dependency-bump",
        ),
    ],
)
def test_provider_change_runs_its_integration_once_per_server_version(changed_files, integration, versions):
    selective_checks = SelectiveChecks(
        files=changed_files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    assert [entry["id"] for entry in json.loads(selective_checks.testable_providers_integrations_matrix)] == [
        f"{integration}-{version}" for version in versions
    ]


def test_provider_change_runs_no_integration_on_a_release_branch():
    selective_checks = SelectiveChecks(
        files=("providers/elasticsearch/pyproject.toml", "uv.lock"),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="v3-4-test",
        platform=CI_AMD_PLATFORM,
    )
    assert selective_checks.testable_providers_integrations == []


def test_provider_plugin_change_runs_core_tests_listing_all_plugins():
    selective_checks = SelectiveChecks(
        files=(
            "providers/common/io/provider.yaml",
            "providers/common/io/src/airflow/providers/common/io/plugins/common_io.py",
        ),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert selective_checks._get_core_test_types_to_run() == ["API", "Always", "Other"]


def test_all_provider_plugins_are_defined_in_provider_plugin_files():
    """A plugin defined elsewhere would not trigger the core tests that list all the plugins."""
    patterns = CI_FILE_GROUP_MATCHES[FileGroupForCi.PROVIDER_PLUGIN_FILES]
    plugin_classes = [
        (provider_id, plugin["plugin-class"])
        for provider_id, metadata in get_provider_distributions_metadata().items()
        for plugin in metadata.get("plugins", [])
    ]
    assert plugin_classes
    misplaced = []
    for provider_id, plugin_class in plugin_classes:
        module_path = get_provider_root_path(provider_id).joinpath("src", *plugin_class.split(".")[:-1])
        source = module_path / "__init__.py" if module_path.is_dir() else module_path.with_suffix(".py")
        relative_source = source.relative_to(AIRFLOW_ROOT_PATH).as_posix()
        if not any(re.match(pattern, relative_source) for pattern in patterns):
            misplaced.append(f"{plugin_class} ({relative_source})")
    assert not misplaced, "Move these plugins to the `plugins` package of their provider"


def test_lock_file_with_dependency_bump_selects_no_individual_provider_tests():
    selective_checks = SelectiveChecks(
        files=("providers/elasticsearch/pyproject.toml", "uv.lock"),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert selective_checks.individual_providers_test_types_list_as_strings_in_json is None


def test_lock_file_keeps_provider_tests_selected_by_a_provider_source_change():
    provider_files = ("providers/amazon/src/airflow/providers/amazon/aws/hooks/s3.py",)
    without_lock, with_lock = (
        SelectiveChecks(
            files=files,
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.PULL_REQUEST,
            default_branch="main",
        )
        for files in (provider_files, (*provider_files, "uv.lock"))
    )
    assert with_lock.skip_providers_tests is False
    assert (
        with_lock.providers_test_types_list_as_strings_in_json
        == without_lock.providers_test_types_list_as_strings_in_json
    )


def test_opensearch_provider_integration_triggered_by_affected_provider():
    """Verify that changes to the OpenSearch provider trigger its integration test."""
    selective_checks = SelectiveChecks(
        files=("providers/opensearch/src/airflow/providers/opensearch/log/os_task_handler.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        platform=CI_AMD_PLATFORM,
    )
    result = selective_checks.testable_providers_integrations
    assert "opensearch" in result
    assert "cassandra" not in result


def test_individual_providers_excludes_platform_excluded_on_arm():
    """ibm.mq and ibm.db2 declare `excluded-platforms: [linux/arm64]`, so they must be
    absent from the ARM individual-providers matrix (used by the Low-dep ARM canary job)
    and present on AMD."""
    arm_checks = SelectiveChecks(
        files=("airflow-core/tests/test_example.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.SCHEDULE,
        github_context_dict={"ref_name": "main"},
        default_branch="main",
        pr_labels=("full tests needed",),
        platform=CI_ARM_PLATFORM,
    )
    arm_output = arm_checks.individual_providers_test_types_list_as_strings_in_json
    assert arm_output is not None
    assert "Providers[ibm.mq]" not in arm_output
    assert "Providers[ibm.db2]" not in arm_output

    amd_checks = SelectiveChecks(
        files=("airflow-core/tests/test_example.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.SCHEDULE,
        github_context_dict={"ref_name": "main"},
        default_branch="main",
        pr_labels=("full tests needed",),
        platform=CI_AMD_PLATFORM,
    )
    amd_output = amd_checks.individual_providers_test_types_list_as_strings_in_json
    assert amd_output is not None
    assert "Providers[ibm.mq]" in amd_output
    assert "Providers[ibm.db2]" in amd_output


def test_run_kubernetes_tests_forced_by_label():
    """`area:kubernetes-tests` forces the Kubernetes tests job without pulling in
    the full test matrix, unlike `full tests needed`."""
    checks = SelectiveChecks(
        files=("INTHEWILD.md",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
        pr_labels=("area:kubernetes-tests",),
    )
    assert checks.run_kubernetes_tests is True
    assert checks.full_tests_needed is False


def test_run_kubernetes_tests_forced_by_label_with_no_changed_files():
    """The label still forces the Kubernetes tests job even when no files changed."""
    checks = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
        pr_labels=("area:kubernetes-tests",),
    )
    assert checks.run_kubernetes_tests is True
    assert checks.full_tests_needed is False


@pytest.mark.parametrize("files", [("INTHEWILD.md",), ()], ids=["unrelated-file", "no-files"])
def test_prod_image_build_forced_by_e2e_tests_label(files):
    checks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
        pr_labels=("area:e2e-tests",),
    )
    assert checks.prod_image_build is True
    assert checks.full_tests_needed is False


def test_filter_platform_excluded_test_types_handles_all_shapes():
    """Direct unit check of the in-place filter for the three Providers[...] shapes."""
    checks = SelectiveChecks(
        files=(),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.SCHEDULE,
        github_context_dict={"ref_name": "main"},
        default_branch="main",
    )
    with patch.object(
        SelectiveChecks,
        "_platform_excluded_providers",
        new_callable=lambda: property(lambda self: {"ibm.mq"}),
    ):
        # Bare match drops entry.
        ts = {"Providers[ibm.mq]"}
        checks._filter_platform_excluded_test_types(ts)
        assert ts == set()

        # Combined positive form drops just the excluded id.
        ts = {"Providers[amazon,ibm.mq,google]"}
        checks._filter_platform_excluded_test_types(ts)
        assert ts == {"Providers[amazon,google]"}

        # Negative form gets the excluded id appended.
        ts = {"Providers[-amazon,celery,google,standard]"}
        checks._filter_platform_excluded_test_types(ts)
        assert ts == {"Providers[-amazon,celery,google,ibm.mq,standard]"}

        # Non-Providers entries are untouched.
        ts = {"Core", "Always"}
        checks._filter_platform_excluded_test_types(ts)
        assert ts == {"Core", "Always"}


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_no_changes(mock_run_command):
    """Test that provider dependency bump check passes when no pyproject.toml files are changed."""
    selective_checks = SelectiveChecks(
        files=("some_other_file.py",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.provider_dependency_bump
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_fails_on_provider_version_bump(mock_run_command):
    """Test that provider dependency bump check fails when provider version is bumped without label."""
    old_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.0.0",
]
"""
    new_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.1.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect

    with pytest.raises(SystemExit):
        SelectiveChecks(
            files=("providers/amazon/pyproject.toml",),
            commit_ref=NEUTRAL_COMMIT,
            pr_labels=(),
            github_event=GithubEvents.PULL_REQUEST,
            default_branch="main",
        ).provider_dependency_bump


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_works_on_provider_version_bump_when_pushed(mock_run_command):
    """Test that provider dependency bump check fails when provider version is bumped without label."""
    old_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.0.0",
]
"""
    new_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.1.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect
    assert not SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PUSH,
        default_branch="main",
    ).provider_dependency_bump


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_fails_on_a_fork_push(mock_run_command):
    """A push in a contributor's fork is checked like the pull request it stands for."""
    mock_run_command.side_effect = lambda *args, **kwargs: Mock(
        returncode=0,
        stdout=(
            '[project]\ndependencies = ["apache-airflow-providers-common-sql>=1.0.0"]\n'
            if "^:" in args[0][2]
            else '[project]\ndependencies = ["apache-airflow-providers-common-sql>=1.1.0"]\n'
        ),
    )

    with pytest.raises(SystemExit):
        SelectiveChecks(
            files=("providers/amazon/pyproject.toml",),
            commit_ref=NEUTRAL_COMMIT,
            pr_labels=(),
            github_event=GithubEvents.PUSH,
            default_branch="main",
            fork_push=True,
        ).provider_dependency_bump


@patch("airflow_breeze.utils.selective_checks.get_upstream_file", autospec=True)
@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_on_a_fork_push_compares_with_the_merge_base(
    mock_run_command, mock_upstream_file
):
    """
    After the contributor merges upstream main, the pushed commit's parent is their own old tip,
    so a release manager's bump from main would look like theirs.
    """
    bumped = '[project]\ndependencies = ["apache-airflow-providers-common-sql>=1.1.0"]\n'

    def mock_cmd(*args, **kwargs):
        if len(args[0]) > 1 and args[0][1] == "cat-file":
            return Mock(returncode=1)
        return Mock(
            returncode=0,
            stdout=(
                '[project]\ndependencies = ["apache-airflow-providers-common-sql>=1.0.0"]\n'
                if len(args[0]) > 2 and "^:" in args[0][2]
                else bumped
            ),
        )

    mock_run_command.side_effect = mock_cmd
    mock_upstream_file.return_value = bumped

    assert not SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PUSH,
        default_branch="main",
        fork_push=True,
        fork_merge_base="base-sha",
    ).provider_dependency_bump

    mock_upstream_file.assert_called_once_with(path="providers/amazon/pyproject.toml", ref="base-sha")


@patch("airflow_breeze.utils.selective_checks.get_upstream_file", autospec=True)
@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_on_a_fork_push_reads_from_local_git_when_merge_base_present(
    mock_run_command, mock_upstream_file
):
    bumped = '[project]\ndependencies = ["apache-airflow-providers-common-sql>=1.1.0"]\n'

    def mock_cmd(*args, **kwargs):
        if len(args[0]) > 1 and args[0][1] == "cat-file":
            return Mock(returncode=0)
        return Mock(returncode=0, stdout=bumped)

    mock_run_command.side_effect = mock_cmd

    assert not SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PUSH,
        default_branch="main",
        fork_push=True,
        fork_merge_base="base-sha",
    ).provider_dependency_bump

    mock_upstream_file.assert_not_called()


@patch("airflow_breeze.utils.selective_checks.get_upstream_file", autospec=True)
@patch("airflow_breeze.utils.selective_checks.run_command")
def test_pyproject_toml_changed_on_fork_push_with_local_git_fallback_does_not_call_api(
    mock_run_command, mock_upstream_file
):
    mock_upstream_file.side_effect = UpstreamFileError("API rate limit exceeded")
    old_content = '[project]\nname = "apache-airflow"\n'

    def mock_cmd(*args, **kwargs):
        if len(args[0]) > 1 and args[0][1] == "cat-file":
            return Mock(returncode=0)
        return Mock(returncode=0, stdout=old_content)

    mock_run_command.side_effect = mock_cmd

    checks = SelectiveChecks(
        files=("pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PUSH,
        default_branch="main",
        fork_push=True,
        fork_merge_base="local-mb-sha",
    )
    assert checks.pyproject_toml_changed
    mock_upstream_file.assert_not_called()


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_skipped_on_release_branch(mock_run_command):
    """Test that provider dependency bump check is a no-op on release branches (v3-X-test)."""
    old_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.0.0",
]
"""
    new_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.1.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect

    assert not SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="v3-2-test",
    ).provider_dependency_bump


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_passes_with_label(mock_run_command):
    """Test that provider dependency bump check passes when label is set."""
    old_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.0.0",
]
"""
    new_toml = """
[project]
dependencies = [
    "apache-airflow-providers-common-sql>=1.1.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect

    selective_checks = SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=("allow provider dependency bump",),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.provider_dependency_bump
    assert result is True


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_passes_on_non_provider_dependency_changes(mock_run_command):
    """Test that provider dependency bump check passes when non-provider dependencies change."""
    old_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "boto3>=1.37.0",
]
"""
    new_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "boto3>=1.38.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect

    selective_checks = SelectiveChecks(
        files=("providers/amazon/pyproject.toml",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.provider_dependency_bump
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_provider_dependency_bump_check_in_optional_dependencies(mock_run_command):
    """Test that provider dependency bump check works for optional-dependencies section."""
    old_toml = """
[project.optional-dependencies]
"cncf.kubernetes" = [
    "apache-airflow-providers-cncf-kubernetes>=7.0.0",
]
"""
    new_toml = """
[project.optional-dependencies]
"cncf.kubernetes" = [
    "apache-airflow-providers-cncf-kubernetes>=7.2.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        if "^:" in args[0][2]:
            result.stdout = old_toml
        else:
            result.stdout = new_toml
        return result

    mock_run_command.side_effect = side_effect

    with pytest.raises(SystemExit):
        _ = SelectiveChecks(
            files=("providers/amazon/pyproject.toml",),
            commit_ref=NEUTRAL_COMMIT,
            pr_labels=(),
            github_event=GithubEvents.PULL_REQUEST,
            default_branch="main",
        ).provider_dependency_bump


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_with_next_version_passes(mock_run_command):
    """Test that check passes when common.compat changes and other provider has '# use next version'."""
    provider_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "apache-airflow-providers-common-compat>=1.8.0",  # use next version
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        result.stdout = provider_toml
        return result

    mock_run_command.side_effect = side_effect

    selective_checks = SelectiveChecks(
        files=(
            "providers/common/compat/src/airflow/providers/common/compat/file.py",
            "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
        ),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.common_compat_changed_without_next_version
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_without_next_version_fails(mock_run_command):
    """Test that check fails when common.compat changes and other provider doesn't have '# use next version'."""
    provider_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "apache-airflow-providers-common-compat>=1.8.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        result.stdout = provider_toml
        return result

    mock_run_command.side_effect = side_effect

    with pytest.raises(SystemExit):
        _ = SelectiveChecks(
            files=(
                "providers/common/compat/src/airflow/providers/common/compat/file.py",
                "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
            ),
            commit_ref=NEUTRAL_COMMIT,
            pr_labels=(),
            github_event=GithubEvents.PULL_REQUEST,
            default_branch="main",
        ).common_compat_changed_without_next_version


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_without_next_version_fails_on_a_fork_push(mock_run_command):
    mock_run_command.side_effect = lambda *args, **kwargs: Mock(
        returncode=0,
        stdout='[project]\ndependencies = ["apache-airflow-providers-common-compat>=1.8.0"]\n',
    )

    with pytest.raises(SystemExit):
        _ = SelectiveChecks(
            files=(
                "providers/common/compat/src/airflow/providers/common/compat/file.py",
                "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
            ),
            commit_ref=NEUTRAL_COMMIT,
            pr_labels=(),
            github_event=GithubEvents.PUSH,
            default_branch="main",
            fork_push=True,
        ).common_compat_changed_without_next_version


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_only_changed_passes(mock_run_command):
    """Test that check passes when only common.compat provider changes."""
    selective_checks = SelectiveChecks(
        files=("providers/common/compat/src/airflow/providers/common/compat/file.py",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.common_compat_changed_without_next_version
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_not_changed_passes(mock_run_command):
    """Test that check passes when common.compat provider doesn't change."""
    selective_checks = SelectiveChecks(
        files=("providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.common_compat_changed_without_next_version
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_with_provider_without_dependency_passes(mock_run_command):
    """Test that check passes when other provider doesn't depend on common-compat."""
    provider_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "some-other-package>=1.0.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        result.stdout = provider_toml
        return result

    mock_run_command.side_effect = side_effect

    selective_checks = SelectiveChecks(
        files=(
            "providers/common/compat/src/airflow/providers/common/compat/file.py",
            "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
        ),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    result = selective_checks.common_compat_changed_without_next_version
    assert result is False


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_without_next_version_skipped_on_release_branch(mock_run_command):
    """Test that common.compat next-version check is a no-op on release branches (v3-X-test)."""
    provider_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "apache-airflow-providers-common-compat>=1.8.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        result.stdout = provider_toml
        return result

    mock_run_command.side_effect = side_effect

    assert not SelectiveChecks(
        files=(
            "providers/common/compat/src/airflow/providers/common/compat/file.py",
            "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
        ),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="v3-2-test",
    ).common_compat_changed_without_next_version


@patch("airflow_breeze.utils.selective_checks.run_command")
def test_common_compat_changed_without_next_version_bypassed_with_label(mock_run_command):
    """Test that check can be bypassed with 'skip common compat check' label."""
    provider_toml = """
[project]
dependencies = [
    "apache-airflow>=2.11.0",
    "apache-airflow-providers-common-compat>=1.8.0",
]
"""

    def side_effect(*args, **kwargs):
        result = Mock()
        result.returncode = 0
        result.stdout = provider_toml
        return result

    mock_run_command.side_effect = side_effect

    selective_checks = SelectiveChecks(
        files=(
            "providers/common/compat/src/airflow/providers/common/compat/file.py",
            "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
        ),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=("skip common compat check",),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    # Should pass with the skip label
    result = selective_checks.common_compat_changed_without_next_version
    assert result is True


@pytest.mark.parametrize(
    ("files", "pr_labels", "expected_outputs"),
    [
        pytest.param(
            ("chart/tests/helm_tests/random_helm_test.py",),
            (),
            {
                "helm-test-kubernetes-versions": DEFAULT_HELM_K8S_VERSIONS_JSON,
            },
            id="Default K8s version when no all-versions label",
        ),
        pytest.param(
            ("chart/tests/helm_tests/random_helm_test.py",),
            ("all versions",),
            {
                "helm-test-kubernetes-versions": ALL_HELM_K8S_VERSIONS_JSON,
            },
            id="First and last K8s versions when all-versions label is set",
        ),
        pytest.param(
            ("INTHEWILD.md",),
            ("full tests needed", "all versions"),
            {
                "helm-test-kubernetes-versions": ALL_HELM_K8S_VERSIONS_JSON,
                "all-versions": "true",
            },
            id="First and last K8s versions when full tests needed with all versions",
        ),
        pytest.param(
            ("INTHEWILD.md",),
            ("full tests needed",),
            {
                "helm-test-kubernetes-versions": DEFAULT_HELM_K8S_VERSIONS_JSON,
                "all-versions": "false",
            },
            id="Default K8s version when full tests needed but no all-versions label",
        ),
    ],
)
def test_helm_test_kubernetes_versions(
    files: tuple[str, ...], pr_labels: tuple[str, ...], expected_outputs: dict[str, str]
):
    stderr = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
        default_branch="main",
    )
    assert_outputs_are_printed(expected_outputs, str(stderr))


@pytest.mark.parametrize(
    ("source", "importer_package", "expected"),
    [
        pytest.param(
            "from tests_common.test_utils.mock_context import mock_context\n", None, True, id="from-module"
        ),
        pytest.param("from tests_common.test_utils import mock_context\n", None, True, id="from-package"),
        pytest.param(
            "from tests_common.test_utils import (\n    db,\n    mock_context,\n)\n",
            None,
            True,
            id="multiline-from",
        ),
        pytest.param("import tests_common.test_utils.mock_context as mc\n", None, True, id="import"),
        pytest.param(
            'pytest_plugins = ["tests_common.test_utils.mock_context"]\n', None, True, id="dotted-string"
        ),
        pytest.param("mock_context = {}\n", None, False, id="same-name-variable"),
        pytest.param(
            "from tests_common.test_utils.mock_context_extra import x\n", None, False, id="longer-module"
        ),
        pytest.param(
            "# mock_context\nfrom tests_common.test_utils import db\n", None, False, id="other-package-member"
        ),
        pytest.param(
            "from ..mock_context import mock_context\n",
            "tests_common.test_utils.operators",
            True,
            id="relative-from-parent",
        ),
        pytest.param("from . import mock_context\n", "tests_common.test_utils", True, id="relative-package"),
        pytest.param("from .mock_context import mock_context\n", None, False, id="relative-without-package"),
        pytest.param(
            "from .mock_context import mock_context\n",
            "tests_common.other",
            False,
            id="relative-other-package",
        ),
    ],
)
def test_imports_module(source: str, importer_package: str | None, expected: bool):
    assert _imports_module(source, "tests_common.test_utils.mock_context", importer_package) is expected


@pytest.mark.parametrize(
    ("grep_results", "expected"),
    [
        pytest.param(
            [(0, "airflow-core/tests/unit/utils/test_db.py\n")],
            frozenset({"airflow-core/tests/unit/utils/test_db.py"}),
            id="importer",
        ),
        pytest.param(
            [(0, "dev/airflow_perf/x.py\nairflow-core/tests/unit/utils/test_db.py\n")],
            frozenset({"airflow-core/tests/unit/utils/test_db.py"}),
            id="skips-dev-importer",
        ),
        pytest.param(
            [
                (0, "devel-common/src/tests_common/test_utils/other_helper.py\n"),
                (0, "providers/fab/tests/unit/fab/test_x.py\n"),
            ],
            frozenset({"providers/fab/tests/unit/fab/test_x.py"}),
            id="transitive-importer",
        ),
        pytest.param([(1, "")], frozenset(), id="no-importers"),
        pytest.param([(128, "")], None, id="search-failed"),
        pytest.param(
            [(0, "devel-common/src/tests_common/test_utils/__init__.py\n")],
            None,
            id="imported-by-package-init",
        ),
        pytest.param(
            [(0, "devel-common/src/tests_common/pytest_plugin.py\n")], None, id="imported-by-pytest-plugin"
        ),
        pytest.param([(0, "clients/python/test_python_client.py\n")], None, id="importer-outside-test-trees"),
        pytest.param(
            [(0, "airflow-core/tests/integration/otel/test_otel.py\n")],
            None,
            id="importer-in-core-integration-tests",
        ),
    ],
)
@patch("airflow_breeze.utils.selective_checks._imports_module", autospec=True, return_value=True)
@patch("airflow_breeze.utils.selective_checks.run_command", autospec=True)
def test_find_test_helper_importers(
    mock_run_command, mock_imports_module, grep_results, expected, tmp_path, monkeypatch
):
    helper = "devel-common/src/tests_common/test_utils/mock_context.py"
    for name in [helper, *(line for _, output in grep_results for line in output.splitlines())]:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).touch()
    monkeypatch.setattr("airflow_breeze.utils.selective_checks.AIRFLOW_ROOT_PATH", tmp_path)
    mock_run_command.side_effect = [
        subprocess.CompletedProcess(args=[], returncode=returncode, stdout=output)
        for returncode, output in grep_results
    ]
    assert _find_test_helper_importers(helper) == expected
    assert mock_run_command.call_args.kwargs["dry_run_override"] is False


@patch("airflow_breeze.utils.selective_checks.run_command", autospec=True)
def test_find_test_helper_importers_missing_helper(mock_run_command, tmp_path, monkeypatch):
    monkeypatch.setattr("airflow_breeze.utils.selective_checks.AIRFLOW_ROOT_PATH", tmp_path)
    assert _find_test_helper_importers("devel-common/src/tests_common/test_utils/removed.py") is None
    mock_run_command.assert_not_called()


@pytest.mark.parametrize(
    ("files", "importers"),
    [
        pytest.param(
            (
                "providers/common/compat/src/airflow/providers/common/compat/check.py",
                "devel-common/src/tests_common/test_utils/permissions.py",
            ),
            frozenset({"providers/fab/tests/unit/fab/auth_manager/test_security.py"}),
            id="importer-in-other-provider",
        ),
        pytest.param(
            (
                "providers/ftp/src/airflow/providers/ftp/hooks/ftp.py",
                "devel-common/src/tests_common/test_utils/permissions.py",
            ),
            frozenset({"providers/common/compat/tests/unit/common/compat/test_check.py"}),
            id="importer-in-common-compat",
        ),
    ],
)
@patch("airflow_breeze.utils.selective_checks._find_test_helper_importers", autospec=True)
@patch("airflow_breeze.utils.selective_checks.run_command", autospec=True)
def test_common_compat_check_ignores_test_helper_importers(
    mock_run_command, mock_find_test_helper_importers, files, importers
):
    mock_find_test_helper_importers.return_value = importers
    mock_run_command.return_value = subprocess.CompletedProcess(
        args=[], returncode=0, stdout='"apache-airflow-providers-common-compat>=1.8.0",\n'
    )
    selective_checks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert selective_checks.common_compat_changed_without_next_version is False


@patch("airflow_breeze.utils.selective_checks.get_provider_dependencies", autospec=True)
@patch("airflow_breeze.utils.selective_checks._find_test_helper_importers", autospec=True)
@patch("airflow_breeze.utils.selective_checks.run_command", autospec=True)
def test_suspended_provider_check_ignores_test_helper_importers(
    mock_run_command, mock_find_test_helper_importers, mock_get_provider_dependencies
):
    mock_get_provider_dependencies.return_value = {
        provider: deps for provider, deps in get_provider_dependencies().items() if provider != "fab"
    }
    mock_find_test_helper_importers.return_value = frozenset(
        {"providers/fab/tests/unit/fab/auth_manager/test_security.py"}
    )
    mock_run_command.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout="")
    selective_checks = SelectiveChecks(
        files=("devel-common/src/tests_common/test_utils/permissions.py",),
        commit_ref=NEUTRAL_COMMIT,
        pr_labels=(),
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )
    assert selective_checks.selected_providers_list_as_string is None


@pytest.mark.parametrize(
    ("providers_to_test", "changed_providers", "suspended", "expected"),
    [
        pytest.param(
            ["common.compat", "edge3"],
            {"edge3"},
            set(),
            ["cncf.kubernetes", "common.compat", "edge3"],
            id="changed provider runs after the leaking one in the shared canary process",
        ),
        pytest.param(
            ["apache.beam", "common.compat"],
            {"apache.beam"},
            set(),
            ["apache.beam", "common.compat"],
            id="only a dependent runs after the leaking one",
        ),
        pytest.param(
            ["apache.beam"],
            {"apache.beam"},
            set(),
            ["apache.beam"],
            id="changed provider runs before the leaking one",
        ),
        pytest.param(
            ["cncf.kubernetes", "edge3"],
            {"edge3"},
            set(),
            ["cncf.kubernetes", "edge3"],
            id="leaking provider already selected",
        ),
        pytest.param(
            ["amazon", "common.compat"],
            {"amazon"},
            set(),
            ["amazon", "common.compat"],
            id="long running providers run in their own process",
        ),
        pytest.param(
            ["amazon", "edge3"],
            {"amazon", "edge3"},
            set(),
            ["amazon", "cncf.kubernetes", "edge3"],
            id="only shared-process providers decide",
        ),
        pytest.param(
            ["edge3"],
            {"edge3"},
            {"cncf.kubernetes"},
            ["edge3"],
            id="suspended leaking provider is not added",
        ),
    ],
)
def test_add_providers_sharing_test_process_state(providers_to_test, changed_providers, suspended, expected):
    assert (
        SelectiveChecks._add_providers_sharing_test_process_state(
            providers_to_test, changed_providers=changed_providers, suspended=suspended
        )
        == expected
    )


@pytest.mark.parametrize(
    ("test_types", "expected"),
    [
        pytest.param(
            ["Providers[cncf.kubernetes,common.compat,edge3]"], "common.compat,edge3", id="stripped"
        ),
        pytest.param(["Providers[cncf.kubernetes]"], "cncf.kubernetes", id="only the leaking provider"),
        pytest.param(["Providers[-amazon,google]"], "-amazon,google", id="excluded"),
        pytest.param(["Providers[amazon]", "Providers[cncf.kubernetes,edge3]"], "amazon...edge3", id="range"),
    ],
)
def test_get_test_type_description_names_selected_providers(test_types, expected):
    assert _get_test_type_description(test_types) == expected


def test_providers_with_test_side_effects_are_shared_process_providers():
    for provider in PROVIDERS_WITH_PROCESS_GLOBAL_TEST_SIDE_EFFECTS:
        assert provider in get_available_distributions()
        assert provider not in LONG_RUNNING_TEST_PROVIDERS


RUNS_ON_AMD = '["runs-on=42/env=flex/family=m8a+m8i+m7a+m7i+m6i/image=ubuntu22-full-x64/volume=150gb/spot=co/cpu={0}/ram={1}"]'
RUNS_ON_ARM = '["runs-on=42/env=flex/family=m8g+m7g+m6g/image=ubuntu22-full-arm64/volume=150gb/spot=co/cpu={0}/ram={1}"]'
RUNS_ON_AMD_IN_MEMORY = (
    '["runs-on=42/env=flex/family=m8a+m8i+m7a+m7i+m6i+r8i'
    "/image=ubuntu22-full-x64/volume=150gb/spot=co"
    '/cpu={0}/ram={1}/extras=tmpfs"]'
)
RUNS_ON_ARM_IN_MEMORY = (
    '["runs-on=42/env=flex/family=m8g+m7g+m6g+r8g+r7g+r6g/image=ubuntu22-full-arm64/volume=150gb/spot=co'
    '/cpu={0}/ram={1}/extras=tmpfs"]'
)


HEAD_SHA = "a" * 40


@pytest.fixture(autouse=True)
def _no_runner_variables(monkeypatch):
    monkeypatch.delenv("USE_PUBLIC_RUNNERS", raising=False)
    monkeypatch.delenv("RUNS_ON_RELEASE_ENABLED", raising=False)
    monkeypatch.delenv("USE_IN_MEMORY_DOCKER", raising=False)


def _pull_request_context(
    head_repo: str | None,
    author_type: str = "User",
    author_login: str = "someone",
    head_ref: str = "feature",
) -> dict[str, Any]:
    head = {"repo": {"full_name": head_repo} if head_repo else None, "sha": HEAD_SHA, "ref": head_ref}
    return {
        "run_id": 42,
        "event": {
            "pull_request": {
                "number": 7,
                "head": head,
                "user": {"type": author_type, "login": author_login},
            }
        },
    }


@pytest.mark.parametrize(
    ("event", "context", "labels", "priority"),
    [
        (
            GithubEvents.PULL_REQUEST,
            _pull_request_context("apache/airflow"),
            ("priority:release",),
            "release",
        ),
        (GithubEvents.PULL_REQUEST, _pull_request_context("apache/airflow"), ("priority:high",), "normal"),
        (
            GithubEvents.PULL_REQUEST,
            _pull_request_context("other/airflow"),
            ("priority:release", "use self-hosted runners"),
            "normal",
        ),
        (GithubEvents.PUSH, {"ref_type": "branch", "ref_name": "v3-2-test"}, (), "release"),
        (
            GithubEvents.WORKFLOW_DISPATCH,
            {"ref_type": "branch", "ref_name": "providers-amazon/v1-2"},
            (),
            "release",
        ),
        (
            GithubEvents.WORKFLOW_DISPATCH,
            {"workflow_ref": "apache/airflow/.github/workflows/release-constraints.yml@refs/heads/main"},
            (),
            "release",
        ),
        (GithubEvents.PUSH, {"ref_type": "branch", "ref_name": "feature-test"}, (), "normal"),
        (GithubEvents.PUSH, {"ref_type": "tag", "ref_name": "v3-2-test"}, (), "normal"),
        (GithubEvents.SCHEDULE, {"ref_type": "branch", "ref_name": "main"}, (), "normal"),
        (
            GithubEvents.WORKFLOW_RUN,
            {
                "event": {
                    "workflow_run": {
                        "event": "push",
                        "head_repository": {"full_name": "apache/airflow"},
                        "head_branch": "chart/v1-2x-test",
                    }
                }
            },
            (),
            "release",
        ),
    ],
)
@patch.object(SelectiveChecks, "_is_self_hosted_label_approved", autospec=True, return_value=True)
def test_runner_priority(_approved, monkeypatch, event, context, labels, priority):
    monkeypatch.setenv("RUNS_ON_RELEASE_ENABLED", "true")
    checks = SelectiveChecks(
        github_event=event,
        github_repository="apache/airflow",
        github_context_dict={"run_id": 42, **context},
        pr_labels=labels,
        platform=CI_AMD_PLATFORM,
    )
    assert checks._runner_priority.value == priority
    for actual, normal in [
        (checks.runner_type, RUNS_ON_AMD),
        (checks.in_memory_runner_type, RUNS_ON_AMD_IN_MEMORY),
    ]:
        expected = (
            normal.replace("env=flex", "env=release").replace("spot=co", "spot=false")
            if priority == "release"
            else normal
        )
        assert actual == expected


@pytest.mark.parametrize(("enabled", "environment"), [(None, "flex"), ("false", "flex"), ("true", "release")])
def test_release_runner_rollout(monkeypatch, enabled, environment):
    if enabled is not None:
        monkeypatch.setenv("RUNS_ON_RELEASE_ENABLED", enabled)
    checks = SelectiveChecks(
        github_event=GithubEvents.WORKFLOW_DISPATCH,
        github_repository="apache/airflow",
        github_context_dict={"run_id": 42, "ref_type": "branch", "ref_name": "airflow-ctl/v3-2-test"},
        platform=CI_ARM_PLATFORM,
    )
    for actual, normal in [
        (checks.runner_type, RUNS_ON_ARM),
        (checks.in_memory_runner_type, RUNS_ON_ARM_IN_MEMORY),
    ]:
        assert actual == normal.replace("env=flex", f"env={environment}").replace("spot=co", "spot=false")


def _workflow_run_context(event: str, head_repository: str) -> dict[str, Any]:
    return {
        "run_id": 42,
        "event": {"workflow_run": {"event": event, "head_repository": {"full_name": head_repository}}},
    }


@pytest.mark.parametrize(
    ("github_event", "github_repository", "github_context_dict", "pr_labels", "platform", "expected"),
    [
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="canary push uses RunsOn",
        ),
        pytest.param(
            GithubEvents.SCHEDULE,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_ARM_PLATFORM,
            RUNS_ON_ARM,
            id="scheduled ARM canary uses ARM RunsOn",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_DISPATCH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="workflow_dispatch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow", author_type="Bot"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="bot PR from an apache/airflow branch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context(
                "apache/airflow", "Bot", "github-actions[bot]", "backport-d340be0-v3-4-test"
            ),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="automatic backport PR from an apache/airflow branch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context(
                "someone/airflow", "Bot", "github-actions[bot]", "backport-d340be0-v3-4-test"
            ),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="backport-named bot PR from a fork uses public runners",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow", "Bot", "github-actions[bot]", "ci-upgrade-v3-4-test"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="github-actions bot ci-upgrade PR from an apache/airflow branch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow", "Bot", "dependabot[bot]", "dependabot/uv/foo"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="Dependabot PR from an apache/airflow branch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            {
                "run_id": 42,
                "event": {
                    "pull_request": {
                        "head": {"ref": "dependabot/uv/foo", "repo": {"full_name": "apache/airflow"}},
                        "user": {"type": "User"},
                    }
                },
            },
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="user PR from a Dependabot branch of apache/airflow uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow", author_type="Bot"),
            ("use self-hosted runners", "non committer build"),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="committer's self-hosted label wins over bot author and non committer build",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {},
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="push without a run id stays on public runners",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            ("use self-hosted runners", "use public runners"),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="public runners label wins over the self-hosted label",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "someone/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="push in a fork repository stays on public runners",
        ),
        pytest.param(
            GithubEvents.SCHEDULE,
            "someone/airflow",
            {"run_id": 42},
            (),
            CI_ARM_PLATFORM,
            '["ubuntu-22.04-arm"]',
            id="schedule in a fork repository stays on public ARM runners",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="PR from an apache/airflow branch uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="PR from a fork uses public runners",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context(None),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="PR from a deleted fork uses public runners",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            ("use self-hosted runners",),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="PR from a fork with the self-hosted label uses RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            ("canary", "full tests needed"),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="canary label does not route a fork PR to RunsOn",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow"),
            ("use public runners",),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="public runners label opts an apache/airflow PR out",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow"),
            ("non committer build",),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="non committer build label treats an apache/airflow PR as a fork PR",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST_TARGET,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="pull_request_target uses public runners",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_RUN,
            "apache/airflow",
            _workflow_run_context("workflow_dispatch", "apache/airflow"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="workflow_run after a dispatch in apache/airflow uses RunsOn",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_RUN,
            "apache/airflow",
            _workflow_run_context("push", "apache/airflow"),
            (),
            CI_AMD_PLATFORM,
            RUNS_ON_AMD,
            id="workflow_run after a push in apache/airflow uses RunsOn",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_RUN,
            "apache/airflow",
            _workflow_run_context("pull_request", "apache/airflow"),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="workflow_run after a pull request uses public runners",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_RUN,
            "apache/airflow",
            _workflow_run_context("workflow_dispatch", "someone/airflow"),
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="workflow_run after a run from another repository uses public runners",
        ),
        pytest.param(
            GithubEvents.WORKFLOW_RUN,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            '["ubuntu-22.04"]',
            id="workflow_run without the triggering run uses public runners",
        ),
    ],
)
@patch.object(SelectiveChecks, "_is_self_hosted_label_approved", autospec=True, return_value=True)
def test_runner_type(
    _mock_is_self_hosted_label_approved,
    github_event: GithubEvents,
    github_repository: str,
    github_context_dict: dict[str, Any],
    pr_labels: tuple[str, ...],
    platform: str,
    expected: str,
):
    selective_checks = SelectiveChecks(
        github_event=github_event,
        github_repository=github_repository,
        github_context_dict=github_context_dict,
        pr_labels=pr_labels,
        platform=platform,
    )
    assert selective_checks.runner_type == expected


@pytest.mark.parametrize(
    ("github_event", "github_repository", "github_context_dict", "pr_labels", "platform", "env", "expected"),
    [
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            {},
            RUNS_ON_AMD_IN_MEMORY,
            id="RunsOn run gets docker in RAM",
        ),
        pytest.param(
            GithubEvents.SCHEDULE,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_ARM_PLATFORM,
            {},
            RUNS_ON_ARM_IN_MEMORY,
            id="ARM RunsOn run gets docker in RAM",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            {"USE_IN_MEMORY_DOCKER": "true"},
            RUNS_ON_AMD_IN_MEMORY,
            id="true keeps docker in RAM",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            {"USE_IN_MEMORY_DOCKER": "False"},
            RUNS_ON_AMD,
            id="false keeps docker on disk",
        ),
        pytest.param(
            GithubEvents.SCHEDULE,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_ARM_PLATFORM,
            {"USE_IN_MEMORY_DOCKER": "false"},
            RUNS_ON_ARM,
            id="false keeps docker on disk on ARM",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("someone/airflow"),
            (),
            CI_AMD_PLATFORM,
            {},
            '["ubuntu-22.04"]',
            id="fork PR stays on public runners",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {"run_id": 42},
            (),
            CI_AMD_PLATFORM,
            {"USE_PUBLIC_RUNNERS": "true"},
            '["ubuntu-22.04"]',
            id="public runners variable wins",
        ),
        pytest.param(
            GithubEvents.PULL_REQUEST,
            "apache/airflow",
            _pull_request_context("apache/airflow"),
            ("use public runners",),
            CI_AMD_PLATFORM,
            {},
            '["ubuntu-22.04"]',
            id="public runners label wins",
        ),
        pytest.param(
            GithubEvents.PUSH,
            "apache/airflow",
            {},
            (),
            CI_AMD_PLATFORM,
            {},
            '["ubuntu-22.04"]',
            id="no run id stays on public runners",
        ),
        pytest.param(
            GithubEvents.SCHEDULE,
            "someone/airflow",
            {"run_id": 42},
            (),
            CI_ARM_PLATFORM,
            {},
            '["ubuntu-22.04-arm"]',
            id="fork repository stays on public ARM runners",
        ),
    ],
)
def test_in_memory_runner_type(
    monkeypatch,
    github_event: GithubEvents,
    github_repository: str,
    github_context_dict: dict[str, Any],
    pr_labels: tuple[str, ...],
    platform: str,
    env: dict[str, str],
    expected: str,
):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    selective_checks = SelectiveChecks(
        github_event=github_event,
        github_repository=github_repository,
        github_context_dict=github_context_dict,
        pr_labels=pr_labels,
        platform=platform,
    )
    assert selective_checks.in_memory_runner_type == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("true", '["ubuntu-22.04"]', id="true moves a push to public runners"),
        pytest.param("True", '["ubuntu-22.04"]', id="case does not matter"),
        pytest.param("false", RUNS_ON_AMD, id="false keeps RunsOn"),
        pytest.param("", RUNS_ON_AMD, id="an unset variable keeps RunsOn"),
    ],
)
def test_use_public_runners_variable(monkeypatch, value: str, expected: str):
    monkeypatch.setenv("USE_PUBLIC_RUNNERS", value)
    selective_checks = SelectiveChecks(
        github_event=GithubEvents.PUSH, github_repository="apache/airflow", github_context_dict={"run_id": 42}
    )
    assert selective_checks.runner_type == expected


@patch.object(SelectiveChecks, "_is_self_hosted_label_approved", autospec=True, return_value=True)
def test_use_public_runners_variable_beats_the_self_hosted_label(
    _mock_is_self_hosted_label_approved, monkeypatch
):
    monkeypatch.setenv("USE_PUBLIC_RUNNERS", "true")
    selective_checks = SelectiveChecks(
        github_event=GithubEvents.PULL_REQUEST,
        github_repository="apache/airflow",
        github_context_dict=_pull_request_context("apache/airflow"),
        pr_labels=("use self-hosted runners",),
    )
    assert selective_checks.runner_type == '["ubuntu-22.04"]'


def _review(login: str, state: str, commit_id: str = HEAD_SHA) -> dict[str, Any]:
    return {"user": {"login": login}, "state": state, "commit_id": commit_id}


@pytest.mark.parametrize(
    ("pages", "expected"),
    [
        pytest.param([[_review(COMMITTERS[0], "APPROVED")]], True, id="approved by a committer"),
        pytest.param(
            [[_review(COMMITTERS[0].swapcase(), "APPROVED")]],
            True,
            id="approved by a committer whose login differs in case",
        ),
        pytest.param([[_review("a-triager", "APPROVED")]], False, id="approved by a non-committer"),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED", commit_id="b" * 40)]],
            False,
            id="approved an earlier commit only",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED"), _review(COMMITTERS[0], "CHANGES_REQUESTED")]],
            False,
            id="changes requested after approving",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "CHANGES_REQUESTED"), _review(COMMITTERS[0], "APPROVED")]],
            True,
            id="approved after requesting changes",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED"), _review(COMMITTERS[0], "DISMISSED")]],
            False,
            id="approval dismissed",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED"), _review(COMMITTERS[0], "COMMENTED")]],
            True,
            id="a later comment keeps the approval",
        ),
        pytest.param(
            [[_review("a-triager", "APPROVED")], [_review(COMMITTERS[0], "APPROVED")]],
            True,
            id="approved on a later page",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED"), _review(COMMITTERS[1], "CHANGES_REQUESTED")]],
            False,
            id="another committer's request for changes vetoes an approval",
        ),
        pytest.param(
            [[_review(COMMITTERS[0], "APPROVED"), _review("a-triager", "CHANGES_REQUESTED")]],
            True,
            id="a non-committer's request for changes does not veto",
        ),
        pytest.param(
            [
                [
                    _review(COMMITTERS[1], "CHANGES_REQUESTED", commit_id="b" * 40),
                    _review(COMMITTERS[0], "APPROVED"),
                ]
            ],
            False,
            id="a committer's request for changes on an earlier commit still vetoes",
        ),
        pytest.param(
            [
                [
                    _review(COMMITTERS[1], "CHANGES_REQUESTED", commit_id="b" * 40),
                    _review(COMMITTERS[1], "APPROVED", commit_id="b" * 40),
                    _review(COMMITTERS[0], "APPROVED"),
                ]
            ],
            True,
            id="a request for changes withdrawn by its committer's later approval does not veto",
        ),
        pytest.param([[]], False, id="no review"),
        pytest.param([{"message": "Not Found"}], False, id="error object instead of reviews"),
    ],
)
@patch("requests.get", autospec=True)
def test_is_self_hosted_label_approved(mock_get, pages: list[list[dict[str, Any]]], expected: bool):
    pull_request = Mock(spec=requests.Response)
    pull_request.json.return_value = {"labels": [{"name": "use self-hosted runners"}]}
    responses = [pull_request]
    for index, page in enumerate(pages):
        response = Mock(spec=requests.Response)
        response.json.return_value = page
        response.links = {"next": {"url": f"page-{index + 1}"}} if index + 1 < len(pages) else {}
        responses.append(response)
    mock_get.side_effect = responses
    selective_checks = SelectiveChecks(
        github_context_dict=_pull_request_context("someone/airflow"),
        pr_labels=("use self-hosted runners",),
    )
    assert selective_checks._is_self_hosted_label_approved() is expected
    assert [call.args[0] for call in mock_get.call_args_list[:2]] == [
        "https://api.github.com/repos/apache/airflow/pulls/7",
        "https://api.github.com/repos/apache/airflow/pulls/7/reviews?per_page=100",
    ]


@pytest.mark.parametrize(
    "pull_request_body",
    [
        pytest.param({"labels": [{"name": "full tests needed"}]}, id="label removed since the event"),
        pytest.param({"message": "Not Found"}, id="error object instead of the PR"),
    ],
)
@patch("requests.get", autospec=True)
def test_is_self_hosted_label_approved_needs_the_current_label(mock_get, pull_request_body: dict[str, Any]):
    # A re-run reuses the labels of its original event, so the label is still in pr_labels.
    response = Mock(spec=requests.Response)
    response.json.return_value = pull_request_body
    mock_get.return_value = response
    selective_checks = SelectiveChecks(
        github_context_dict=_pull_request_context("someone/airflow"),
        pr_labels=("use self-hosted runners",),
    )
    assert selective_checks._is_self_hosted_label_approved() is False
    mock_get.assert_called_once()


@patch("requests.get", autospec=True)
def test_is_self_hosted_label_approved_without_head_sha(mock_get):
    # A review whose commit_id is missing must not match a missing head sha.
    response = Mock(spec=requests.Response)
    response.json.return_value = [{"user": {"login": COMMITTERS[0]}, "state": "APPROVED"}]
    response.links = {}
    mock_get.return_value = response
    context = _pull_request_context("someone/airflow")
    del context["event"]["pull_request"]["head"]["sha"]
    selective_checks = SelectiveChecks(github_context_dict=context, pr_labels=("use self-hosted runners",))
    assert selective_checks._is_self_hosted_label_approved() is False
    mock_get.assert_not_called()


@pytest.mark.parametrize(
    ("head_repo", "expected"),
    [
        pytest.param("someone/airflow", '["ubuntu-22.04"]', id="fork PR falls back to public runners"),
        pytest.param("apache/airflow", RUNS_ON_AMD, id="apache/airflow PR stays on RunsOn"),
    ],
)
@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(requests.ConnectionError("down"), id="connection error"),
        pytest.param(requests.HTTPError("403"), id="non-2xx response"),
    ],
)
@patch("requests.get", autospec=True)
def test_self_hosted_label_ignored_when_reviews_cannot_be_read(
    mock_get, failure: Exception, head_repo: str, expected: str
):
    mock_get.side_effect = failure
    selective_checks = SelectiveChecks(
        github_event=GithubEvents.PULL_REQUEST,
        github_context_dict=_pull_request_context(head_repo),
        pr_labels=("use self-hosted runners",),
    )
    assert selective_checks.runner_type == expected


# The outputs that stay as computed on the branch of a single component: they are general checks rather
# than another component's tests. Any other new `run_*` output must be scoped, so that it does not run there.
GENERAL_CHECKS = {
    "run_breeze_integration_tests",
    "run_javascript_scans",
    "run_python_scans",
    "run_scripts_tests",
    "run_system_tests",  # follows run_unit_tests
    "run_image_build_time_check",  # follows ci_image_build
    "run_docs_publish",  # follows docs_build
}


def test_every_test_output_is_scoped_to_component_branches():
    names = [
        name for name in dir(SelectiveChecks) if name.startswith("run_") or name.endswith("_image_build")
    ]
    unscoped = [
        name
        for name in names
        if name not in GENERAL_CHECKS
        and not getattr(getattr(SelectiveChecks, name).func, "scoped_to_component_branch", False)
    ]
    assert unscoped == []
    for outputs in COMPONENT_BRANCH_OUTPUTS.values():
        assert set(outputs) <= set(names)


def _component_branch_checks(context: dict, files: tuple[str, ...]) -> SelectiveChecks:
    # Component branches are cut from main, whatever the default branch of the checkout running the test.
    return SelectiveChecks(
        files=files,
        default_branch="main",
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST if "base_ref" in context else GithubEvents.PUSH,
        github_context_dict=context,
    )


@pytest.mark.parametrize(
    ("context", "expected_on", "expected_docs"),
    [
        pytest.param(
            {"base_ref": "chart/v1-2x-test"},
            {"run_helm_tests", "run_kubernetes_tests", "ci_image_build", "prod_image_build"},
            "helm-chart",
            id="pull-request-to-chart-branch",
        ),
        pytest.param(
            {"ref_name": "chart/v1-2x-test"},
            # A push runs in full, so the kustomize overlays, selected as usual, run too.
            {
                "run_helm_tests",
                "run_kubernetes_tests",
                "run_kustomize_overlays_tests",
                "ci_image_build",
                "prod_image_build",
            },
            "helm-chart",
            id="push-to-chart-branch",
        ),
        pytest.param(
            {"base_ref": "airflow-ctl/v0-1-test"},
            {"run_airflow_ctl_tests"},
            None,
            id="pull-request-to-airflow-ctl-branch",
        ),
    ],
)
def test_component_branch_runs_only_its_component(context, expected_on, expected_docs):
    # A change that would run nearly everything on main.
    checks = _component_branch_checks(
        context, ("airflow-core/src/airflow/models/dag.py", "airflow-core/docs/index.rst")
    )
    scoped = {
        name
        for name in dir(SelectiveChecks)
        if (name.startswith("run_") or name.endswith("_image_build")) and name not in GENERAL_CHECKS
    }

    assert {name for name in scoped if getattr(checks, name)} == expected_on
    assert checks.skip_providers_tests is True
    assert checks.has_migrations is False
    assert checks.docs_list_as_string == expected_docs
    assert checks.docs_build is (expected_docs is not None)
    assert checks.basic_checks_only is ("ci_image_build" not in expected_on)
    assert checks.lang_sdk_conformance_sdks == "[]"


@pytest.mark.parametrize(
    ("context", "expected"),
    [
        pytest.param({"base_ref": "chart/v1-2x-test"}, True, id="chart-branch-builds-the-image"),
        pytest.param({"base_ref": "airflow-ctl/v0-1-test"}, False, id="airflow-ctl-branch-has-no-image"),
    ],
)
def test_component_branch_upgrades_dependencies_only_with_the_ci_image(context, expected):
    checks = _component_branch_checks(context, ("airflow-ctl/pyproject.toml", "chart/pyproject.toml"))

    assert checks.upgrade_to_newer_dependencies is expected
    assert checks.generate_constraints is expected
    assert checks.generate_pypi_constraints is expected


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param(("chart/kustomize-overlays/base/kustomization.yaml",), True, id="overlay-changed"),
        pytest.param(("chart/values.yaml",), False, id="overlay-unchanged"),
    ],
)
def test_chart_branch_keeps_the_kustomize_overlay_selection(files, expected):
    checks = _component_branch_checks({"base_ref": "chart/v1-2x-test"}, files)

    assert checks.run_kustomize_overlays_tests is expected


@pytest.mark.parametrize(
    ("context", "fork_push", "expected"),
    [
        pytest.param({"base_ref": "chart/v1-2x-stable"}, False, "chart", id="chart-stable-branch"),
        pytest.param({"base_ref": "airflow-ctl/v0-1-stable"}, False, "airflow-ctl", id="airflow-ctl-stable"),
        pytest.param({"base_ref": "v3-4-test"}, False, None, id="airflow-release-branch"),
        pytest.param({"base_ref": "main"}, False, None, id="main"),
        # A feature branch named after a component is not its release branch.
        pytest.param({"ref_name": "chart/fix-ingress"}, False, None, id="chart-feature-branch"),
        # A fork push is selected against main, whatever its branch is called.
        pytest.param({"ref_name": "chart/v1-2x-test"}, True, None, id="fork-push"),
    ],
)
def test_component_branch_detection(context, fork_push, expected):
    checks = SelectiveChecks(
        files=("airflow-core/src/airflow/models/dag.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PUSH if fork_push else GithubEvents.PULL_REQUEST,
        github_context_dict=context,
        fork_push=fork_push,
    )

    assert checks._component_branch == expected


@pytest.mark.parametrize(
    ("context", "expected"),
    [
        pytest.param({"base_ref": "main"}, True, id="main"),
        # The PROD image is built there for the Kubernetes tests alone.
        pytest.param({"base_ref": "chart/v1-2x-test"}, False, id="chart-branch"),
    ],
)
def test_generic_tests_run_outside_component_branches(context, expected):
    checks = _component_branch_checks(context, ("kubernetes-tests/tests/kubernetes_tests/test_base.py",))

    assert checks.prod_image_build is True
    assert checks.run_generic_prod_image_tests is expected
    assert checks.run_generic_basic_tests is expected


COMMON_COMPAT_TEST_FILE = "providers/common/compat/tests/unit/common/compat/lineage/test_entities.py"
COMMON_SQL_SOURCE_FILE = "providers/common/sql/src/airflow/providers/common/sql/sensors/sql.py"
FIND_REACHABLE_PROVIDERS = "airflow_breeze.utils.selective_checks.find_reachable_providers"


def get_individual_provider_test_types(
    files: tuple[str, ...],
    pr_labels: tuple[str, ...],
    github_event: GithubEvents = GithubEvents.PULL_REQUEST,
    split_to_individual_providers: bool = True,
) -> list[str]:
    return SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=github_event,
        pr_labels=pr_labels,
        default_branch="main",
        selective_tests_on_push=True,
    )._get_providers_test_types_to_run(split_to_individual_providers=split_to_individual_providers)


# The import graph itself is tested on a temporary tree in test_import_graph.py. These tests mock it,
# so that they do not depend on which provider tests import what in the live repository.
@pytest.mark.parametrize(
    ("changed_file", "changed_provider", "reachable", "expected_test_types"),
    [
        pytest.param(
            COMMON_COMPAT_TEST_FILE,
            "common.compat",
            set(),
            ["Providers[common.compat]"],
            id="unreachable-related-providers-are-dropped",
        ),
        pytest.param(
            COMMON_SQL_SOURCE_FILE,
            "common.sql",
            {"apache.hive"},
            ["Providers[apache.hive]", "Providers[common.sql]"],
            id="reachable-related-provider-is-kept",
        ),
        pytest.param(
            COMMON_COMPAT_TEST_FILE, "common.compat", None, None, id="graph-without-proof-keeps-the-selection"
        ),
    ],
)
@patch(FIND_REACHABLE_PROVIDERS, autospec=True)
def test_import_graph_narrowing_label(
    mock_find_reachable_providers: Mock,
    changed_file: str,
    changed_provider: str,
    reachable: set[str] | None,
    expected_test_types: list[str] | None,
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.delenv("IMPORT_GRAPH_NARROWING", raising=False)
    mock_find_reachable_providers.return_value = reachable
    shadow = get_individual_provider_test_types((changed_file,), ())
    narrowed = get_individual_provider_test_types((changed_file,), (IMPORT_GRAPH_NARROWING_LABEL,))
    assert len(shadow) > 2
    assert narrowed == (expected_test_types or shadow)
    # Shadow mode asks the graph too; the changed provider is never a candidate for removal.
    assert mock_find_reachable_providers.call_count == 2
    for call in mock_find_reachable_providers.call_args_list:
        assert call.args[1] == (changed_file,)
        assert changed_provider not in call.args[2]


@pytest.mark.parametrize(
    ("github_event", "is_narrowed"),
    [
        pytest.param(GithubEvents.PULL_REQUEST, True, id="pull-request-is-narrowed"),
        pytest.param(GithubEvents.PUSH, False, id="push-is-not-narrowed"),
    ],
)
@patch(FIND_REACHABLE_PROVIDERS, autospec=True, return_value=set())
def test_import_graph_narrowing_variable(
    mock_find_reachable_providers: Mock,
    monkeypatch: pytest.MonkeyPatch,
    github_event: GithubEvents,
    is_narrowed: bool,
):
    monkeypatch.setenv("IMPORT_GRAPH_NARROWING", "true")
    test_types = get_individual_provider_test_types((COMMON_COMPAT_TEST_FILE,), (), github_event)
    assert (test_types == ["Providers[common.compat]"]) is is_narrowed
    assert "Providers[common.compat]" in test_types
    mock_find_reachable_providers.assert_called_once()


@patch(FIND_REACHABLE_PROVIDERS, autospec=True, return_value=set())
def test_import_graph_narrowing_can_drop_every_provider(
    mock_find_reachable_providers: Mock, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv("IMPORT_GRAPH_NARROWING", raising=False)
    # An API test change selects fab and common.compat, and changes no provider file.
    files = ("airflow-core/tests/unit/api_fastapi/auth/test_tokens.py",)
    assert get_individual_provider_test_types(files, (), split_to_individual_providers=False) != []
    narrowed = get_individual_provider_test_types(
        files, (IMPORT_GRAPH_NARROWING_LABEL,), split_to_individual_providers=False
    )
    assert narrowed == []


@pytest.mark.parametrize(
    ("output", "matching_file", "other_file"),
    [
        pytest.param(
            "run_shared_distributions_tests",
            "shared/logging/src/airflow_shared/logging/config.py",
            "airflow-core/src/airflow/models/dag.py",
            id="shared-distributions-tests",
        ),
        pytest.param(
            "run_translation_check",
            "airflow-core/src/airflow/ui/public/i18n/locales/en/common.json",
            "airflow-core/src/airflow/ui/src/App.tsx",
            id="translation-check",
        ),
        pytest.param(
            "run_image_build_time_check",
            "providers/amazon/pyproject.toml",
            "airflow-core/src/airflow/models/dag.py",
            id="image-build-time-check",
        ),
        pytest.param(
            "run_image_build_time_check",
            "scripts/ci/prek/update_providers_dependencies.py",
            "scripts/ci/prek/check_license.py",
            id="image-build-time-check-dependency-script",
        ),
        pytest.param(
            "run_docs_publish",
            "task-sdk/src/airflow/sdk/__init__.py",
            "airflow-core/src/airflow/models/dag.py",
            id="docs-publish-version-source",
        ),
        pytest.param(
            "run_docs_publish",
            "providers/amazon/docs/index.rst",
            "airflow-core/src/airflow/models/dag.py",
            id="docs-publish",
        ),
        pytest.param(
            "run_docs_publish",
            "chart/Chart.yaml",
            "airflow-core/src/airflow/models/dag.py",
            id="docs-publish-chart-version",
        ),
        pytest.param(
            "run_shared_distributions_tests",
            "devel-common/pyproject.toml",
            "airflow-core/src/airflow/models/dag.py",
            id="shared-distributions-tests-devel-common",
        ),
        pytest.param(
            "run_shared_distributions_tests",
            "dev/mypy/README.md",
            "airflow-core/src/airflow/models/dag.py",
            id="shared-distributions-tests-mypy-distribution",
        ),
        pytest.param(
            "run_deprecated_providers_tests",
            "deprecated-providers/oracle/src/airflow/providers/oracle/hooks/oracle.py",
            "providers/amazon/src/airflow/providers/amazon/aws/hooks/s3.py",
            id="deprecated-providers-tests",
        ),
        pytest.param(
            "run_deprecated_providers_tests",
            "providers/oracle/oracledb/src/airflow/providers/oracle/oracledb/hooks/oracle.py",
            "providers/oracle/oracledb/docs/index.rst",
            id="deprecated-providers-tests-replacement-provider",
        ),
    ],
)
def test_gated_jobs_run_only_for_the_files_they_depend_on(output: str, matching_file: str, other_file: str):
    def get_output(files: tuple[str, ...], pr_labels: tuple[str, ...] = ()) -> bool:
        checks = SelectiveChecks(
            files=files,
            commit_ref=NEUTRAL_COMMIT,
            github_event=GithubEvents.PULL_REQUEST,
            pr_labels=pr_labels,
            default_branch="main",
        )
        return getattr(checks, output)

    assert get_output((matching_file,)) is True
    assert get_output((other_file,)) is False
    assert get_output((other_file,), ("full tests needed",)) is True


def test_deprecated_providers_tests_run_only_on_main():
    checks = SelectiveChecks(
        files=("deprecated-providers/oracle/src/airflow/providers/oracle/hooks/oracle.py",),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="v3-1-test",
    )
    assert checks.run_deprecated_providers_tests is False


def test_image_rebuild_check_files_select_the_image_build_time_check():
    groups = (FileGroupForCi.ENVIRONMENT_FILES, FileGroupForCi.IMAGE_BUILD_FILES)
    for file in FILES_FOR_REBUILD_CHECK:
        assert any(re.match(regexp, file) for group in groups for regexp in CI_FILE_GROUP_MATCHES[group]), (
            file
        )


@pytest.mark.parametrize(
    ("generated_file", "expected"),
    [
        pytest.param("generated/known_unspecced_mocks.txt", False, id="prek-allowlist"),
        pytest.param("generated/provider_metadata.json", True, id="other-generated-file"),
    ],
)
def test_image_build_time_check_ignores_prek_allowlists(generated_file, expected):
    checks = SelectiveChecks(
        files=("airflow-core/tests/unit/models/test_dag.py", generated_file),
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        default_branch="main",
    )

    assert checks.ci_image_build is True
    assert checks.run_image_build_time_check is expected


TASK_SDK_SOURCE = "task-sdk/src/airflow/sdk/bases/operator.py"


@pytest.mark.parametrize(
    ("files", "pr_labels", "expected"),
    [
        pytest.param((TASK_SDK_SOURCE,), (), False, id="task-sdk-source"),
        pytest.param(
            ("task-sdk/tests/task_sdk/bases/test_operator.py", "airflow-core/src/airflow/models/dag.py"),
            (),
            False,
            id="task-sdk-tests-and-core-source",
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "task-sdk/docs/index.rst", "airflow-core/newsfragments/12345.significant.rst"),
            (),
            False,
            id="task-sdk-source-and-docs",
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "airflow-core/docs/img/diagram_task_lifecycle.png"),
            (),
            False,
            id="task-sdk-source-and-core-docs-image",
        ),
        pytest.param(
            ("task-sdk/tests/task_sdk/bases/test_xcom.py", "generated/known_unspecced_mocks.txt"),
            (),
            False,
            id="task-sdk-tests-and-prek-allowlist",
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "airflow-core/docs/.pre-commit-config.yaml"), (), True, id="config-in-docs"
        ),
        pytest.param(("task-sdk/src/airflow/sdk/__init__.py",), (), True, id="task-sdk-version-file"),
        pytest.param(
            (TASK_SDK_SOURCE, "airflow-core/src/airflow/__init__.py"), (), True, id="airflow-version-file"
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "airflow-core/src/airflow/provider_info.schema.json"),
            (),
            True,
            id="non-python-core-source",
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "shared/module_loading/src/airflow_shared/module_loading/__init__.py"),
            (),
            True,
            id="shared-distribution",
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "airflow-core/tests/unit/models/test_dag.py"), (), True, id="core-tests"
        ),
        pytest.param(
            (TASK_SDK_SOURCE, "providers/http/src/airflow/providers/http/hooks/http.py"),
            (),
            True,
            id="provider-source",
        ),
        pytest.param((TASK_SDK_SOURCE,), ("full tests needed",), True, id="full-tests-label"),
        pytest.param((TASK_SDK_SOURCE,), ("upgrade to newer dependencies",), True, id="upgrade-label"),
    ],
)
def test_provider_compatibility_tests_skip_only_changes_hidden_from_them(
    files: tuple[str, ...], pr_labels: tuple[str, ...], expected: bool
):
    checks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=pr_labels,
        default_branch="main",
    )
    assert checks.skip_providers_tests is False
    assert checks.run_providers_compatibility_tests is expected


@pytest.mark.parametrize(
    ("files", "github_event", "pr_labels", "expected"),
    [
        pytest.param(
            ("README.md",),
            GithubEvents.PULL_REQUEST,
            (),
            False,
            id="markdown-only-skips-generic-basic-tests",
        ),
        pytest.param(
            ("docs/apache-airflow/index.rst",),
            GithubEvents.PULL_REQUEST,
            (),
            False,
            id="docs-only-skips-generic-basic-tests",
        ),
        pytest.param(
            ("README.md",),
            GithubEvents.PULL_REQUEST,
            (FULL_TESTS_NEEDED_LABEL,),
            True,
            id="full-tests-needed-label-on-text-runs-generic-basic-tests",
        ),
        pytest.param(
            ("README.md",),
            GithubEvents.PULL_REQUEST,
            (CANARY_LABEL,),
            True,
            id="canary-label-on-text-runs-generic-basic-tests",
        ),
        pytest.param(
            ("README.md",),
            GithubEvents.SCHEDULE,
            (),
            True,
            id="scheduled-canary-on-text-runs-generic-basic-tests",
        ),
        pytest.param(
            ("airflow-core/pyproject.toml",),
            GithubEvents.PULL_REQUEST,
            (),
            True,
            id="airflow-core-pyproject-runs-generic-basic-tests",
        ),
        pytest.param(
            ("airflow-core/hatch_build.py",),
            GithubEvents.PULL_REQUEST,
            (),
            True,
            id="airflow-core-hatch-build-runs-generic-basic-tests",
        ),
        pytest.param(
            ("uv.lock",),
            GithubEvents.PULL_REQUEST,
            (),
            True,
            id="uv-lock-runs-generic-basic-tests",
        ),
        pytest.param(
            ("airflow-core/src/airflow/models/dag.py",),
            GithubEvents.PULL_REQUEST,
            (),
            True,
            id="core-code-runs-generic-basic-tests",
        ),
    ],
)
def test_run_generic_basic_tests_gating(
    files: tuple[str, ...], github_event: GithubEvents, pr_labels: tuple[str, ...], expected: bool
):
    checks = SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=github_event,
        pr_labels=pr_labels,
        default_branch="main",
    )
    assert checks.run_generic_basic_tests is expected


@pytest.mark.parametrize(
    ("commit_ref", "returncode", "stdout", "fork_push", "fork_merge_base", "expected", "expected_base"),
    [
        pytest.param(None, 0, "", False, None, True, None, id="commit-ref-none-returns-true"),
        pytest.param(
            "head-sha", 0, "added_file.py\n", False, None, True, "head-sha^", id="added-file-returns-true"
        ),
        pytest.param("head-sha", 0, "", False, None, False, "head-sha^", id="modified-only-returns-false"),
        pytest.param("head-sha", 1, "", False, None, True, "head-sha^", id="nonzero-exit-returns-true"),
        pytest.param(
            "head-sha",
            0,
            "new.py\n",
            True,
            "merge-base-sha",
            True,
            "merge-base-sha",
            id="fork-push-uses-merge-base",
        ),
    ],
)
@patch("airflow_breeze.utils.selective_checks.run_command", autospec=True)
def test_has_added_or_renamed_files(
    mock_run_command, commit_ref, returncode, stdout, fork_push, fork_merge_base, expected, expected_base
):
    mock_run_command.return_value = subprocess.CompletedProcess(
        args=[], returncode=returncode, stdout=stdout, stderr=""
    )
    checks = SelectiveChecks(
        files=("airflow-core/src/airflow/models/dag.py",),
        commit_ref=commit_ref,
        fork_push=fork_push,
        fork_merge_base=fork_merge_base,
        default_branch="main",
    )
    assert checks.has_added_or_renamed_files is expected
    if commit_ref is not None:
        mock_run_command.assert_called_once_with(
            ["git", "diff", "--name-only", "--diff-filter=A", "--no-renames", expected_base, commit_ref],
            check=False,
            capture_output=True,
            text=True,
            cwd=AIRFLOW_ROOT_PATH,
        )
    else:
        mock_run_command.assert_not_called()
