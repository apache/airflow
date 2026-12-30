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
import shlex
from dataclasses import asdict, dataclass
from typing import Any

from airflow_breeze.global_constants import DEFAULT_PYTHON_MAJOR_MINOR_VERSION
from airflow_breeze.utils.selective_checks import SelectiveChecks


@dataclass(frozen=True)
class VerificationItem:
    kind: str
    command: str
    runs_in: str


# SelectiveChecks flag -> (kind, command, runs_in) of the CI job(s) that flag gates.
# Mirrors .github/workflows/ci-amd.yml and basic-tests.yml; "breeze" means the command needs
# Docker and the CI image, "host" means only host tooling.
FLAG_COMMANDS: dict[str, tuple[tuple[str, str, str], ...]] = {
    "run_task_sdk_tests": (
        ("unit", f"breeze testing task-sdk-tests --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION}", "breeze"),
    ),
    "run_airflow_ctl_tests": (
        ("unit", f"breeze testing airflow-ctl-tests --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION}", "breeze"),
    ),
    "run_scripts_tests": (("unit", "uv run --project scripts pytest scripts/tests/", "host"),),
    "run_deprecated_providers_tests": (
        (
            "unit",
            "for pyproject in $(git ls-files 'deprecated-providers/*pyproject.toml'); do "
            'dir=$(dirname "$pyproject"); uv run --project "$dir" pytest "$dir/tests" || exit 1; done',
            "host",
        ),
    ),
    "run_ui_tests": (
        ("ui", "cd airflow-core/src/airflow/ui && pnpm install --frozen-lockfile && pnpm test", "host"),
        (
            "ui",
            "cd airflow-core/src/airflow/api_fastapi/auth/managers/simple/ui && pnpm install --frozen-lockfile && pnpm test",
            "host",
        ),
    ),
    "run_api_codegen": (
        (
            "schema",
            f"uv run --isolated --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --project dev/breeze --locked "
            "breeze release-management prepare-python-client --distribution-format both",
            "breeze",
        ),
        (
            "schema",
            f"breeze testing python-api-client-tests --backend sqlite --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION}",
            "breeze",
        ),
    ),
    "run_go_sdk_tests": (
        ("unit", "cd go-sdk && go test ./...", "host"),
        ("unit", "cd go-sdk && go test -race ./...", "host"),
    ),
    "run_java_sdk_tests": (
        ("unit", "cd java-sdk && ./gradlew test", "host"),
        ("docs", "breeze build-docs --sdk-docs-only --sdk=java", "breeze"),
    ),
    "run_ts_sdk_tests": (("unit", "cd ts-sdk && pnpm install --frozen-lockfile && pnpm test", "host"),),
    "run_ts_sdk_docs": (("docs", "breeze build-docs --sdk-docs-only --sdk=typescript", "breeze"),),
    "run_agent_framework_tests": (
        (
            "unit",
            f'breeze shell --backend none --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --skip-db-tests "bash /opt/airflow/scripts/in_container/run_agent_framework_tests.sh strands-agents"',
            "breeze",
        ),
        (
            "unit",
            f'breeze shell --backend none --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --skip-db-tests "bash /opt/airflow/scripts/in_container/run_agent_framework_tests.sh google-adk"',
            "breeze",
        ),
        (
            "unit",
            f'breeze shell --backend none --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --skip-db-tests "bash /opt/airflow/scripts/in_container/run_agent_framework_tests.sh openai-agents"',
            "breeze",
        ),
    ),
    "run_breeze_integration_tests": (
        ("unit", "cd dev/breeze && uv run --locked pytest", "host"),
        ("unit", "cd dev/breeze && uv run --locked pytest -m integration_tests", "host"),
    ),
    "run_shared_distributions_tests": (
        (
            "unit",
            'for dist in shared/*/; do (cd "$dist" && uv run --exact --group dev pytest -n auto) || exit 1; done',
            "host",
        ),
    ),
    "run_translation_check": (("ui", "breeze ui check-translation-completeness", "host"),),
}

# Gated CI jobs that need a cluster, a prod image, an e2e stack, released Airflow versions or Airflow built
# from release branches; classified only, never printed.
NOT_RUNNABLE_LOCALLY: frozenset[str] = frozenset(
    {
        "run_kubernetes_tests",
        "run_helm_tests",
        "run_kustomize_overlays_tests",
        "run_ui_e2e_tests",
        "run_task_sdk_integration_tests",
        "run_airflow_ctl_integration_tests",
        "run_system_tests",
        "run_remote_logging_s3_e2e_tests",
        "run_remote_logging_elasticsearch_e2e_tests",
        "run_remote_logging_opensearch_e2e_tests",
        "run_event_driven_e2e_tests",
        "run_java_sdk_e2e_tests",
        "run_go_sdk_e2e_tests",
        "run_openlineage_e2e_tests",
        "run_openlineage_e2e_compat_tests",
        "run_ts_sdk_e2e_tests",
        "run_yaml_dag_e2e_tests",
        "run_lang_sdk_xcom_e2e_tests",
        "run_generic_prod_image_tests",
        "run_generic_basic_tests",
        "run_image_build_time_check",
        "run_docs_publish",
        "run_providers_compatibility_tests",
        "run_providers_branch_tip_compatibility_tests",
    }
)

# Gated CI jobs that run a prek hook a default `prek install` never triggers (the hooks are
# manual or pre-push stage), mapped to that hook. They are not plan items; breeze verify lists
# the hooks separately with `--stage manual`, and `--run` runs them after the plan items.
PREK_JOBS: dict[str, str] = {
    "run_mypy_providers": "mypy-providers",
    "has_migrations": "migration-round-trip",
}


def build_unit_test_items(group: str, test_types_json: str | None) -> list[VerificationItem]:
    test_types = " ".join(chunk["test_types"] for chunk in json.loads(test_types_json or "null") or [])
    if not test_types:
        return []
    prefix = f"breeze testing {group}-tests"
    return [
        VerificationItem(
            "unit",
            f"{prefix} --run-in-parallel --run-db-tests-only --backend sqlite --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --parallel-test-types {shlex.quote(test_types)}",
            "breeze",
        ),
        VerificationItem(
            "unit",
            f"{prefix} --use-xdist --skip-db-tests --no-db-cleanup --backend none --python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --parallel-test-types {shlex.quote(test_types)}",
            "breeze",
        ),
    ]


class LeanSelectiveChecks(SelectiveChecks):
    """The same selective-checks rules without the run-everything safety net CI applies to changes
    that touch CI tooling or dependency files; only what the changed files match themselves."""

    full_tests_needed = False


def build_local_verification_plan(
    sc: SelectiveChecks,
    changed_files: tuple[str, ...],
    base_ref: str,
    *,
    full_tests_needed: bool,
    full: bool = False,
) -> dict[str, Any]:
    items: list[VerificationItem] = []
    if sc.run_unit_tests:
        items += build_unit_test_items("core", sc.core_test_types_list_as_strings_in_json)
    if not sc.skip_providers_tests:
        items += build_unit_test_items("providers", sc.providers_test_types_list_as_strings_in_json)
    for flag, commands in FLAG_COMMANDS.items():
        if getattr(sc, flag):
            items += [VerificationItem(*command) for command in commands]
    if sc.docs_build:
        items.append(
            VerificationItem(
                "docs", shlex.join(["breeze", "build-docs", *sc.docs_list_as_string.split()]), "breeze"
            )
        )
    if full:
        # Breeze's unit tests run on every PR regardless of the change.
        breeze_tests = VerificationItem("unit", "cd dev/breeze && uv run --locked pytest", "host")
        if breeze_tests not in items:
            items.append(breeze_tests)
    return {
        "base_ref": base_ref,
        "default_python_version": sc.default_python_version,
        "full_tests_needed": full_tests_needed,
        "changed_files": list(changed_files),
        "items": [asdict(item) for item in items],
        "manual_prek_hooks": [hook for flag, hook in PREK_JOBS.items() if getattr(sc, flag)],
    }
