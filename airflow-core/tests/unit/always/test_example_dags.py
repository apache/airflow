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
import re
import sys
from glob import glob
from importlib import metadata as importlib_metadata
from unittest.mock import patch

import pytest
from packaging.specifiers import SpecifierSet
from packaging.version import Version

from airflow.configuration import conf
from airflow.dag_processing.dagbag import DagBag
from airflow.models import Connection
from airflow.sdk import BaseHook
from airflow.utils import yaml

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.markers import skip_if_force_lowest_dependencies_marker, xfail_on_python_315
from tests_common.test_utils.paths import AIRFLOW_PROVIDERS_ROOT_PATH, AIRFLOW_ROOT_PATH
from tests_common.test_utils.providers import get_suspended_providers_folders

CURRENT_PYTHON_VERSION = f"{sys.version_info.major}.{sys.version_info.minor}"
PROVIDERS_PREFIXES = ["providers/"]
OPTIONAL_PROVIDERS_DEPENDENCIES: dict[str, dict[str, str | None]] = {
    # Some examples or system tests may depend on additional packages
    # that are not included in certain CI checks.
    # The format of the dictionary is as follows:
    # key: the regexp matching the file to be excluded,
    # value: a dictionary containing package distributions with an optional version specifier, e.g., >=2.3.4
    # yandexcloud is automatically removed in case botocore is upgraded to latest
    r".*example_yandexcloud.*\.py": {"yandexcloud": None},
    # Every Dag in it uses pydantic-ai-harness Memory, which only the opt-in code-mode, memory and skills extras install
    r".*example_agent_memory\.py": {"pydantic-ai-harness": ">=0.24.0"},
}
IGNORE_AIRFLOW_PROVIDER_DEPRECATION_WARNING: tuple[str, ...] = (
    # Certain examples or system tests may trigger AirflowProviderDeprecationWarnings.
    # Generally, these should be resolved as soon as a parameter or operator is deprecated.
    # If the deprecation is postponed, the item should be added to this tuple,
    # and a corresponding Issue should be created on GitHub.
    "providers/google/tests/system/google/cloud/dataproc/example_dataproc_gke.py",
    "providers/google/tests/system/google/cloud/kubernetes_engine/example_kubernetes_engine.py",
    "providers/google/tests/system/google/cloud/kubernetes_engine/example_kubernetes_engine_async.py",
    "providers/google/tests/system/google/cloud/kubernetes_engine/example_kubernetes_engine_job.py",
    "providers/google/tests/system/google/cloud/kubernetes_engine/example_kubernetes_engine_kueue.py",
    "providers/google/tests/system/google/cloud/kubernetes_engine/example_kubernetes_engine_resource.py",
    "providers/ibm/mq/tests/system/ibm/mq/example_dag_message_queue_trigger.py",
    # Deprecated Operators/Hooks, which replaced by common.sql Operators/Hooks
)

IGNORE_EXAMPLE_DAGS: tuple[str, ...] = (
    # Ray uses pydantic v1 internally, which fails to infer types in Python 3.14.
    # TODO: remove once ray releases a version with Python 3.14 support.
    "providers/google/tests/system/google/cloud/ray/example_ray_job.py",
)

EXAMPLE_DAGS_NEEDING_PROVIDERS_EXCLUDED_ON_PYTHON_315: tuple[str, ...] = (
    "providers/amazon/tests/system/amazon/aws/example_exasol_to_s3.py",
    "providers/amazon/tests/system/amazon/aws/example_gcs_to_s3.py",
    "providers/amazon/tests/system/amazon/aws/example_glacier_to_gcs.py",
    "providers/amazon/tests/system/amazon/aws/example_google_api_sheets_to_s3.py",
    "providers/amazon/tests/system/amazon/aws/example_google_api_youtube_to_s3.py",
    "providers/amazon/tests/system/amazon/aws/example_hive_to_dynamodb.py",
    "providers/amazon/tests/system/amazon/aws/example_mongo_to_s3.py",
    "providers/amazon/tests/system/amazon/aws/example_salesforce_to_s3.py",
    "providers/pinecone/tests/system/pinecone/example_pinecone_cohere.py",
)
LONGER_IMPORT_TIMEOUTS: dict[str, float] = {
    "providers/google/tests/system/google/cloud/gen_ai/example_gen_ai_generative_model.py": 60
}


def match_optional_dependencies(distribution_name: str, specifier: str | None) -> tuple[bool, str]:
    try:
        package_version = Version(importlib_metadata.version(distribution_name))
    except ImportError:
        return False, f"{distribution_name!r} not installed."

    if specifier and package_version not in SpecifierSet(specifier):
        return False, f"{distribution_name!r} required {specifier}, but installed {package_version}."

    return True, ""


def get_python_excluded_providers_folders() -> list[str]:
    """
    Returns a list of providers folders that should be excluded for current Python version and
    skipped when running tests (without any prefix - for example apache/beam, yandex, google etc.).
    """
    excluded_providers = []
    for provider_path in AIRFLOW_PROVIDERS_ROOT_PATH.rglob("provider.yaml"):
        provider_yaml = yaml.safe_load(provider_path.read_text())
        excluded_python_versions = provider_yaml.get("excluded-python-versions", [])
        if CURRENT_PYTHON_VERSION in excluded_python_versions:
            excluded_providers.append(provider_path.parent.resolve().as_posix())
    return excluded_providers


def example_not_excluded_dags(
    xfail_db_exception: bool = False, xfail_excluded_provider_imports: bool = False
):
    example_dirs = [
        "airflow-core/**/example_dags/example_*.py",
        "airflow-core/**/example_dags/tailwind/[!_]*.py",
        "tests/system/**/example_*.py",
        "providers/**/tests/system/**/example_*.py",
        "providers/**/example_dags/example_*.py",
    ]

    default_branch = os.environ.get("DEFAULT_BRANCH", "main")
    include_providers = default_branch == "main"

    suspended_providers_folders = get_suspended_providers_folders()
    current_python_excluded_providers_folders = get_python_excluded_providers_folders()
    providers_folders = tuple([AIRFLOW_ROOT_PATH.joinpath(pp).as_posix() for pp in PROVIDERS_PREFIXES])
    for example_dir in example_dirs:
        candidates = glob(f"{AIRFLOW_ROOT_PATH.as_posix()}/{example_dir}", recursive=True)
        for candidate in sorted(candidates):
            param_marks = []

            if candidate.startswith(tuple(suspended_providers_folders)):
                param_marks.append(pytest.mark.skip(reason="Suspended provider"))

            if candidate.endswith(IGNORE_EXAMPLE_DAGS):
                param_marks.append(
                    pytest.mark.skip(
                        reason="Excluded from imports, these examples require suspended providers"
                    )
                )

            if xfail_excluded_provider_imports and candidate.endswith(
                EXAMPLE_DAGS_NEEDING_PROVIDERS_EXCLUDED_ON_PYTHON_315
            ):
                param_marks.append(
                    xfail_on_python_315("The example imports a provider excluded on Python 3.15")
                )

            if candidate.startswith(tuple(current_python_excluded_providers_folders)):
                param_marks.append(
                    pytest.mark.skip(reason=f"Not supported for Python {CURRENT_PYTHON_VERSION}")
                )

            # TODO: remove when context serialization is implemented in AIP-72
            if "/example_python_context_" in candidate:
                param_marks.append(
                    pytest.mark.skip(reason="Temporary excluded until AIP-72 context serialization is done.")
                )

            for optional, dependencies in OPTIONAL_PROVIDERS_DEPENDENCIES.items():
                if re.match(optional, candidate):
                    for distribution_name, specifier in dependencies.items():
                        result, reason = match_optional_dependencies(distribution_name, specifier)
                        if not result:
                            param_marks.append(pytest.mark.skip(reason=reason))

            if candidate.startswith(providers_folders):
                if not include_providers:
                    print(
                        f"Skipping {candidate} because providers are not included for {default_branch} branch."
                    )
                    continue
                if candidate.endswith(IGNORE_AIRFLOW_PROVIDER_DEPRECATION_WARNING):
                    param_marks.append(
                        pytest.mark.filterwarnings(
                            "default::airflow.exceptions.AirflowProviderDeprecationWarning"
                        )
                    )

            yield pytest.param(candidate, marks=tuple(param_marks), id=relative_path(candidate))


def relative_path(path):
    return os.path.relpath(path, AIRFLOW_ROOT_PATH.as_posix())


def _get_dagbag_import_timeout_for_example(example_path: str) -> float:
    """
    Return the dagbag import timeout for the given example path.
    If the example path ends with one of the keys in LONGER_IMPORT_TIMEOUTS, use that value.
    Otherwise fall back to the configured default from [core] dagbag_import_timeout.
    """
    for key, val in LONGER_IMPORT_TIMEOUTS.items():
        if example_path.endswith(key):
            return val
    return conf.getfloat("core", "dagbag_import_timeout")


@pytest.fixture
def patch_get_dagbag_import_timeout():
    """Patch settings.get_dagbag_import_timeout to consult LONGER_IMPORT_TIMEOUTS or config.

    The patched function accepts the dag file path argument and returns the timeout.
    """
    with patch(
        "airflow.dag_processing.dagbag.settings.get_dagbag_import_timeout",
        side_effect=_get_dagbag_import_timeout_for_example,
    ):
        yield


@skip_if_force_lowest_dependencies_marker
@pytest.mark.db_test
@pytest.mark.parametrize("example", example_not_excluded_dags(xfail_excluded_provider_imports=True))
def test_should_be_importable(example: str, patch_get_dagbag_import_timeout):
    dagbag = DagBag(
        dag_folder=example,
    )
    if len(dagbag.import_errors) == 1 and "AirflowOptionalProviderFeatureException" in str(
        dagbag.import_errors
    ):
        pytest.skip(
            f"Skipping {example} because it requires an optional provider feature that is not installed."
        )
    assert len(dagbag.import_errors) == 0, f"import_errors={str(dagbag.import_errors)}"
    assert len(dagbag.dag_ids) >= 1


@skip_if_force_lowest_dependencies_marker
@pytest.mark.db_test
@pytest.mark.parametrize("example", example_not_excluded_dags(xfail_db_exception=True))
def test_should_not_do_database_queries(example: str, patch_get_dagbag_import_timeout):
    with assert_queries_count(1, stacklevel_from_module=example.rsplit(os.sep, 1)[-1]):
        DagBag(
            dag_folder=example,
        )


@pytest.mark.db_test
@pytest.mark.parametrize("example", example_not_excluded_dags(xfail_db_exception=True))
def test_should_not_run_hook_connections(example: str, patch_get_dagbag_import_timeout):
    # Example dags should never run BaseHook.get_connection() class method when parsed
    with patch.object(BaseHook, "get_connection") as mock_get_connection:
        mock_get_connection.return_value = Connection()
        DagBag(
            dag_folder=example,
        )
    assert mock_get_connection.call_count == 0, (
        f"BaseHook.get_connection() should not be called during DAG parsing. "
        f"It was called {mock_get_connection.call_count} times. Please make sure that no "
        "connections are created during DAG parsing. NOTE! Do not set conn_id to None to avoid it, just make "
        "sure that you do not create connection object in the `__init__` method of your operator."
    )


TAILWIND_EXAMPLES = sorted(
    glob(f"{AIRFLOW_ROOT_PATH.as_posix()}/airflow-core/src/airflow/example_dags/tailwind/[!_]*.py")
)
TAILWIND_LEVEL_TAGS = {"basic", "scenario"}
TAILWIND_STORYLINE_TAGS = {"readings-pipeline", "city-reporting"}
# Each example adds the feature tag it teaches.
TAILWIND_FEATURE_TAGS = {"scheduling", "retries", "taskflow"}
# Only the walk-through steps get the ``tutorial`` tag; each step adds its dag_id here.
WALKTHROUGH_DAG_IDS = {"example_readings_ingest", "example_readings_retry"}


def test_tailwind_examples_found():
    assert TAILWIND_EXAMPLES


@pytest.mark.parametrize("example", TAILWIND_EXAMPLES, ids=relative_path)
def test_tailwind_example_tags(example: str):
    dagbag = DagBag(dag_folder=example)
    assert dagbag.dags
    for dag in dagbag.dags.values():
        assert dag.doc_md
        assert "example" in dag.tags
        assert ("tutorial" in dag.tags) == (dag.dag_id in WALKTHROUGH_DAG_IDS)
        assert len(dag.tags & TAILWIND_LEVEL_TAGS) == 1
        assert len(dag.tags & TAILWIND_STORYLINE_TAGS) == 1
        assert dag.tags & TAILWIND_FEATURE_TAGS
        assert dag.tags <= (
            {"example", "tutorial"} | TAILWIND_LEVEL_TAGS | TAILWIND_STORYLINE_TAGS | TAILWIND_FEATURE_TAGS
        )
