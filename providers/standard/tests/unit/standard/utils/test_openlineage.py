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

from unittest.mock import patch, sentinel

import pytest

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.utils.openlineage import (
    OPENLINEAGE_PROVIDER_MIN_VERSION,
    _get_openlineage_parent_info,
    _inject_openlineage_parent_info_to_dagrun_conf,
    _is_openlineage_provider_accessible,
    safe_inject_openlineage_properties_into_dagrun_conf,
)

OL_UTILS_PATH = "airflow.providers.standard.utils.openlineage"
OL_PROVIDER_PATH = "airflow.providers.openlineage"
OL_MACROS_PATH = f"{OL_PROVIDER_PATH}.plugins.macros"
OL_CONF_PATH = f"{OL_PROVIDER_PATH}.conf"
OL_LISTENER_PATH = f"{OL_PROVIDER_PATH}.plugins.listener"
IMPORTLIB_VERSION = "importlib.metadata.version"


def _has_job_type_macros() -> bool:
    try:
        from airflow.providers.openlineage.plugins.macros import lineage_job_type  # noqa: F401
    except ImportError:
        return False
    return True


# The openlineage extra has no lower bound, so the installed release can predate these macros.
HAS_JOB_TYPE_MACROS = _has_job_type_macros()


@patch(f"{OL_LISTENER_PATH}.get_openlineage_listener", autospec=True)
@patch(f"{OL_CONF_PATH}.is_disabled", autospec=True)
def test_is_openlineage_provider_accessible(mock_is_disabled, mock_get_listener):
    mock_is_disabled.return_value = False
    mock_get_listener.return_value = True
    assert _is_openlineage_provider_accessible() is True


@patch(f"{OL_LISTENER_PATH}.get_openlineage_listener", autospec=True)
@patch(f"{OL_CONF_PATH}.is_disabled", autospec=True)
def test_is_openlineage_provider_disabled(mock_is_disabled, mock_get_listener):
    mock_is_disabled.return_value = True
    assert _is_openlineage_provider_accessible() is False


@patch(f"{OL_LISTENER_PATH}.get_openlineage_listener", autospec=True)
@patch(f"{OL_CONF_PATH}.is_disabled", autospec=True)
def test_is_openlineage_listener_not_found(mock_is_disabled, mock_get_listener):
    mock_is_disabled.return_value = False
    mock_get_listener.return_value = None
    assert _is_openlineage_provider_accessible() is False


@patch(f"{OL_CONF_PATH}.is_disabled", autospec=True)
def test_is_openlineage_provider_accessible_import_error(mock_is_disabled):
    """Test that ImportError is handled when OpenLineage modules cannot be imported."""
    mock_is_disabled.side_effect = RuntimeError("Should not be called.")
    with patch.dict(
        "sys.modules",
        {
            OL_CONF_PATH: None,
            OL_LISTENER_PATH: None,
        },
    ):
        result = _is_openlineage_provider_accessible()
        assert result is False


def _mock_ol_parent_info():
    """Create a mock OpenLineage parent info dict."""
    return {
        "parentRunId": "test-run-id",
        "parentJobName": "test-job",
        "parentJobNamespace": "test-ns",
        "rootParentRunId": "test-root-run-id",
        "rootParentJobName": "test-root-job",
        "rootParentJobNamespace": "test-root-ns",
    }


@pytest.mark.skipif(not HAS_JOB_TYPE_MACROS, reason="Needs a newer openlineage provider")
@pytest.mark.parametrize(
    "root_job_type",
    [
        pytest.param(
            {"processingType": "STREAMING", "integration": "CUSTOM", "jobType": "PIPELINE"}, id="type"
        ),
        pytest.param(None, id="no-type"),
    ],
)
@patch(IMPORTLIB_VERSION, autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_root_job_namespace", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_root_job_name", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_root_run_id", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_job_namespace", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_job_name", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_run_id", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_root_job_type", autospec=True)
@patch(f"{OL_MACROS_PATH}.lineage_job_type", autospec=True)
def test_get_openlineage_parent_info(
    mock_job_type,
    mock_root_job_type,
    mock_run_id,
    mock_job_name,
    mock_job_namespace,
    mock_root_run_id,
    mock_root_job_name,
    mock_root_job_namespace,
    mock_version,
    root_job_type,
):
    """Test that _get_openlineage_parent_info calls all macros correctly and returns proper structure."""
    ti = sentinel.ti
    parent_job_type = {"processingType": "BATCH", "integration": "AIRFLOW", "jobType": "TASK"}
    expected_values = {
        "parentRunId": "parent-run-id-123",
        "parentJobName": "parent-job-name",
        "parentJobNamespace": "parent-namespace",
        "rootParentRunId": "root-run-id-456",
        "rootParentJobName": "root-job-name",
        "rootParentJobNamespace": "root-namespace",
        "parentJobType": parent_job_type,
    }
    if root_job_type is not None:
        expected_values["rootParentJobType"] = root_job_type
    mock_run_id.return_value = expected_values["parentRunId"]
    mock_job_name.return_value = expected_values["parentJobName"]
    mock_job_namespace.return_value = expected_values["parentJobNamespace"]
    mock_root_run_id.return_value = expected_values["rootParentRunId"]
    mock_root_job_name.return_value = expected_values["rootParentJobName"]
    mock_root_job_namespace.return_value = expected_values["rootParentJobNamespace"]
    mock_job_type.return_value = parent_job_type
    mock_root_job_type.return_value = root_job_type
    mock_version.side_effect = lambda package: (
        OPENLINEAGE_PROVIDER_MIN_VERSION  # Exactly minimum version
        if package == "apache-airflow-providers-openlineage"
        else pytest.fail(f"Unexpected package: {package}")
    )

    result = _get_openlineage_parent_info(ti)

    # Verify all macros were called correctly
    mock_run_id.assert_called_once_with(ti)
    mock_job_name.assert_called_once_with(ti)
    mock_job_namespace.assert_called_once_with()
    mock_root_run_id.assert_called_once_with(ti)
    mock_root_job_name.assert_called_once_with(ti)
    mock_root_job_namespace.assert_called_once_with(ti)
    mock_job_type.assert_called_once_with()
    mock_root_job_type.assert_called_once_with(ti)

    assert result == expected_values


@patch(IMPORTLIB_VERSION, autospec=True, return_value=OPENLINEAGE_PROVIDER_MIN_VERSION)
@patch(f"{OL_MACROS_PATH}.lineage_root_job_namespace", autospec=True, return_value="root-ns")
@patch(f"{OL_MACROS_PATH}.lineage_root_job_name", autospec=True, return_value="root-job-name")
@patch(f"{OL_MACROS_PATH}.lineage_root_run_id", autospec=True, return_value="root-run-id")
@patch(f"{OL_MACROS_PATH}.lineage_job_namespace", autospec=True, return_value="ns")
@patch(f"{OL_MACROS_PATH}.lineage_job_name", autospec=True, return_value="job-name")
@patch(f"{OL_MACROS_PATH}.lineage_run_id", autospec=True, return_value="run-id")
def test_get_openlineage_parent_info_without_job_type_macros(
    _mock_run_id,
    _mock_job_name,
    _mock_job_namespace,
    _mock_root_run_id,
    _mock_root_job_name,
    _mock_root_job_namespace,
    _mock_version,
    monkeypatch,
):
    """Test that job types are skipped when the OpenLineage provider doesn't have job type macros."""
    from airflow.providers.openlineage.plugins import macros

    monkeypatch.delattr(macros, "lineage_job_type", raising=False)
    monkeypatch.delattr(macros, "lineage_root_job_type", raising=False)

    result = _get_openlineage_parent_info(sentinel.ti)

    assert result == {
        "parentRunId": "run-id",
        "parentJobName": "job-name",
        "parentJobNamespace": "ns",
        "rootParentRunId": "root-run-id",
        "rootParentJobName": "root-job-name",
        "rootParentJobNamespace": "root-ns",
    }


@pytest.mark.parametrize(
    ("provider_version", "should_raise"),
    [
        ("2.7.0", True),  # Below minimum
        ("2.7.9", True),  # Below minimum
        ("2.8.0", False),  # Exactly minimum
        ("2.8.1", False),  # Above minimum
    ],
)
def test_get_openlineage_parent_info_version_check(provider_version, should_raise):
    """Test that _get_openlineage_parent_info raises AirflowOptionalProviderFeatureException when version is insufficient."""
    ti = sentinel.ti

    def _mock_version(package):
        if package == "apache-airflow-providers-openlineage":
            return provider_version
        raise Exception(f"Unexpected package: {package}")

    with patch(IMPORTLIB_VERSION, side_effect=_mock_version, autospec=True):
        if should_raise:
            expected_err = (
                f"OpenLineage provider version `{provider_version}` is lower than "
                f"required `{OPENLINEAGE_PROVIDER_MIN_VERSION}`, "
                "skipping function `_get_openlineage_parent_info` execution"
            )
            with pytest.raises(AirflowOptionalProviderFeatureException, match=expected_err):
                _get_openlineage_parent_info(ti)
        else:
            if not HAS_JOB_TYPE_MACROS:
                pytest.skip("Needs a newer openlineage provider")
            # When version is sufficient, mock all macros to allow execution
            with (
                patch(f"{OL_MACROS_PATH}.lineage_run_id", return_value="run-id", autospec=True),
                patch(f"{OL_MACROS_PATH}.lineage_job_name", return_value="job-name", autospec=True),
                patch(f"{OL_MACROS_PATH}.lineage_job_namespace", return_value="job-ns", autospec=True),
                patch(f"{OL_MACROS_PATH}.lineage_root_run_id", return_value="root-run-id", autospec=True),
                patch(f"{OL_MACROS_PATH}.lineage_root_job_name", return_value="root-job-name", autospec=True),
                patch(
                    f"{OL_MACROS_PATH}.lineage_root_job_namespace", return_value="root-job-ns", autospec=True
                ),
                patch(f"{OL_MACROS_PATH}.lineage_job_type", return_value={}, autospec=True),
                patch(f"{OL_MACROS_PATH}.lineage_root_job_type", return_value=None, autospec=True),
            ):
                result = _get_openlineage_parent_info(ti)
                assert isinstance(result, dict)
                assert "parentRunId" in result


@pytest.mark.parametrize("dr_conf", [None, {}])
def test_inject_parent_info_with_none_or_empty_conf(dr_conf):
    """Test injection with None or empty dict creates new openlineage section."""
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())
    expected = {"openlineage": _mock_ol_parent_info()}
    assert result == expected


@pytest.mark.parametrize("dr_conf", ["conf as string", ["conf_list"], [{"a": 1}, {"b": 2}]])
def test_inject_parent_info_with_wrong_type_conf_raises_error(dr_conf):
    """Test injection with wrong type of conf raises error (we catch it later on)."""
    with pytest.raises(TypeError):
        _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())


def test_inject_parent_info_with_existing_conf_no_openlineage_key():
    """Test injection with existing conf but no openlineage key."""
    dr_conf = {"some": "other", "config": "value"}
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())

    expected = {
        "some": "other",
        "config": "value",
        "openlineage": _mock_ol_parent_info(),
    }
    assert result == expected
    # Original conf should not be modified
    assert dr_conf == {"some": "other", "config": "value"}


def test_inject_parent_info_with_existing_openlineage_dict():
    """Test injection with existing openlineage dict merges correctly."""
    dr_conf = {
        "some": "other",
        "openlineage": {
            "existing": "value",
            "otherKey": "otherValue",
        },
    }
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())

    expected = {
        "some": "other",
        "openlineage": {
            "existing": "value",
            "otherKey": "otherValue",
            **_mock_ol_parent_info(),
        },
    }
    assert result == expected
    # Original conf should not be modified
    assert dr_conf == {
        "some": "other",
        "openlineage": {
            "existing": "value",
            "otherKey": "otherValue",
        },
    }


def test_inject_parent_info_with_non_dict_openlineage_returns_unchanged():
    """Test that non-dict openlineage value returns conf unchanged."""
    dr_conf = {"openlineage": "not-a-dict"}
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())

    assert result == dr_conf
    assert result is dr_conf  # Should return same object


@pytest.mark.parametrize(
    "forbidden_key",
    [
        "parentRunId",
        "parentJobName",
        "parentJobNamespace",
        "parentJobType",
        "rootParentRunId",
        "rootParentJobName",
        "rootParentJobNamespace",
        "rootParentJobType",
    ],
)
def test_inject_parent_info_with_existing_forbidden_key_returns_unchanged(forbidden_key):
    """Test that existing forbidden keys prevent injection."""
    dr_conf = {
        "openlineage": {
            forbidden_key: "existing-value",
            "otherKey": "value",
        }
    }
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())

    assert result == dr_conf
    assert result is dr_conf  # Should return same object


def test_inject_parent_info_with_multiple_existing_keys_returns_unchanged():
    """Test that multiple existing forbidden keys are all detected."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "existing-parent-id",
            "rootParentJobName": "existing-root-job",
            "otherKey": "value",
        }
    }
    result = _inject_openlineage_parent_info_to_dagrun_conf(dr_conf, _mock_ol_parent_info())
    assert result == dr_conf
    # Original conf should not be modified
    assert dr_conf == {
        "openlineage": {
            "parentRunId": "existing-parent-id",
            "rootParentJobName": "existing-root-job",
            "otherKey": "value",
        }
    }


def test_safe_inject_returns_unchanged_when_provider_not_accessible():
    """Test returns original conf when OpenLineage provider is not accessible."""
    dr_conf = {"some": "config"}

    with patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=False, autospec=True):
        result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, sentinel.ti)

        assert result == dr_conf
        assert result is dr_conf  # Should return same object


def test_safe_inject_correctly_injects_openlineage_info():
    """Test that OpenLineage injection works when OL is available and version is sufficient."""
    dr_conf = {"some": "config"}
    expected_result = {
        "some": "config",
        "openlineage": _mock_ol_parent_info(),
    }

    def _mock_version(package):
        if package == "apache-airflow-providers-openlineage":
            return OPENLINEAGE_PROVIDER_MIN_VERSION
        raise Exception(f"Unexpected package: {package}")

    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(IMPORTLIB_VERSION, side_effect=_mock_version, autospec=True),
        patch(
            f"{OL_UTILS_PATH}._get_openlineage_parent_info",
            return_value=_mock_ol_parent_info(),
            autospec=True,
        ),
    ):
        result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, sentinel.ti)

        assert result == expected_result


@pytest.mark.parametrize("dr_conf", [None, {}, "not-a-dict", ["a", "b", "c"]])
def test_safe_inject_handles_none_empty_and_non_dict_conf(dr_conf):
    """Test handles None, empty dict, or non-dict conf without raising error."""

    def _mock_version(package):
        if package == "apache-airflow-providers-openlineage":
            return OPENLINEAGE_PROVIDER_MIN_VERSION
        raise Exception(f"Unexpected package: {package}")

    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(IMPORTLIB_VERSION, side_effect=_mock_version, autospec=True),
        patch(
            f"{OL_UTILS_PATH}._get_openlineage_parent_info",
            return_value=_mock_ol_parent_info(),
            autospec=True,
        ),
    ):
        result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, sentinel.ti)

        if dr_conf is None or isinstance(dr_conf, dict):
            assert result == {"openlineage": _mock_ol_parent_info()}
        else:
            assert result == dr_conf
            assert result is dr_conf


def test_safe_inject_copies_dict_before_passing():
    """Test that dict is copied before being passed to inject function."""
    dr_conf = {"some": "config", "nested": {"key": "value"}}

    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(
            f"{OL_UTILS_PATH}._get_openlineage_parent_info",
            return_value=_mock_ol_parent_info(),
            autospec=True,
        ),
        patch(
            f"{OL_UTILS_PATH}._inject_openlineage_parent_info_to_dagrun_conf", autospec=True
        ) as mock_inject,
    ):
        expected_result = {**dr_conf, "openlineage": _mock_ol_parent_info()}
        mock_inject.return_value = expected_result
        safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, sentinel.ti)

        # Verify that a copy was passed (not the original)
        mock_inject.assert_called_once()
        call_args = mock_inject.call_args
        passed_conf = call_args[1]["dr_conf"]  # Keyword argument
        assert passed_conf == dr_conf
        # The copy should be a different object (shallow copy)
        assert passed_conf is not dr_conf


@pytest.mark.parametrize(
    "exception", [ValueError("Test error"), KeyError("Missing key"), RuntimeError("Runtime issue")]
)
def test_safe_inject_preserves_original_conf_on_exception(exception):
    """Test that original conf is preserved when any exception occurs during injection."""
    dr_conf = {"key": "value", "nested": {"deep": "data"}}
    ti = sentinel.ti

    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(f"{OL_UTILS_PATH}._get_openlineage_parent_info", side_effect=exception, autospec=True),
    ):
        result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, ti)

        # Should return original conf unchanged
        assert result == {"key": "value", "nested": {"deep": "data"}}
        assert result is dr_conf  # Should return same object


@pytest.mark.parametrize(
    ("provider_version", "should_raise"),
    [
        ("2.7.0", True),  # Below minimum
        ("2.7.9", True),  # Below minimum
        ("2.8.0", False),  # Exactly minimum
        ("2.8.1", False),  # Above minimum
        ("3.0.0", False),  # Well above minimum
    ],
)
def test_safe_inject_with_provider_version_check(provider_version, should_raise):
    """Test that version checking works correctly - exception caught when insufficient, works when sufficient."""
    dr_conf = {"some": "config"}
    ti = sentinel.ti
    ol_parent_info = _mock_ol_parent_info()

    def _mock_version(package):
        if package == "apache-airflow-providers-openlineage":
            return provider_version
        raise Exception(f"Unexpected package: {package}")

    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(IMPORTLIB_VERSION, side_effect=_mock_version, autospec=True),
    ):
        if should_raise:
            # When version is insufficient, _get_openlineage_parent_info will raise
            # The exception should be caught and conf returned unchanged
            result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, ti)

            assert result == dr_conf
        else:
            # When version is sufficient, mock _get_openlineage_parent_info to return data
            with patch(
                f"{OL_UTILS_PATH}._get_openlineage_parent_info", return_value=ol_parent_info, autospec=True
            ):
                result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, ti)
                expected = {
                    "some": "config",
                    "openlineage": ol_parent_info,
                }
                assert result == expected


def test_inject_when_provider_not_found():
    """Test that injection handles case when OpenLineage provider package is not found."""
    dr_conf = {"some": "config"}
    ti = sentinel.ti

    # Simulate the case where _get_openlineage_parent_info raises AirflowOptionalProviderFeatureException
    # because the provider package is not found (this happens inside require_openlineage_version decorator)
    with (
        patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", return_value=True, autospec=True),
        patch(
            f"{OL_UTILS_PATH}._get_openlineage_parent_info",
            side_effect=AirflowOptionalProviderFeatureException(
                "OpenLineage provider not found or has no version, "
                "skipping function `_get_openlineage_parent_info` execution"
            ),
            autospec=True,
        ),
    ):
        result = safe_inject_openlineage_properties_into_dagrun_conf(dr_conf, ti)

        assert result == dr_conf
