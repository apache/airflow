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

import sys
import warnings
from unittest import mock

import pytest

from airflow_shared.configuration.warning_filters import show_deprecation_warnings


class _FeatureDeprecationWarning(DeprecationWarning):
    pass


@pytest.mark.parametrize(
    ("warnoptions", "expected"),
    [
        pytest.param([], [_FeatureDeprecationWarning], id="default-warning-settings"),
        pytest.param(["ignore"], [], id="user-set-warning-options"),
    ],
)
def test_show_deprecation_warnings_attributed_to_user_code(warnoptions, expected):
    with mock.patch.object(sys, "warnoptions", warnoptions), warnings.catch_warnings(record=True) as shown:
        warnings.resetwarnings()
        # Python's default for code outside ``__main__``.
        warnings.simplefilter("ignore", DeprecationWarning)
        show_deprecation_warnings(_FeatureDeprecationWarning)
        for category in (DeprecationWarning, _FeatureDeprecationWarning):
            warnings.warn_explicit(
                "deprecated",
                category,
                filename="/dags/my_dag.py",
                lineno=1,
                module="unusual_prefix_0123_my_dag",
            )

    assert [w.category for w in shown] == expected
