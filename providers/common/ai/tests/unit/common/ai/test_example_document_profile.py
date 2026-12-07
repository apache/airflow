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

import pytest
from pydantic import ValidationError

from airflow.providers.common.ai.example_dags.example_document_profile import PROFILE, DocumentProfile


def test_the_10k_profile_checks_and_labels_documents():
    ok = {"ticker": "AAPL", "fiscal_year": "2025", "form_type": "10-K"}

    assert PROFILE.version == "0.1"
    assert PROFILE.problems(ok) == []
    assert PROFILE.problems({"ticker": "AAPL", "form_type": "8-K"}) == [
        "missing fiscal_year",
        "form_type='8-K' is not one of ['10-K', '10-K/A']",
    ]
    assert PROFILE.label(ok) == "AAPL | FY2025 | 10-K"


def test_a_json_profile_loads_and_unknown_keys_are_refused(tmp_path):
    good = tmp_path / "invoice.profile.json"
    good.write_text(json.dumps({"document_type": "invoice", "version": "1", "required_metadata": ["vendor"]}))
    bad = tmp_path / "typo.profile.json"
    bad.write_text(json.dumps({"document_type": "invoice", "version": "1", "required_metdata": ["vendor"]}))

    assert DocumentProfile.load(good).problems({}) == ["missing vendor"]
    with pytest.raises(ValidationError, match="required_metdata"):
        DocumentProfile.load(bad)
