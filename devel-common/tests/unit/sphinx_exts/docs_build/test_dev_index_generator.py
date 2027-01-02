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

import pytest

from sphinx_exts.docs_build import dev_index_generator


@pytest.mark.parametrize(
    "package_name", ["apache-airflow-providers-oracle", "apache-airflow-providers-oracle-oracledb"]
)
def test_index_lists_regular_and_deprecated_providers(tmp_path, monkeypatch, package_name):
    (tmp_path / package_name).mkdir()
    monkeypatch.setattr(dev_index_generator, "GENERATED_BUILD_DOCS_PATH", tmp_path)

    dev_index_generator.generate_index(str(tmp_path / "index.html"))

    assert f"/docs/{package_name}/" in (tmp_path / "index.html").read_text()
