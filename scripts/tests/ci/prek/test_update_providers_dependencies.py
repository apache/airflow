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

from ci.prek import update_providers_dependencies


def test_find_all_providers_descends_to_nested_providers(tmp_path, monkeypatch):
    for provider_dir in ("oracle", "oracle/oracledb"):
        (tmp_path / provider_dir / "src").mkdir(parents=True)
        (tmp_path / provider_dir / "src" / "module.py").touch()
        (tmp_path / provider_dir / "provider.yaml").write_text("state: ready\n")
        (tmp_path / provider_dir / "pyproject.toml").touch()
    (tmp_path / "oracle" / "docs").mkdir()
    (tmp_path / "oracle" / "docs" / "conf.py").touch()
    provider_files = []
    monkeypatch.setattr(update_providers_dependencies, "AIRFLOW_PROVIDERS_ROOT_PATH", tmp_path)
    monkeypatch.setattr(update_providers_dependencies, "PROVIDERS", set())
    monkeypatch.setattr(update_providers_dependencies, "PYPROJECT_TOML_CONTENT", {})
    monkeypatch.setattr(update_providers_dependencies, "ALL_PROVIDERS", {})
    monkeypatch.setattr(update_providers_dependencies, "ALL_PROVIDER_FILES", provider_files)

    update_providers_dependencies.find_all_providers_and_provider_files()

    assert {"oracle", "oracle.oracledb"} == update_providers_dependencies.PROVIDERS
    assert sorted(provider_files) == [
        tmp_path / "oracle" / "oracledb" / "src" / "module.py",
        tmp_path / "oracle" / "src" / "module.py",
    ]
