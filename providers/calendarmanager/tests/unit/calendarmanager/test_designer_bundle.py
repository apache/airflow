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
"""The committed JavaScript bundle is the one built from the committed React sources."""

from __future__ import annotations

import hashlib
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[3]  # the provider's root folder
PACKAGE = ROOT / "src" / "airflow" / "providers" / "calendarmanager"
FRONTEND = PACKAGE / "plugins" / "www"
STATIC = FRONTEND / "dist"
# The bundle is built, not committed: by `pnpm build` in plugins/www, or Airflow's compile-calendarmanager-assets hook.
built = pytest.mark.skipif(not (STATIC / "main.js").exists(), reason="plugins/www has not been built")


def source_hash() -> str:
    """The same hash as plugins/www/stamp.mjs: for each file, its path, NUL, its content, NUL (directories depth-first, names in code-point order)."""
    frontend = FRONTEND
    ordered: list[pathlib.Path] = []

    def walk(directory: pathlib.Path):
        for entry in sorted(directory.iterdir(), key=lambda p: p.name):
            walk(entry) if entry.is_dir() else ordered.append(entry)

    walk(frontend / "src")
    ordered += [frontend / "package.json", frontend / "vite.config.ts", frontend / "tsconfig.json"]
    digest = hashlib.sha256()
    for path in ordered:
        digest.update(path.relative_to(frontend).as_posix().encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()


@built
def test_the_bundle_was_built_from_the_current_sources():
    stamp = (STATIC / "source.sha256").read_text().strip()
    assert stamp == source_hash(), (
        "plugins/www was changed after the last build: run `pnpm build` in plugins/www"
    )


@built
def test_the_bundle_is_a_umd_file_that_exposes_airflowplugin_and_uses_airflows_react():
    bundle = (STATIC / "main.js").read_text()
    assert "AirflowPlugin" in bundle
    assert 'require("react")' in bundle
    assert "ReactJSXRuntime" in bundle
    assert "react.production" not in bundle
    assert "scheduler" not in bundle.lower()[:2000]
    # Chakra UI is bundled (as in Airflow's React plugin template); React itself must not be
    assert len(bundle) < 600_000


@built
def test_the_bundle_does_not_reach_the_network_except_its_own_api():
    import re

    bundle = (STATIC / "main.js").read_text()
    assert not re.search(r"https?://(?!www\.w3\.org)", bundle), "the page must not load anything from outside"
    assert "timetable-designer/api/" in bundle


def test_the_code_the_page_tells_users_to_paste_is_valid_and_imports_from_this_provider():
    """The snippet in model.ts once kept the pre-provider module path; its imports must work as shown."""
    import re

    model = (FRONTEND / "src" / "model.ts").read_text()
    body = re.search(r"export const snippet = .*?`(.*?)`;", model, re.S).group(1)
    code = body.replace("\\n", "\n").replace('${name || "your_schedule_name"}', "my_schedule")
    compile(code, "snippet", "exec")  # valid Python
    imports = "\n".join(line for line in code.splitlines() if line.startswith(("import ", "from ")))
    assert "airflow.providers.calendarmanager.timetables.named_schedule" in imports
    exec(compile(imports, "snippet-imports", "exec"), {})
