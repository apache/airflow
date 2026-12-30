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
"""The shared review section must stay identical in the Go, Java and TypeScript SDK AGENTS.md files."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
REFERENCE = "go-sdk/AGENTS.md"
OTHERS = ["java-sdk/AGENTS.md", "ts-sdk/AGENTS.md"]
SHARED_SECTION = re.compile(r"^## Shared review conventions\n.*?(?=^## |\Z)", re.DOTALL | re.MULTILINE)


def shared_section(text: str) -> str:
    """Return the shared review section of an AGENTS.md text, without trailing whitespace."""
    sections = SHARED_SECTION.findall(text)
    if len(sections) != 1:
        raise ValueError(f"Expected exactly one shared review section, found {len(sections)}")
    return sections[0].rstrip()


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(
            "# Go\n\n## Shared review conventions\n\n- Rule.\n\n## Go SDK\n\n- Go rule.\n",
            "## Shared review conventions\n\n- Rule.",
            id="followed-by-section",
        ),
        pytest.param(
            "# Go\n\n## Go SDK\n\n- Go rule.\n\n## Shared review conventions\n\n- Rule.\n\n",
            "## Shared review conventions\n\n- Rule.",
            id="at-end-of-file",
        ),
    ],
)
def test_shared_section_returns_section(text, expected):
    assert shared_section(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("# Go\n\n## Go SDK\n\n- Go rule.\n", id="missing"),
        pytest.param(
            "## Shared review conventions\n\n- A.\n\n## Shared review conventions\n\n- B.\n",
            id="duplicated",
        ),
    ],
)
def test_shared_section_rejects_missing_or_duplicated(text):
    with pytest.raises(ValueError, match="exactly one shared review section"):
        shared_section(text)


@pytest.mark.parametrize("path", OTHERS)
def test_shared_section_matches_go_sdk(path):
    expected = shared_section((ROOT / REFERENCE).read_text())
    assert shared_section((ROOT / path).read_text()) == expected, (
        f"The shared review section in {path} differs from {REFERENCE}. Make it identical in all three files."
    )
