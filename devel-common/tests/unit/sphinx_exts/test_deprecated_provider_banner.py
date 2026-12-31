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

from types import SimpleNamespace

import pytest
from docutils import nodes

from sphinx_exts.deprecated_provider_banner import add_changelog_link


def build_toc(*entries: tuple[str, str]) -> nodes.bullet_list:
    toc = nodes.bullet_list()
    for title, anchor in entries:
        toc += nodes.list_item("", nodes.paragraph("", "", nodes.reference("", title, anchorname=anchor)))
    return toc


@pytest.mark.parametrize(
    ("tocs", "expected_url"),
    [
        pytest.param(
            {"changelog": build_toc(("Changelog", "#changelog"), ("4.8.0", "#id1"), ("4.7.1", "#id2"))},
            "../changelog.html#id1",
            id="links-to-the-entry-of-the-documented-version",
        ),
        pytest.param(
            {"changelog": build_toc(("Changelog", "#changelog"), ("4.7.1", "#id1"))},
            "../changelog.html",
            id="no-entry-for-the-version-yet",
        ),
        pytest.param({}, "../changelog.html", id="changelog-without-toc"),
    ],
)
def test_add_changelog_link(tocs, expected_url):
    app = SimpleNamespace(env=SimpleNamespace(tocs=tocs), config=SimpleNamespace(version="4.8.0"))
    context = {"pathto": lambda doc: f"../{doc}.html"}

    add_changelog_link(app, "connections/oracle", "page.html", context, None)

    assert context["deprecated_provider_changelog_url"] == expected_url


@pytest.mark.parametrize(
    ("tocs", "expected_url"),
    [
        pytest.param({"changelog": build_toc(("4.8.0", "#id1"))}, "#id1", id="entry"),
        pytest.param({}, "#", id="no-entry"),
    ],
)
def test_add_changelog_link_on_the_changelog_page(tocs, expected_url):
    app = SimpleNamespace(env=SimpleNamespace(tocs=tocs), config=SimpleNamespace(version="4.8.0"))
    context = {"pathto": lambda doc: "#"}

    add_changelog_link(app, "changelog", "page.html", context, None)

    assert context["deprecated_provider_changelog_url"] == expected_url
