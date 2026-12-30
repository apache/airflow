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
"""
Sphinx extension to show a deprecation banner on every page of a deprecated provider.

The banner itself is in ``docs/sphinx_templates/breadcrumbs.html``, which shadows the template of
``sphinx_airflow_theme`` that every page includes above its content. This extension gives the template the link
to the changelog entry of the documented version.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from docutils import nodes

if TYPE_CHECKING:
    from sphinx.application import Sphinx

CHANGELOG_DOC = "changelog"


def find_changelog_anchor(toc: nodes.Node | None, version: str) -> str:
    """Return the ``#anchor`` of the section of ``version``, or an empty string when there is none."""
    if toc is None:
        return ""
    # Version numbers get generated ids ("id1"), so the anchor cannot be derived from the version.
    return next((ref["anchorname"] for ref in toc.findall(nodes.reference) if ref.astext() == version), "")


def add_changelog_link(
    app: Sphinx, pagename: str, templatename: str, context: dict[str, Any], doctree: nodes.document | None
) -> None:
    anchor = find_changelog_anchor(app.env.tocs.get(CHANGELOG_DOC), app.config.version)
    # On the changelog page itself, pathto returns "#".
    page_url = context["pathto"](CHANGELOG_DOC).removesuffix("#")
    context["deprecated_provider_changelog_url"] = f"{page_url}{anchor}" or "#"


def setup(app: Sphinx) -> dict[str, bool | str]:
    app.connect("html-page-context", add_changelog_link)
    return {"version": "builtin", "parallel_read_safe": True, "parallel_write_safe": True}
