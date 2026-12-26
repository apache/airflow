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

import io
import sys
from pathlib import Path

from sphinx.application import Sphinx

SPHINX_EXTS_PATH = Path(__file__).parents[3] / "src" / "sphinx_exts"
if SPHINX_EXTS_PATH.as_posix() not in sys.path:
    # The extensions are loaded by Sphinx from this directory and import each other by bare name.
    sys.path.append(SPHINX_EXTS_PATH.as_posix())

INDEX_RST = """\
Config
======

.. _config:core__executor:

[core] executor
===============

The :config:`[core] executor` option.
"""

INVALID_RST = """\
Config
======

The :config:`core.executor` option.
"""


def _build(tmp_path: Path, source: str) -> tuple[str, str]:
    """Build the project and return the warnings and the index HTML."""
    src = tmp_path / "src"
    src.mkdir()
    (src / "conf.py").write_text('extensions = ["docroles"]\n')
    (src / "index.rst").write_text(source)
    warnings = io.StringIO()
    app = Sphinx(
        srcdir=src,
        confdir=src,
        outdir=tmp_path / "out",
        doctreedir=tmp_path / "doctrees",
        buildername="html",
        status=None,
        warning=warnings,
        freshenv=True,
    )
    app.build()
    html = (tmp_path / "out" / "index.html").read_text()
    return warnings.getvalue(), html


def test_config_role_links_to_the_option(tmp_path):
    warnings, html = _build(tmp_path, INDEX_RST)

    assert 'href="#config-core-executor"' in html
    assert "undefined label" not in warnings


def test_config_role_rejects_an_invalid_reference(tmp_path):
    warnings, _ = _build(tmp_path, INVALID_RST)

    assert 'expected "[section] option"' in warnings
