#!/usr/bin/env python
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
# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from common_prek_utils import console, find_import_violations, report_import_violations

NOCHECK_CODE = "DEVC001"


def check_file_for_shared_imports(file_path: Path) -> list[tuple[int, str]]:
    """Return ``(line_num, import_statement)`` for every ``airflow_shared`` import in the file."""
    return find_import_violations(
        file_path,
        is_violating_module=lambda module: module == "airflow_shared" or module.startswith("airflow_shared."),
        nocheck_code=NOCHECK_CODE,
        check_plain_imports=True,
    )


def main():
    parser = argparse.ArgumentParser(description="Check for airflow_shared imports in devel-common files")
    parser.add_argument("files", nargs="*", help="Files to check")
    args = parser.parse_args()

    if not args.files:
        return

    try:
        report_import_violations(
            args.files,
            check_func=check_file_for_shared_imports,
            violation_label="airflow_shared import(s) in devel-common files",
            nocheck_code=NOCHECK_CODE,
        )
    except SystemExit:
        console.print(
            "[yellow]devel-common must use the shared code vendored into the Airflow under test "
            "(airflow._shared / airflow.sdk._shared). Add a version-aware accessor to "
            "tests_common/test_utils/devel_compat.py instead of importing airflow_shared.[/yellow]"
        )
        raise


if __name__ == "__main__":
    main()
    sys.exit(0)
