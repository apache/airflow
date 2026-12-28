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
"""Regenerate the HBase Thrift2 bindings from the pinned release IDL"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.request import urlopen

IDL_URL = (
    "https://raw.githubusercontent.com/apache/hbase/rel/2.6.7/"
    "hbase-thrift/src/main/resources/org/apache/hadoop/hbase/thrift2/hbase.thrift"
)
IDL_SHA256 = "dca9d297ba48b4325f1cb6eee055be31c97963ce76c76c5f464912c5f41848a0"
COMPILER_VERSION = "Thrift version 0.16.0"
OUTPUT = (
    Path(__file__).resolve().parents[1]
    / "src/airflow/providers/apache/hbase/hbase_thrift2_generated"
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--thrift", default="thrift", help="Path to the Thrift 0.16.0 compiler")
    args = parser.parse_args()
    version = subprocess.run(
        [args.thrift, "-version"], check=True, capture_output=True, text=True
    ).stdout.strip()
    if version != COMPILER_VERSION:
        raise RuntimeError(f"Expected {COMPILER_VERSION!r}, got {version!r}")

    with urlopen(IDL_URL, timeout=30) as response:
        idl = response.read()
    checksum = hashlib.sha256(idl).hexdigest()
    if checksum != IDL_SHA256:
        raise RuntimeError(f"IDL SHA-256 mismatch: expected {IDL_SHA256}, got {checksum}")

    with tempfile.TemporaryDirectory(prefix="hbase-thrift-") as directory:
        temporary = Path(directory)
        (temporary / "hbase.thrift").write_bytes(idl)
        subprocess.run(
            [args.thrift, "--gen", "py", "-out", ".", "hbase.thrift"],
            cwd=temporary,
            check=True,
        )
        for name in ("THBaseService.py", "ttypes.py", "constants.py", "__init__.py"):
            shutil.copyfile(temporary / "hbase" / name, OUTPUT / name)
    print(f"Generated HBase 2.6.7 bindings in {OUTPUT}")


if __name__ == "__main__":
    main()
