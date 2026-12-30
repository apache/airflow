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

from io import BytesIO, StringIO

import pytest
import yaml as pyyaml

from airflow.utils import yaml


@pytest.mark.parametrize("use_c_dumper", [True, False], ids=["libyaml", "python"])
@pytest.mark.parametrize(
    ("stream_type", "encoding", "expected"),
    [(StringIO, None, "key: value\n"), (BytesIO, "utf-8", b"key: value\n")],
    ids=["text", "binary"],
)
def test_dump_to_positional_stream(monkeypatch, use_c_dumper, stream_type, encoding, expected):
    if use_c_dumper:
        if not hasattr(pyyaml, "CSafeDumper"):
            pytest.skip("libyaml is not available")
    else:
        monkeypatch.delattr(pyyaml, "CSafeDumper", raising=False)

    stream = stream_type()

    assert yaml.dump({"key": "value"}, stream, encoding=encoding) is None
    assert stream.getvalue() == expected
