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

import asyncio
import io
import json
import subprocess
import sys
from unittest import mock

from onepassword.secrets import Secrets
from onepassword.types import ResolveAllResponse, ResolveReferenceErrorTypes

from airflow.providers.onepassword import _sdk_helper
from airflow.providers.onepassword.secrets import onepassword as backend_module


def test_simplify_real_sdk_response():
    response = ResolveAllResponse.model_validate(
        {
            "individualResponses": {
                "op://v/i/value": {"content": {"secret": "s", "itemId": "i", "vaultId": "v"}},
                "op://v/i/port": {"error": {"type": "fieldNotFound"}},
            }
        }
    )
    assert _sdk_helper.simplify(response) == {
        "op://v/i/value": {"secret": "s"},
        "op://v/i/port": {"error": "fieldNotFound"},
    }


def test_error_types_the_backend_relies_on_exist_in_the_sdk():
    known = {variant.value for variant in ResolveReferenceErrorTypes}
    assert known >= backend_module._NOT_FOUND | {"vaultNotFound"}


def test_failure_redacts_the_token():
    failure = _sdk_helper._failure(ValueError("bad token ops_secret here"), "ops_secret")
    assert failure == {"error": "bad token *** here", "error_type": "ValueError"}


def test_failure_without_a_token_leaves_the_message_alone():
    assert _sdk_helper._failure(ValueError("abc"), "")["error"] == "abc"


def test_serve_answers_each_request_line(monkeypatch):
    reference = "op://v/i/value"
    response = ResolveAllResponse.model_validate(
        {"individualResponses": {reference: {"content": {"secret": "s", "itemId": "i", "vaultId": "v"}}}}
    )
    client = mock.Mock(spec=["secrets"])
    client.secrets = mock.create_autospec(Secrets, instance=True)
    client.secrets.resolve_all.side_effect = [response, RuntimeError("no ops_secret")]
    monkeypatch.setattr(sys, "stdin", io.StringIO(f"{json.dumps([reference])}\n[]\n"))
    out = io.StringIO()
    with mock.patch.object(_sdk_helper.Client, "authenticate", autospec=True, return_value=client) as login:
        asyncio.run(_sdk_helper._serve(out, "ops_secret"))

    assert login.call_args.kwargs["auth"] == "ops_secret"
    assert [json.loads(line) for line in out.getvalue().splitlines()] == [
        {"ready": True},
        {"ok": {reference: {"secret": "s"}}},
        {"error": "no ***", "error_type": "RuntimeError"},
    ]
    assert [call.args for call in client.secrets.resolve_all.await_args_list] == [([reference],), ([],)]


def test_malformed_token_is_reported_on_the_protocol_channel(monkeypatch):
    token = "ops_not-a-real-token"
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", token)
    result = subprocess.run(
        [sys.executable, "-P", _sdk_helper.__file__],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    (line,) = result.stdout.splitlines()
    assert "error" in json.loads(line)
    assert token not in result.stdout + result.stderr
