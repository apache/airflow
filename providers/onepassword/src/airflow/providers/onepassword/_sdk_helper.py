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
Helper process that owns the 1Password SDK.

The SDK's native core starts runtime threads on first use, and a request made in a forked
child of a process that already used the SDK never returns. Airflow forks its task and
Dag-parsing processes, so the secrets backend keeps the SDK out of Airflow's processes and
talks to this helper over pipes instead. It is run as a script, not imported.

Protocol, one JSON document per line:

* helper, once: ``{"ready": true}`` or ``{"error": str, "error_type": str}``
* parent: ``["op://vault/item/field", ...]``
* helper: ``{"ok": {reference: {"secret": str} | {"error": str}}}`` or
  ``{"error": str, "error_type": str}``

The credential arrives in environment variables (``OP_SERVICE_ACCOUNT_TOKEN``), never on the
command line. ``_authenticate`` is the only place that knows the authentication method.
The helper exits when its stdin closes.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import IO, Any

from onepassword import Client


def _send(out: IO[str], payload: dict[str, Any]) -> None:
    out.write(json.dumps(payload) + "\n")
    out.flush()


def _failure(error: Exception, token: str) -> dict[str, str]:
    message = str(error).replace(token, "***") if token else str(error)
    return {"error": message, "error_type": type(error).__name__}


def simplify(response: Any) -> dict[str, dict[str, str]]:
    """Reduce the SDK's ``ResolveAllResponse`` to what the backend needs."""
    result: dict[str, dict[str, str]] = {}
    for reference, item in response.individual_responses.items():
        if item.content is not None:
            result[reference] = {"secret": item.content.secret}
        else:
            error_type = item.error.type if item.error is not None else "other"
            result[reference] = {"error": str(getattr(error_type, "value", error_type))}
    return result


async def _authenticate(token: str) -> Client:
    # A service account token is the only method the Python SDK offers for unattended use.
    # 1Password's workload identity (Credential Broker, OIDC) is in public preview and, as of
    # onepassword-sdk 0.5.0, exposed by the JavaScript SDK only. When the Python SDK adds it,
    # it belongs here, with a matching ``_Credential`` in ``secrets/onepassword.py``.
    return await Client.authenticate(
        auth=token,
        integration_name="apache-airflow",
        integration_version=os.environ.get("AIRFLOW_ONEPASSWORD_PROVIDER_VERSION", "unknown"),
    )


async def _serve(out: IO[str], token: str) -> None:
    try:
        client = await _authenticate(token)
    except Exception as e:
        _send(out, _failure(e, token))
        return
    _send(out, {"ready": True})

    for line in sys.stdin:
        try:
            response = await client.secrets.resolve_all(json.loads(line))
            _send(out, {"ok": simplify(response)})
        except Exception as e:
            _send(out, _failure(e, token))


def main() -> None:
    token = os.environ.get("OP_SERVICE_ACCOUNT_TOKEN", "")
    # Keep the protocol channel private: anything the SDK prints goes to stderr instead.
    with os.fdopen(os.dup(sys.stdout.fileno()), "w") as out:
        os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
        asyncio.run(_serve(out, token))


if __name__ == "__main__":
    main()
