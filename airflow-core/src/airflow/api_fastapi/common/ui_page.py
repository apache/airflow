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

import secrets
from typing import TYPE_CHECKING, Any

from airflow.configuration import conf

if TYPE_CHECKING:
    from fastapi import Request
    from fastapi.responses import HTMLResponse
    from fastapi.templating import Jinja2Templates


def render_ui_page(templates: Jinja2Templates, request: Request, context: dict[str, Any]) -> HTMLResponse:
    """
    Render the ``index.html`` of a UI and send the Content Security Policy for it.

    The template puts ``csp_nonce`` on its own script tags. The nonce is new for each response, so
    markup that somebody else gets into the page can't contain it.
    """
    nonce = secrets.token_urlsafe(16)
    policy = conf.get("api", "content_security_policy").strip().replace("{nonce}", nonce)
    return templates.TemplateResponse(
        request,
        "/index.html",
        {**context, "csp_nonce": nonce},
        headers={"Content-Security-Policy": policy} if policy else None,
        media_type="text/html",
    )
