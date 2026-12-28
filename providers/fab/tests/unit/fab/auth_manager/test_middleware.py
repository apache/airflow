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

from unittest.mock import create_autospec, patch

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response

from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.api_fastapi.core_api import security as core_api_security
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.auth_manager.middleware import FabAuthRolePublicMiddleware
from airflow.providers.fab.auth_manager.models.anonymous_user import AnonymousUser


async def _call_next(request: Request) -> Response:
    return Response()


@pytest.mark.asyncio
class TestFabAuthRolePublicMiddleware:
    def _make_request(self, headers: dict | None = None, cookies: dict | None = None) -> Request:
        raw_headers = [(name.encode(), value.encode()) for name, value in (headers or {}).items()]
        if cookies:
            raw_headers.append((b"cookie", "; ".join(f"{k}={v}" for k, v in cookies.items()).encode()))
        return Request({"type": "http", "headers": raw_headers})

    @patch("airflow.providers.fab.auth_manager.middleware.get_auth_manager", autospec=True)
    async def test_sets_public_user_when_no_auth_present(self, mock_get_auth_manager):
        public_user = AnonymousUser()
        auth_manager = create_autospec(FabAuthManager, instance=True)
        auth_manager.build_public_user.return_value = public_user
        mock_get_auth_manager.return_value = auth_manager

        middleware = FabAuthRolePublicMiddleware(app=Starlette())
        request = self._make_request()
        call_next = create_autospec(_call_next, return_value=Response())

        await middleware.dispatch(request, call_next)

        assert request.state.user is public_user

        trusted_marker = getattr(
            core_api_security,
            "USER_INJECTED_BY_TRUSTED_MIDDLEWARE",
            None,
        )

        if trusted_marker is not None:
            assert request.state.user_authenticated_via is trusted_marker
        else:
            assert not hasattr(request.state, "user_authenticated_via")

        auth_manager.build_public_user.assert_awaited_once_with()
        call_next.assert_awaited_once_with(request)

    @patch("airflow.providers.fab.auth_manager.middleware.get_auth_manager", autospec=True)
    async def test_skips_when_authorization_header_present(self, mock_get_auth_manager):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        mock_get_auth_manager.return_value = auth_manager

        middleware = FabAuthRolePublicMiddleware(app=Starlette())
        request = self._make_request(headers={"authorization": "Bearer real-token"})
        call_next = create_autospec(_call_next, return_value=Response())

        await middleware.dispatch(request, call_next)

        auth_manager.build_public_user.assert_not_awaited()
        assert not hasattr(request.state, "user")

    @patch("airflow.providers.fab.auth_manager.middleware.get_auth_manager", autospec=True)
    async def test_skips_when_jwt_cookie_present(self, mock_get_auth_manager):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        mock_get_auth_manager.return_value = auth_manager

        middleware = FabAuthRolePublicMiddleware(app=Starlette())
        request = self._make_request(cookies={COOKIE_NAME_JWT_TOKEN: "cookie-token"})
        call_next = create_autospec(_call_next, return_value=Response())

        await middleware.dispatch(request, call_next)

        auth_manager.build_public_user.assert_not_awaited()

    @patch("airflow.providers.fab.auth_manager.middleware.get_auth_manager", autospec=True)
    async def test_does_nothing_when_auth_manager_has_no_public_user(self, mock_get_auth_manager):
        auth_manager = create_autospec(FabAuthManager, instance=True)
        auth_manager.build_public_user.return_value = None
        mock_get_auth_manager.return_value = auth_manager

        middleware = FabAuthRolePublicMiddleware(app=Starlette())
        request = self._make_request()
        call_next = create_autospec(_call_next, return_value=Response())

        await middleware.dispatch(request, call_next)

        assert not hasattr(request.state, "user")
        call_next.assert_awaited_once_with(request)
