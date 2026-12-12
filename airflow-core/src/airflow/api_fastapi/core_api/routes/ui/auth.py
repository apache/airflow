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

import logging
import time

from fastapi import Depends, HTTPException, status

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.cli_authorization_code import (
    CliAuthorizationCodeUnavailableError,
    is_cli_loopback_redirect_uri,
    issue_cli_authorization_code,
)
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.ui.auth import (
    AuthenticatedMeResponse,
    CliAuthorizeBody,
    CliAuthorizeResponse,
    GenerateTokenBody,
    GenerateTokenResponse,
    MenuItemCollectionResponse,
    TokenType,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import GetUserDep
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.configuration import conf

log = logging.getLogger(__name__)

auth_router = AirflowRouter(tags=["Auth Links"])


@auth_router.get("/auth/menus")
def get_auth_menus(
    user: GetUserDep,
) -> MenuItemCollectionResponse:
    authorized_menu_items = get_auth_manager().get_authorized_menu_items(user=user)
    extra_menu_items = get_auth_manager().get_extra_menu_items(user=user)

    return MenuItemCollectionResponse(
        authorized_menu_items=authorized_menu_items,
        extra_menu_items=extra_menu_items,
    )


@auth_router.get("/auth/me")
def get_current_user_info(
    user: GetUserDep,
    session: SessionDep,
) -> AuthenticatedMeResponse:
    """Convienently get the current authenticated user information."""
    teams = None
    if conf.getboolean("core", "multi_team"):
        teams = sorted(get_auth_manager().get_authorized_teams(user=user, session=session))

    return AuthenticatedMeResponse(
        id=user.get_id(),
        username=user.get_name(),
        display_name=user.get_display_name() or user.get_name(),
        teams=teams,
    )


@auth_router.post("/auth/token", dependencies=[Depends(action_logging())])
def generate_token(
    body: GenerateTokenBody,
    user: GetUserDep,
) -> GenerateTokenResponse:
    """Generate a JWT token for the authenticated user."""
    if body.token_type == TokenType.CLI:
        expiration_seconds = conf.getint("api_auth", "jwt_cli_expiration_time")
    else:
        expiration_seconds = conf.getint("api_auth", "jwt_expiration_time")

    access_token = get_auth_manager().generate_jwt(user, expiration_time_in_seconds=expiration_seconds)

    log.info(
        "User %s generated a %s token (expires in %d seconds)",
        user.get_name(),
        body.token_type.value,
        expiration_seconds,
    )

    return GenerateTokenResponse(
        access_token=access_token,
        token_type=body.token_type,
        expires_in_seconds=expiration_seconds,
    )


@auth_router.post(
    "/auth/cli/authorize",
    dependencies=[Depends(action_logging())],
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_403_FORBIDDEN]),
)
def authorize_cli(
    body: CliAuthorizeBody,
    user: GetUserDep,
) -> CliAuthorizeResponse:
    """
    Approve the browser login a command-line client started, for the authenticated user.

    The CLI token is minted here, as **Generate Token** does, and travels to the client encrypted inside
    the code: the browser hands the code to the client's loopback callback, which redeems it at
    ``POST /api/v2/auth/cli/token``.
    """
    if not is_cli_loopback_redirect_uri(body.redirect_uri):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail="Invalid redirect_uri")
    expiration_seconds = conf.getint("api_auth", "jwt_cli_expiration_time")
    try:
        code = issue_cli_authorization_code(
            # Command-line clients send the token in the Authorization header and no cookies, so they need
            # the self-contained kind; an auth manager that keeps state in cookies, like Keycloak, adds it here.
            cli_token=get_auth_manager().generate_api_jwt(
                user, expiration_time_in_seconds=expiration_seconds
            ),
            token_expires_at=int(time.time()) + expiration_seconds,
            user_name=user.get_name(),
            code_challenge=body.code_challenge,
            redirect_uri=body.redirect_uri,
        )
    except CliAuthorizationCodeUnavailableError as e:
        raise HTTPException(status.HTTP_403_FORBIDDEN, detail=str(e))

    log.info(
        "User %s approved a command-line login with its callback at %s; the token expires in %d seconds",
        user.get_name(),
        body.redirect_uri,
        expiration_seconds,
    )

    return CliAuthorizeResponse(code=code)
