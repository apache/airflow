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

import posixpath
from collections.abc import Callable, Coroutine, Iterable
from contextlib import suppress
from typing import TYPE_CHECKING, Annotated, Any, Literal, ParamSpec, cast
from urllib.parse import ParseResult, unquote, urljoin, urlparse

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer, OAuth2PasswordBearer
from itsdangerous import BadSignature, URLSafeSerializer
from jwt import ExpiredSignatureError, InvalidTokenError
from pydantic import NonNegativeInt, TypeAdapter, ValidationError
from sqlalchemy import Boolean, Integer, String, and_, any_, bindparam, exists, false, or_, select
from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, defer, joinedload, selectinload
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.sqltypes import NullType
from starlette.concurrency import run_in_threadpool
from starlette.requests import cookie_parser

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.base_auth_manager import (
    COOKIE_NAME_JWT_TOKEN,
    BaseAuthManager,
)
from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.api_fastapi.auth.managers.models.batch_apis import (
    IsAuthorizedConnectionRequest,
    IsAuthorizedDagRequest,
    IsAuthorizedPoolRequest,
    IsAuthorizedVariableRequest,
)
from airflow.api_fastapi.auth.managers.models.resource_details import (
    AccessView,
    AssetAliasDetails,
    AssetDetails,
    ConfigurationDetails,
    ConnectionDetails,
    DagAccessEntity,
    DagDetails,
    PoolDetails,
    VariableDetails,
)
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.base import OrmClause
from airflow.api_fastapi.core_api.datamodels.assets import CreateAssetEventsBody
from airflow.api_fastapi.core_api.datamodels.common import (
    BulkAction,
    BulkActionOnExistence,
    BulkBody,
    BulkCreateAction,
    BulkDeleteAction,
    BulkUpdateAction,
)
from airflow.api_fastapi.core_api.datamodels.connections import ConnectionBody
from airflow.api_fastapi.core_api.datamodels.dag_run import BulkDAGRunBody, BulkDAGRunClearBody
from airflow.api_fastapi.core_api.datamodels.dags import BulkDAGBody
from airflow.api_fastapi.core_api.datamodels.pools import PoolBody
from airflow.api_fastapi.core_api.datamodels.variables import VariableBody
from airflow.configuration import conf
from airflow.models import Connection, Pool, Variable
from airflow.models.asset import AssetEvent, AssetModel, AssetWatcherModel
from airflow.models.backfill import Backfill
from airflow.models.dag import DagModel, DagRun, DagTag
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagwarning import DagWarning
from airflow.models.errors import ParseImportError
from airflow.models.log import Log
from airflow.models.taskinstance import TaskInstance as TI
from airflow.models.team import Team, dag_bundle_team_association_table
from airflow.models.trigger import Trigger, TriggerKind
from airflow.models.xcom import XComModel
from airflow.utils.session import create_session_async

if TYPE_CHECKING:
    from sqlalchemy.sql import Select
    from sqlalchemy.sql.compiler import SQLCompiler

    from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod


def auth_manager_from_app(request: Request) -> BaseAuthManager:
    """
    FastAPI dependency resolver that returns the shared AuthManager instance from app.state.

    This ensures that all API routes using AuthManager via dependency injection receive the same
    singleton instance that was initialized at app startup.
    """
    return request.app.state.auth_manager


AuthManagerDep = Annotated[BaseAuthManager, Depends(auth_manager_from_app)]

auth_description = (
    "To authenticate Airflow API requests, clients must include a JWT (JSON Web Token) in "
    "the Authorization header of each request. This token is used to verify the identity of "
    "the client and ensure that they have the appropriate permissions to access the "
    "requested resources. "
    "You can use the endpoint ``POST /auth/token`` in order to generate a JWT token. "
    "Upon successful authentication, the server will issue a JWT token that contains the necessary "
    "information (such as user identity and scope) to authenticate subsequent requests. "
    "To learn more about Airflow public API authentication, please read https://airflow.apache.org/docs/apache-airflow/stable/security/api.html."
)
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token", description=auth_description, auto_error=False)
bearer_scheme = HTTPBearer(auto_error=False)

MAP_BULK_ACTION_TO_AUTH_METHOD: dict[BulkAction, ResourceMethod] = {
    BulkAction.CREATE: "POST",
    BulkAction.DELETE: "DELETE",
    BulkAction.UPDATE: "PUT",
}

# Returned in place of content produced for a whole source file when the caller cannot read every
# Dag the file defines.
REDACTED_FILE_CONTENT = "REDACTED - you do not have read permission on all Dags in the file"


async def resolve_user_from_token(token_str: str | None) -> BaseUser:
    if not token_str:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")

    try:
        return await get_auth_manager().get_user_from_token(token_str)
    except ExpiredSignatureError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token Expired")
    except InvalidTokenError:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid JWT token")


# Sentinel marker that designates a `request.state.user` value as having come from a
# trusted, in-tree authentication code path (currently only `JWTRefreshMiddleware`).
# `get_user()` only honours `request.state.user` when this sentinel is also present
# at `request.state.user_authenticated_via`. This is defense-in-depth against an
# accidental `request.state.user = ...` assignment in unrelated middleware (a typo,
# a third-party plugin, a fixture leaked into production); it does NOT defend against
# a malicious in-process plugin that imports the sentinel and sets it itself, since
# plugins are trusted code in Airflow's security model — the goal is to keep an
# accidental write from silently bypassing JWT validation.
USER_INJECTED_BY_TRUSTED_MIDDLEWARE = object()

MAX_TOKENS_REVOKED_PER_LOGOUT = 5


def get_token_cookies(request: Request) -> list[str]:
    """
    Return every ``_token`` cookie the request carries, in the order the browser sent them.

    A browser holding ``_token`` cookies for several paths, for example one at ``/`` left from before
    Airflow moved behind a subpath and one at the subpath, sends them all, longest path first. We can't
    use ``request.cookies`` because Starlette only keeps the last one.
    """
    return [
        value
        for header in request.headers.getlist("cookie")
        for chunk in header.split(";")
        for name, value in cookie_parser(chunk).items()
        if name == COOKIE_NAME_JWT_TOKEN
    ]


def get_token_cookie(request: Request) -> str | None:
    """Return the ``_token`` cookie of the most specific path, the one set for this Airflow."""
    return next(iter(get_token_cookies(request)), None)


async def get_user(
    request: Request,
    # Kept for the OpenAPI security spec so ``/docs`` still renders the OAuth2 password
    # login form. It resolves to the same ``Authorization: Bearer`` header
    # ``bearer_scheme`` reads, so the value is unused at runtime.
    _oauth_token: str | None = Depends(oauth2_scheme),
    bearer_credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> BaseUser:
    # An explicitly supplied credential always wins over the ambient session cookie.
    if bearer_credentials and bearer_credentials.scheme.lower() == "bearer":
        return await resolve_user_from_token(bearer_credentials.credentials)

    # No explicit credential on this request, so the cookie is the caller's identity.
    # A user might have been already built by a trusted in-tree middleware (currently
    # only `JWTRefreshMiddleware`); if so, it is stored in `request.state.user` AND
    # `request.state.user_authenticated_via` is set to the trust sentinel above.
    # Honour the cached user only when both are present, so a stray `state.user`
    # assignment from unrelated middleware can't bypass JWT validation.
    user: BaseUser | None = getattr(request.state, "user", None)
    trust_marker = getattr(request.state, "user_authenticated_via", None)
    if user and trust_marker is USER_INJECTED_BY_TRUSTED_MIDDLEWARE:
        return user
    return await resolve_user_from_token(get_token_cookie(request))


async def get_optional_user(
    request: Request,
    bearer_credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> BaseUser | None:
    """Return the authenticated user, or ``None`` when the request is unauthenticated."""
    try:
        return await get_user(request, _oauth_token=None, bearer_credentials=bearer_credentials)
    except HTTPException as error:
        # Missing or expired credentials raise 401, while an invalid JWT raises 403; both
        # are unauthenticated here so invalid cookies are redirected and cleared.
        if error.status_code not in {status.HTTP_401_UNAUTHORIZED, status.HTTP_403_FORBIDDEN}:
            raise
        return None


def collect_request_tokens(
    request: Request,
    bearer_credentials: HTTPAuthorizationCredentials | None,
) -> list[str]:
    """
    Return every distinct credential presented on this request, in precedence order.

    Logout uses this rather than reproducing the single-credential choice
    :func:`get_user` makes. Revoking only the precedence-selected credential would leave
    any other one the caller presented still valid after they asked to be logged out,
    and which credential "wins" is a question about *authentication* that should not
    decide what a logout terminates.
    """
    candidates: list[str | None] = []
    if bearer_credentials and bearer_credentials.scheme.lower() == "bearer":
        candidates.append(bearer_credentials.credentials)
    candidates.extend(get_token_cookies(request))

    tokens: list[str] = []
    for candidate in candidates:
        if candidate and candidate not in tokens:
            tokens.append(candidate)
    # Logout needs no authentication, so a crafted Cookie header could otherwise make it validate
    # hundreds of tokens. A browser sends one ``_token`` per cookie path, a handful at most.
    return tokens[:MAX_TOKENS_REVOKED_PER_LOGOUT]


GetUserDep = Annotated[BaseUser, Depends(get_user)]


def _get_dag_id_from_request(request: Request) -> str | None:
    dag_id = request.path_params.get("dag_id") or request.query_params.get("dag_id")
    return dag_id if dag_id != "~" else None


def requires_access_dag(
    method: ResourceMethod,
    access_entity: DagAccessEntity | None = None,
    param_dag_id: str | None = None,
) -> Callable[[Request, BaseUser], None]:
    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        # Required for the closure to capture the dag_id but still be able to mutate it.
        # Prevent from using a nonlocal statement causing test failures.
        dag_id = param_dag_id
        if dag_id is None:
            dag_id = _get_dag_id_from_request(request)

        team_name = DagModel.get_team_name(dag_id) if dag_id else None

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_dag(
                method=method,
                access_entity=access_entity,
                details=DagDetails(id=dag_id, team_name=team_name),
                user=user,
            )
        )

    return inner


def requires_access_dag_from_file_token(
    method: ResourceMethod,
) -> Callable[[str, Request, BaseUser, Session], None]:
    """
    Authorize the caller against the DAGs referenced by a signed ``file_token``.

    For ``file_token`` based endpoints (such as ``reparse``), the token is resolved to its referenced file, and authorization is performed against exactly the DAGs defined in that file, never against a request parameter.
    """

    def inner(
        file_token: str,
        request: Request,
        user: GetUserDep,
        session: SessionDep,
    ) -> None:
        try:
            payload = URLSafeSerializer(request.app.state.secret_key).loads(file_token)
        except BadSignature:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "File not found")

        dag_ids = list(
            session.scalars(
                select(DagModel.dag_id).where(
                    DagModel.bundle_name == payload["bundle_name"],
                    DagModel.relative_fileloc == payload["relative_fileloc"],
                )
            )
        )
        if not dag_ids:
            # A file with an import error has no registered Dag to authorize per-Dag against, so
            # reparsing it is gated on the dedicated ``REPARSE_ALL`` permission -- admin-by-default,
            # scoped to the file's team via its bundle -- rather than on the permission to view
            # import errors. Reparse is an action, so it must not ride on being able to see the error.
            # The auth check runs before the existence check so an unauthorized caller cannot tell a
            # file with an import error apart from one Airflow has never heard of.
            team_name = (
                DagBundleModel.get_team_name(payload["bundle_name"], session=session)
                if payload["bundle_name"]
                else None
            )
            if not get_auth_manager().authorize_view(
                access_view=AccessView.REPARSE_ALL, user=user, team_name=team_name
            ):
                raise HTTPException(
                    status.HTTP_403_FORBIDDEN,
                    "You do not have permission to reparse files with no registered Dag",
                )
            has_import_error = session.scalar(
                select(ParseImportError.id).where(
                    ParseImportError.bundle_name == payload["bundle_name"],
                    ParseImportError.filename == payload["relative_fileloc"],
                )
            )
            if has_import_error is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "File not found")
            return

        dag_id_to_team = DagModel.get_dag_id_to_team_name_mapping(dag_ids, session=session)
        requests: list[IsAuthorizedDagRequest] = [
            {"method": method, "details": DagDetails(id=dag_id, team_name=dag_id_to_team.get(dag_id))}
            for dag_id in dag_ids
        ]
        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_dag(requests, user=user),
        )

    return inner


class _InFilter(ColumnElement[bool]):
    """
    Dialect-aware membership predicate equivalent to ``column.in_(values)``.

    On PostgreSQL, binds ``values`` as a single ``ARRAY`` parameter via ``= ANY(...)``
    so filtering on more than 65,535 authorized DAGs or assets does not exceed the
    PostgreSQL extended-query bind-parameter limit. On other dialects, compiles as a
    standard ``IN`` clause.
    """

    type = Boolean()
    inherit_cache = False

    def __init__(self, column: ColumnElement[Any], values: Iterable[Any]) -> None:
        self.column = column
        self.values = list(values)


@compiles(_InFilter)
def _compile_in_filter_default(element: _InFilter, compiler: SQLCompiler, **kw: Any) -> str:
    if not element.values:
        return compiler.process(false(), **kw)
    return compiler.process(element.column.in_(element.values), **kw)


@compiles(_InFilter, "postgresql")
def _compile_in_filter_postgresql(element: _InFilter, compiler: SQLCompiler, **kw: Any) -> str:
    if not element.values:
        return compiler.process(false(), **kw)
    elem_type = element.column.type
    if isinstance(elem_type, NullType):
        elem_type = Integer() if isinstance(element.values[0], int) else String()
    param = bindparam(None, value=element.values, type_=PG_ARRAY(elem_type), unique=True)
    return compiler.process(element.column == any_(param), **kw)


def in_filter(column: ColumnElement[Any], values: Iterable[Any] | None) -> ColumnElement[bool]:
    """Build a scalable membership filter safe for >65,535 values on PostgreSQL."""
    if not values:
        return false()
    values_list = list(values)
    if len(values_list) <= 1000:
        return column.in_(values_list)
    return _InFilter(column, values_list)


class PermittedDagFilter(OrmClause[set[str]]):
    """A parameter that filters the permitted dags for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(DagModel.dag_id, self.value))


class PermittedDagRunFilter(PermittedDagFilter):
    """A parameter that filters the permitted dag runs for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(DagRun.dag_id, self.value))


class PermittedDagWarningFilter(PermittedDagFilter):
    """A parameter that filters the permitted dag warnings for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(DagWarning.dag_id, self.value))


class PermittedEventLogFilter(PermittedDagFilter):
    """A parameter that filters the permitted event logs for the user."""

    def __init__(self, value: set[str] | None = None, *, include_non_dag_logs: bool = False):
        super().__init__(value)
        self.include_non_dag_logs = include_non_dag_logs

    def to_orm(self, select: Select) -> Select:
        permitted_dag_logs = in_filter(Log.dag_id, self.value)
        if not self.include_non_dag_logs:
            return select.where(permitted_dag_logs)
        # Event logs not related to a Dag have dag_id as None. They record Connection,
        # Variable, Pool, … operations, so they carry no per-Dag key to authorize on and
        # are gated on ``AccessView.AUDIT_LOGS_ALL`` instead of Dag-level audit access.
        # Filtering here rather than after the fact keeps unauthorized rows out of the
        # count and pagination too, so their existence does not leak either.
        return select.where(or_(permitted_dag_logs, Log.dag_id.is_(None)))


class PermittedAssetEventFilter(PermittedDagFilter):
    """A parameter that filters asset events to those produced by Dags the user may read."""

    def to_orm(self, select: Select) -> Select:
        # Asset events created through the API, or emitted by a watcher, have no source Dag.
        # They carry no per-Dag key to authorize on, so they stay visible to any caller who
        # may read assets; only events produced by a Dag's task are scoped to that Dag's
        # readability. Filtering here rather than after the fact keeps unauthorized rows out
        # of the count and pagination too, so their existence does not leak either.
        return select.where(
            or_(
                in_filter(AssetEvent.source_dag_id, self.value),
                AssetEvent.source_dag_id.is_(None),
            )
        )


class PermittedTIFilter(PermittedDagFilter):
    """A parameter that filters the permitted task instances for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(TI.dag_id, self.value))


class PermittedXComFilter(PermittedDagFilter):
    """A parameter that filters the permitted XComs for the user."""

    def __init__(self, value: set[str] | None = None, *, entity=XComModel):
        super().__init__(value)
        self.entity = entity

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(self.entity.dag_id, self.value))


class PermittedTagFilter(PermittedDagFilter):
    """A parameter that filters the permitted dag tags for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(DagTag.dag_id, self.value))


class PermittedDagVersionFilter(PermittedDagFilter):
    """A parameter that filters the permitted dag versions for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(DagVersion.dag_id, self.value))


class PermittedBackfillFilter(PermittedDagFilter):
    """A parameter that filters the permitted backfills for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(Backfill.dag_id, self.value))


class PermittedDagBundleFilter(OrmClause[set[str | None]]):
    """
    A parameter that filters Dag bundles to the teams the user may read them for.

    ``value`` holds those team names, with ``None`` standing for bundles with no team. A ``None``
    value leaves every bundle in.
    """

    def to_orm(self, statement: Select) -> Select:
        if self.value is None:
            return statement
        team_bundle_names = select(dag_bundle_team_association_table.c.dag_bundle_name)
        conditions = []
        if team_names := {team_name for team_name in self.value if team_name is not None}:
            conditions.append(
                DagBundleModel.name.in_(
                    team_bundle_names.where(dag_bundle_team_association_table.c.team_name.in_(team_names))
                )
            )
        if None in self.value:
            conditions.append(DagBundleModel.name.not_in(team_bundle_names))
        return statement.where(or_(false(), *conditions))


def permitted_dag_filter_factory(
    method: ResourceMethod, filter_class=PermittedDagFilter
) -> Callable[[BaseUser, BaseAuthManager], PermittedDagFilter]:
    """
    Create a callable for Depends in FastAPI that returns a filter of the permitted dags for the user.

    :param method: whether filter readable or writable.
    :return: The callable that can be used as Depends in FastAPI.
    """

    def depends_permitted_dags_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedDagFilter:
        authorized_dags: set[str] = auth_manager.get_authorized_dag_ids(user=user, method=method)
        return filter_class(authorized_dags)

    return depends_permitted_dags_filter


EditableDagsFilterDep = Annotated[PermittedDagFilter, Depends(permitted_dag_filter_factory("PUT"))]
ReadableDagsFilterDep = Annotated[PermittedDagFilter, Depends(permitted_dag_filter_factory("GET"))]
ReadableDagRunsFilterDep = Annotated[
    PermittedDagRunFilter, Depends(permitted_dag_filter_factory("GET", PermittedDagRunFilter))
]
ReadableAssetEventsFilterDep = Annotated[
    PermittedAssetEventFilter, Depends(permitted_dag_filter_factory("GET", PermittedAssetEventFilter))
]
ReadableDagWarningsFilterDep = Annotated[
    PermittedDagWarningFilter, Depends(permitted_dag_filter_factory("GET", PermittedDagWarningFilter))
]
ReadableTIFilterDep = Annotated[
    PermittedTIFilter, Depends(permitted_dag_filter_factory("GET", PermittedTIFilter))
]


def readable_dag_bundles_filter_factory() -> Callable[
    [BaseUser, BaseAuthManager, Session], PermittedDagBundleFilter
]:
    """
    Create a callable for Depends in FastAPI that returns the Dag bundle filter for the user.

    A bundle is authorized on ``AccessView.DAG_BUNDLES`` and membership of the bundle's team, not
    on the Dags inside it: a bundle is the unit code is deployed in, so what it holds is the
    bundle's to show. Outside multi-team mode ``requires_access_dag_bundles`` has decided it for
    every bundle.
    """

    def depends_readable_dag_bundles_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
        session: SessionDep,
    ) -> PermittedDagBundleFilter:
        if not conf.getboolean("core", "multi_team"):
            # ``requires_access_dag_bundles`` already decided the unscoped view for the route.
            return PermittedDagBundleFilter()

        # Team membership is checked on its own because some auth managers ignore ``team_name``
        # when authorizing a view, which would let one team read another team's bundles.
        member_teams: set[str | None] = {
            *auth_manager.get_authorized_teams(user=user, session=session),
            None,
        }
        return PermittedDagBundleFilter(
            {
                team_name
                for team_name in member_teams
                if auth_manager.authorize_view(
                    access_view=AccessView.DAG_BUNDLES, user=user, team_name=team_name
                )
            }
        )

    return depends_readable_dag_bundles_filter


ReadableDagBundlesFilterDep = Annotated[
    PermittedDagBundleFilter, Depends(readable_dag_bundles_filter_factory())
]


def readable_event_logs_filter_factory() -> Callable[[BaseUser, BaseAuthManager], PermittedEventLogFilter]:
    """
    Create a callable for Depends in FastAPI that returns the event-log filter for the user.

    Event logs need their own factory rather than ``permitted_dag_filter_factory``: besides
    the readable Dag ids, the filter needs to know whether the user may read audit rows that
    are not tied to a Dag, which is a separate authorization decision.
    """

    def depends_readable_event_logs_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedEventLogFilter:
        return PermittedEventLogFilter(
            auth_manager.get_authorized_dag_ids(user=user, method="GET"),
            include_non_dag_logs=auth_manager.authorize_view(
                access_view=AccessView.AUDIT_LOGS_ALL, user=user
            ),
        )

    return depends_readable_event_logs_filter


ReadableEventLogsFilterDep = Annotated[PermittedEventLogFilter, Depends(readable_event_logs_filter_factory())]
ReadableXComFilterDep = Annotated[
    PermittedXComFilter, Depends(permitted_dag_filter_factory("GET", PermittedXComFilter))
]

ReadableTagsFilterDep = Annotated[
    PermittedTagFilter, Depends(permitted_dag_filter_factory("GET", PermittedTagFilter))
]
ReadableDagVersionsFilterDep = Annotated[
    PermittedDagVersionFilter, Depends(permitted_dag_filter_factory("GET", PermittedDagVersionFilter))
]
ReadableBackfillsFilterDep = Annotated[
    PermittedBackfillFilter, Depends(permitted_dag_filter_factory("GET", PermittedBackfillFilter))
]


# The type the backfill routes declare for the `backfill_id` path parameter. Shared with
# `requires_access_backfill` so the authorization decision parses the id exactly as the handler
# does; see the comment there for why any divergence is a cross-Dag authorization bypass.
_BACKFILL_ID_ADAPTER: TypeAdapter[NonNegativeInt] = TypeAdapter(NonNegativeInt)

# Shared with the backfill routes: for an id named in the path this dependency answers before
# the handler does, so the two must not describe the same condition differently.
BACKFILL_NOT_FOUND = "Backfill not found"


def _authorize_backfill_in_path(
    method: ResourceMethod, dag_id: str | None, team_name: str | None, user: BaseUser
) -> None:
    """Authorize a backfill named by the request path against that backfill's Dag alone."""
    # ``dag_id`` is None when the id matched no row. Answering 404 there while a backfill on a Dag
    # the caller may not read answers 403 would tell them which backfill ids exist across Dags.
    if dag_id is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)

    details = DagDetails(id=dag_id, team_name=team_name)
    auth_manager = get_auth_manager()
    if auth_manager.is_authorized_dag(
        method=method, access_entity=DagAccessEntity.RUN, details=details, user=user
    ):
        return
    # A caller who may read the Dag can already list its backfills, so the id is no secret from
    # them: hiding it would only cost them the reason their request was refused.
    if method != "GET" and auth_manager.is_authorized_dag(
        method="GET", access_entity=DagAccessEntity.RUN, details=details, user=user
    ):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Forbidden")
    raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)


def requires_access_backfill(
    method: ResourceMethod,
) -> Callable[[Request, BaseUser], Coroutine[Any, Any, None]]:
    """Authorize against the backfill's Dag, or the Dag the request names when there is no backfill_id."""

    # Lookups use their own short session: a request-scoped one would hold its connection, idle,
    # until the sync handler returns.
    async def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        backfill_id_raw = request.path_params.get("backfill_id")
        try:
            # Must parse exactly as the handler does (e.g. pydantic's lax mode coerces "1.0" to 1
            # where int() raises), or the two can authorize and act on different backfills.
            backfill_id = (
                _BACKFILL_ID_ADAPTER.validate_python(backfill_id_raw) if backfill_id_raw is not None else None
            )
        except ValidationError:
            # Rejected by the endpoint's parser too, so the handler cannot run: FastAPI answers
            # 422 before it is reached. Left as None, preserving that response.
            backfill_id = None

        if backfill_id is not None:
            # The path names the backfill, so its row is the only authorization subject: what the
            # caller supplies alongside must not decide a decision the path already scoped.
            async with create_session_async() as session:
                dag_id = await session.scalar(select(Backfill.dag_id).where(Backfill.id == backfill_id))
                team_name = await DagModel.get_team_name_async(dag_id, session=session) if dag_id else None
            await _run_auth_check(_authorize_backfill_in_path, method, dag_id, team_name, user)
            return

        # Left: the routes naming their Dag in the body (create, dry run) or in the query string
        # (list), and ids the handler's own parser will reject.
        dag_id = None
        # Only the POST routes take a body. A GET handler reads its Dag from the query string, so a
        # body sent along must not decide the authorization.
        if method == "POST":
            # An unreadable body names no Dag, the same state as no body, so it falls through to
            # the authorization below. Broad because ``json.loads`` also raises UnicodeDecodeError,
            # bare ValueError and RecursionError, none of them JSONDecodeError.
            with suppress(Exception):
                body = await request.json()
                if isinstance(body, dict):
                    dag_id = body.get("dag_id")
        if dag_id is not None and not isinstance(dag_id, str):
            # Fail closed: reject non-string dag_id before authz decision.
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="'dag_id' must be a string",
            )
        if dag_id is None:
            dag_id = _get_dag_id_from_request(request)

        team_name = None
        if dag_id:
            async with create_session_async() as session:
                team_name = await DagModel.get_team_name_async(dag_id, session=session)
        await _requires_access_async(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_dag(
                method=method,
                access_entity=DagAccessEntity.RUN,
                details=DagDetails(id=dag_id, team_name=team_name),
                user=user,
            )
        )

    return inner


def requires_access_event_log(
    method: ResourceMethod,
) -> Callable[[Request, BaseUser], Coroutine[Any, Any, None]]:
    """Authorize against the event log row's Dag, or the Dag the request names when there is none."""

    # Lookups use their own short session: a request-scoped one would hold its connection, idle,
    # until the sync handler returns.
    async def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        dag_id = None
        team_name = None

        event_log_id_raw = request.path_params.get("event_log_id")
        if event_log_id_raw is not None:
            try:
                event_log_id = int(event_log_id_raw)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="'event_log_id' must be an integer",
                )
            # Select the id alongside dag_id: a NULL dag_id and a missing row both come back
            # as None from a bare ``Log.dag_id`` scalar, and they authorize differently.
            async with create_session_async() as session:
                row = (
                    await session.execute(select(Log.id, Log.dag_id).where(Log.id == event_log_id))
                ).one_or_none()
                if row is not None and row.dag_id is not None:
                    dag_id = row.dag_id
                    team_name = await DagModel.get_team_name_async(dag_id, session=session)
            if row is not None and row.dag_id is None:
                # The row records an operation that is not tied to a Dag, so there is no
                # per-Dag key to authorize on: gate it on ``AccessView.AUDIT_LOGS_ALL``,
                # the same view the list endpoint's filter uses for these rows.
                await _requires_access_async(
                    is_authorized_callback=lambda: get_auth_manager().authorize_view(
                        access_view=AccessView.AUDIT_LOGS_ALL, user=user
                    ),
                )
                return

        if dag_id is None:
            # The list route and a missing row: the Dag, if any, comes from the query string.
            # A missing row keeps the Dag-level check, so the route can answer 404 rather
            # than turning an unknown id into a permission error.
            dag_id = _get_dag_id_from_request(request)
            if dag_id:
                async with create_session_async() as session:
                    team_name = await DagModel.get_team_name_async(dag_id, session=session)

        await _requires_access_async(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_dag(
                method=method,
                access_entity=DagAccessEntity.AUDIT_LOG,
                details=DagDetails(id=dag_id, team_name=team_name),
                user=user,
            )
        )

    return inner


class PermittedPoolFilter(OrmClause[set[str]]):
    """A parameter that filters the permitted pools for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(Pool.pool.in_(self.value or set()))


def permitted_pool_filter_factory(
    method: ResourceMethod,
) -> Callable[[BaseUser, BaseAuthManager], PermittedPoolFilter]:
    """
    Create a callable for Depends in FastAPI that returns a filter of the permitted pools for the user.

    :param method: whether filter readable or writable.
    """

    def depends_permitted_pools_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedPoolFilter:
        authorized_pools: set[str] = auth_manager.get_authorized_pools(user=user, method=method)
        return PermittedPoolFilter(authorized_pools)

    return depends_permitted_pools_filter


ReadablePoolsFilterDep = Annotated[PermittedPoolFilter, Depends(permitted_pool_filter_factory("GET"))]


def requires_access_pool(method: ResourceMethod) -> Callable[[Request, BaseUser], Coroutine[Any, Any, None]]:
    async def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        pool_name = request.path_params.get("pool_name")
        teams = await _collect_teams_to_check(method, request, "pool_name")

        def _check_teams() -> None:
            for team_name in teams:

                def _callback(tn: str | None = team_name) -> bool:
                    return get_auth_manager().is_authorized_pool(
                        method=method, details=PoolDetails(name=pool_name, team_name=tn), user=user
                    )

                _requires_access(is_authorized_callback=_callback)

        await _run_auth_check(_check_teams)

    return inner


def requires_access_pool_bulk() -> Callable[[BulkBody[PoolBody], BaseUser], None]:
    def inner(
        request: BulkBody[PoolBody],
        user: GetUserDep,
    ) -> None:
        multi_team = conf.getboolean("core", "multi_team")
        # Build the list of pool names provided as part of the request that may correspond to
        # an existing resource (UPDATE / DELETE, or CREATE+OVERWRITE which may turn into a PUT).
        existing_pool_names = [
            cast("str", entity) if action.action == BulkAction.DELETE else cast("PoolBody", entity).pool
            for action in request.actions
            for entity in action.entities
            if _bulk_action_needs_existing_team_lookup(action)
        ]
        # For each pool, find its associated team (if it exists)
        pool_name_to_team = Pool.get_name_to_team_name_mapping(existing_pool_names)

        requests: list[IsAuthorizedPoolRequest] = []
        for action in request.actions:
            methods = _get_resource_methods_from_bulk_request(action)
            for pool in action.entities:
                pool_name = (
                    cast("str", pool) if action.action == BulkAction.DELETE else cast("PoolBody", pool).pool
                )
                for method in methods:
                    req: IsAuthorizedPoolRequest = {
                        "method": method,
                        "details": PoolDetails(
                            name=pool_name,
                            team_name=pool_name_to_team.get(pool_name),
                        ),
                    }
                    requests.append(req)
                # Authorize the destination team_name when the entity body requests a team change.
                if multi_team and _bulk_action_sets_team(action):
                    dest_team = cast("PoolBody", pool).team_name
                    if dest_team is not None and dest_team != pool_name_to_team.get(pool_name):
                        for method in methods:
                            requests.append(
                                {
                                    "method": method,
                                    "details": PoolDetails(name=pool_name, team_name=dest_team),
                                }
                            )

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_pool(
                requests=requests,
                user=user,
            )
        )

    return inner


class PermittedConnectionFilter(OrmClause[set[str]]):
    """A parameter that filters the permitted connections for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(Connection.conn_id.in_(self.value or set()))


def permitted_connection_filter_factory(
    method: ResourceMethod,
) -> Callable[[BaseUser, BaseAuthManager], PermittedConnectionFilter]:
    """
    Create a callable for Depends in FastAPI that returns a filter of the permitted connections for the user.

    :param method: whether filter readable or writable.
    """

    def depends_permitted_connections_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedConnectionFilter:
        authorized_connections: set[str] = auth_manager.get_authorized_connections(user=user, method=method)
        return PermittedConnectionFilter(authorized_connections)

    return depends_permitted_connections_filter


ReadableConnectionsFilterDep = Annotated[
    PermittedConnectionFilter, Depends(permitted_connection_filter_factory("GET"))
]


def requires_access_connection(
    method: ResourceMethod,
) -> Callable[[Request, BaseUser], Coroutine[Any, Any, None]]:
    async def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        connection_id = request.path_params.get("connection_id")
        teams = await _collect_teams_to_check(method, request, "connection_id")

        def _check_teams() -> None:
            for team_name in teams:

                def _callback(tn: str | None = team_name) -> bool:
                    return get_auth_manager().is_authorized_connection(
                        method=method,
                        details=ConnectionDetails(conn_id=connection_id, team_name=tn),
                        user=user,
                    )

                _requires_access(is_authorized_callback=_callback)

        await _run_auth_check(_check_teams)

    return inner


def requires_access_connection_bulk() -> Callable[[BulkBody[ConnectionBody], BaseUser], None]:
    def inner(
        request: BulkBody[ConnectionBody],
        user: GetUserDep,
    ) -> None:
        multi_team = conf.getboolean("core", "multi_team")
        # Build the list of ``conn_id`` provided as part of the request that may correspond to
        # an existing resource (UPDATE / DELETE, or CREATE+OVERWRITE which may turn into a PUT).
        existing_connection_ids = [
            cast("str", entity)
            if action.action == BulkAction.DELETE
            else cast("ConnectionBody", entity).connection_id
            for action in request.actions
            for entity in action.entities
            if _bulk_action_needs_existing_team_lookup(action)
        ]
        # For each connection, find its associated team (if it exists)
        conn_id_to_team = Connection.get_conn_id_to_team_name_mapping(existing_connection_ids)

        requests: list[IsAuthorizedConnectionRequest] = []
        for action in request.actions:
            methods = _get_resource_methods_from_bulk_request(action)
            for connection in action.entities:
                connection_id = (
                    cast("str", connection)
                    if action.action == BulkAction.DELETE
                    else cast("ConnectionBody", connection).connection_id
                )
                for method in methods:
                    req: IsAuthorizedConnectionRequest = {
                        "method": method,
                        "details": ConnectionDetails(
                            conn_id=connection_id,
                            team_name=conn_id_to_team.get(connection_id),
                        ),
                    }
                    requests.append(req)
                # Authorize the destination team_name when the entity body requests a team change.
                if multi_team and _bulk_action_sets_team(action):
                    dest_team = cast("ConnectionBody", connection).team_name
                    if dest_team is not None and dest_team != conn_id_to_team.get(connection_id):
                        for method in methods:
                            requests.append(
                                {
                                    "method": method,
                                    "details": ConnectionDetails(conn_id=connection_id, team_name=dest_team),
                                }
                            )

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_connection(
                requests=requests,
                user=user,
            )
        )

    return inner


def requires_access_configuration(method: ResourceMethod) -> Callable[[Request, BaseUser], None]:
    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        section: str | None = request.query_params.get("section") or request.path_params.get("section")

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_configuration(
                method=method,
                details=ConfigurationDetails(section=section),
                user=user,
            )
        )

    return inner


class PermittedTeamFilter(OrmClause[set[str]]):
    """A parameter that filters the permitted teams for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(Team.name.in_(self.value or set()))


def permitted_team_filter_factory() -> Callable[[BaseUser, BaseAuthManager], PermittedTeamFilter]:
    """Create a callable for Depends in FastAPI that returns a filter of the permitted teams for the user."""

    def depends_permitted_teams_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedTeamFilter:
        authorized_teams: set[str] = auth_manager.get_authorized_teams(user=user, method="GET")
        return PermittedTeamFilter(authorized_teams)

    return depends_permitted_teams_filter


ReadableTeamsFilterDep = Annotated[PermittedTeamFilter, Depends(permitted_team_filter_factory())]


class PermittedVariableFilter(OrmClause[set[str]]):
    """A parameter that filters the permitted variables for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(Variable.key.in_(self.value or set()))


def permitted_variable_filter_factory(
    method: ResourceMethod,
) -> Callable[[BaseUser, BaseAuthManager], PermittedVariableFilter]:
    """
    Create a callable for Depends in FastAPI that returns a filter of the permitted variables for the user.

    :param method: whether filter readable or writable.
    """

    def depends_permitted_variables_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedVariableFilter:
        authorized_variables: set[str] = auth_manager.get_authorized_variables(user=user, method=method)
        return PermittedVariableFilter(authorized_variables)

    return depends_permitted_variables_filter


ReadableVariablesFilterDep = Annotated[
    PermittedVariableFilter, Depends(permitted_variable_filter_factory("GET"))
]


def requires_access_variable(
    method: ResourceMethod,
) -> Callable[[Request, BaseUser], Coroutine[Any, Any, None]]:
    async def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        variable_key: str | None = request.path_params.get("variable_key")
        teams = await _collect_teams_to_check(method, request, "variable_key")

        def _check_teams() -> None:
            for team_name in teams:

                def _callback(tn: str | None = team_name) -> bool:
                    return get_auth_manager().is_authorized_variable(
                        method=method, details=VariableDetails(key=variable_key, team_name=tn), user=user
                    )

                _requires_access(is_authorized_callback=_callback)

        await _run_auth_check(_check_teams)

    return inner


def requires_access_variable_bulk() -> Callable[[BulkBody[VariableBody], BaseUser], None]:
    def inner(
        request: BulkBody[VariableBody],
        user: GetUserDep,
    ) -> None:
        multi_team = conf.getboolean("core", "multi_team")
        # Build the list of variable keys provided as part of the request that may correspond to
        # an existing resource (UPDATE / DELETE, or CREATE+OVERWRITE which may turn into a PUT).
        existing_variable_keys = [
            cast("str", entity) if action.action == BulkAction.DELETE else cast("VariableBody", entity).key
            for action in request.actions
            for entity in action.entities
            if _bulk_action_needs_existing_team_lookup(action)
        ]
        # For each variable, find its associated team (if it exists)
        var_key_to_team = Variable.get_key_to_team_name_mapping(existing_variable_keys)

        requests: list[IsAuthorizedVariableRequest] = []
        for action in request.actions:
            methods = _get_resource_methods_from_bulk_request(action)
            for variable in action.entities:
                variable_key = (
                    cast("str", variable)
                    if action.action == BulkAction.DELETE
                    else cast("VariableBody", variable).key
                )
                for method in methods:
                    req: IsAuthorizedVariableRequest = {
                        "method": method,
                        "details": VariableDetails(
                            key=variable_key,
                            team_name=var_key_to_team.get(variable_key),
                        ),
                    }
                    requests.append(req)
                # Authorize the destination team_name when the entity body requests a team change.
                if multi_team and _bulk_action_sets_team(action):
                    dest_team = cast("VariableBody", variable).team_name
                    if dest_team is not None and dest_team != var_key_to_team.get(variable_key):
                        for method in methods:
                            requests.append(
                                {
                                    "method": method,
                                    "details": VariableDetails(key=variable_key, team_name=dest_team),
                                }
                            )

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_variable(
                requests=requests,
                user=user,
            )
        )

    return inner


def _build_dag_run_access_requests(
    entity_methods: list[tuple[str, ResourceMethod]],
) -> list[IsAuthorizedDagRequest]:
    """
    Build per-entity DagRun authorization requests for a batched access check.

    ``entity_methods`` is a list of ``(dag_id, method)`` pairs with unresolvable
    entries (no dag_id or the ``~`` wildcard) already filtered out by the caller.
    Teams for all Dags are resolved in a single batched query and shared across each
    Dag's requests.
    """
    if not entity_methods:
        return []
    resolved_dag_ids = list({dag_id for dag_id, _ in entity_methods})
    dag_id_to_team = DagModel.get_dag_id_to_team_name_mapping(resolved_dag_ids)
    return [
        {
            "method": method,
            "access_entity": DagAccessEntity.RUN,
            "details": DagDetails(id=dag_id, team_name=dag_id_to_team.get(dag_id)),
        }
        for dag_id, method in entity_methods
    ]


def requires_access_dag_run_bulk() -> Callable[[BulkBody[BulkDAGRunBody], BaseUser, str], None]:
    def inner(
        request: BulkBody[BulkDAGRunBody],
        user: GetUserDep,
        dag_id: str,
    ) -> None:
        entity_methods: list[tuple[str, ResourceMethod]] = []
        for action in request.actions:
            methods = _get_resource_methods_from_bulk_request(action)
            for entity in action.entities:
                if isinstance(entity, str):
                    entity_dag_id: str | None = dag_id
                else:
                    entity_dag_id = entity.dag_id or dag_id
                # Entities that can't be resolved are surfaced as 400 in the service's BulkResponse.
                if not entity_dag_id or entity_dag_id == "~":
                    continue
                for method in methods:
                    entity_methods.append((entity_dag_id, method))

        requests = _build_dag_run_access_requests(entity_methods)
        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_dag(
                requests=requests,
                user=user,
            )
        )

    return inner


def requires_access_dag_bulk() -> Callable[[BulkBody[BulkDAGBody], BaseUser], None]:
    def inner(
        request: BulkBody[BulkDAGBody],
        user: GetUserDep,
    ) -> None:
        entity_methods: list[tuple[str, ResourceMethod]] = []
        for action in request.actions:
            methods = _get_resource_methods_from_bulk_request(action)
            for entity in action.entities:
                entity_dag_id = entity if isinstance(entity, str) else entity.dag_id
                for method in methods:
                    entity_methods.append((entity_dag_id, method))

        if not entity_methods:
            return

        dag_id_to_team = DagModel.get_dag_id_to_team_name_mapping(
            list({dag_id for dag_id, _ in entity_methods})
        )
        requests: list[IsAuthorizedDagRequest] = [
            {"method": method, "details": DagDetails(id=dag_id, team_name=dag_id_to_team.get(dag_id))}
            for dag_id, method in entity_methods
        ]
        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_dag(
                requests=requests,
                user=user,
            )
        )

    return inner


def requires_access_dag_run_clear_bulk() -> Callable[[BulkDAGRunClearBody, BaseUser, str], None]:
    def inner(
        body: BulkDAGRunClearBody,
        user: GetUserDep,
        dag_id: str,
    ) -> None:
        entity_methods: list[tuple[str, ResourceMethod]] = []
        for run in body.dag_runs:
            entity_dag_id = run.dag_id or dag_id
            if not entity_dag_id or entity_dag_id == "~":
                continue
            entity_methods.append((entity_dag_id, "PUT"))

        if not body.dag_runs and body.has_partition_selectors:
            if dag_id and dag_id != "~":
                entity_methods.append((dag_id, "PUT"))

        requests = _build_dag_run_access_requests(entity_methods)
        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().batch_is_authorized_dag(
                requests=requests,
                user=user,
            )
        )

    return inner


class PermittedAssetFilter(OrmClause[set[int]]):
    """A parameter that filters the permitted assets for the user."""

    def to_orm(self, select: Select) -> Select:
        return select.where(in_filter(AssetModel.id, self.value))


# Uncorrelated on purpose: a correlated EXISTS would bind to the outer AssetModel join some
# asset event queries add (e.g. for name filters) and produce an invalid statement.
_existing_asset_ids = select(AssetModel.id)


class PermittedAssetEventByAssetFilter(PermittedAssetFilter):
    """A parameter that filters asset events to those of the assets the user may read."""

    def to_orm(self, select: Select) -> Select:
        # Events outlive their asset by design. Once the asset row is gone there is no name or
        # uri left to authorize on, so such events stay visible to any caller who may read
        # assets, the same way events with no source Dag do.
        return select.where(
            or_(
                in_filter(AssetEvent.asset_id, self.value),
                AssetEvent.asset_id.not_in(_existing_asset_ids),
            )
        )


def permitted_asset_filter_factory(
    method: ResourceMethod,
    filter_class: type[PermittedAssetFilter] = PermittedAssetFilter,
) -> Callable[[BaseUser, BaseAuthManager], PermittedAssetFilter]:
    """
    Create a callable for Depends in FastAPI that returns a filter of the permitted assets for the user.

    :param method: whether filter readable or writable.
    :param filter_class: the filter class to instantiate, defaulting to ``PermittedAssetFilter``.
    """

    def depends_permitted_assets_filter(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
    ) -> PermittedAssetFilter:
        authorized_assets: set[int] = auth_manager.get_authorized_assets(user=user, method=method)
        return filter_class(authorized_assets)

    return depends_permitted_assets_filter


ReadableAssetsFilterDep = Annotated[PermittedAssetFilter, Depends(permitted_asset_filter_factory("GET"))]
ReadableAssetEventsByAssetFilterDep = Annotated[
    PermittedAssetEventByAssetFilter,
    Depends(permitted_asset_filter_factory("GET", PermittedAssetEventByAssetFilter)),
]


def _select_triggers_watching(asset_ids: set[int]) -> Select:
    # Uncorrelated, as in Trigger.still_used_expression.
    return select(AssetWatcherModel.trigger_id).where(in_filter(AssetWatcherModel.asset_id, asset_ids))


class PermittedTriggerFilter(OrmClause[None]):
    """
    Keep the triggers used by something the caller can see, each kind gated like the routes that show it.

    A task trigger needs Task Instance read on the Dag of its task instance, a callback trigger Dag Run read on
    the Dag of its callback (as the deadlines of a Dag run do), and an asset watcher's trigger read on an asset
    one of its watchers watches. A finished trigger is kept after its watcher goes, so it is readable through
    the asset it recorded. Team access is the auth manager's, through those Dags and assets.
    """

    def __init__(
        self,
        *,
        task_dag_ids: set[str],
        callback_dag_ids: set[str],
        asset_ids: set[int],
        can_read_what_uses_triggers: bool,
    ) -> None:
        super().__init__()
        self.task_dag_ids = task_dag_ids
        self.callback_dag_ids = callback_dag_ids
        self.asset_ids = asset_ids
        self.can_read_what_uses_triggers = can_read_what_uses_triggers

    def to_orm(self, select: Select) -> Select:
        # The kind by what the row records it is used by, as Trigger.kind_expression decides it, but without
        # its CASE: compared in each branch, Postgres evaluates the CASE and its watcher subquery once per
        # branch and row.
        ti_id = Trigger.used_by_ref["ti_id"].as_string()
        callback_id = Trigger.used_by_ref["callback_id"].as_string()
        return select.where(
            or_(
                and_(ti_id.is_not(None), in_filter(Trigger.dag_id, self.task_dag_ids)),
                and_(
                    ti_id.is_(None),
                    callback_id.is_not(None),
                    in_filter(Trigger.dag_id, self.callback_dag_ids),
                ),
                and_(
                    ti_id.is_(None),
                    callback_id.is_(None),
                    Trigger.id.in_(_select_triggers_watching(self.asset_ids)),
                ),
                # A finished watcher trigger no longer has its watcher row; it stays readable through
                # the asset it recorded.
                and_(
                    Trigger.finished_at.is_not(None),
                    Trigger.used_by_ref["asset_id"].as_integer().in_(self.asset_ids),
                ),
            )
        )

    def permits(self, trigger: Trigger) -> bool:
        """Whether :meth:`to_orm` keeps the trigger; needs its ``asset_watchers`` loaded."""
        used_by_ref = trigger.used_by_ref or {}
        if used_by_ref.get("ti_id") is not None:
            return trigger.dag_id in self.task_dag_ids
        if used_by_ref.get("callback_id") is not None:
            return trigger.dag_id in self.callback_dag_ids
        recorded_asset_id = used_by_ref.get("asset_id")
        if trigger.finished_at is not None and isinstance(recorded_asset_id, int):
            return recorded_asset_id in self.asset_ids
        return any(watcher.asset_id in self.asset_ids for watcher in trigger.asset_watchers)


def readable_triggers_filter(user: GetUserDep, auth_manager: AuthManagerDep) -> PermittedTriggerFilter:
    # Checked without a Dag id, then narrowed to the readable Dags, as GET /dags/~/dagRuns/~/taskInstances does.
    can_read_task_instances = auth_manager.is_authorized_dag(
        method="GET", access_entity=DagAccessEntity.TASK_INSTANCE, user=user
    )
    can_read_runs = auth_manager.is_authorized_dag(method="GET", access_entity=DagAccessEntity.RUN, user=user)
    # get_authorized_assets may assume this check has passed, as GET /assets checks it first: the FAB auth
    # manager, which has no per-asset permissions, returns every asset there.
    can_read_assets = auth_manager.is_authorized_asset(method="GET", details=AssetDetails(id=None), user=user)
    dag_ids = (
        auth_manager.get_authorized_dag_ids(user=user, method="GET")
        if can_read_task_instances or can_read_runs
        else set()
    )
    return PermittedTriggerFilter(
        task_dag_ids=dag_ids if can_read_task_instances else set(),
        callback_dag_ids=dag_ids if can_read_runs else set(),
        asset_ids=auth_manager.get_authorized_assets(user=user, method="GET") if can_read_assets else set(),
        can_read_what_uses_triggers=can_read_task_instances or can_read_runs or can_read_assets,
    )


ReadableTriggersFilterDep = Annotated[PermittedTriggerFilter, Depends(readable_triggers_filter)]


def requires_access_trigger(method: Literal["GET"]) -> Callable[[PermittedTriggerFilter], None]:
    """
    Let in a caller who can read what at least one kind of trigger is used by; triggers can only be read.

    It shares the request's :class:`PermittedTriggerFilter`, which keeps only the triggers they can see.
    """

    def inner(readable_triggers: ReadableTriggersFilterDep) -> None:
        _requires_access(is_authorized_callback=lambda: readable_triggers.can_read_what_uses_triggers)

    return inner


def get_readable_trigger(
    trigger_id: int, readable_triggers: ReadableTriggersFilterDep, session: SessionDep
) -> Trigger:
    """Load the trigger the path names if the caller can see it, as GET /triggers/{trigger_id} would show it."""
    requires_access_trigger(method="GET")(readable_triggers)
    # Checked in Python: in SQL the filter binds every readable Dag and asset to read one row.
    trigger = session.scalars(
        select(Trigger)
        .where(
            Trigger.id == trigger_id,
            or_(Trigger.still_used_expression(), Trigger.finished_at.is_not(None)),
        )
        .options(
            defer(Trigger.encrypted_kwargs),
            joinedload(Trigger.triggerer_job),
            selectinload(Trigger.asset_watchers),
            selectinload(Trigger.callback),
        )
    ).one_or_none()
    if trigger is None or trigger.kind is None or not readable_triggers.permits(trigger):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The trigger with ID `{trigger_id}` was not found")
    return trigger


# Shared by a route's access check and its handler: FastAPI loads the trigger once per request.
ReadableTriggerDep = Annotated[Trigger, Depends(get_readable_trigger)]


def requires_access_trigger_logs(
    method: Literal["GET"],
) -> Callable[[Trigger, PermittedTriggerFilter, BaseUser, Session], None]:
    """
    Let in a caller who can see the trigger and read the task logs of a Dag it runs for.

    That is its task instance's or callback's Dag; for an asset watcher, a Dag of the trigger's team scheduled
    on one of its readable assets. When no Dag of the trigger's team is scheduled on any of its assets, reading
    one of its assets is enough.
    """

    def inner(
        trigger: ReadableTriggerDep,
        readable_triggers: ReadableTriggersFilterDep,
        user: GetUserDep,
        session: SessionDep,
    ) -> None:
        # Imported here, as that module imports this one.
        from airflow.api_fastapi.common.parameters.trigger import select_scheduled_dag_ids

        multi_team = conf.getboolean("core", "multi_team")
        if trigger.kind in (TriggerKind.TASK, TriggerKind.CALLBACK):
            dag_ids = {trigger.dag_id} if trigger.dag_id is not None else set()
            dag_teams = DagModel.get_dag_id_to_team_name_mapping(list(dag_ids), session=session)
            has_no_dag_left = False
        else:
            asset_ids = {w.asset_id for w in trigger.asset_watchers}
            recorded_asset_id = (trigger.used_by_ref or {}).get("asset_id")
            if trigger.finished_at is not None and isinstance(recorded_asset_id, int):
                # A finished watcher trigger no longer has its watcher row; its recorded asset still names it.
                asset_ids.add(recorded_asset_id)
            scheduled = [
                (asset_id, dag_id)
                for asset_id, dag_id in session.execute(select_scheduled_dag_ids(asset_ids=asset_ids))
            ]
            dag_teams = DagModel.get_dag_id_to_team_name_mapping(
                list({dag_id for _, dag_id in scheduled}), session=session
            )
            if multi_team:
                # Only Dags of the trigger's team count, both to grant access and to tell whether one is left.
                scheduled = [
                    (asset_id, dag_id)
                    for asset_id, dag_id in scheduled
                    if dag_teams.get(dag_id) == trigger.team_name
                ]
            dag_ids = {dag_id for asset_id, dag_id in scheduled if asset_id in readable_triggers.asset_ids}
            has_no_dag_left = not scheduled
        if has_no_dag_left:
            # No Dag is left to check task log access on. get_readable_trigger already checked that the caller
            # can read one of its assets, and that is enough here.
            return
        dags = [DagDetails(id=dag_id, team_name=dag_teams.get(dag_id)) for dag_id in sorted(dag_ids)]
        if not any(
            get_auth_manager().is_authorized_dag(
                method=method, access_entity=DagAccessEntity.TASK_LOGS, details=details, user=user
            )
            for details in dags
        ):
            raise HTTPException(
                status.HTTP_403_FORBIDDEN,
                "Reading a trigger's logs needs task log access to a Dag it runs for",
            )

    return inner


# The type the asset and asset alias routes declare for their id path parameters. The id is
# parsed with it so the authorization decision is about the row the handler acts on: pydantic's
# lax mode reads "+1", "01", " 1 " and "1_0" as integers, which the raw path string would not match.
_ASSET_PATH_ID_ADAPTER: TypeAdapter[int] = TypeAdapter(int)


def _parse_asset_path_id(raw_id: str | None) -> int | None:
    """Parse an id from the path as the route does, or return ``None`` when the route rejects it."""
    if raw_id is None:
        return None
    try:
        return _ASSET_PATH_ID_ADAPTER.validate_python(raw_id)
    except ValidationError:
        return None


def _build_asset_details(asset_id: str | None) -> AssetDetails:
    """Resolve the name and uri of the asset so an auth manager can authorize on more than the id."""
    parsed_id = _parse_asset_path_id(asset_id)
    if parsed_id is None:
        # A non-numeric id fails the route's own path validation; there is nothing to look up.
        return AssetDetails(id=asset_id)
    asset_id = str(parsed_id)
    name_and_uri = AssetModel.get_name_and_uri(parsed_id)
    if name_and_uri is None:
        return AssetDetails(id=asset_id)
    name, uri = name_and_uri
    return AssetDetails(id=asset_id, name=name, uri=uri)


def requires_access_asset(method: ResourceMethod, *, asset_id_from_body: bool = False) -> Callable[..., None]:
    """
    Authorize the caller on the asset targeted by the request.

    :param method: the method to perform
    :param asset_id_from_body: read ``asset_id`` from a ``CreateAssetEventsBody`` request body instead of
        the path. The dependency parameter must be named ``body`` to share the route's body.
    """

    def _authorize(asset_id: str | None, user: BaseUser) -> None:
        details = _build_asset_details(asset_id)

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_asset(
                method=method, details=details, user=user
            ),
        )

    if asset_id_from_body:

        def inner_from_body(
            body: CreateAssetEventsBody,
            user: GetUserDep,
        ) -> None:
            _authorize(str(body.asset_id), user)

        return inner_from_body

    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        _authorize(request.path_params.get("asset_id"), user)

    return inner


def requires_access_view(access_view: AccessView) -> Callable[[Request, BaseUser], None]:
    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_view(
                access_view=access_view, user=user
            ),
        )

    return inner


def requires_access_dag_bundles() -> Callable[[BaseUser, BaseAuthManager, PermittedDagBundleFilter], None]:
    """
    Require ``AccessView.DAG_BUNDLES``.

    In a multi-team deployment it is enough to hold it for one of the caller's teams or without a
    team, the same set ``ReadableDagBundlesFilterDep`` narrows the bundles to.

    Goes through ``authorize_view`` rather than ``requires_access_view`` so that an auth manager
    that cannot map the view (raises ``KeyError``) denies it instead of failing the request.
    """

    def inner(
        user: GetUserDep,
        auth_manager: AuthManagerDep,
        readable_dag_bundles_filter: ReadableDagBundlesFilterDep,
    ) -> None:
        if (permitted_teams := readable_dag_bundles_filter.value) is not None:
            _requires_access(is_authorized_callback=lambda: bool(permitted_teams))
            return
        _requires_access(
            is_authorized_callback=lambda: auth_manager.authorize_view(
                access_view=AccessView.DAG_BUNDLES, user=user
            ),
        )

    return inner


def requires_access_asset_alias(method: ResourceMethod) -> Callable[[Request, BaseUser], None]:
    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        asset_alias_id: str | None = request.path_params.get("asset_alias_id")
        if (parsed_id := _parse_asset_path_id(asset_alias_id)) is not None:
            asset_alias_id = str(parsed_id)

        _requires_access(
            is_authorized_callback=lambda: get_auth_manager().is_authorized_asset_alias(
                method=method, details=AssetAliasDetails(id=asset_alias_id), user=user
            ),
        )

    return inner


def requires_authenticated() -> Callable:
    """Just ensure the user is authenticated - no need to check any specific permissions."""

    def inner(
        request: Request,
        user: GetUserDep,
    ) -> None:
        pass

    return inner


TeamScopedResourceParam = Literal["pool_name", "variable_key", "connection_id"]

# Request parameter identifying a team-scoped resource, and the columns to read its team from.
TEAM_SCOPED_RESOURCES = {
    "pool_name": (Pool.team_name, Pool.pool),
    "variable_key": (Variable.team_name, Variable.key),
    "connection_id": (Connection.team_name, Connection.conn_id),
}


async def _collect_teams_to_check(
    method: ResourceMethod,
    request: Request,
    resource_param: TeamScopedResourceParam,
) -> set[str | None]:
    """Collect validated team names from existing resource (DB) and/or request body."""
    if not conf.getboolean("core", "multi_team"):
        return {None}
    teams: set[str | None] = set()
    async with create_session_async() as session:
        if method != "POST":
            resource_id = request.path_params.get(resource_param)
            team_column, resource_column = TEAM_SCOPED_RESOURCES[resource_param]
            teams.add(
                await session.scalar(select(team_column).where(resource_column == resource_id))
                if resource_id
                else None
            )
        if method in ("POST", "PUT"):
            body: Any = None
            # ``POST /connections/defaults`` declares no body model, so FastAPI parses nothing for it
            # and the read below is its only parse: a bodyless request there names no team and must
            # still be served. Every other route arriving here declares a body, which FastAPI has
            # already parsed and cached by the time this dependency runs.
            if await request.body():
                try:
                    body = await request.json()
                except Exception as e:
                    # Broad because ``json.loads`` also raises UnicodeDecodeError, a bare ValueError
                    # (a number over ``int_max_str_digits``) and RecursionError, none of them
                    # JSONDecodeError. Fail closed: a body that cannot be read may carry a
                    # ``team_name``, so reject it rather than treat it as naming no team.
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail="Request body is not valid JSON",
                    ) from e
            raw = body.get("team_name") if isinstance(body, dict) else None
            if raw is not None and not isinstance(raw, str):
                # Fail closed: reject non-string team_name before authz / DB lookup.
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="'team_name' must be a string",
                )
            if raw and not await session.scalar(select(exists().where(Team.name == raw))):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Team {raw!r} does not exist",
                )
            teams.add(raw)
    return teams


def _requires_access(
    *,
    is_authorized_callback: Callable[[], bool],
) -> None:
    if not is_authorized_callback():
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Forbidden")


_P = ParamSpec("_P")


async def _run_auth_check(check: Callable[_P, None], *args: _P.args, **kwargs: _P.kwargs) -> None:
    # The auth manager interface is sync, and a remote one (Keycloak) makes an HTTP call per check,
    # so on the event loop one slow answer would stall every request the server is handling.
    # It shares FastAPI's threadpool with the sync dependencies on purpose, so a stalled auth manager
    # makes requests wait for a worker instead of starting threads without a bound.
    await run_in_threadpool(check, *args, **kwargs)


async def _requires_access_async(
    *,
    is_authorized_callback: Callable[[], bool],
) -> None:
    await _run_auth_check(_requires_access, is_authorized_callback=is_authorized_callback)


def is_safe_url(target_url: str, request: Request | None = None) -> bool:
    """
    Check that the URL is safe.

    Needs to belong to the same domain as base_url, use HTTP or HTTPS (no JavaScript/data schemes),
    is a valid normalized path.
    """
    parsed_bases: tuple[tuple[str, ParseResult], ...] = ()

    # Check if the target URL matches either the configured base URL, or the URL used to make the request
    if request is not None:
        url = str(request.base_url)
        parsed_bases += ((url, urlparse(url)),)
    if base_url := conf.get("api", "base_url", fallback=None):
        parsed_bases += ((base_url, urlparse(base_url)),)

    if not parsed_bases:
        # Can't enforce any security check.
        return True

    # According to WHATWG for http/https /// is interpreted as // whereas urllib doesnt
    # this leads to an inconsistency where python returns a target url with /// as a valid url
    # The same thing also happens with \ where under WHATWG \ are translated to /, including
    # after a scheme, so "https:\\host" is an authority for a browser but a path for urllib.
    # Callers redirect to the URL as given, which is sent with "\\" quoted and which a browser does
    # not unquote: in "https://host%5C@other" the authority is "other", so it is checked too.
    given_url = target_url.strip()
    target_url = unquote(target_url).strip().replace("\\", "/")
    for url in (given_url, target_url):
        # A browser skips every slash after "http:" or "https:", so "http:///other" names "other",
        # while urllib reads no authority and urljoin resolves it onto the base.
        parsed_url = urlparse(url)
        if url.startswith("//") or (parsed_url.scheme and not parsed_url.netloc):
            return False
    given_netloc = urlparse(given_url).netloc
    for base_url, parsed_base in parsed_bases:
        parsed_target = urlparse(urljoin(base_url, target_url))  # Resolves relative URLs

        base_path = parsed_base.path or "/"
        target_path = parsed_target.path or "/"

        # Normalize as POSIX paths (URL paths) and ensure target is under base.
        norm_base = posixpath.normpath(base_path)
        norm_target = posixpath.normpath(target_path)

        if norm_base != "/":
            norm_base_with_slash = norm_base if norm_base.endswith("/") else norm_base + "/"
            if norm_target != norm_base and not norm_target.startswith(norm_base_with_slash):
                continue

        if (
            parsed_target.scheme in {"http", "https"}
            and parsed_target.netloc == parsed_base.netloc
            and given_netloc in ("", parsed_base.netloc)
        ):
            return True
    return False


def _get_resource_methods_from_bulk_request(
    action: BulkCreateAction | BulkUpdateAction | BulkDeleteAction,
) -> list[ResourceMethod]:
    resource_methods: list[ResourceMethod] = [MAP_BULK_ACTION_TO_AUTH_METHOD[action.action]]
    # If ``action_on_existence`` == ``overwrite``, we need to check the user has ``PUT`` access as well.
    # With ``action_on_existence`` == ``overwrite``, a create request is actually an update request if the
    # resource already exists, hence adding this check.
    if action.action == BulkAction.CREATE and action.action_on_existence == BulkActionOnExistence.OVERWRITE:
        resource_methods.append("PUT")
    return resource_methods


def _bulk_action_needs_existing_team_lookup(
    action: BulkCreateAction | BulkUpdateAction | BulkDeleteAction,
) -> bool:
    # UPDATE / DELETE always operate on existing resources, so we need the existing team for authz.
    # CREATE with action_on_existence=OVERWRITE may turn into a PUT against an existing resource that
    # belongs to a team; if we omit it from the lookup, the PUT authz check runs with team_name=None
    # and bypasses the per-team membership check that the single-item PUT endpoint enforces.
    if action.action != BulkAction.CREATE:
        return True
    return action.action_on_existence == BulkActionOnExistence.OVERWRITE


def _bulk_action_sets_team(
    action: BulkCreateAction | BulkUpdateAction | BulkDeleteAction,
) -> bool:
    """Return True if this action can write a team_name (UPDATE, or CREATE that carries a body)."""
    return action.action in (BulkAction.UPDATE, BulkAction.CREATE)
