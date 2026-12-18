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
Check the list filters and batch checks against the checks of a single resource.

``BaseAuthManager`` implements them by calling ``is_authorized_*`` for each resource. The auth manager
overrides them to decide in one pass, and must give the same answers.
"""

from __future__ import annotations

import itertools
import json
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest

from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.api_fastapi.auth.managers.models.resource_details import (
    ConnectionDetails,
    DagAccessEntity,
    DagDetails,
    PoolDetails,
    VariableDetails,
)
from airflow.providers.microsoft.identity.auth_manager.constants import (
    CONF_RESOURCE_ROLE_MAPPING_KEY,
    CONF_TEAM_ROLE_MAPPING_KEY,
)
from airflow.providers.microsoft.identity.auth_manager.oidc_auth_manager import OidcAuthManager
from airflow.providers.microsoft.identity.auth_manager.roles import OidcAuthManagerRole
from airflow.providers.microsoft.identity.auth_manager.user import OidcAuthManagerUser

from tests_common.test_utils.config import conf_vars
from unit.microsoft.identity.auth_manager.adfs_fixtures import AUTH_MANAGER_CONF, OIDC_SECTION

VIEWER = OidcAuthManagerRole.VIEWER
USER = OidcAuthManagerRole.USER
OP = OidcAuthManagerRole.OP
ADMIN = OidcAuthManagerRole.ADMIN

AIRFLOW_V_3_2_PLUS_PATH = (
    "airflow.providers.microsoft.identity.auth_manager.oidc_auth_manager.AIRFLOW_V_3_2_PLUS"
)

IDS = ["finance_daily", "finance_export", "Finance_daily", "payroll_export", "hr", "finance", "a[b", ""]
METHODS = ["GET", "POST", "PUT", "DELETE"]


def _grants(team: str | None) -> list[dict[str, str]]:
    scope = {"team": team} if team else {}
    return [
        {"dags": "finance_*", "role": "VIEWER", **scope},
        {"dags": "finance_d?ily", "role": "USER", **scope},
        {"dags": "a[b", "role": "OP", **scope},
        {"connections": "finance_*", "role": "OP", **scope},
        {"variables": "*_export", "role": "ADMIN", **scope},
        {"pools": "finance*", "role": "VIEWER", **scope},
        {"pools": "finance", "role": "OP", **scope},
    ]


def _user(role=None, teams=None, grant_groups=None) -> OidcAuthManagerUser:
    return OidcAuthManagerUser(
        user_id="jdoe@example.com",
        name="John Doe",
        role=role,
        teams=teams or {},
        grant_groups=grant_groups or [],
    )


SINGLE_TEAM_CONF = {
    **AUTH_MANAGER_CONF,
    (OIDC_SECTION, CONF_RESOURCE_ROLE_MAPPING_KEY): json.dumps(
        {"Finance": _grants(None), "Payroll": [{"dags": "payroll_*", "role": "OP"}]}
    ),
}
SINGLE_TEAM_NAMES = [None]
SINGLE_TEAM_USERS = {
    "no-access": _user(),
    "viewer": _user(role=VIEWER),
    "user": _user(role=USER),
    "op": _user(role=OP),
    "admin": _user(role=ADMIN),
    "grants": _user(grant_groups=["finance"]),
    "two-grant-groups": _user(grant_groups=["finance", "payroll"]),
    "unknown-grant-group": _user(grant_groups=["removed"]),
    "viewer-and-grants": _user(role=VIEWER, grant_groups=["finance", "payroll"]),
}

MULTI_TEAM_CONF = {
    **AUTH_MANAGER_CONF,
    ("core", "multi_team"): "True",
    (OIDC_SECTION, CONF_TEAM_ROLE_MAPPING_KEY): json.dumps(
        {"Team A Viewers": "team_a:VIEWER", "Team B Ops": "team_b:OP"}
    ),
    (OIDC_SECTION, CONF_RESOURCE_ROLE_MAPPING_KEY): json.dumps(
        {"Shared Finance": _grants(None), "Team A Finance": _grants("team_a")}
    ),
}
MULTI_TEAM_NAMES = [None, "team_a", "team_b", "team_c"]
MULTI_TEAM_USERS = {
    "viewer": _user(role=VIEWER),
    "op": _user(role=OP),
    "admin": _user(role=ADMIN),
    "team-a-viewer": _user(teams={"team_a": VIEWER}),
    "team-a-user-team-b-op": _user(teams={"team_a": USER, "team_b": OP}),
    "viewer-and-team-b-op": _user(role=VIEWER, teams={"team_b": OP}),
    "shared-grants": _user(grant_groups=["shared finance"]),
    "team-a-grants": _user(grant_groups=["team a finance"]),
    "both-grants": _user(grant_groups=["shared finance", "team a finance"]),
    "team-a-viewer-and-team-a-grants": _user(teams={"team_a": VIEWER}, grant_groups=["team a finance"]),
    "team-b-op-and-both-grants": _user(
        teams={"team_b": OP}, grant_groups=["shared finance", "team a finance"]
    ),
    "viewer-and-team-a-grants": _user(role=VIEWER, grant_groups=["team a finance"]),
}

SETUPS = {
    "single-team": (SINGLE_TEAM_CONF, SINGLE_TEAM_NAMES, SINGLE_TEAM_USERS),
    "multi-team": (MULTI_TEAM_CONF, MULTI_TEAM_NAMES, MULTI_TEAM_USERS),
}
CASES = [
    pytest.param(setup, user, id=f"{setup}-{user}")
    for setup, (_, _, users) in SETUPS.items()
    for user in users
]

# Filter method, name of its argument holding the IDs, batch method and details factory of each kind.
KINDS = [
    pytest.param(
        "filter_authorized_dag_ids",
        "dag_ids",
        "batch_is_authorized_dag",
        lambda resource_id, team_name: DagDetails(id=resource_id, team_name=team_name),
        id="dags",
    ),
    pytest.param(
        "filter_authorized_connections",
        "conn_ids",
        "batch_is_authorized_connection",
        lambda resource_id, team_name: ConnectionDetails(conn_id=resource_id, team_name=team_name),
        id="connections",
    ),
    pytest.param(
        "filter_authorized_variables",
        "variable_keys",
        "batch_is_authorized_variable",
        lambda resource_id, team_name: VariableDetails(key=resource_id, team_name=team_name),
        id="variables",
    ),
    pytest.param(
        "filter_authorized_pools",
        "pool_names",
        "batch_is_authorized_pool",
        lambda resource_id, team_name: PoolDetails(name=resource_id, team_name=team_name),
        id="pools",
    ),
]


@pytest.fixture(autouse=True)
def _airflow_3_2_plus():
    with patch(AIRFLOW_V_3_2_PLUS_PATH, True):
        yield


@pytest.fixture
def setup(request):
    conf, team_names, users = SETUPS[request.param]
    with conf_vars(conf):
        yield OidcAuthManager(), team_names, users


@pytest.mark.parametrize(("setup", "user_name"), CASES, indirect=["setup"])
@pytest.mark.parametrize(("filter_method_name", "ids_param", "batch_method_name", "details"), KINDS)
class TestMatchesSingleChecks:
    def test_filter_authorized(
        self, setup, user_name, filter_method_name, ids_param, batch_method_name, details
    ):
        auth_manager, team_names, users = setup
        user = users[user_name]
        default_filter = getattr(BaseAuthManager, filter_method_name)

        for method, team_name in itertools.product(METHODS, team_names):
            kwargs = {ids_param: set(IDS), "user": user, "method": method, "team_name": team_name}

            assert getattr(auth_manager, filter_method_name)(**kwargs) == default_filter(
                auth_manager, **kwargs
            ), (method, team_name)

    def test_batch_is_authorized(
        self, setup, user_name, filter_method_name, ids_param, batch_method_name, details
    ):
        auth_manager, team_names, users = setup
        user = users[user_name]
        default_batch = getattr(BaseAuthManager, batch_method_name)
        # Requests naming a resource, a team only, or nothing: alone and in pairs.
        requests = [
            {"method": method, "details": details(resource_id, team_name)}
            for method in METHODS
            for team_name in team_names
            for resource_id in ["finance_daily", "Finance_daily", "payroll_export", "finance", None]
        ]
        requests += [{"method": method, "details": None} for method in METHODS]
        requests += [{"method": method} for method in METHODS]
        batches = [[], *([request] for request in requests), *itertools.combinations(requests, 2)]

        mismatches = [
            batch
            for batch in batches
            if getattr(auth_manager, batch_method_name)(batch, user=user)
            is not default_batch(auth_manager, batch, user=user)
        ]

        assert mismatches == []


class TestBatchIsAuthorized:
    @pytest.fixture
    def auth_manager(self):
        with conf_vars(SINGLE_TEAM_CONF):
            yield OidcAuthManager()

    def test_answers_differ_between_users(self, auth_manager):
        # Guards the comparison with the default implementation against a batch that is always denied.
        requests = [
            {"method": "GET", "details": DagDetails(id="finance_daily")},
            {"method": "PUT", "details": DagDetails(id="finance_daily")},
            {"method": "GET", "details": DagDetails(id="finance_export")},
        ]

        assert auth_manager.batch_is_authorized_dag(requests, user=_user(grant_groups=["finance"])) is True
        assert (
            auth_manager.batch_is_authorized_dag(
                [*requests, {"method": "PUT", "details": DagDetails(id="finance_export")}],
                user=_user(grant_groups=["finance"]),
            )
            is False
        )
        assert auth_manager.batch_is_authorized_dag(requests, user=_user(role=VIEWER)) is False
        assert auth_manager.batch_is_authorized_dag(requests, user=_user(role=USER)) is True

    def test_dag_access_entity_is_ignored(self, auth_manager):
        requests = [
            {"method": "PUT", "access_entity": entity, "details": DagDetails(id="finance_daily")}
            for entity in DagAccessEntity
        ]

        assert auth_manager.batch_is_authorized_dag(requests, user=_user(grant_groups=["finance"])) is True

    @pytest.mark.parametrize(
        ("user", "expected"),
        [
            (_user(role=VIEWER), set(IDS)),
            (_user(grant_groups=["finance"]), {"finance_daily", "finance_export", "a[b"}),
            (_user(), set()),
        ],
        ids=["role", "grants", "no-access"],
    )
    def test_filter_authorized_dag_ids_starts_no_thread(self, auth_manager, user, expected):
        with patch.object(
            ThreadPoolExecutor, "__init__", autospec=True, side_effect=AssertionError("thread pool")
        ):
            assert auth_manager.filter_authorized_dag_ids(dag_ids=set(IDS), user=user) == expected
