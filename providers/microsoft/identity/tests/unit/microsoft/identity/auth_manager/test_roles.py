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

import pytest

from airflow.providers.microsoft.identity.auth_manager.oidc import OidcAuthenticationError
from airflow.providers.microsoft.identity.auth_manager.roles import (
    OidcAuthManagerRole,
    ResourceGrant,
    ResourceKind,
    filter_granted_ids,
    get_claim,
    get_claim_values,
    get_grant_role,
    get_highest_grant_role,
    get_role_by_name,
    parse_resource_role_mapping,
    parse_role_mapping,
    parse_team_role_mapping,
    resolve_grant_groups,
    resolve_role,
    resolve_team_roles,
    resolve_username,
)

USERNAME_CLAIMS = ["upn", "unique_name", "email", "sub"]
ROLE_URI_CLAIM = "http://schemas.microsoft.com/ws/2008/06/identity/claims/role"
ROLES_CLAIMS = ["role", "roles", "group", "groups", ROLE_URI_CLAIM]


class TestResolveUsername:
    @pytest.mark.parametrize(
        ("claims", "expected"),
        [
            (
                {"upn": "jdoe@example.com", "unique_name": "EXAMPLE\\jdoe", "sub": "opaque"},
                "jdoe@example.com",
            ),
            ({"unique_name": "EXAMPLE\\jdoe", "sub": "opaque"}, "EXAMPLE\\jdoe"),
            ({"upn": "  ", "unique_name": " jdoe ", "sub": "opaque"}, "jdoe"),
            ({"upn": ["jdoe@example.com"], "email": "jdoe@example.com"}, "jdoe@example.com"),
            ({"name": "Doe John", "sub": "opaque"}, "opaque"),
        ],
    )
    def test_first_non_blank_string_claim_is_used(self, claims, expected):
        assert resolve_username(claims, USERNAME_CLAIMS) == expected

    @pytest.mark.parametrize(
        ("claims", "expected"),
        [
            ({"unique_name": " EXAMPLE\\jdoe"}, "jdoe"),
            ({"unique_name": "EXAMPLE\\ ", "email": "jdoe@example.com"}, "jdoe@example.com"),
        ],
    )
    def test_normalize(self, claims, expected):
        assert (
            resolve_username(claims, USERNAME_CLAIMS, normalize=lambda name: name.rpartition("\\")[2])
            == expected
        )

    def test_nested_claim(self):
        claims = {"sub": "opaque", "user": {"login": "jdoe"}}

        assert resolve_username(claims, ["user.login", "sub"]) == "jdoe"

    def test_no_username_claim(self):
        with pytest.raises(OidcAuthenticationError):
            resolve_username({"name": "Doe John", "upn": ""}, USERNAME_CLAIMS)


class TestGetClaim:
    @pytest.mark.parametrize(
        ("claims", "name", "expected"),
        [
            pytest.param({"roles": ["a"]}, "roles", ["a"], id="top_level"),
            pytest.param({"realm_access": {"roles": ["a"]}}, "realm_access.roles", ["a"], id="nested"),
            pytest.param({"a": {"b": {"c": "x"}}}, "a.b.c", "x", id="deeply_nested"),
            pytest.param({ROLE_URI_CLAIM: "x"}, ROLE_URI_CLAIM, "x", id="dotted_name"),
            pytest.param({"a.b": "literal", "a": {"b": "nested"}}, "a.b", "literal", id="literal_name_first"),
            pytest.param({"realm_access": {"groups": ["a"]}}, "realm_access.roles", None, id="missing"),
            pytest.param({"realm_access": ["roles"]}, "realm_access.roles", None, id="not_an_object"),
            pytest.param({}, "roles", None, id="empty"),
        ],
    )
    def test_get_claim(self, claims, name, expected):
        assert get_claim(claims, name) == expected


class TestGetClaimValues:
    @pytest.mark.parametrize(
        ("claims", "expected"),
        [
            ({"role": "Airflow Users"}, ["Airflow Users"]),
            ({"role": ["Airflow Users", "Domain Users"]}, ["Airflow Users", "Domain Users"]),
            ({"role": ["Airflow Users", 42, None]}, ["Airflow Users"]),
            ({ROLE_URI_CLAIM: "Airflow Admins"}, ["Airflow Admins"]),
            ({"role": "Airflow Users", "group": ["Airflow Admins"]}, ["Airflow Users", "Airflow Admins"]),
            ({"role": {"name": "Airflow Users"}, "unrelated": "Airflow Admins"}, []),
        ],
    )
    def test_get_claim_values(self, claims, expected):
        assert get_claim_values(claims, ROLES_CLAIMS) == expected

    def test_nested_claims(self):
        claims = {"realm_access": {"roles": ["Airflow Users"]}, "groups": "Airflow Admins"}

        assert get_claim_values(claims, ["realm_access.roles", "groups"]) == [
            "Airflow Users",
            "Airflow Admins",
        ]


class TestParseRoleMapping:
    def test_valid_mapping(self):
        assert parse_role_mapping('{"Airflow Admins": "ADMIN", "CN=Ops,OU=Groups": "op"}') == {
            "airflow admins": OidcAuthManagerRole.ADMIN,
            "cn=ops,ou=groups": OidcAuthManagerRole.OP,
        }

    @pytest.mark.parametrize(
        ("raw", "match"),
        [
            ("{not json", "not valid JSON"),
            ('["Airflow Admins"]', "JSON object"),
            ('{"Airflow Admins": "SUPERUSER"}', "'Airflow Admins'"),
            ('{"Airflow Admins": 3}', "'Airflow Admins'"),
            ('{"Airflow Admins": "ADMIN", "AIRFLOW ADMINS": "VIEWER"}', "'AIRFLOW ADMINS'"),
        ],
    )
    def test_invalid_mapping(self, raw, match):
        with pytest.raises(ValueError, match=match):
            parse_role_mapping(raw)


def test_get_role_by_name_rejects_unknown_role():
    with pytest.raises(ValueError, match="VIEWER, USER, OP, ADMIN"):
        get_role_by_name("SUPERUSER")


class TestResolveRole:
    MAPPING = {
        "airflow admins": OidcAuthManagerRole.ADMIN,
        "airflow users": OidcAuthManagerRole.USER,
    }

    @pytest.mark.parametrize(
        ("values", "default_role", "expected"),
        [
            (["Airflow Users", "Airflow Admins"], None, OidcAuthManagerRole.ADMIN),
            (["AIRFLOW USERS"], None, OidcAuthManagerRole.USER),
            (["Domain Users", "Airflow Users"], OidcAuthManagerRole.OP, OidcAuthManagerRole.USER),
            (["Domain Users"], OidcAuthManagerRole.VIEWER, OidcAuthManagerRole.VIEWER),
            (["Domain Users"], None, None),
            ([], None, None),
        ],
    )
    def test_resolve_role(self, values, default_role, expected):
        assert resolve_role(values, self.MAPPING, default_role) == expected


class TestParseTeamRoleMapping:
    def test_valid_mapping(self):
        assert parse_team_role_mapping(
            '{"Team A Ops": "team_a:OP", "CN=B,OU=Groups": " team_b : viewer", "Ns": "ns:x:admin"}'
        ) == {
            "team a ops": ("team_a", OidcAuthManagerRole.OP),
            "cn=b,ou=groups": ("team_b", OidcAuthManagerRole.VIEWER),
            "ns": ("ns:x", OidcAuthManagerRole.ADMIN),
        }

    @pytest.mark.parametrize(
        ("raw", "match"),
        [
            ("{not json", "not valid JSON"),
            ('["Team A Ops"]', "JSON object"),
            ('{"Team A Ops": "OP"}', "'Team A Ops' must be a '<team>:<role>' string"),
            ('{"Team A Ops": " :OP"}', "'Team A Ops' must be a '<team>:<role>' string"),
            ('{"Team A Ops": 3}', "'Team A Ops' must be a '<team>:<role>' string"),
            ('{"Team A Ops": "team_a:SUPERUSER"}', "Invalid role for team_role_mapping key 'Team A Ops'"),
            ('{"Team A Ops": "team_a:"}', "Invalid role for team_role_mapping key 'Team A Ops'"),
            (
                '{"Team A Ops": "team_a:OP", "TEAM A OPS": "team_b:OP"}',
                "'TEAM A OPS' is defined more than once",
            ),
        ],
    )
    def test_invalid_mapping(self, raw, match):
        with pytest.raises(ValueError, match=match):
            parse_team_role_mapping(raw)


class TestResolveTeamRoles:
    MAPPING = {
        "team a viewers": ("team_a", OidcAuthManagerRole.VIEWER),
        "team a ops": ("team_a", OidcAuthManagerRole.OP),
        "team b users": ("team_b", OidcAuthManagerRole.USER),
    }

    @pytest.mark.parametrize(
        ("values", "expected"),
        [
            (["Team A Ops", "Team A Viewers"], {"team_a": OidcAuthManagerRole.OP}),
            (["Team A Viewers", "Team A Ops"], {"team_a": OidcAuthManagerRole.OP}),
            (
                ["TEAM B USERS", "Domain Users", "team a viewers"],
                {"team_b": OidcAuthManagerRole.USER, "team_a": OidcAuthManagerRole.VIEWER},
            ),
            (["Domain Users"], {}),
            ([], {}),
        ],
    )
    def test_resolve_team_roles(self, values, expected):
        assert resolve_team_roles(values, self.MAPPING) == expected


VIEWER = OidcAuthManagerRole.VIEWER
USER = OidcAuthManagerRole.USER
OP = OidcAuthManagerRole.OP
ADMIN = OidcAuthManagerRole.ADMIN


DAGS = ResourceKind.DAGS
CONNECTIONS = ResourceKind.CONNECTIONS
VARIABLES = ResourceKind.VARIABLES
POOLS = ResourceKind.POOLS

GRANT_RULE_ERROR = (
    "^Each grant of resource_role_mapping key 'Finance Ops' must be an object with one of 'dags', "
    "'connections', 'variables' or 'pools', a 'role' and an optional 'team'$"
)


class TestParseResourceRoleMapping:
    def test_valid_mapping(self):
        raw = (
            '{"Finance Ops": [{"dags": " finance_* ", "role": "user"}, {"dags": "payroll", "role": "OP"}],'
            ' "CN=Audit,OU=Groups": [{"dags": "*", "role": "VIEWER"}]}'
        )

        assert parse_resource_role_mapping(raw, multi_team=False) == {
            "finance ops": [
                ResourceGrant(DAGS, "finance_*", USER, None),
                ResourceGrant(DAGS, "payroll", OP, None),
            ],
            "cn=audit,ou=groups": [ResourceGrant(DAGS, "*", VIEWER, None)],
        }

    def test_valid_mapping_of_every_kind(self):
        raw = (
            '{"Finance Ops": [{"dags": "finance_*", "role": "USER"}, {"connections": " finance_* ", "role": "op"},'
            ' {"variables": "finance_*", "role": "ADMIN"}, {"pools": "finance", "role": "VIEWER"}]}'
        )

        assert parse_resource_role_mapping(raw, multi_team=False) == {
            "finance ops": [
                ResourceGrant(DAGS, "finance_*", USER, None),
                ResourceGrant(CONNECTIONS, "finance_*", OP, None),
                ResourceGrant(VARIABLES, "finance_*", ADMIN, None),
                ResourceGrant(POOLS, "finance", VIEWER, None),
            ],
        }

    def test_valid_mapping_with_teams(self):
        raw = (
            '{"Team A Finance": [{"dags": "finance_*", "role": "ADMIN", "team": " team_a "},'
            ' {"connections": "finance_*", "role": "OP", "team": "team_a"},'
            ' {"dags": "shared", "role": "VIEWER", "team": null}]}'
        )

        assert parse_resource_role_mapping(raw, multi_team=True) == {
            "team a finance": [
                ResourceGrant(DAGS, "finance_*", ADMIN, "team_a"),
                ResourceGrant(CONNECTIONS, "finance_*", OP, "team_a"),
                ResourceGrant(DAGS, "shared", VIEWER, None),
            ],
        }

    def test_empty_object(self):
        assert parse_resource_role_mapping("{}", multi_team=False) == {}

    @pytest.mark.parametrize(
        ("raw", "multi_team", "match"),
        [
            ("{not json", False, "^resource_role_mapping is not valid JSON"),
            ('[{"dags": "a", "role": "OP"}]', False, "^resource_role_mapping must be a JSON object$"),
            ('"Finance Ops"', False, "^resource_role_mapping must be a JSON object$"),
            (
                '{"Finance Ops": []}',
                False,
                "^The value of resource_role_mapping key 'Finance Ops' must be a non-empty list$",
            ),
            (
                '{"Finance Ops": {"dags": "a", "role": "OP"}}',
                False,
                "^The value of resource_role_mapping key 'Finance Ops' must be a non-empty list$",
            ),
            (
                '{"Finance Ops": "OP"}',
                False,
                "^The value of resource_role_mapping key 'Finance Ops' must be a non-empty list$",
            ),
            ('{"Finance Ops": [{"dags": "a", "role": "OP", "teams": "team_a"}]}', True, GRANT_RULE_ERROR),
            ('{"Finance Ops": [{"role": "OP"}]}', False, GRANT_RULE_ERROR),
            ('{"Finance Ops": [{"dags": "a"}]}', False, GRANT_RULE_ERROR),
            ('{"Finance Ops": ["finance_*"]}', False, GRANT_RULE_ERROR),
            ('{"Finance Ops": [{"dags": "a", "connections": "a", "role": "OP"}]}', False, GRANT_RULE_ERROR),
            ('{"Finance Ops": [{"assets": "a", "role": "OP"}]}', False, GRANT_RULE_ERROR),
            ('{"Finance Ops": [{"dag": "a", "role": "OP"}]}', False, GRANT_RULE_ERROR),
            (
                '{"Finance Ops": [{"dags": "  ", "role": "OP"}]}',
                False,
                "^The 'dags' of resource_role_mapping key 'Finance Ops' must be a non-empty string$",
            ),
            (
                '{"Finance Ops": [{"dags": ["a"], "role": "OP"}]}',
                False,
                "^The 'dags' of resource_role_mapping key 'Finance Ops' must be a non-empty string$",
            ),
            (
                '{"Finance Ops": [{"connections": "", "role": "OP"}]}',
                False,
                "^The 'connections' of resource_role_mapping key 'Finance Ops' must be a non-empty string$",
            ),
            (
                '{"Finance Ops": [{"variables": 1, "role": "OP"}]}',
                False,
                "^The 'variables' of resource_role_mapping key 'Finance Ops' must be a non-empty string$",
            ),
            (
                '{"Finance Ops": [{"pools": " ", "role": "OP"}]}',
                False,
                "^The 'pools' of resource_role_mapping key 'Finance Ops' must be a non-empty string$",
            ),
            (
                '{"Finance Ops": [{"dags": "a", "role": "SUPERUSER"}]}',
                False,
                "^Invalid role for resource_role_mapping key 'Finance Ops'",
            ),
            (
                '{"Finance Ops": [{"dags": "a", "role": 3}]}',
                False,
                "^The 'role' of resource_role_mapping key 'Finance Ops' must be a string$",
            ),
            (
                '{"Finance Ops": [{"connections": "a", "role": "USER"}]}',
                False,
                "^The role of a 'connections' grant of resource_role_mapping key 'Finance Ops' must be at "
                "least OP$",
            ),
            (
                '{"Finance Ops": [{"variables": "a", "role": "VIEWER"}]}',
                False,
                "^The role of a 'variables' grant of resource_role_mapping key 'Finance Ops' must be at "
                "least OP$",
            ),
            (
                '{"Finance Ops": [{"connections": "a", "role": "OP", "team": "team_a"}]}',
                False,
                "^The 'team' of resource_role_mapping key 'Finance Ops' must be a team name and requires "
                "\\[core\\] multi_team$",
            ),
            (
                '{"Finance Ops": [{"dags": "a", "role": "OP", "team": " "}]}',
                True,
                "^The 'team' of resource_role_mapping key 'Finance Ops' must be a team name",
            ),
            (
                '{"Finance Ops": [{"dags": "a", "role": "OP", "team": 1}]}',
                True,
                "^The 'team' of resource_role_mapping key 'Finance Ops' must be a team name",
            ),
            (
                '{"Finance Ops": [{"dags": "a", "role": "OP"}], "FINANCE OPS": [{"pools": "b", "role": "OP"}]}',
                False,
                "^resource_role_mapping key 'FINANCE OPS' is defined more than once \\(keys are "
                "case-insensitive\\)$",
            ),
        ],
    )
    def test_invalid_mapping(self, raw, multi_team, match):
        with pytest.raises(ValueError, match=match):
            parse_resource_role_mapping(raw, multi_team=multi_team)


GRANT_MAPPING = {
    "finance ops": [
        ResourceGrant(DAGS, "finance_*", USER, None),
        ResourceGrant(CONNECTIONS, "finance_*", OP, None),
        ResourceGrant(POOLS, "finance", OP, None),
    ],
    "finance auditors": [
        ResourceGrant(DAGS, "finance_*", VIEWER, None),
        ResourceGrant(DAGS, "audit_report", VIEWER, None),
    ],
    "payroll admins": [ResourceGrant(DAGS, "payroll_export", OP, None)],
    "team a finance": [
        ResourceGrant(DAGS, "finance_*", OP, "team_a"),
        ResourceGrant(VARIABLES, "finance_*", ADMIN, "team_a"),
    ],
}


class TestResolveGrantGroups:
    @pytest.mark.parametrize(
        ("values", "expected"),
        [
            (["Finance Ops"], ["finance ops"]),
            (["FINANCE OPS", "finance ops", "Finance Auditors"], ["finance auditors", "finance ops"]),
            (["Payroll Admins", "Domain Users", "Finance Ops"], ["finance ops", "payroll admins"]),
            (["Domain Users", "Airflow Admins"], []),
            ([], []),
        ],
    )
    def test_resolve_grant_groups(self, values, expected):
        assert resolve_grant_groups(values, GRANT_MAPPING) == expected


class TestGetGrantRole:
    @pytest.mark.parametrize(
        ("grant_groups", "kind", "resource_id", "team_name", "expected"),
        [
            (["finance ops"], DAGS, "finance_daily", None, USER),
            (["finance ops"], DAGS, "finance_", None, USER),
            (["finance ops"], DAGS, "finance", None, None),
            (["finance ops"], DAGS, "Finance_daily", None, None),
            (["finance ops"], DAGS, "my_finance_daily", None, None),
            (["finance ops"], CONNECTIONS, "finance_db", None, OP),
            (["finance ops"], CONNECTIONS, "FINANCE_DB", None, None),
            (["finance ops"], POOLS, "finance", None, OP),
            (["finance ops"], POOLS, "finance_2", None, None),
            (["finance auditors"], DAGS, "audit_report", None, VIEWER),
            (["finance auditors"], DAGS, "audit_report_2", None, None),
            (["payroll admins"], DAGS, "payroll_export", None, OP),
            (["finance ops", "finance auditors"], DAGS, "finance_daily", None, USER),
            (["finance auditors", "finance ops"], DAGS, "finance_daily", None, USER),
            (["team a finance"], DAGS, "finance_daily", "team_a", OP),
            (["team a finance"], DAGS, "finance_daily", "team_b", None),
            (["team a finance"], DAGS, "finance_daily", "TEAM_A", None),
            (["team a finance"], DAGS, "finance_daily", None, None),
            (["team a finance"], VARIABLES, "finance_rate", "team_a", ADMIN),
            (["team a finance"], VARIABLES, "finance_rate", None, None),
            (["finance ops"], DAGS, "finance_daily", "team_a", None),
            (["finance ops"], CONNECTIONS, "finance_db", "team_a", None),
            (["finance ops", "team a finance"], DAGS, "finance_daily", "team_a", OP),
            (["unknown group"], DAGS, "finance_daily", None, None),
            (["unknown group", "finance auditors"], DAGS, "finance_daily", None, VIEWER),
            (["Finance Ops"], DAGS, "finance_daily", None, None),
            ([], DAGS, "finance_daily", None, None),
        ],
    )
    def test_get_grant_role(self, grant_groups, kind, resource_id, team_name, expected):
        assert get_grant_role(grant_groups, GRANT_MAPPING, kind, resource_id, team_name) == expected

    @pytest.mark.parametrize(
        ("grant_kind", "checked_kind"),
        [
            (DAGS, CONNECTIONS),
            (CONNECTIONS, VARIABLES),
            (VARIABLES, POOLS),
            (POOLS, DAGS),
        ],
    )
    def test_grant_of_another_kind_gives_nothing(self, grant_kind, checked_kind):
        mapping = {"g": [ResourceGrant(grant_kind, "finance_*", ADMIN, None)]}

        assert get_grant_role(["g"], mapping, grant_kind, "finance_x", None) == ADMIN
        assert get_grant_role(["g"], mapping, checked_kind, "finance_x", None) is None

    @pytest.mark.parametrize(
        ("pattern", "resource_id", "expected"),
        [
            ("etl_?", "etl_1", ADMIN),
            ("etl_?", "etl_10", None),
            ("etl_[ab]", "etl_b", ADMIN),
            ("etl_[ab]", "etl_c", None),
            ("etl_[!ab]", "etl_c", ADMIN),
            ("etl.daily", "etl.daily", ADMIN),
            ("etl.daily", "etlxdaily", None),
            ("*", "anything", ADMIN),
        ],
    )
    def test_fnmatch_patterns(self, pattern, resource_id, expected):
        mapping = {"g": [ResourceGrant(CONNECTIONS, pattern, ADMIN, None)]}

        assert get_grant_role(["g"], mapping, CONNECTIONS, resource_id, None) == expected


class TestFilterGrantedIds:
    RESOURCE_IDS = [
        "finance_daily",
        "finance_",
        "finance",
        "Finance_daily",
        "my_finance_daily",
        "finance_daily\n",
        "audit_report",
        "audit_report_2",
        "payroll_export",
        "etl_1",
        "etl_10",
        "etl_b",
        "etl.daily",
        "etlxdaily",
        "",
    ]

    @pytest.mark.parametrize("min_role", list(OidcAuthManagerRole))
    @pytest.mark.parametrize("team_name", [None, "team_a", "team_b"])
    @pytest.mark.parametrize("kind", list(ResourceKind))
    @pytest.mark.parametrize(
        "grant_groups",
        [
            ["finance ops"],
            ["finance auditors"],
            ["finance ops", "finance auditors", "payroll admins"],
            ["team a finance"],
            ["finance ops", "team a finance"],
            ["patterns"],
            ["unknown group", "finance auditors"],
            ["unknown group"],
            [],
        ],
    )
    def test_matches_get_grant_role(self, grant_groups, kind, team_name, min_role):
        mapping = {
            **GRANT_MAPPING,
            "patterns": [
                ResourceGrant(kind, pattern, OP, team_name)
                for pattern in ("etl_?", "etl_[ab]", "etl_[!ab]", "etl.daily", "finance_daily")
            ],
        }
        expected = {
            resource_id
            for resource_id in self.RESOURCE_IDS
            if (role := get_grant_role(grant_groups, mapping, kind, resource_id, team_name)) is not None
            and role >= min_role
        }

        assert (
            filter_granted_ids(grant_groups, mapping, kind, self.RESOURCE_IDS, team_name, min_role)
            == expected
        )

    def test_filter_granted_ids(self):
        resource_ids = ["finance_daily", "finance_export", "audit_report", "payroll_export", "hr"]

        assert filter_granted_ids(
            ["finance auditors", "payroll admins"], GRANT_MAPPING, DAGS, resource_ids, None, VIEWER
        ) == {"finance_daily", "finance_export", "audit_report", "payroll_export"}
        assert filter_granted_ids(
            ["finance auditors", "payroll admins"], GRANT_MAPPING, DAGS, resource_ids, None, USER
        ) == {"payroll_export"}
        assert (
            filter_granted_ids(["finance auditors"], GRANT_MAPPING, DAGS, resource_ids, "team_a", VIEWER)
            == set()
        )
        assert filter_granted_ids(["finance auditors"], GRANT_MAPPING, DAGS, [], None, VIEWER) == set()


class TestGetHighestGrantRole:
    @pytest.mark.parametrize(
        ("grant_groups", "kind", "expected"),
        [
            (["finance ops"], DAGS, USER),
            (["finance ops"], CONNECTIONS, OP),
            (["finance ops"], VARIABLES, None),
            (["finance ops", "payroll admins"], DAGS, OP),
            (["finance ops", "team a finance"], DAGS, OP),
            (["team a finance"], VARIABLES, ADMIN),
            (["finance auditors"], POOLS, None),
            (["unknown group"], DAGS, None),
            ([], DAGS, None),
        ],
    )
    def test_get_highest_grant_role(self, grant_groups, kind, expected):
        assert get_highest_grant_role(grant_groups, GRANT_MAPPING, kind) == expected
