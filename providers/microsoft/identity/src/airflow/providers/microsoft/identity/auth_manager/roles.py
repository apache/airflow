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

"""Map token claims to an Airflow user name and roles."""

from __future__ import annotations

import fnmatch
import json
import logging
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from enum import Enum, IntEnum
from typing import Any, NamedTuple

from airflow.providers.microsoft.identity.auth_manager.oidc import OidcAuthenticationError

log = logging.getLogger(__name__)


class OidcAuthManagerRole(IntEnum):
    """
    Airflow roles of the OpenID Connect auth manager.

    Each role grants the permissions of the roles below it.
    """

    VIEWER = 0
    USER = 1
    OP = 2
    ADMIN = 3


def get_role_by_name(name: str) -> OidcAuthManagerRole:
    """
    Return the role with the given name, case-insensitively.

    :param name: role name, e.g. ``ADMIN``
    """
    try:
        return OidcAuthManagerRole[name.strip().upper()]
    except KeyError:
        raise ValueError(
            f"Unknown Airflow role {name!r}, expected one of {', '.join(OidcAuthManagerRole.__members__)}"
        ) from None


def parse_role_mapping(raw: str) -> dict[str, OidcAuthManagerRole]:
    """
    Parse the ``role_mapping`` option.

    Keys are case-folded because group names are case-insensitive in Active Directory and LDAP.

    :param raw: JSON object mapping claim values to role names
    :return: mapping of case-folded claim values to roles
    """
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"role_mapping is not valid JSON: {e.msg} (position {e.pos})") from None
    if not isinstance(loaded, dict):
        raise ValueError("role_mapping must be a JSON object")
    mapping: dict[str, OidcAuthManagerRole] = {}
    for key, role_name in loaded.items():
        if not isinstance(role_name, str):
            raise ValueError(f"The role of role_mapping key {key!r} must be a string")
        try:
            role = get_role_by_name(role_name)
        except ValueError as e:
            raise ValueError(f"Invalid role for role_mapping key {key!r}: {e}") from None
        folded_key = key.casefold()
        if folded_key in mapping:
            raise ValueError(
                f"role_mapping key {key!r} is defined more than once (keys are case-insensitive)"
            )
        mapping[folded_key] = role
    return mapping


def parse_team_role_mapping(raw: str) -> dict[str, tuple[str, OidcAuthManagerRole]]:
    """
    Parse the ``team_role_mapping`` option.

    :param raw: JSON object mapping claim values to ``"<team>:<role>"`` strings
    :return: mapping of case-folded claim values to ``(team, role)`` tuples
    """
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"team_role_mapping is not valid JSON: {e.msg} (position {e.pos})") from None
    if not isinstance(loaded, dict):
        raise ValueError("team_role_mapping must be a JSON object")
    mapping: dict[str, tuple[str, OidcAuthManagerRole]] = {}
    for key, value in loaded.items():
        team, _, role_name = value.rpartition(":") if isinstance(value, str) else ("", "", "")
        if not team.strip():
            raise ValueError(f"The value of team_role_mapping key {key!r} must be a '<team>:<role>' string")
        try:
            role = get_role_by_name(role_name)
        except ValueError as e:
            raise ValueError(f"Invalid role for team_role_mapping key {key!r}: {e}") from None
        folded_key = key.casefold()
        if folded_key in mapping:
            raise ValueError(
                f"team_role_mapping key {key!r} is defined more than once (keys are case-insensitive)"
            )
        mapping[folded_key] = (team.strip(), role)
    return mapping


def resolve_team_roles(
    values: Sequence[str], mapping: Mapping[str, tuple[str, OidcAuthManagerRole]]
) -> dict[str, OidcAuthManagerRole]:
    """
    Return the highest role of the user in each team mapped from the claim values.

    :param values: group or role claim values
    :param mapping: mapping returned by :func:`parse_team_role_mapping`
    """
    teams: dict[str, OidcAuthManagerRole] = {}
    for value in values:
        if (team_role := mapping.get(value.casefold())) is not None:
            team, role = team_role
            teams[team] = max(role, teams.get(team, role))
    return teams


class ResourceKind(Enum):
    """Kind of resource a grant applies to; the value is its key in ``resource_role_mapping``."""

    DAGS = "dags"
    CONNECTIONS = "connections"
    VARIABLES = "variables"
    POOLS = "pools"


# Lowest role that gives any access to a resource of each kind: a grant below it would give nothing.
MIN_GRANT_ROLES: dict[ResourceKind, OidcAuthManagerRole] = {
    ResourceKind.DAGS: OidcAuthManagerRole.VIEWER,
    ResourceKind.CONNECTIONS: OidcAuthManagerRole.OP,
    ResourceKind.VARIABLES: OidcAuthManagerRole.OP,
    ResourceKind.POOLS: OidcAuthManagerRole.VIEWER,
}


class ResourceGrant(NamedTuple):
    """
    Role given on the resources of one kind whose ID matches a pattern.

    :param kind: kind of the resources
    :param pattern: ``fnmatch`` pattern matched case-sensitively against the Dag ID, connection ID,
        variable key or pool name
    :param role: role given on the matching resources
    :param team: team the matching resources must belong to, or ``None`` for resources of no team
    """

    kind: ResourceKind
    pattern: str
    role: OidcAuthManagerRole
    team: str | None


_GRANT_KIND_KEYS = frozenset(kind.value for kind in ResourceKind)
_GRANT_KEYS = _GRANT_KIND_KEYS | {"role", "team"}


def parse_resource_role_mapping(raw: str, *, multi_team: bool) -> dict[str, list[ResourceGrant]]:
    """
    Parse the ``resource_role_mapping`` option.

    :param raw: JSON object mapping claim values to lists of grants, each an object with one of
        ``dags``, ``connections``, ``variables`` or ``pools``, a ``role`` and an optional ``team``
    :param multi_team: whether multi-team mode is enabled; ``team`` is only allowed then
    :return: mapping of case-folded claim values to their resource grants
    """
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"resource_role_mapping is not valid JSON: {e.msg} (position {e.pos})") from None
    if not isinstance(loaded, dict):
        raise ValueError("resource_role_mapping must be a JSON object")
    mapping: dict[str, list[ResourceGrant]] = {}
    for key, rules in loaded.items():
        if not isinstance(rules, list) or not rules:
            raise ValueError(f"The value of resource_role_mapping key {key!r} must be a non-empty list")
        grants = []
        for rule in rules:
            kind_keys = rule.keys() & _GRANT_KIND_KEYS if isinstance(rule, dict) else set()
            if len(kind_keys) != 1 or "role" not in rule or not rule.keys() <= _GRANT_KEYS:
                raise ValueError(
                    f"Each grant of resource_role_mapping key {key!r} must be an object with one of 'dags', "
                    "'connections', 'variables' or 'pools', a 'role' and an optional 'team'"
                )
            kind = ResourceKind(kind_keys.pop())
            pattern, team = rule[kind.value], rule.get("team")
            if not isinstance(pattern, str) or not pattern.strip():
                raise ValueError(
                    f"The {kind.value!r} of resource_role_mapping key {key!r} must be a non-empty string"
                )
            if team is not None and (not multi_team or not isinstance(team, str) or not team.strip()):
                raise ValueError(
                    f"The 'team' of resource_role_mapping key {key!r} must be a team name and requires "
                    "[core] multi_team"
                )
            if not isinstance(rule["role"], str):
                raise ValueError(f"The 'role' of resource_role_mapping key {key!r} must be a string")
            try:
                role = get_role_by_name(rule["role"])
            except ValueError as e:
                raise ValueError(f"Invalid role for resource_role_mapping key {key!r}: {e}") from None
            if role < (min_role := MIN_GRANT_ROLES[kind]):
                raise ValueError(
                    f"The role of a {kind.value!r} grant of resource_role_mapping key {key!r} must be at "
                    f"least {min_role.name}"
                )
            grants.append(
                ResourceGrant(
                    kind=kind, pattern=pattern.strip(), role=role, team=team.strip() if team else None
                )
            )
        folded_key = key.casefold()
        if folded_key in mapping:
            raise ValueError(
                f"resource_role_mapping key {key!r} is defined more than once (keys are case-insensitive)"
            )
        mapping[folded_key] = grants
    return mapping


def resolve_grant_groups(values: Sequence[str], mapping: Mapping[str, list[ResourceGrant]]) -> list[str]:
    """
    Return the case-folded claim values that have grants, sorted.

    :param values: group or role claim values
    :param mapping: mapping returned by :func:`parse_resource_role_mapping`
    """
    return sorted({value.casefold() for value in values if value.casefold() in mapping})


def get_grant_role(
    grant_groups: Sequence[str],
    mapping: Mapping[str, list[ResourceGrant]],
    kind: ResourceKind,
    resource_id: str,
    team_name: str | None,
) -> OidcAuthManagerRole | None:
    """
    Return the highest role the user's grants of a kind give on one resource, if any.

    :param grant_groups: case-folded claim values of the user that have grants
    :param mapping: mapping returned by :func:`parse_resource_role_mapping`
    :param kind: kind of the resource
    :param resource_id: Dag ID, connection ID, variable key or pool name of the resource
    :param team_name: team of the resource, if any
    """
    roles = [
        grant.role
        for group in grant_groups
        for grant in mapping.get(group, ())
        if grant.kind == kind and grant.team == team_name and fnmatch.fnmatchcase(resource_id, grant.pattern)
    ]
    return max(roles) if roles else None


def filter_granted_ids(
    grant_groups: Sequence[str],
    mapping: Mapping[str, list[ResourceGrant]],
    kind: ResourceKind,
    resource_ids: Iterable[str],
    team_name: str | None,
    min_role: OidcAuthManagerRole,
) -> set[str]:
    """
    Return the resources of one team on which the user's grants of a kind give at least a role.

    Same answer as comparing :func:`get_grant_role` of each resource with ``min_role``, but the grants
    are selected once and their patterns matched as a single regular expression.

    :param grant_groups: case-folded claim values of the user that have grants
    :param mapping: mapping returned by :func:`parse_resource_role_mapping`
    :param kind: kind of the resources
    :param resource_ids: Dag IDs, connection IDs, variable keys or pool names of the resources
    :param team_name: team of the resources, if any
    :param min_role: lowest role a grant must give to count
    """
    patterns = sorted(
        {
            grant.pattern
            for group in grant_groups
            for grant in mapping.get(group, ())
            if grant.kind == kind and grant.team == team_name and grant.role >= min_role
        }
    )
    if not patterns:
        return set()
    match = re.compile("|".join(fnmatch.translate(pattern) for pattern in patterns)).match
    return {resource_id for resource_id in resource_ids if match(resource_id)}


def get_highest_grant_role(
    grant_groups: Sequence[str], mapping: Mapping[str, list[ResourceGrant]], kind: ResourceKind
) -> OidcAuthManagerRole | None:
    """
    Return the highest role the user's grants of a kind give on any resource, of any team, if any.

    :param grant_groups: case-folded claim values of the user that have grants
    :param mapping: mapping returned by :func:`parse_resource_role_mapping`
    :param kind: kind of the resources
    """
    roles = [grant.role for group in grant_groups for grant in mapping.get(group, ()) if grant.kind == kind]
    return max(roles) if roles else None


def get_claim(claims: Mapping[str, Any], name: str) -> Any:
    """
    Return the value of a claim, or ``None`` if the token does not hold it.

    The name is looked up as a key first, because claim names may contain dots, such as the Microsoft
    role claim ``http://schemas.microsoft.com/ws/2008/06/identity/claims/role``. Only a name missing
    from the claims is read as a dot-separated path in nested objects, such as Keycloak's
    ``realm_access.roles``.

    :param claims: token claims
    :param name: claim name, or dot-separated path
    """
    if name in claims:
        return claims[name]
    value: Any = claims
    for part in name.split("."):
        if not isinstance(value, Mapping) or part not in value:
            return None
        value = value[part]
    return value


def resolve_username(
    claims: Mapping[str, Any],
    claim_names: Sequence[str],
    *,
    normalize: Callable[[str], str] | None = None,
) -> str:
    """
    Return the user name from the first claim holding a non-blank string.

    :param claims: token claims
    :param claim_names: claims to look at, in order of preference
    :param normalize: function applied to each candidate, after stripping blanks; a candidate it
        turns into an empty string is skipped
    """
    for claim_name in claim_names:
        value = get_claim(claims, claim_name)
        if not isinstance(value, str):
            continue
        username = value.strip()
        if normalize is not None:
            username = normalize(username).strip()
        if username:
            return username
    raise OidcAuthenticationError("No user name claim found in the token")


def get_claim_values(claims: Mapping[str, Any], claim_names: Sequence[str]) -> list[str]:
    """
    Return the string values of the given claims.

    A claim may hold a single string or a list; AD FS, for example, emits a multi-valued claim as a
    single string when it has one value and as a list otherwise.

    :param claims: token claims
    :param claim_names: claims to read, each a name or a dot-separated path (see :func:`get_claim`)
    """
    values: list[str] = []
    for claim_name in claim_names:
        value = get_claim(claims, claim_name)
        if isinstance(value, str):
            values.append(value)
        elif isinstance(value, list):
            values.extend(item for item in value if isinstance(item, str))
    return values


def resolve_role(
    values: Sequence[str],
    mapping: Mapping[str, OidcAuthManagerRole],
    default_role: OidcAuthManagerRole | None,
) -> OidcAuthManagerRole | None:
    """
    Return the highest role mapped from the claim values.

    :param values: group or role claim values
    :param mapping: mapping returned by :func:`parse_role_mapping`
    :param default_role: role returned when no value is mapped
    """
    roles = [role for value in values if (role := mapping.get(value.casefold())) is not None]
    if len(roles) < len(values):
        log.debug(
            "Claim values not mapped to an Airflow role: %s",
            [value for value in values if value.casefold() not in mapping],
        )
    return max(roles) if roles else default_role
