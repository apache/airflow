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

from pydantic import BaseModel

from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.providers.microsoft.identity.auth_manager.roles import OidcAuthManagerRole  # noqa: TC001


class OidcAuthManagerUser(BaseModel, BaseUser):
    """
    User authenticated by an OpenID Connect identity provider.

    :param user_id: user name read from the token claims, used as the Airflow user identifier
    :param name: display name of the user
    :param role: global Airflow role resolved from the group or role claims at login, if any
    :param teams: Airflow role of the user in each team, in multi-team mode
    :param grant_groups: case-folded claim values of the user that have grants in ``resource_role_mapping``
    """

    user_id: str
    name: str
    role: OidcAuthManagerRole | None
    teams: dict[str, OidcAuthManagerRole] = {}
    grant_groups: list[str] = []

    def get_id(self) -> str:
        return self.user_id

    def get_name(self) -> str:
        return self.user_id

    def get_display_name(self) -> str:
        return self.name
