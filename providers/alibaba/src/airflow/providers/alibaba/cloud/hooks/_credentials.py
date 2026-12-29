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

from alibabacloud_credentials.provider import OIDCRoleArnCredentialsProvider, RamRoleArnCredentialsProvider

ROLE_AUTH_TYPES = ("RRSA", "RAM_ROLE_ARN")


def get_role_provider(extras: dict) -> OIDCRoleArnCredentialsProvider | RamRoleArnCredentialsProvider:
    """Use the worker's projected OIDC token, optionally chaining to a second RAM role."""
    role_arn = extras.get("role_arn")
    if extras["auth_type"] == "RRSA":
        return OIDCRoleArnCredentialsProvider(role_arn=role_arn)

    if not role_arn:
        raise ValueError("role_arn is required for RAM_ROLE_ARN authentication.")
    return RamRoleArnCredentialsProvider(
        credentials_provider=OIDCRoleArnCredentialsProvider(), role_arn=role_arn
    )
