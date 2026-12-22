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

CONF_ISSUER_KEY = "issuer"
CONF_CLIENT_ID_KEY = "client_id"
CONF_CLIENT_SECRET_KEY = "client_secret"
CONF_SCOPE_KEY = "scope"
CONF_USERNAME_CLAIMS_KEY = "username_claims"
CONF_ROLES_CLAIMS_KEY = "roles_claims"
CONF_ROLE_MAPPING_KEY = "role_mapping"
CONF_DEFAULT_ROLE_KEY = "default_role"
CONF_TEAM_ROLE_MAPPING_KEY = "team_role_mapping"
CONF_RESOURCE_ROLE_MAPPING_KEY = "resource_role_mapping"
CONF_LEEWAY_SECONDS_KEY = "leeway_seconds"
CONF_CA_BUNDLE_PATH_KEY = "ca_bundle_path"
CONF_REQUEST_TIMEOUT_SECONDS_KEY = "request_timeout_seconds"
CONF_JWKS_CACHE_TTL_SECONDS_KEY = "jwks_cache_ttl_seconds"
CONF_LOGOUT_FROM_IDP_KEY = "logout_from_idp"

AUTH_REQUEST_COOKIE_MAX_AGE = 300
# Browsers drop cookies larger than 4096 bytes (name, value and attributes included). An ID token
# carrying many group claims can exceed that, in which case logout proceeds without ``id_token_hint``.
MAX_ID_TOKEN_COOKIE_LENGTH = 3800
