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

from airflow.providers.microsoft.identity.auth_manager import constants
from airflow.providers.microsoft.identity.get_provider_info import get_provider_info

CONF_KEYS = sorted(
    value for name, value in vars(constants).items() if name.startswith("CONF_") and name.endswith("_KEY")
)


class TestOidcAuthManagerConstants:
    @pytest.mark.parametrize("section", ["oidc_auth_manager", "adfs_auth_manager"])
    @pytest.mark.parametrize("key", CONF_KEYS)
    def test_conf_key_is_a_declared_option(self, section, key):
        assert key in get_provider_info()["config"][section]["options"]

    def test_generic_section_declares_no_other_option(self):
        assert sorted(get_provider_info()["config"]["oidc_auth_manager"]["options"]) == CONF_KEYS

    def test_id_token_cookie_fits_in_a_browser_cookie(self):
        # Browsers drop cookies above 4096 bytes, name and attributes included.
        assert constants.MAX_ID_TOKEN_COOKIE_LENGTH < 4096

    def test_auth_request_cookie_is_short_lived(self):
        assert 0 < constants.AUTH_REQUEST_COOKIE_MAX_AGE <= 600
