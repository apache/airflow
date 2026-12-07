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
from pydantic import ValidationError

from airflowctl.api.datamodels.device_authorization import DeviceAuthorization

AUTHORIZATION = {
    "device_code": "device-code",
    "user_code": "WDJB-MJHT",
    "verification_uri": "https://idp.example.com/device",
    "verification_uri_complete": "https://idp.example.com/device?user_code=WDJB-MJHT",
    "expires_in": 600,
    "interval": 5,
}


@pytest.mark.parametrize("field", ["user_code", "verification_uri", "verification_uri_complete"])
def test_device_authorization_rejects_control_characters(field):
    with pytest.raises(ValidationError):
        DeviceAuthorization.model_validate({**AUTHORIZATION, field: "WDJB\x1b[2K-MJHT"})


@pytest.mark.parametrize("field", ["verification_uri", "verification_uri_complete"])
@pytest.mark.parametrize(
    "value",
    [
        pytest.param("javascript:alert(1)", id="javascript"),
        pytest.param("file:///etc/passwd", id="file"),
        pytest.param("idp.example.com/device", id="no-scheme"),
        pytest.param("https://", id="no-host"),
        pytest.param("Go to the login page", id="text"),
    ],
)
def test_device_authorization_rejects_non_web_urls(field, value):
    with pytest.raises(ValidationError, match="must be an http or https URL"):
        DeviceAuthorization.model_validate({**AUTHORIZATION, field: value})
