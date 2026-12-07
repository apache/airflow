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
"""Device authorization response (RFC 8628) of the CLI login endpoints of the API server."""

from __future__ import annotations

from urllib.parse import urlsplit

from pydantic import BaseModel, Field, field_validator

DEVICE_CODE_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:device_code"
DEFAULT_DEVICE_CODE_INTERVAL = 5


class DeviceAuthorization(BaseModel):
    """Response of the ``device_authorization_endpoint``."""

    device_code: str
    user_code: str
    verification_uri: str
    verification_uri_complete: str | None = None
    expires_in: int = Field(gt=0)
    interval: int = Field(default=DEFAULT_DEVICE_CODE_INTERVAL, gt=0)

    @field_validator("user_code", "verification_uri", "verification_uri_complete")
    @classmethod
    def _check_printable(cls, value: str | None) -> str | None:
        # These are printed to the terminal, so control characters could rewrite what the user sees.
        if value is not None and not value.isprintable():
            raise ValueError("must not contain control characters")
        return value

    @field_validator("verification_uri", "verification_uri_complete")
    @classmethod
    def _check_web_url(cls, value: str | None) -> str | None:
        # The user is sent to this URL to enter their credentials, so only a web page is acceptable.
        if value is not None:
            url = urlsplit(value)
            if url.scheme not in ("https", "http") or not url.netloc:
                raise ValueError("must be an http or https URL")
        return value
