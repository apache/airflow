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
"""Helpers shared by the logins through the identity provider of the API server."""

from __future__ import annotations

from urllib.parse import urljoin, urlsplit

from airflowctl.exceptions import AirflowCtlLoginException


def resolve_endpoint(api_url: str, endpoint: str) -> str:
    """Return the URL of a login metadata endpoint, which must be on the API server."""
    url = urljoin(api_url, endpoint)
    if urlsplit(url)[:2] != urlsplit(api_url)[:2]:
        raise AirflowCtlLoginException(f"{endpoint} is not an endpoint of {api_url}.")
    return url
