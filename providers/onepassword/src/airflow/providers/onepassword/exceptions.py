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
"""Exceptions raised by the 1Password secrets backend."""

from __future__ import annotations

from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied


class OnePasswordError(AirflowSecretsBackendAccessDenied):
    """1Password could not give an authoritative answer, so the lookup fails."""


class OnePasswordLookupError(OnePasswordError):
    """The vault or item is ambiguous, inaccessible or malformed (as opposed to absent)."""


class OnePasswordUnavailableError(OnePasswordError):
    """Authentication failed, or 1Password timed out, rate limited or returned an error."""


class OnePasswordFallThrough(RuntimeError):
    """Raised in place of the errors above when ``fall_through_on_error`` is enabled."""
