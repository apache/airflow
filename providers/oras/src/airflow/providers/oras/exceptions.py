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

"""Exceptions raised by the ORAS provider."""

from __future__ import annotations

from airflow.providers.common.compat.sdk import AirflowException


class OrasDagBundleError(AirflowException):
    """Raised when an ORAS Dag bundle cannot be initialized or refreshed."""


class OrasTimeoutError(TimeoutError):
    """Raised when an ORAS CLI command exceeds its timeout."""
