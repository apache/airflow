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
"""OpenID Connect auth manager."""

from __future__ import annotations

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS

if not AIRFLOW_V_3_0_PLUS:
    raise AirflowOptionalProviderFeatureException("The OpenID Connect auth manager needs Airflow 3.0+.")

try:
    import jwt  # noqa: F401
    import requests  # noqa: F401
except ImportError as e:
    raise AirflowOptionalProviderFeatureException(
        "The OpenID Connect auth manager needs the oidc extra of the standard provider: "
        "pip install 'apache-airflow-providers-standard[oidc]'"
    ) from e
