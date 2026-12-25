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

pytestmark = pytest.mark.db_test


class TestBundleManifestEndpointsVersioning:
    """The bundles endpoints didn't exist before the 2027-02-28 API version."""

    @pytest.mark.parametrize(
        ("method", "path"),
        [
            pytest.param("get", "/execution/bundles/bundle/manifests/v1", id="get-manifest"),
            pytest.param("get", "/execution/jobs/1/bundles/bundle/manifests/v1", id="job-get-manifest"),
            pytest.param("put", "/execution/jobs/1/bundles/bundle/manifests/v1", id="job-put-manifest"),
            pytest.param("get", "/execution/jobs/1/bundles/bundle/ref", id="job-get-ref"),
            pytest.param("put", "/execution/jobs/1/bundles/bundle/ref", id="job-put-ref"),
        ],
    )
    def test_old_version_returns_404(self, client, method, path):
        """Before 2027-02-28 the routes are absent, so routing itself 404s (no endpoint-shaped detail)."""
        client.headers["Airflow-API-Version"] = "2026-10-30"

        response = getattr(client, method)(path)

        assert response.status_code == 404
        assert response.json() == {"detail": "Not Found"}

    def test_head_version_routes_to_endpoint(self, client):
        """At head the route exists: the same request reaches the endpoint's own 403 for an unknown caller."""
        response = client.get("/execution/bundles/bundle/manifests/v1")

        assert response.status_code == 403
        assert response.json()["detail"] == {"reason": "bundle_version_not_granted"}
