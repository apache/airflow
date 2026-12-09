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

from chart_utils.helm_template_generator import render_chart

STABLE_SECRETS_TEMPLATE = "templates/secrets/stable-secrets.yaml"


class TestStableSecrets:
    def test_disabled_by_default(self):
        docs = render_chart()

        assert [
            doc
            for doc in docs
            if doc.get("metadata", {}).get("labels", {}).get("component") == "stable-secrets"
        ] == []

    def test_renders_rbac_and_job_when_enabled(self):
        docs = render_chart(
            values={"stableSecrets": {"enabled": True}},
            show_only=[STABLE_SECRETS_TEMPLATE],
        )

        by_kind = {doc["kind"]: doc for doc in docs}
        assert set(by_kind) == {"ServiceAccount", "Role", "RoleBinding", "Job"}

        service_account = by_kind["ServiceAccount"]
        assert service_account["metadata"]["name"] == "release-name-stable-secrets"
        assert service_account["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"] == "-3"
        assert service_account["automountServiceAccountToken"] is True

        role = by_kind["Role"]
        assert role["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"] == "-2"
        assert role["rules"] == [{"apiGroups": [""], "resources": ["secrets"], "verbs": ["get", "create"]}]

        role_binding = by_kind["RoleBinding"]
        assert role_binding["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"] == "-1"
        assert role_binding["subjects"] == [
            {
                "kind": "ServiceAccount",
                "name": "release-name-stable-secrets",
                "namespace": "default",
            }
        ]

        for rbac in (service_account, role, role_binding):
            assert rbac["metadata"]["annotations"]["helm.sh/hook-delete-policy"] == (
                "before-hook-creation,hook-succeeded,hook-failed"
            )
            assert rbac["metadata"]["annotations"]["argocd.argoproj.io/hook-delete-policy"] == (
                "BeforeHookCreation,HookSucceeded,HookFailed"
            )

        job = by_kind["Job"]
        assert job["metadata"]["annotations"]["helm.sh/hook"] == "pre-install,pre-upgrade"
        assert job["metadata"]["annotations"]["helm.sh/hook-delete-policy"] == "before-hook-creation"
        assert job["metadata"]["annotations"]["argocd.argoproj.io/hook"] == "PreSync"
        assert job["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"] == "0"
        assert job["spec"]["template"]["spec"]["serviceAccountName"] == "release-name-stable-secrets"

    def test_random_secrets_are_not_rendered_when_enabled(self):
        docs = render_chart(
            values={"stableSecrets": {"enabled": True}},
            show_only=[
                "templates/secrets/jwt-secret.yaml",
                "templates/secrets/api-secret-key-secret.yaml",
                "templates/secrets/fernetkey-secret.yaml",
            ],
        )

        assert docs == []

    def test_passes_explicit_secret_values_to_the_job(self):
        job = render_chart(
            values={
                "stableSecrets": {"enabled": True},
                "jwtSecret": "jwt-value",
                "apiSecretKey": "api-value",
                "fernetKey": "fernet-value",
            },
            show_only=[STABLE_SECRETS_TEMPLATE],
        )[-1]
        env = {
            item["name"]: item["value"] for item in job["spec"]["template"]["spec"]["containers"][0]["env"]
        }

        assert env == {
            "JWT_SECRET_NAME": "release-name-stable-jwt-secret",
            "JWT_LEGACY_SECRET_NAME": "release-name-jwt-secret",
            "JWT_SECRET": "jwt-value",
            "API_SECRET_KEY_NAME": "release-name-stable-api-secret-key",
            "API_SECRET_KEY_LEGACY_SECRET_NAME": "release-name-api-secret-key",
            "API_SECRET_KEY": "api-value",
            "FERNET_KEY_NAME": "release-name-stable-fernet-key",
            "FERNET_KEY_LEGACY_SECRET_NAME": "release-name-fernet-key",
            "FERNET_KEY": "fernet-value",
        }

    def test_custom_secret_names_skip_the_job(self):
        job = render_chart(
            values={
                "stableSecrets": {"enabled": True},
                "jwtSecretName": "custom-jwt",
                "apiSecretKeySecretName": "custom-api",
                "fernetKeySecretName": "custom-fernet",
            },
            show_only=[STABLE_SECRETS_TEMPLATE],
        )[-1]
        container = job["spec"]["template"]["spec"]["containers"][0]

        assert "env" not in container
