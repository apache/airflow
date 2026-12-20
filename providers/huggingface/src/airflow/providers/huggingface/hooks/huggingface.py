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
"""Connection and client helpers for Hugging Face services."""

from __future__ import annotations

import os
import re
from typing import Any
from urllib.parse import quote

from packaging.version import Version

from huggingface_hub import HfApi, __version__ as huggingface_hub_version, constants
from huggingface_hub.hf_api import DatasetInfo, GitCommitInfo
from huggingface_hub.utils import (
    RepositoryNotFoundError,
    RevisionNotFoundError,
    build_hf_headers,
    hf_raise_for_status,
    parse_datetime,
    validate_repo_id,
)

try:
    from huggingface_hub import sync_bucket
except ImportError:
    sync_bucket = None  # type: ignore[assignment]

try:
    from huggingface_hub.utils import get_async_session
except ImportError:
    get_async_session = None  # type: ignore[assignment]

from airflow.exceptions import AirflowNotFoundException, AirflowOptionalProviderFeatureException
from airflow.providers.common.compat.connection import get_async_connection
from airflow.providers.common.compat.sdk import BaseHook


def _create_async_session() -> Any:
    if get_async_session is None:
        raise AirflowOptionalProviderFeatureException(
            "Async Hugging Face metadata calls require huggingface-hub 1.0.0 or newer. "
            "Upgrade huggingface-hub or use the synchronous hook methods."
        )
    return get_async_session()


class HuggingFaceHook(BaseHook):
    """
    Access Hugging Face Datasets and Hub APIs using an Airflow connection.

    The connection password takes precedence. When it is absent, the hook
    checks ``HF_TOKEN`` and ``HF_HUB_TOKEN`` in the current process. Public Hub
    operations can run without a token. A missing explicitly named connection
    raises Airflow's connection-not-found exception.
    """

    conn_name_attr = "huggingface_conn_id"
    default_conn_name = "huggingface_default"
    conn_type = "huggingface"
    hook_name = "Hugging Face"

    def __init__(self, huggingface_conn_id: str | None = default_conn_name) -> None:
        """Initialize the hook with the Airflow connection used for Hub access."""
        super().__init__()
        self.huggingface_conn_id = huggingface_conn_id
        self._allow_ambient_fallback = huggingface_conn_id in (None, self.default_conn_name)
        self._client: HfApi | None = None

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """
        Return custom field behaviour for Airflow 3.0 and 3.1.

        Airflow 3.2+ reads ``ui-field-behaviour`` from provider.yaml instead and
        does not call this method.
        """
        return {
            "hidden_fields": ["host", "schema", "port", "login"],
            "relabeling": {"password": "Access token"},
        }

    def _resolve_token(self, connection: Any | None = None) -> str | None:
        """Resolve an Airflow connection token or an explicit environment token."""
        token = getattr(connection, "password", None)
        if token:
            self.log.info("Hugging Face token source: Airflow connection.")
            return token
        token = os.getenv("HF_TOKEN") or os.getenv("HF_HUB_TOKEN")
        self.log.info("Hugging Face token source: %s.", "environment" if token else "none")
        return token

    def get_token(self) -> str | None:
        """Return a connection token or an explicit ``HF_TOKEN``/``HF_HUB_TOKEN`` value."""
        if not self.huggingface_conn_id:
            return self._resolve_token()
        try:
            connection = self.get_connection(self.huggingface_conn_id)
        except AirflowNotFoundException:
            if not self._allow_ambient_fallback:
                raise
            connection = None
        return self._resolve_token(connection)

    def get_conn(self) -> HfApi:
        """Return the lazily initialized Hugging Face Hub API client."""
        if self._client is None:
            token = self.get_token()
            self.log.info("Hugging Face client token present: %s.", bool(token))
            self._client = HfApi(token=token)
        return self._client

    def test_connection(self) -> tuple[bool, str]:
        """Check the configured credentials by requesting the authenticated user."""
        try:
            self.get_conn().whoami()
            return True, "Connection successfully tested"
        except Exception as exc:
            return False, str(exc)

    def load_dataset(self, path: str, **kwargs: Any) -> Any:
        """Load a dataset with the connection token unless ``token`` is explicitly provided."""
        from datasets import load_dataset

        token = self.get_token()
        if token is not None and "token" not in kwargs:
            kwargs["token"] = token
        return load_dataset(path, **kwargs)

    def get_dataset_info(self, repo_id: str, revision: str | None = None) -> Any:
        """Return Hub metadata for a dataset repository at the requested revision."""
        return self.get_conn().dataset_info(repo_id, revision=revision)

    async def _aget_token(self) -> str | None:
        """Resolve an Airflow connection token or explicit environment token asynchronously."""
        if not self.huggingface_conn_id:
            return self._resolve_token()
        try:
            connection = await get_async_connection(self.huggingface_conn_id, hook=self)
        except AirflowNotFoundException:
            if self._allow_ambient_fallback:
                connection = None
            else:
                raise
        return self._resolve_token(connection)

    @staticmethod
    async def _aget(client: Any, url: str, *, headers: dict[str, str], **kwargs: Any) -> Any:
        """GET a Hub endpoint on an open client and raise on HTTP errors."""
        response = await client.get(url, headers=headers, **kwargs)
        hf_raise_for_status(response)
        return response

    async def aget_dataset_info(self, repo_id: str, revision: str | None = None) -> Any:
        """
        Async variant of :meth:`get_dataset_info`; reads the Hub over HTTP.

        Requires ``huggingface-hub>=1.0.0`` and raises
        :class:`~airflow.exceptions.AirflowOptionalProviderFeatureException` when it is not installed.
        """
        validate_repo_id(repo_id)
        path = f"{constants.ENDPOINT}/api/datasets/{repo_id}"
        if revision is not None:
            path = f"{path}/revision/{quote(revision, safe='')}"
        headers = build_hf_headers(token=await self._aget_token())
        async with _create_async_session() as client:
            response = await self._aget(client, path, headers=headers)
        return DatasetInfo(**response.json())

    async def afind_commit_by_marker(
        self,
        repo_id: str,
        marker: str,
        *,
        revision: str | None = None,
        include_pull_requests: bool = False,
    ) -> Any | None:
        """
        Async variant of :meth:`find_commit_by_marker`; scans the latest commit per requested ref.

        Requires ``huggingface-hub>=1.0.0`` and raises
        :class:`~airflow.exceptions.AirflowOptionalProviderFeatureException` when it is not installed.
        """
        validate_repo_id(repo_id)
        headers = build_hf_headers(token=await self._aget_token())
        revisions = [revision] if revision else ["main"]
        async with _create_async_session() as client:
            if include_pull_requests:
                try:
                    refs_response = await self._aget(
                        client,
                        f"{constants.ENDPOINT}/api/datasets/{repo_id}/refs",
                        headers=headers,
                        params={"include_prs": "1"},
                    )
                except RepositoryNotFoundError:
                    return None
                refs = refs_response.json()
                revisions.extend(item["ref"] for item in refs.get("pullRequests", []) or [])

            seen: set[str] = set()
            for ref in revisions:
                if ref in seen:
                    continue
                seen.add(ref)
                try:
                    commits_response = await self._aget(
                        client,
                        f"{constants.ENDPOINT}/api/datasets/{repo_id}/commits/{quote(ref, safe='')}",
                        headers=headers,
                    )
                except RepositoryNotFoundError:
                    return None
                except RevisionNotFoundError:
                    continue
                items = commits_response.json()
                if not items:
                    continue
                item = items[0]  # Hub returns commits newest first.
                commit = GitCommitInfo(
                    commit_id=item["id"],
                    authors=[author["user"] for author in item["authors"]],
                    created_at=parse_datetime(item["date"]),
                    title=item["title"],
                    message=item["message"],
                    formatted_title=None,
                    formatted_message=None,
                )
                if self._marker_matches(commit, marker):
                    return commit
        return None

    @staticmethod
    def _commit_is_complete(commit: Any) -> bool:
        """Reject intermediate commits from a Hub upload split into parts."""
        title = getattr(commit, "title", "") or ""
        return re.search(r"\(part\b.*\)\s*$", title, re.IGNORECASE) is None

    @classmethod
    def _marker_matches(cls, commit: Any, marker: str) -> bool:
        """Whether the commit carries the marker and has completed in full."""
        # GitCommitInfo carries title/message/commit_id; CommitInfo carries
        # commit_message/commit_description/oid.
        fields = (
            getattr(commit, "title", ""),
            getattr(commit, "message", ""),
            getattr(commit, "commit_message", ""),
            getattr(commit, "commit_description", ""),
        )
        if not any(marker in (field or "") for field in fields):
            return False
        return cls._commit_is_complete(commit)

    def find_commit_by_marker(
        self,
        repo_id: str,
        marker: str,
        *,
        revision: str | None = None,
        include_pull_requests: bool = False,
    ) -> Any | None:
        """Find the latest complete commit matching a marker on the requested ref."""
        api = self.get_conn()
        revisions = [revision] if revision else ["main"]
        if include_pull_requests:
            try:
                refs = api.list_repo_refs(repo_id, repo_type="dataset", include_pull_requests=True)
            except RepositoryNotFoundError:
                return None
            revisions.extend(ref.ref for ref in getattr(refs, "pull_requests", []) or [])

        seen: set[str] = set()
        for ref in revisions:
            if ref in seen:
                continue
            seen.add(ref)
            try:
                commits = api.list_repo_commits(repo_id, repo_type="dataset", revision=ref)
            except RepositoryNotFoundError:
                return None
            except RevisionNotFoundError:
                continue
            # Hub returns commits newest first. A historical match is stale if
            # a later publication has advanced this ref since the push attempt.
            commit = commits[0] if commits else None
            if commit is not None and self._marker_matches(commit, marker):
                return commit
        return None

    def push_to_hub(self, dataset: Any, repo_id: str, **kwargs: Any) -> Any:
        """Publish a dataset to the Hub, using the connection token by default."""
        token = self.get_token()
        if token is not None and "token" not in kwargs:
            kwargs["token"] = token
        return dataset.push_to_hub(repo_id, **kwargs)

    def sync_bucket(self, source: str, destination: str, **kwargs: Any) -> Any:
        """Synchronize a local directory with a Hugging Face Bucket."""
        if sync_bucket is None or Version(huggingface_hub_version) < Version("1.16.0"):
            raise AirflowOptionalProviderFeatureException(
                "Hugging Face Bucket synchronization requires huggingface-hub 1.16.0 or newer. "
                "Upgrade huggingface-hub to use this feature."
            )
        token = self.get_token()
        if token is not None and "token" not in kwargs:
            kwargs["token"] = token
        return sync_bucket(source, destination, **kwargs)
