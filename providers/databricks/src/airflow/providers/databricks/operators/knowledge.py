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
"""Operators for Databricks Unity Ontology Knowledge Pages."""

from __future__ import annotations

import math
from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal

from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.databricks.exceptions import DatabricksApiError
from airflow.providers.databricks.hooks.knowledge import (
    ASSET_LINK_CATEGORY_RELATED_ASSETS,
    PAGE_STATE_PUBLISHED,
    DatabricksKnowledgeHook,
    extract_page_id,
    normalize_domain,
    normalize_page_id,
    validate_category,
    validate_display_name,
    validate_owner_ids,
    validate_synonyms,
    validate_uc_table_name,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


def _validate_optional_str(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when provided.")
    return value


def _validate_metastore_id(metastore_id: Any) -> str | None:
    if metastore_id is None:
        return None
    if not isinstance(metastore_id, str):
        raise ValueError("metastore_id must be a non-empty string when provided.")
    if any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in metastore_id):
        raise ValueError("metastore_id must not contain control characters.")
    stripped = metastore_id.strip()
    if not stripped:
        raise ValueError("metastore_id must be a non-empty string when provided.")
    return stripped


class DatabricksCreateOrUpdatePageOperator(BaseOperator):
    """
    Create or update a Databricks Unity Ontology knowledge page and optionally link Unity Catalog tables.

    Matches an existing page by ``page_id`` when provided, or by exact ``(domain, display_name)``
    within the specified domain (excluding subdomains). Raises
    :class:`~airflow.providers.databricks.exceptions.DatabricksKnowledgeError` if multiple pages match
    the same ``(domain, display_name)``. Passing ``domain`` together with ``page_id`` updates (moves)
    the page to that domain.

    New pages are created as ``DRAFT`` by default unless ``publish=True``. When updating an existing
    page with ``publish=False``, the page's current lifecycle state is preserved so curator-published
    pages are not unpublished by recurring Dag runs.

    Asset links in the Databricks Knowledge API are additive and idempotent; existing links to tables
    not listed in ``tables`` are not removed.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksCreateOrUpdatePageOperator`

    :param domain: Domain ID or ``domains/{domain_id}`` resource name. Required when ``page_id`` is not
        set. When provided alongside ``page_id``, updates (moves) the page to that domain. (templated)
    :param display_name: Human-readable title of the knowledge page (1 to 200 characters). Required when
        ``page_id`` is not set. (templated)
    :param page_id: Existing page ID or ``pages/{page_id}`` resource name to update directly instead of
        matching by ``(domain, display_name)``. (templated)
    :param body: Markdown body content for the knowledge page. Pass ``""`` to clear an existing body.
        (templated)
    :param description: Short summary description for the knowledge page. Pass ``""`` to clear an
        existing description. (templated)
    :param synonyms: Alternative names or abbreviations for the page (up to 50 entries, each 1 to 200
        characters). Pass ``[]`` to clear existing synonyms. (templated)
    :param owner_ids: Sequence containing a single decimal Databricks principal ID string. Omit
        (``None``) to default to the authenticated caller on create or leave the owner unchanged on
        update. (templated)
    :param tables: Three-level Unity Catalog table names (``catalog.schema.table``) to link to the page.
        Duplicate entries are deduplicated preserving order. (templated)
    :param asset_link_category: Category for linked tables: ``"RELATED_ASSETS"`` (default) or
        ``"SOURCE"``.
    :param metastore_id: Unity Catalog metastore UUID used as ``asset_scope_id`` when linking tables.
        When ``None`` (default), resolved lazily from ``GET /api/2.1/unity-catalog/metastore_summary``.
        (templated)
    :param publish: Publish the page (``state="PUBLISHED"``). Defaults to ``False``, creating new pages
        as ``DRAFT`` and preserving the existing state on updates.
    :param databricks_conn_id: Databricks connection ID. Defaults to ``databricks_default``. (templated)
    :param databricks_retry_limit: Maximum HTTP attempts for retryable requests, including the initial
        request. Defaults to ``3``.
    :param databricks_retry_delay: Minimum delay in seconds between retryable HTTP attempts. Defaults
        to ``1``.
    :param databricks_retry_args: Optional ``tenacity.Retrying`` keyword overrides. Defaults keep
        ``stop`` bound to ``databricks_retry_limit`` and ``wait`` using exponential backoff from
        ``databricks_retry_delay``.
    """

    template_fields: Sequence[str] = (
        "domain",
        "page_id",
        "display_name",
        "body",
        "description",
        "synonyms",
        "owner_ids",
        "tables",
        "metastore_id",
        "databricks_conn_id",
    )
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        domain: str | None = None,
        display_name: str | None = None,
        page_id: str | None = None,
        body: str | None = None,
        description: str | None = None,
        synonyms: Sequence[str] | None = None,
        owner_ids: Sequence[str] | None = None,
        tables: Sequence[str] | None = None,
        asset_link_category: Literal["SOURCE", "RELATED_ASSETS"] = ASSET_LINK_CATEGORY_RELATED_ASSETS,
        metastore_id: str | None = None,
        publish: bool = False,
        databricks_conn_id: str = "databricks_default",
        databricks_retry_limit: int = 3,
        databricks_retry_delay: float = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if page_id is None and domain is None:
            raise ValueError("domain must be provided when page_id is not set.")
        if page_id is None and display_name is None:
            raise ValueError("display_name must be provided when page_id is not set.")
        if not isinstance(publish, bool):
            raise TypeError("publish must be a bool.")
        validate_category(asset_link_category)
        if (
            isinstance(databricks_retry_limit, bool)
            or not isinstance(databricks_retry_limit, int)
            or databricks_retry_limit < 1
        ):
            raise ValueError("databricks_retry_limit must be an integer greater than or equal to 1.")
        if (
            isinstance(databricks_retry_delay, bool)
            or not isinstance(databricks_retry_delay, (int, float))
            or not math.isfinite(databricks_retry_delay)
            or databricks_retry_delay < 0
        ):
            raise ValueError("databricks_retry_delay must be a finite number greater than or equal to 0.")

        self.domain = domain
        self.display_name = display_name
        self.page_id = page_id
        self.body = body
        self.description = description
        self.synonyms = synonyms
        self.owner_ids = owner_ids
        self.tables = tables
        self.asset_link_category = asset_link_category
        self.metastore_id = metastore_id
        self.publish = publish
        self.databricks_conn_id = databricks_conn_id
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args

    @cached_property
    def hook(self) -> DatabricksKnowledgeHook:
        return DatabricksKnowledgeHook(
            databricks_conn_id=self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=type(self).__name__,
        )

    def _validate_and_deduplicate_tables(self) -> list[str]:
        if self.tables is None:
            return []
        if isinstance(self.tables, (str, bytes, bytearray)) or not isinstance(self.tables, Sequence):
            raise TypeError("tables must be a sequence of table names, not a string or non-sequence.")
        return list(dict.fromkeys(validate_uc_table_name(table) for table in self.tables))

    def _update_matched_page(
        self,
        existing: dict[str, Any],
        *,
        body: str | None,
        description: str | None,
        synonyms: list[str] | None,
        owner_ids: list[str] | None,
    ) -> dict[str, Any]:
        existing_id = extract_page_id(existing)
        target_state: Literal["DRAFT", "PUBLISHED"] | None = (
            PAGE_STATE_PUBLISHED if self.publish and existing.get("state") != PAGE_STATE_PUBLISHED else None
        )
        has_updates = any(
            field is not None for field in (body, description, synonyms, owner_ids, target_state)
        )
        if not has_updates:
            return existing
        return self.hook.update_page(
            existing_id,
            body=body,
            description=description,
            synonyms=synonyms,
            state=target_state,
            owner_ids=owner_ids,
        )

    def execute(self, context: Context) -> dict[str, Any]:
        unique_tables = self._validate_and_deduplicate_tables()
        validated_metastore_id = _validate_metastore_id(self.metastore_id)
        validated_body = _validate_optional_str(self.body, "body")
        validated_description = _validate_optional_str(self.description, "description")
        validated_synonyms = validate_synonyms(self.synonyms) if self.synonyms is not None else None
        validated_owner_ids = validate_owner_ids(self.owner_ids) if self.owner_ids is not None else None

        created = False
        if self.page_id is not None:
            validated_page_id = normalize_page_id(self.page_id)
            validated_domain = normalize_domain(self.domain) if self.domain is not None else None
            validated_display_name = (
                validate_display_name(self.display_name) if self.display_name is not None else None
            )
            target_state: Literal["DRAFT", "PUBLISHED"] | None = (
                PAGE_STATE_PUBLISHED if self.publish else None
            )
            has_updates = any(
                field is not None
                for field in (
                    validated_domain,
                    validated_display_name,
                    validated_body,
                    validated_description,
                    validated_synonyms,
                    validated_owner_ids,
                    target_state,
                )
            )
            if has_updates:
                page = self.hook.update_page(
                    validated_page_id,
                    domain=validated_domain,
                    display_name=validated_display_name,
                    body=validated_body,
                    description=validated_description,
                    synonyms=validated_synonyms,
                    state=target_state,
                    owner_ids=validated_owner_ids,
                )
            elif unique_tables:
                page = self.hook.get_page(validated_page_id)
            else:
                raise ValueError(
                    "When page_id is set, provide at least one field to update, "
                    "publish=True, or tables to link."
                )
        else:
            if self.domain is None or self.display_name is None:
                raise ValueError("domain and display_name are required when page_id is not set.")
            validated_domain = normalize_domain(self.domain)
            validated_display_name = validate_display_name(self.display_name)
            existing = self.hook.find_page_by_display_name(validated_domain, validated_display_name)
            if existing is not None:
                page = self._update_matched_page(
                    existing,
                    body=validated_body,
                    description=validated_description,
                    synonyms=validated_synonyms,
                    owner_ids=validated_owner_ids,
                )
            else:
                try:
                    page = self.hook.create_page(
                        domain=validated_domain,
                        display_name=validated_display_name,
                        body=validated_body,
                        description=validated_description,
                        synonyms=validated_synonyms,
                        state=PAGE_STATE_PUBLISHED if self.publish else None,
                        owner_ids=validated_owner_ids,
                    )
                    created = True
                except DatabricksApiError as err:
                    if err.http_status_code != 409 and err.error_code != "ALREADY_EXISTS":
                        raise
                    # Recover when a concurrent run published the same (domain, display_name)
                    # between find_page_by_display_name and create_page.
                    raced = self.hook.find_page_by_display_name(validated_domain, validated_display_name)
                    if raced is None:
                        raise
                    page = self._update_matched_page(
                        raced,
                        body=validated_body,
                        description=validated_description,
                        synonyms=validated_synonyms,
                        owner_ids=validated_owner_ids,
                    )

        resolved_page_id = extract_page_id(page)
        self.log.info(
            "%s Databricks knowledge page %s (state=%s).",
            "Created" if created else "Resolved",
            page["name"],
            page.get("state"),
        )

        asset_links: list[dict[str, Any]] = []
        if unique_tables:
            scope_id = (
                validated_metastore_id if validated_metastore_id is not None else self.hook.get_metastore_id()
            )
            for table_name in unique_tables:
                link = self.hook.link_table(
                    page_id=resolved_page_id,
                    table_name=table_name,
                    category=self.asset_link_category,
                    metastore_id=scope_id,
                )
                asset_links.append(link)

        return {
            "page_id": resolved_page_id,
            "name": page["name"],
            "domain": page.get("domain") or "",
            "display_name": page.get("display_name") or "",
            "state": page.get("state") or "",
            "created": created,
            "asset_links": asset_links,
        }
