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
"""Hook for the Databricks Unity Ontology Knowledge REST API."""

from __future__ import annotations

import math
import uuid
from collections.abc import Sequence
from typing import Any, Literal
from urllib.parse import quote, urlencode

from tenacity import stop_after_attempt, wait_exponential

from airflow.providers.databricks.exceptions import DatabricksKnowledgeError
from airflow.providers.databricks.hooks.databricks_base import BaseDatabricksHook

_PAGES_ENDPOINT = "2.0/knowledge/pages"
_METASTORE_SUMMARY_ENDPOINT = "2.1/unity-catalog/metastore_summary"

PAGE_STATE_DRAFT: Literal["DRAFT"] = "DRAFT"
PAGE_STATE_PUBLISHED: Literal["PUBLISHED"] = "PUBLISHED"
VALID_PAGE_STATES = frozenset({PAGE_STATE_DRAFT, PAGE_STATE_PUBLISHED})

ASSET_LINK_CATEGORY_SOURCE: Literal["SOURCE"] = "SOURCE"
ASSET_LINK_CATEGORY_RELATED_ASSETS: Literal["RELATED_ASSETS"] = "RELATED_ASSETS"
VALID_ASSET_LINK_CATEGORIES = frozenset({ASSET_LINK_CATEGORY_SOURCE, ASSET_LINK_CATEGORY_RELATED_ASSETS})

ASSET_TYPE_UC_TABLE = "ASSET_TYPE_UC_TABLE"
ASSET_TYPE_WORKSPACE_DASHBOARD = "ASSET_TYPE_WORKSPACE_DASHBOARD"
ASSET_TYPE_WORKSPACE_GENIE_AGENT = "ASSET_TYPE_WORKSPACE_GENIE_AGENT"
ASSET_TYPE_WORKSPACE_NOTEBOOK = "ASSET_TYPE_WORKSPACE_NOTEBOOK"
ASSET_TYPE_WORKSPACE_APP = "ASSET_TYPE_WORKSPACE_APP"
ASSET_TYPE_WORKSPACE_DBSQL_QUERY = "ASSET_TYPE_WORKSPACE_DBSQL_QUERY"
ASSET_TYPE_ACCOUNT_PAGE = "ASSET_TYPE_ACCOUNT_PAGE"
ASSET_TYPE_ACCOUNT_USER = "ASSET_TYPE_ACCOUNT_USER"
ASSET_TYPE_EXTERNAL_URL = "ASSET_TYPE_EXTERNAL_URL"

_MAX_DISPLAY_NAME_LENGTH = 200
_MAX_SYNONYMS = 50
_MAX_SYNONYM_LENGTH = 200
_MAX_PAGE_SIZE = 100
_DISALLOWED_ID_CHARS = frozenset("/\\\"'?#")


def _build_retry_args(
    retry_args: dict[Any, Any] | None, retry_limit: int, retry_delay: float
) -> dict[Any, Any] | None:
    if not retry_args:
        return retry_args
    return {
        "stop": stop_after_attempt(retry_limit),
        "wait": wait_exponential(min=retry_delay, max=2**retry_limit),
        **retry_args,
    }


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in value)


def _validate_bare_id(value: str, *, field_name: str, prefix: str | None = None) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a non-empty string.")
    if _has_control_chars(value):
        raise ValueError(f"{field_name} must not contain control characters.")
    bare_id = value.removeprefix(prefix) if prefix is not None else value
    if (
        not bare_id
        or bare_id == "."
        or ".." in bare_id
        or any(ch.isspace() or ch in _DISALLOWED_ID_CHARS for ch in bare_id)
    ):
        raise ValueError(
            f"{field_name} must be a valid identifier without whitespace, path traversal, or special characters."
        )
    return bare_id


def _validate_text_field(value: str, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string.")
    return value


def _validate_non_empty_field(value: str, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a non-empty string.")
    if _has_control_chars(value):
        raise ValueError(f"{field_name} must not contain control characters.")
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{field_name} must be a non-empty string.")
    return stripped


def _validate_or_generate_request_id(request_id: str | None) -> str:
    if request_id is None:
        return str(uuid.uuid4())
    if not isinstance(request_id, str):
        raise ValueError("request_id must be a valid UUIDv4 string.")
    candidate = request_id.strip()
    try:
        # Omit version=4 here because uuid.UUID(..., version=4) rewrites version/variant bits instead of validating.
        parsed = uuid.UUID(candidate)
    except ValueError as err:
        raise ValueError("request_id must be a valid UUIDv4 string.") from err
    if parsed.version != 4 or candidate.lower() != str(parsed):
        raise ValueError("request_id must be a canonical hyphenated UUIDv4 string.")
    return str(parsed)


def normalize_domain(domain: str) -> str:
    """Normalize a Databricks Knowledge domain ID or ``domains/{id}`` resource name."""
    bare_id = _validate_bare_id(domain, field_name="domain", prefix="domains/")
    return f"domains/{bare_id}"


def normalize_page_id(page_id: str) -> str:
    """Validate and return the bare page ID from a page ID or ``pages/{id}`` resource name."""
    return _validate_bare_id(page_id, field_name="page_id", prefix="pages/")


def validate_link_id(link_id: str) -> str:
    """Validate a bare Databricks Knowledge asset link ID."""
    return _validate_bare_id(link_id, field_name="link_id")


def validate_category(category: str) -> Literal["SOURCE", "RELATED_ASSETS"]:
    """Validate a Databricks Knowledge asset link category."""
    if isinstance(category, str):
        if category == ASSET_LINK_CATEGORY_SOURCE:
            return ASSET_LINK_CATEGORY_SOURCE
        if category == ASSET_LINK_CATEGORY_RELATED_ASSETS:
            return ASSET_LINK_CATEGORY_RELATED_ASSETS
    valid = ", ".join(sorted(VALID_ASSET_LINK_CATEGORIES))
    raise ValueError(f"asset_link_category must be one of {valid}; got {category!r}.")


def validate_state(state: str) -> Literal["DRAFT", "PUBLISHED"]:
    """Validate a Databricks Knowledge page lifecycle state."""
    if isinstance(state, str):
        if state == PAGE_STATE_DRAFT:
            return PAGE_STATE_DRAFT
        if state == PAGE_STATE_PUBLISHED:
            return PAGE_STATE_PUBLISHED
    valid = ", ".join(sorted(VALID_PAGE_STATES))
    raise ValueError(f"state must be one of {valid}; got {state!r}.")


def validate_display_name(display_name: str) -> str:
    """Strip and validate a Databricks Knowledge page display name."""
    if not isinstance(display_name, str):
        raise ValueError("display_name must be a non-empty string.")
    if _has_control_chars(display_name):
        raise ValueError("display_name must not contain control characters.")
    normalized = display_name.strip()
    if not normalized or len(normalized) > _MAX_DISPLAY_NAME_LENGTH:
        raise ValueError(
            f"display_name must be between 1 and {_MAX_DISPLAY_NAME_LENGTH} characters "
            "after stripping whitespace."
        )
    return normalized


def validate_synonyms(synonyms: Sequence[str]) -> list[str]:
    """Validate and normalize a sequence of knowledge page synonyms."""
    if isinstance(synonyms, (str, bytes, bytearray)) or not isinstance(synonyms, Sequence):
        raise TypeError("synonyms must be a sequence of strings, not a single string or non-sequence.")
    if len(synonyms) > _MAX_SYNONYMS:
        raise ValueError(f"synonyms must contain at most {_MAX_SYNONYMS} entries.")
    normalized: list[str] = []
    for item in synonyms:
        if not isinstance(item, str):
            raise ValueError("Each synonym must be a non-empty string.")
        if _has_control_chars(item):
            raise ValueError("Each synonym must not contain control characters.")
        stripped = item.strip()
        if not stripped or len(stripped) > _MAX_SYNONYM_LENGTH:
            raise ValueError(
                f"Each synonym must be between 1 and {_MAX_SYNONYM_LENGTH} characters "
                "after stripping whitespace."
            )
        normalized.append(stripped)
    return normalized


def validate_owner_ids(owner_ids: Sequence[str]) -> list[str]:
    """Validate Databricks Knowledge page ``owner_ids`` (exactly one ASCII decimal principal ID)."""
    if isinstance(owner_ids, (str, bytes, bytearray)) or not isinstance(owner_ids, Sequence):
        raise TypeError("owner_ids must be a sequence of strings, not a single string or non-sequence.")
    if len(owner_ids) != 1:
        raise ValueError(
            "owner_ids must contain exactly one decimal principal ID string "
            "(pass None to default to the caller when creating a page)."
        )
    owner_id = owner_ids[0]
    if not isinstance(owner_id, str):
        raise ValueError("Each entry in owner_ids must be a decimal principal ID string.")
    if _has_control_chars(owner_id):
        raise ValueError("owner_ids entries must not contain control characters.")
    stripped = owner_id.strip()
    if not (stripped.isascii() and stripped.isdigit()):
        raise ValueError(
            "Each entry in owner_ids must be a decimal principal ID string (not an email or UUID)."
        )
    return [stripped]


def validate_uc_table_name(table_name: str) -> str:
    """Validate a three-level Unity Catalog table name (``catalog.schema.table``)."""
    if not isinstance(table_name, str):
        raise ValueError("table_name must be a three-level Unity Catalog name 'catalog.schema.table'.")
    if _has_control_chars(table_name):
        raise ValueError("table_name must not contain control characters.")
    stripped = table_name.strip()
    if not stripped:
        raise ValueError("table_name must be a three-level Unity Catalog name 'catalog.schema.table'.")

    segments: list[str] = []
    idx = 0
    length = len(stripped)
    while idx < length:
        if stripped[idx] == "`":
            idx += 1
            chars: list[str] = []
            closed = False
            while idx < length:
                ch = stripped[idx]
                if ch == "`":
                    if idx + 1 < length and stripped[idx + 1] == "`":
                        chars.append("`")
                        idx += 2
                        continue
                    closed = True
                    idx += 1
                    break
                chars.append(ch)
                idx += 1
            if not closed or not "".join(chars).strip():
                raise ValueError(
                    "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
                    f"got {table_name!r}."
                )
            if idx < length and stripped[idx] != ".":
                raise ValueError(
                    "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
                    f"got {table_name!r}."
                )
            segments.append("".join(chars))
        else:
            start = idx
            while idx < length and stripped[idx] != ".":
                ch = stripped[idx]
                if ch == "`" or ch.isspace():
                    raise ValueError(
                        "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
                        f"got {table_name!r}."
                    )
                idx += 1
            if idx == start:
                raise ValueError(
                    "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
                    f"got {table_name!r}."
                )
            segments.append(stripped[start:idx])

        if idx < length:
            idx += 1
            if idx >= length:
                raise ValueError(
                    "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
                    f"got {table_name!r}."
                )

    if len(segments) != 3:
        raise ValueError(
            "table_name must be a valid three-level Unity Catalog name 'catalog.schema.table'; "
            f"got {table_name!r}."
        )
    return stripped


def extract_page_id(page: dict[str, Any]) -> str:
    """Extract and validate the bare page ID from a Databricks Knowledge page payload."""
    if not isinstance(page, dict):
        raise DatabricksKnowledgeError("Databricks returned a non-object page payload.")
    name = page.get("name")
    if not isinstance(name, str) or not name.startswith("pages/"):
        raise DatabricksKnowledgeError("Databricks returned a page without a valid 'name' resource field.")
    try:
        return normalize_page_id(name)
    except ValueError as err:
        raise DatabricksKnowledgeError(
            f"Databricks returned a page with an invalid 'name' resource field: {name!r}."
        ) from err


def extract_link_id(asset_link: dict[str, Any]) -> str:
    """Extract and validate the bare link ID from a Databricks Knowledge asset link payload."""
    if not isinstance(asset_link, dict):
        raise DatabricksKnowledgeError("Databricks returned a non-object asset link payload.")
    name = asset_link.get("name")
    if not isinstance(name, str):
        raise DatabricksKnowledgeError(
            "Databricks returned an asset link without a valid 'name' resource field."
        )
    parts = name.split("/")
    if (
        len(parts) != 6
        or parts[0] != "pages"
        or parts[2] != "asset-link-categories"
        or parts[4] != "asset-links"
    ):
        raise DatabricksKnowledgeError(
            f"Databricks returned an asset link with an invalid 'name' resource field: {name!r}."
        )
    try:
        normalize_page_id(parts[1])
        validate_category(parts[3])
        return validate_link_id(parts[5])
    except ValueError as err:
        raise DatabricksKnowledgeError(
            f"Databricks returned an asset link with an invalid 'name' resource field: {name!r}."
        ) from err


class DatabricksKnowledgeHook(BaseDatabricksHook):
    """Interact with the Databricks Unity Ontology Knowledge REST API."""

    def __init__(
        self,
        databricks_conn_id: str = BaseDatabricksHook.default_conn_name,
        timeout_seconds: int = 180,
        retry_limit: int = 3,
        retry_delay: float = 1.0,
        retry_args: dict[Any, Any] | None = None,
        caller: str = "Unknown",
    ) -> None:
        if isinstance(retry_limit, bool) or not isinstance(retry_limit, int) or retry_limit < 1:
            raise ValueError("retry_limit must be an integer greater than or equal to 1.")
        if (
            isinstance(retry_delay, bool)
            or not isinstance(retry_delay, (int, float))
            or not math.isfinite(retry_delay)
            or retry_delay < 0
        ):
            raise ValueError("retry_delay must be a non-negative finite number.")
        super().__init__(
            databricks_conn_id=databricks_conn_id,
            timeout_seconds=timeout_seconds,
            retry_limit=retry_limit,
            retry_delay=retry_delay,
            retry_args=_build_retry_args(retry_args, retry_limit, retry_delay),
            caller=caller,
        )
        self._metastore_id: str | None = None

    def get_metastore_id(self) -> str:
        """Return the Unity Catalog metastore UUID for this workspace (cached per hook instance)."""
        if self._metastore_id is not None:
            return self._metastore_id
        response = self._do_api_call(("GET", _METASTORE_SUMMARY_ENDPOINT))
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object metastore summary response.")
        metastore_id = response.get("metastore_id")
        if not isinstance(metastore_id, str) or _has_control_chars(metastore_id) or not metastore_id.strip():
            raise DatabricksKnowledgeError("Databricks returned a metastore summary without a metastore_id.")
        self._metastore_id = metastore_id.strip()
        return self._metastore_id

    def list_pages(
        self,
        *,
        domain: str | None = None,
        state: Literal["DRAFT", "PUBLISHED"] | None = None,
        page_size: int = 100,
        include_subdomains: bool = True,
    ) -> list[dict[str, Any]]:
        """
        List knowledge pages, automatically following ``next_page_token`` pagination.

        :param domain: Optional domain ID or ``domains/{domain_id}`` resource name.
        :param state: Optional lifecycle state filter (``DRAFT`` or ``PUBLISHED``).
        :param page_size: Page size per request (1 to 100). Defaults to 100.
        :param include_subdomains: Databricks's domain filter includes subdomains. Set to ``False``
            to return only pages whose ``domain`` matches ``domain`` exactly.
        """
        if (
            isinstance(page_size, bool)
            or not isinstance(page_size, int)
            or not 1 <= page_size <= _MAX_PAGE_SIZE
        ):
            raise ValueError(f"page_size must be an integer between 1 and {_MAX_PAGE_SIZE}.")
        normalized_domain = normalize_domain(domain) if domain is not None else None
        if not include_subdomains and normalized_domain is None:
            raise ValueError("include_subdomains=False requires domain to be specified.")
        clauses: list[str] = []
        if normalized_domain is not None:
            clauses.append(f'domain = "{normalized_domain}"')
        if state is not None:
            clauses.append(f'state = "{validate_state(state)}"')
        filter_expr = " AND ".join(clauses) if clauses else None

        pages: list[dict[str, Any]] = []
        page_token: str | None = None
        seen_tokens: set[str] = set()

        while True:
            params: dict[str, Any] = {"page_size": page_size}
            if filter_expr is not None:
                params["filter"] = filter_expr
            if page_token is not None:
                params["page_token"] = page_token

            response = self._do_api_call(("GET", _PAGES_ENDPOINT), json=params)
            if not isinstance(response, dict):
                raise DatabricksKnowledgeError(
                    "Databricks returned a non-object response when listing pages."
                )
            raw_pages = response.get("pages")
            if raw_pages is None:
                batch: list[Any] = []
            elif isinstance(raw_pages, list):
                batch = raw_pages
            else:
                raise DatabricksKnowledgeError("Databricks returned a non-list 'pages' field.")
            for page in batch:
                if not isinstance(page, dict):
                    raise DatabricksKnowledgeError("Databricks returned a non-object entry in 'pages'.")
                if include_subdomains or page.get("domain") == normalized_domain:
                    pages.append(page)

            next_token = response.get("next_page_token")
            if next_token is None or next_token == "":
                break
            if not isinstance(next_token, str):
                raise DatabricksKnowledgeError("Databricks returned a non-string next_page_token.")
            if next_token in seen_tokens:
                raise DatabricksKnowledgeError(
                    "Databricks returned a repeated next_page_token while listing knowledge pages."
                )
            seen_tokens.add(next_token)
            page_token = next_token

        return pages

    def find_page_by_display_name(
        self,
        domain: str,
        display_name: str,
        *,
        state: Literal["DRAFT", "PUBLISHED"] | None = None,
    ) -> dict[str, Any] | None:
        """
        Find a single page in ``domain`` (excluding subdomains) with an exact ``display_name`` match.

        Raises :class:`DatabricksKnowledgeError` if more than one page matches.
        """
        normalized_domain = normalize_domain(domain)
        normalized_name = validate_display_name(display_name)
        pages = self.list_pages(domain=normalized_domain, state=state, include_subdomains=False)
        matches = [
            page
            for page in pages
            if isinstance(page.get("display_name"), str) and page["display_name"].strip() == normalized_name
        ]
        if not matches:
            return None
        if len(matches) > 1:
            details = ", ".join(
                f"{p.get('name') or '<unknown>'} ({p.get('state') or 'UNKNOWN'})" for p in matches
            )
            raise DatabricksKnowledgeError(
                f"Multiple knowledge pages in {normalized_domain} match display_name "
                f"{normalized_name!r}: {details}. Pass page_id explicitly to select which page to update."
            )
        return matches[0]

    def get_page(self, page_id: str) -> dict[str, Any]:
        """Get a knowledge page by page ID or ``pages/{page_id}`` resource name."""
        bare_id = normalize_page_id(page_id)
        response = self._do_api_call(("GET", f"{_PAGES_ENDPOINT}/{quote(bare_id, safe='')}"))
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object page response.")
        extract_page_id(response)
        return response

    def create_page(
        self,
        *,
        domain: str,
        display_name: str,
        body: str | None = None,
        description: str | None = None,
        synonyms: Sequence[str] | None = None,
        state: Literal["DRAFT", "PUBLISHED"] | None = None,
        owner_ids: Sequence[str] | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Create a knowledge page.

        Supplies a UUIDv4 ``request_id`` query parameter so transient transport retries are idempotent
        and do not create duplicate draft pages.
        """
        payload: dict[str, Any] = {
            "domain": normalize_domain(domain),
            "display_name": validate_display_name(display_name),
        }
        if body is not None:
            payload["body"] = _validate_text_field(body, field_name="body")
        if description is not None:
            payload["description"] = _validate_text_field(description, field_name="description")
        if synonyms is not None:
            payload["synonyms"] = validate_synonyms(synonyms)
        if state is not None:
            payload["state"] = validate_state(state)
        if owner_ids is not None:
            payload["owner_ids"] = validate_owner_ids(owner_ids)

        resolved_request_id = _validate_or_generate_request_id(request_id)
        # BaseDatabricksHook._do_api_call only forwards query params on GET, so encode request_id in the URL.
        endpoint = f"{_PAGES_ENDPOINT}?{urlencode({'request_id': resolved_request_id})}"
        response = self._do_api_call(("POST", endpoint), json=payload)
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object response when creating page.")
        extract_page_id(response)
        return response

    def update_page(
        self,
        page_id: str,
        *,
        domain: str | None = None,
        display_name: str | None = None,
        body: str | None = None,
        description: str | None = None,
        synonyms: Sequence[str] | None = None,
        state: Literal["DRAFT", "PUBLISHED"] | None = None,
        owner_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Update an existing knowledge page using an explicit ``update_mask``."""
        bare_id = normalize_page_id(page_id)
        payload: dict[str, Any] = {"name": f"pages/{bare_id}"}
        update_mask: list[str] = []

        if domain is not None:
            payload["domain"] = normalize_domain(domain)
            update_mask.append("domain")
        if display_name is not None:
            payload["display_name"] = validate_display_name(display_name)
            update_mask.append("display_name")
        if body is not None:
            payload["body"] = _validate_text_field(body, field_name="body")
            update_mask.append("body")
        if description is not None:
            payload["description"] = _validate_text_field(description, field_name="description")
            update_mask.append("description")
        if synonyms is not None:
            payload["synonyms"] = validate_synonyms(synonyms)
            update_mask.append("synonyms")
        if state is not None:
            payload["state"] = validate_state(state)
            update_mask.append("state")
        if owner_ids is not None:
            payload["owner_ids"] = validate_owner_ids(owner_ids)
            update_mask.append("owner_ids")

        if not update_mask:
            raise ValueError("At least one field must be provided to update a knowledge page.")

        # BaseDatabricksHook._do_api_call only forwards query params on GET; keep commas literal in update_mask.
        query = urlencode({"update_mask": ",".join(update_mask)}, safe=",")
        endpoint = f"{_PAGES_ENDPOINT}/{quote(bare_id, safe='')}?{query}"
        response = self._do_api_call(("PATCH", endpoint), json=payload)
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object response when updating page.")
        extract_page_id(response)
        return response

    def delete_page(self, page_id: str) -> None:
        """Delete a knowledge page by page ID or ``pages/{page_id}`` resource name."""
        bare_id = normalize_page_id(page_id)
        self._do_api_call(("DELETE", f"{_PAGES_ENDPOINT}/{quote(bare_id, safe='')}"))

    def create_asset_link(
        self,
        *,
        page_id: str,
        category: Literal["SOURCE", "RELATED_ASSETS"],
        asset_type: str,
        asset_scope_id: str,
        asset_id: str,
    ) -> dict[str, Any]:
        """Create an immutable asset link on a page (idempotent for identical targets)."""
        bare_page_id = normalize_page_id(page_id)
        validated_category = validate_category(category)
        validated_type = _validate_non_empty_field(asset_type, field_name="asset_type")
        if validated_type == "ASSET_TYPE_UNSPECIFIED":
            raise ValueError("asset_type must not be 'ASSET_TYPE_UNSPECIFIED'.")
        validated_scope_id = _validate_non_empty_field(asset_scope_id, field_name="asset_scope_id")
        validated_asset_id = _validate_non_empty_field(asset_id, field_name="asset_id")

        endpoint = (
            f"{_PAGES_ENDPOINT}/{quote(bare_page_id, safe='')}"
            f"/asset-link-categories/{validated_category}/asset-links"
        )
        payload = {
            "asset_type": validated_type,
            "asset_scope_id": validated_scope_id,
            "asset_id": validated_asset_id,
        }
        response = self._do_api_call(("POST", endpoint), json=payload)
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object asset link response.")
        return response

    def link_table(
        self,
        *,
        page_id: str,
        table_name: str,
        category: Literal["SOURCE", "RELATED_ASSETS"] = ASSET_LINK_CATEGORY_RELATED_ASSETS,
        metastore_id: str | None = None,
    ) -> dict[str, Any]:
        """Link a three-level Unity Catalog table to a knowledge page, looking up the metastore UUID if omitted."""
        bare_page_id = normalize_page_id(page_id)
        validated_category = validate_category(category)
        validated_table = validate_uc_table_name(table_name)
        scope_id = (
            _validate_non_empty_field(metastore_id, field_name="metastore_id")
            if metastore_id is not None
            else self.get_metastore_id()
        )
        return self.create_asset_link(
            page_id=bare_page_id,
            category=validated_category,
            asset_type=ASSET_TYPE_UC_TABLE,
            asset_scope_id=scope_id,
            asset_id=validated_table,
        )

    def get_asset_link(
        self,
        *,
        page_id: str,
        category: Literal["SOURCE", "RELATED_ASSETS"],
        link_id: str,
    ) -> dict[str, Any]:
        """Get an asset link by page ID, category, and link ID."""
        bare_page_id = normalize_page_id(page_id)
        validated_category = validate_category(category)
        validated_link_id = validate_link_id(link_id)
        endpoint = (
            f"{_PAGES_ENDPOINT}/{quote(bare_page_id, safe='')}"
            f"/asset-link-categories/{validated_category}/asset-links/{quote(validated_link_id, safe='')}"
        )
        response = self._do_api_call(("GET", endpoint))
        if not isinstance(response, dict):
            raise DatabricksKnowledgeError("Databricks returned a non-object asset link response.")
        return response

    def delete_asset_link(
        self,
        *,
        page_id: str,
        category: Literal["SOURCE", "RELATED_ASSETS"],
        link_id: str,
    ) -> None:
        """Delete an asset link by page ID, category, and link ID."""
        bare_page_id = normalize_page_id(page_id)
        validated_category = validate_category(category)
        validated_link_id = validate_link_id(link_id)
        endpoint = (
            f"{_PAGES_ENDPOINT}/{quote(bare_page_id, safe='')}"
            f"/asset-link-categories/{validated_category}/asset-links/{quote(validated_link_id, safe='')}"
        )
        self._do_api_call(("DELETE", endpoint))
