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

from unittest import mock

import pytest
from tenacity import wait_fixed

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksKnowledgeError
from airflow.providers.databricks.hooks.knowledge import (
    ASSET_LINK_CATEGORY_RELATED_ASSETS,
    ASSET_LINK_CATEGORY_SOURCE,
    PAGE_STATE_DRAFT,
    PAGE_STATE_PUBLISHED,
    DatabricksKnowledgeHook,
)
from airflow.providers.databricks.operators.knowledge import DatabricksCreateOrUpdatePageOperator

DOMAIN_ID = "dom-123"
DOMAIN_NAME = f"domains/{DOMAIN_ID}"
PAGE_ID = "page-123"
PAGE_NAME = f"pages/{PAGE_ID}"
METASTORE_ID = "11111111-2222-4333-8444-555555555555"


def _make_page(
    *,
    page_id: str = PAGE_ID,
    domain: str | None = DOMAIN_NAME,
    display_name: str | None = "Net Revenue",
    state: str | None = PAGE_STATE_DRAFT,
    body: str | None = None,
) -> dict[str, object]:
    page: dict[str, object] = {
        "name": f"pages/{page_id}",
        "domain": domain,
        "display_name": display_name,
        "state": state,
    }
    if body is not None:
        page["body"] = body
    return page


def _make_link(table_name: str, category: str = ASSET_LINK_CATEGORY_RELATED_ASSETS, idx: int = 1) -> dict:
    return {
        "name": f"{PAGE_NAME}/asset-link-categories/{category}/asset-links/link-{idx}",
        "asset_type": "ASSET_TYPE_UC_TABLE",
        "asset_scope_id": METASTORE_ID,
        "asset_id": table_name,
        "create_time": "2026-01-01T00:00:00Z",
    }


class TestDatabricksCreateOrUpdatePageOperator:
    def test_template_fields_and_no_template_ext(self):
        assert DatabricksCreateOrUpdatePageOperator.template_fields == (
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
        assert ".md" not in DatabricksCreateOrUpdatePageOperator.template_ext

    @pytest.mark.parametrize(
        ("kwargs", "exc_type", "match"),
        [
            ({"display_name": "Net Revenue"}, ValueError, "domain must be provided"),
            ({"domain": DOMAIN_ID}, ValueError, "display_name must be provided"),
            ({}, ValueError, "domain must be provided"),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "publish": "false"},
                TypeError,
                "publish must be a bool",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "publish": "true"},
                TypeError,
                "publish must be a bool",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "publish": 1},
                TypeError,
                "publish must be a bool",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "publish": 0},
                TypeError,
                "publish must be a bool",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "publish": None},
                TypeError,
                "publish must be a bool",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "asset_link_category": "INVALID"},
                ValueError,
                "category",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "asset_link_category": ["SOURCE"]},
                ValueError,
                "category",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": 0},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": -1},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": True},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": False},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": 1.5},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_limit": "3"},
                ValueError,
                "databricks_retry_limit",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": -0.1},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": True},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": False},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": float("nan")},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": float("inf")},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": float("-inf")},
                ValueError,
                "databricks_retry_delay",
            ),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "databricks_retry_delay": "1"},
                ValueError,
                "databricks_retry_delay",
            ),
        ],
    )
    def test_init_validation(self, kwargs, exc_type, match):
        with pytest.raises(exc_type, match=match):
            DatabricksCreateOrUpdatePageOperator(task_id="upsert_page", **kwargs)

    def test_init_accepts_zero_retry_delay_and_page_id_only(self):
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_ID,
            body="Updated",
            databricks_retry_delay=0,
        )
        assert task.databricks_retry_delay == 0
        assert task.domain is None
        assert task.display_name is None

    @pytest.mark.parametrize(
        ("kwargs", "exc_type"),
        [
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": "cat.sch.tbl"}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": b"cat.sch.tbl"}, TypeError),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": bytearray(b"cat.sch.tbl")},
                TypeError,
            ),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": {"cat.sch.tbl": 1}}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": {"cat.sch.tbl"}}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": 123}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": ["cat.sch"]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": ["cat..tbl"]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": ["cat.sch.tbl\n"]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "tables": [123]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": ""}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": "   "}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": 123}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": "ms-1\n"}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": "ms-1\x00"}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "metastore_id": "ms-1\x7f"}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "body": 123}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "body": ["md"]}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "description": 456}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "description": True}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": "NRR"}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": {"NRR"}}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": [123]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": [""]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": ["x" * 201]}, ValueError),
            (
                {
                    "domain": DOMAIN_ID,
                    "display_name": "Net Revenue",
                    "synonyms": [f"s{i}" for i in range(51)],
                },
                ValueError,
            ),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "synonyms": ["bad\nsyn"]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": "12345"}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": {"12345"}}, TypeError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": [12345]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": []}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": ["123", "456"]}, ValueError),
            (
                {"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": ["user@corp.com"]},
                ValueError,
            ),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": ["-1"]}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "Net Revenue", "owner_ids": ["\u00b2"]}, ValueError),
            ({"domain": "domains/", "display_name": "Net Revenue"}, ValueError),
            ({"domain": "bad/domain", "display_name": "Net Revenue"}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "   "}, ValueError),
            ({"domain": DOMAIN_ID, "display_name": "x" * 201}, ValueError),
            ({"page_id": "", "body": "text"}, ValueError),
            ({"page_id": "pages/", "body": "text"}, ValueError),
            ({"page_id": "../secret", "body": "text"}, ValueError),
            ({"page_id": PAGE_ID, "domain": "bad/domain"}, ValueError),
            ({"page_id": PAGE_ID, "display_name": ""}, ValueError),
            ({"page_id": PAGE_ID}, ValueError),
            ({"page_id": PAGE_ID, "tables": []}, ValueError),
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_execute_upfront_validation_makes_zero_http_calls(self, mock_api, kwargs, exc_type):
        task = DatabricksCreateOrUpdatePageOperator(task_id="upsert_page", **kwargs)
        with pytest.raises(exc_type):
            task.execute({})
        mock_api.assert_not_called()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_execute_rejects_generator_tables_with_zero_http_calls(self, mock_api):
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            tables=(t for t in ["cat.sch.tbl"]),  # type: ignore[arg-type]
        )
        with pytest.raises(TypeError, match="tables must be a sequence"):
            task.execute({})
        mock_api.assert_not_called()

    @pytest.mark.parametrize(
        ("domain_val", "display_name_val"),
        [(None, "Net Revenue"), (DOMAIN_ID, None), (None, None)],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_execute_raises_when_templated_page_id_renders_to_none_without_domain_or_title(
        self, mock_api, domain_val, display_name_val
    ):
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id="{{ params.page_id }}",
            domain=domain_val,
            display_name=display_name_val,
        )
        task.page_id = None
        with pytest.raises(ValueError, match="domain and display_name are required"):
            task.execute({})
        mock_api.assert_not_called()

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_create_draft_by_default(self, mock_find, mock_create):
        mock_create.return_value = _make_page(state=PAGE_STATE_DRAFT, body="# Revenue")
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="  Net Revenue  ",
            body="# Revenue",
            description="Revenue definition",
            synonyms=["NRR", " Net Rev "],
            owner_ids=["123456"],
        )

        result = task.execute({})

        mock_find.assert_called_once_with(task.hook, DOMAIN_NAME, "Net Revenue")
        mock_create.assert_called_once_with(
            task.hook,
            domain=DOMAIN_NAME,
            display_name="Net Revenue",
            body="# Revenue",
            description="Revenue definition",
            synonyms=["NRR", "Net Rev"],
            state=None,
            owner_ids=["123456"],
        )
        assert result == {
            "page_id": PAGE_ID,
            "name": PAGE_NAME,
            "domain": DOMAIN_NAME,
            "display_name": "Net Revenue",
            "state": PAGE_STATE_DRAFT,
            "created": True,
            "asset_links": [],
        }
        assert "body" not in result

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_create_with_publish_true(self, mock_find, mock_create):
        mock_create.return_value = _make_page(state=PAGE_STATE_PUBLISHED)
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_NAME,
            display_name="Net Revenue",
            body="",
            description="",
            synonyms=[],
            publish=True,
        )

        result = task.execute({})

        mock_create.assert_called_once_with(
            task.hook,
            domain=DOMAIN_NAME,
            display_name="Net Revenue",
            body="",
            description="",
            synonyms=[],
            state=PAGE_STATE_PUBLISHED,
            owner_ids=None,
        )
        assert result["created"] is True
        assert result["state"] == PAGE_STATE_PUBLISHED

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_update_matched_published_page_with_publish_false_preserves_state(self, mock_find, mock_update):
        existing = _make_page(state=PAGE_STATE_PUBLISHED)
        mock_find.return_value = existing
        mock_update.return_value = existing
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="Updated body",
            publish=False,
        )

        result = task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            body="Updated body",
            description=None,
            synonyms=None,
            state=None,
            owner_ids=None,
        )
        assert result["created"] is False
        assert result["state"] == PAGE_STATE_PUBLISHED

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_update_matched_draft_page_with_publish_true_publishes(self, mock_find, mock_update):
        mock_find.return_value = _make_page(state=PAGE_STATE_DRAFT)
        mock_update.return_value = _make_page(state=PAGE_STATE_PUBLISHED)
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=True,
        )

        result = task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            body=None,
            description=None,
            synonyms=None,
            state=PAGE_STATE_PUBLISHED,
            owner_ids=None,
        )
        assert result["created"] is False
        assert result["state"] == PAGE_STATE_PUBLISHED

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_update_matched_published_page_with_publish_true_omits_redundant_state(
        self, mock_find, mock_update
    ):
        existing = _make_page(state=PAGE_STATE_PUBLISHED)
        mock_find.return_value = existing
        mock_update.return_value = existing
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="Refreshed",
            publish=True,
        )

        result = task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            body="Refreshed",
            description=None,
            synonyms=None,
            state=None,
            owner_ids=None,
        )
        assert result["created"] is False

    @pytest.mark.parametrize(
        ("existing_state", "publish"),
        [(PAGE_STATE_DRAFT, False), (PAGE_STATE_PUBLISHED, False), (PAGE_STATE_PUBLISHED, True)],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_update_matched_page_skips_noop_patch(self, mock_find, mock_update, existing_state, publish):
        mock_find.return_value = _make_page(state=existing_state)
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=publish,
        )

        result = task.execute({})

        mock_update.assert_not_called()
        assert result["created"] is False
        assert result["state"] == existing_state

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_update_matched_page_clears_fields_with_empty_values(self, mock_find, mock_update):
        existing = _make_page(state=PAGE_STATE_DRAFT)
        mock_find.return_value = existing
        mock_update.return_value = existing
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="",
            description="",
            synonyms=[],
        )

        task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            body="",
            description="",
            synonyms=[],
            state=None,
            owner_ids=None,
        )

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_ambiguous_match_propagates_knowledge_error(self, mock_find, mock_update, mock_create):
        mock_find.side_effect = DatabricksKnowledgeError("Multiple knowledge pages match")
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="Updated",
        )

        with pytest.raises(DatabricksKnowledgeError, match="Multiple knowledge pages"):
            task.execute({})
        mock_create.assert_not_called()
        mock_update.assert_not_called()

    @pytest.mark.parametrize(
        ("status_code", "error_code"),
        [(409, "ALREADY_EXISTS"), (409, None), (400, "ALREADY_EXISTS")],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_create_409_race_recovers_by_updating_existing_page(
        self, mock_find, mock_create, mock_update, status_code, error_code
    ):
        raced_page = _make_page(state=PAGE_STATE_PUBLISHED)
        mock_find.side_effect = [None, raced_page]
        mock_create.side_effect = DatabricksApiError(
            "already exists", http_status_code=status_code, error_code=error_code
        )
        mock_update.return_value = raced_page
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="Latest definition",
            publish=True,
        )

        result = task.execute({})

        assert mock_find.call_count == 2
        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            body="Latest definition",
            description=None,
            synonyms=None,
            state=None,
            owner_ids=None,
        )
        assert result["created"] is False
        assert result["page_id"] == PAGE_ID

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_create_409_race_skips_noop_patch_when_raced_page_already_published(
        self, mock_find, mock_create, mock_update
    ):
        raced_page = _make_page(state=PAGE_STATE_PUBLISHED)
        mock_find.side_effect = [None, raced_page]
        mock_create.side_effect = DatabricksApiError(
            "already exists", http_status_code=409, error_code="ALREADY_EXISTS"
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=True,
        )

        result = task.execute({})

        mock_update.assert_not_called()
        assert result["created"] is False
        assert result["state"] == PAGE_STATE_PUBLISHED

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_create_409_race_reraises_when_requery_finds_none(self, mock_find, mock_create):
        mock_find.side_effect = [None, None]
        mock_create.side_effect = DatabricksApiError(
            "already exists", http_status_code=409, error_code="ALREADY_EXISTS"
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=True,
        )

        with pytest.raises(DatabricksApiError, match="already exists") as exc_info:
            task.execute({})
        assert exc_info.value.http_status_code == 409
        assert mock_find.call_count == 2

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    def test_create_409_race_raises_knowledge_error_when_requery_finds_multiple_pages(
        self, mock_find, mock_create
    ):
        mock_find.side_effect = [None, DatabricksKnowledgeError("Multiple knowledge pages match")]
        mock_create.side_effect = DatabricksApiError(
            "already exists", http_status_code=409, error_code="ALREADY_EXISTS"
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=True,
        )

        with pytest.raises(DatabricksKnowledgeError, match="Multiple knowledge pages"):
            task.execute({})
        assert mock_find.call_count == 2

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_create_non_409_api_error_propagates_without_requery(self, mock_find, mock_create):
        mock_create.side_effect = DatabricksApiError(
            "forbidden", http_status_code=403, error_code="PERMISSION_DENIED"
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            publish=True,
        )

        with pytest.raises(DatabricksApiError, match="forbidden") as exc_info:
            task.execute({})
        assert exc_info.value.http_status_code == 403
        mock_find.assert_called_once()

    @mock.patch.object(DatabricksKnowledgeHook, "get_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    def test_explicit_page_id_updates_directly_with_rename_move_and_publish(
        self, mock_update, mock_find, mock_get
    ):
        mock_update.return_value = _make_page(
            domain="domains/dom-new", display_name="Gross Revenue", state=PAGE_STATE_PUBLISHED
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_NAME,
            domain="dom-new",
            display_name="  Gross Revenue ",
            body="Body text",
            description="Desc",
            synonyms=["GR"],
            owner_ids=["999"],
            publish=True,
        )

        result = task.execute({})

        mock_find.assert_not_called()
        mock_get.assert_not_called()
        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            domain="domains/dom-new",
            display_name="Gross Revenue",
            body="Body text",
            description="Desc",
            synonyms=["GR"],
            state=PAGE_STATE_PUBLISHED,
            owner_ids=["999"],
        )
        assert result == {
            "page_id": PAGE_ID,
            "name": PAGE_NAME,
            "domain": "domains/dom-new",
            "display_name": "Gross Revenue",
            "state": PAGE_STATE_PUBLISHED,
            "created": False,
            "asset_links": [],
        }

    @pytest.mark.parametrize(
        ("extra_kwargs", "expected_domain", "expected_state"),
        [
            ({"domain": "dom-new"}, "domains/dom-new", None),
            ({"publish": True}, None, PAGE_STATE_PUBLISHED),
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    def test_explicit_page_id_single_trigger_updates_directly(
        self, mock_update, extra_kwargs, expected_domain, expected_state
    ):
        mock_update.return_value = _make_page(
            domain=expected_domain or DOMAIN_NAME,
            state=expected_state or PAGE_STATE_DRAFT,
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_ID,
            **extra_kwargs,
        )

        result = task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            domain=expected_domain,
            display_name=None,
            body=None,
            description=None,
            synonyms=None,
            state=expected_state,
            owner_ids=None,
        )
        assert result["created"] is False

    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    def test_explicit_page_id_publish_false_omits_state(self, mock_update):
        mock_update.return_value = _make_page(state=PAGE_STATE_PUBLISHED)
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_ID,
            body="Updated",
            publish=False,
        )

        task.execute({})

        mock_update.assert_called_once_with(
            task.hook,
            PAGE_ID,
            domain=None,
            display_name=None,
            body="Updated",
            description=None,
            synonyms=None,
            state=None,
            owner_ids=None,
        )

    @mock.patch.object(DatabricksKnowledgeHook, "link_table", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_metastore_id", autospec=True, return_value=METASTORE_ID)
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_page", autospec=True)
    def test_explicit_page_id_with_tables_only_uses_get_page(
        self, mock_get, mock_update, mock_metastore, mock_link
    ):
        mock_get.return_value = _make_page(state=PAGE_STATE_PUBLISHED)
        link = _make_link("cat.sch.tbl")
        mock_link.return_value = link
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_NAME,
            tables=["cat.sch.tbl"],
        )

        result = task.execute({})

        mock_update.assert_not_called()
        mock_get.assert_called_once_with(task.hook, PAGE_ID)
        mock_metastore.assert_called_once_with(task.hook)
        mock_link.assert_called_once_with(
            task.hook,
            page_id=PAGE_ID,
            table_name="cat.sch.tbl",
            category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
            metastore_id=METASTORE_ID,
        )
        assert result["created"] is False
        assert result["asset_links"] == [link]

    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "update_page", autospec=True)
    def test_explicit_page_id_404_propagates_without_creating(self, mock_update, mock_create):
        mock_update.side_effect = DatabricksApiError(
            "not found", http_status_code=404, error_code="NOT_FOUND"
        )
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_ID,
            body="Updated",
        )

        with pytest.raises(DatabricksApiError, match="not found") as exc_info:
            task.execute({})
        assert exc_info.value.http_status_code == 404
        mock_create.assert_not_called()

    @mock.patch.object(DatabricksKnowledgeHook, "link_table", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_metastore_id", autospec=True, return_value=METASTORE_ID)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_table_linking_deduplicates_and_looks_up_metastore_once(
        self, mock_find, mock_create, mock_metastore, mock_link
    ):
        mock_create.return_value = _make_page()
        expected_links = [
            _make_link("cat.sch.t1", idx=1),
            _make_link("cat.sch.t2", idx=2),
            _make_link("`my.cat`.`my.sch`.`t3`", idx=3),
        ]
        mock_link.side_effect = expected_links
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            tables=[" cat.sch.t1 ", "cat.sch.t2", "cat.sch.t1", "`my.cat`.`my.sch`.`t3`"],
        )

        result = task.execute({})

        mock_metastore.assert_called_once_with(task.hook)
        assert mock_link.call_args_list == [
            mock.call(
                task.hook,
                page_id=PAGE_ID,
                table_name="cat.sch.t1",
                category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
                metastore_id=METASTORE_ID,
            ),
            mock.call(
                task.hook,
                page_id=PAGE_ID,
                table_name="cat.sch.t2",
                category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
                metastore_id=METASTORE_ID,
            ),
            mock.call(
                task.hook,
                page_id=PAGE_ID,
                table_name="`my.cat`.`my.sch`.`t3`",
                category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
                metastore_id=METASTORE_ID,
            ),
        ]
        assert result["asset_links"] == expected_links

    @mock.patch.object(DatabricksKnowledgeHook, "link_table", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_metastore_id", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_explicit_metastore_id_and_source_category_skips_metastore_lookup(
        self, mock_find, mock_create, mock_metastore, mock_link
    ):
        mock_create.return_value = _make_page()
        link = _make_link("cat.sch.t1", category=ASSET_LINK_CATEGORY_SOURCE)
        mock_link.return_value = link
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            tables=["cat.sch.t1"],
            asset_link_category=ASSET_LINK_CATEGORY_SOURCE,
            metastore_id=f"  {METASTORE_ID}  ",
        )

        result = task.execute({})

        mock_metastore.assert_not_called()
        mock_link.assert_called_once_with(
            task.hook,
            page_id=PAGE_ID,
            table_name="cat.sch.t1",
            category=ASSET_LINK_CATEGORY_SOURCE,
            metastore_id=METASTORE_ID,
        )
        assert result["asset_links"] == [link]

    @mock.patch.object(DatabricksKnowledgeHook, "link_table", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_metastore_id", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_empty_tables_list_skips_metastore_and_linking(
        self, mock_find, mock_create, mock_metastore, mock_link
    ):
        mock_create.return_value = _make_page()
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            tables=[],
        )

        result = task.execute({})

        mock_metastore.assert_not_called()
        mock_link.assert_not_called()
        assert result["asset_links"] == []

    @mock.patch.object(DatabricksKnowledgeHook, "link_table", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "get_metastore_id", autospec=True, return_value=METASTORE_ID)
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_logs_page_name_before_table_linking_failure(
        self, mock_find, mock_create, mock_metastore, mock_link, caplog
    ):
        mock_create.return_value = _make_page(state=PAGE_STATE_DRAFT)
        expected_event = f"Created Databricks knowledge page {PAGE_NAME} (state={PAGE_STATE_DRAFT})."
        logged_before_link: list[bool] = []

        def _link_side_effect(hook, *, page_id, table_name, category, metastore_id):
            logged_before_link.append(expected_event in caplog)
            if table_name == "cat.sch.t2":
                raise DatabricksApiError("forbidden", http_status_code=403)
            return _make_link(table_name)

        mock_link.side_effect = _link_side_effect
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            tables=["cat.sch.t1", "cat.sch.t2"],
        )

        with pytest.raises(DatabricksApiError, match="forbidden"):
            task.execute({})

        assert logged_before_link == [True, True]
        assert expected_event in caplog

    @pytest.mark.parametrize(
        "raw_page",
        [
            {"name": PAGE_NAME, "domain": None, "display_name": None, "state": None, "body": "secret"},
            {"name": PAGE_NAME},
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "create_page", autospec=True)
    @mock.patch.object(DatabricksKnowledgeHook, "find_page_by_display_name", autospec=True, return_value=None)
    def test_xcom_return_dict_handles_null_and_missing_fields(self, mock_find, mock_create, raw_page):
        mock_create.return_value = raw_page
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
        )

        result = task.execute({})

        assert result == {
            "page_id": PAGE_ID,
            "name": PAGE_NAME,
            "domain": "",
            "display_name": "",
            "state": "",
            "created": True,
            "asset_links": [],
        }

    def test_jinja_templating_and_literal_md_body(self):
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain="{{ params.domain }}",
            page_id="{{ params.page_id }}",
            display_name="{{ params.display_name }}",
            body="See README.md",
            description="{{ params.description }}",
            synonyms=["{{ params.synonym }}"],
            owner_ids=["{{ params.owner_id }}"],
            tables=["{{ params.table }}"],
            metastore_id="{{ params.metastore_id }}",
            databricks_conn_id="{{ params.conn_id }}",
        )
        task.render_template_fields(
            {
                "params": {
                    "domain": DOMAIN_NAME,
                    "page_id": PAGE_ID,
                    "display_name": "Net Revenue",
                    "description": "KPI description",
                    "synonym": "NRR",
                    "owner_id": "12345",
                    "table": "cat.sch.tbl",
                    "metastore_id": METASTORE_ID,
                    "conn_id": "databricks_custom",
                }
            }
        )

        assert task.domain == DOMAIN_NAME
        assert task.page_id == PAGE_ID
        assert task.display_name == "Net Revenue"
        assert task.body == "See README.md"
        assert task.description == "KPI description"
        assert task.synonyms == ["NRR"]
        assert task.owner_ids == ["12345"]
        assert task.tables == ["cat.sch.tbl"]
        assert task.metastore_id == METASTORE_ID
        assert task.databricks_conn_id == "databricks_custom"

    def test_jinja_templating_with_render_template_as_native_obj(self):
        with DAG(dag_id="test_knowledge_native", render_template_as_native_obj=True):
            task = DatabricksCreateOrUpdatePageOperator(
                task_id="upsert_page",
                page_id="{{ params.page_id }}",
                domain="{{ params.domain }}",
                display_name="{{ params.display_name }}",
                synonyms="{{ params.synonyms }}",  # type: ignore[arg-type]
                owner_ids="{{ params.owner_ids }}",  # type: ignore[arg-type]
                tables="{{ params.tables }}",  # type: ignore[arg-type]
            )

        task.render_template_fields(
            {
                "params": {
                    "page_id": None,
                    "domain": DOMAIN_ID,
                    "display_name": "Net Revenue",
                    "synonyms": ["NRR", "Net Rev"],
                    "owner_ids": ["123456"],
                    "tables": ["cat.sch.t1", "cat.sch.t2"],
                }
            }
        )

        assert task.page_id is None
        assert task.synonyms == ["NRR", "Net Rev"]
        assert task.owner_ids == ["123456"]
        assert task.tables == ["cat.sch.t1", "cat.sch.t2"]

    @mock.patch("airflow.providers.databricks.operators.knowledge.DatabricksKnowledgeHook", autospec=True)
    def test_hook_forwards_retry_config_and_caches_instance(self, mock_hook_cls):
        retry_args = {"reraise": True}
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            databricks_conn_id="databricks_custom",
            databricks_retry_limit=5,
            databricks_retry_delay=2.5,
            databricks_retry_args=retry_args,
        )

        first = task.hook
        second = task.hook

        assert first is second
        mock_hook_cls.assert_called_once_with(
            databricks_conn_id="databricks_custom",
            retry_limit=5,
            retry_delay=2.5,
            retry_args=retry_args,
            caller="DatabricksCreateOrUpdatePageOperator",
        )

    @pytest.mark.parametrize(("overrides", "expected_delay"), [({}, 2), ({"wait": wait_fixed(1)}, 1)])
    def test_retry_policy_with_custom_args_bounds_attempts(
        self, requests_mock, monkeypatch, overrides, expected_delay
    ):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        get_page = requests_mock.get(
            f"https://unit.invalid/api/2.0/knowledge/pages/{PAGE_ID}",
            [
                {"status_code": 503},
                {"status_code": 503},
                {"json": _make_page()},
            ],
        )
        delays: list[float] = []
        task = DatabricksCreateOrUpdatePageOperator(
            task_id="upsert_page",
            page_id=PAGE_ID,
            tables=["cat.sch.tbl"],
            databricks_retry_limit=2,
            databricks_retry_delay=2,
            databricks_retry_args={"reraise": True, "sleep": delays.append, **overrides},
        )

        with pytest.raises(DatabricksApiError) as exc_info:
            task.execute({})
        assert exc_info.value.http_status_code == 503
        assert get_page.call_count == 2
        assert delays == [expected_delay]
