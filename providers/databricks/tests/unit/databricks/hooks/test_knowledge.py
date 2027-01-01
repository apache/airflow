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

import uuid
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import pytest
from tenacity import stop_after_attempt, wait_fixed

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksKnowledgeError
from airflow.providers.databricks.hooks.knowledge import (
    ASSET_LINK_CATEGORY_RELATED_ASSETS,
    ASSET_LINK_CATEGORY_SOURCE,
    ASSET_TYPE_ACCOUNT_PAGE,
    ASSET_TYPE_ACCOUNT_USER,
    ASSET_TYPE_EXTERNAL_URL,
    ASSET_TYPE_UC_TABLE,
    ASSET_TYPE_WORKSPACE_APP,
    ASSET_TYPE_WORKSPACE_DASHBOARD,
    ASSET_TYPE_WORKSPACE_DBSQL_QUERY,
    ASSET_TYPE_WORKSPACE_GENIE_AGENT,
    ASSET_TYPE_WORKSPACE_NOTEBOOK,
    PAGE_STATE_DRAFT,
    PAGE_STATE_PUBLISHED,
    VALID_ASSET_LINK_CATEGORIES,
    VALID_PAGE_STATES,
    DatabricksKnowledgeHook,
    extract_link_id,
    extract_page_id,
    normalize_domain,
    normalize_page_id,
    validate_category,
    validate_display_name,
    validate_link_id,
    validate_owner_ids,
    validate_state,
    validate_synonyms,
    validate_uc_table_name,
)

DOMAIN_ID = "11111111-2222-4333-8444-555555555555"
PAGE_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
LINK_ID = "99999999-8888-4777-8666-555555555555"
METASTORE_ID = "12345678-1234-4123-8123-1234567890ab"
SAMPLE_PAGE = {
    "name": f"pages/{PAGE_ID}",
    "domain": f"domains/{DOMAIN_ID}",
    "display_name": "Net Revenue",
    "state": PAGE_STATE_DRAFT,
}
SAMPLE_LINK = {
    "name": f"pages/{PAGE_ID}/asset-link-categories/{ASSET_LINK_CATEGORY_RELATED_ASSETS}/asset-links/{LINK_ID}",
    "asset_type": ASSET_TYPE_UC_TABLE,
    "asset_scope_id": METASTORE_ID,
    "asset_id": "main.sales.orders",
}


def test_exported_constants():
    assert frozenset({PAGE_STATE_DRAFT, PAGE_STATE_PUBLISHED}) == VALID_PAGE_STATES
    assert (
        frozenset({ASSET_LINK_CATEGORY_SOURCE, ASSET_LINK_CATEGORY_RELATED_ASSETS})
        == VALID_ASSET_LINK_CATEGORIES
    )
    assert {
        ASSET_TYPE_UC_TABLE,
        ASSET_TYPE_WORKSPACE_DASHBOARD,
        ASSET_TYPE_WORKSPACE_GENIE_AGENT,
        ASSET_TYPE_WORKSPACE_NOTEBOOK,
        ASSET_TYPE_WORKSPACE_APP,
        ASSET_TYPE_WORKSPACE_DBSQL_QUERY,
        ASSET_TYPE_ACCOUNT_PAGE,
        ASSET_TYPE_ACCOUNT_USER,
        ASSET_TYPE_EXTERNAL_URL,
    } == {
        "ASSET_TYPE_UC_TABLE",
        "ASSET_TYPE_WORKSPACE_DASHBOARD",
        "ASSET_TYPE_WORKSPACE_GENIE_AGENT",
        "ASSET_TYPE_WORKSPACE_NOTEBOOK",
        "ASSET_TYPE_WORKSPACE_APP",
        "ASSET_TYPE_WORKSPACE_DBSQL_QUERY",
        "ASSET_TYPE_ACCOUNT_PAGE",
        "ASSET_TYPE_ACCOUNT_USER",
        "ASSET_TYPE_EXTERNAL_URL",
    }


class TestKnowledgeValidationHelpers:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (DOMAIN_ID, f"domains/{DOMAIN_ID}"),
            (f"domains/{DOMAIN_ID}", f"domains/{DOMAIN_ID}"),
            ("v1.2-beta_1", "domains/v1.2-beta_1"),
        ],
    )
    def test_normalize_domain_valid(self, raw, expected):
        assert normalize_domain(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            None,
            123,
            True,
            "",
            "   ",
            "domains/",
            "domains/domains/abc",
            "DOMAINS/abc",
            ".",
            "..",
            "domains/.",
            "domains/..",
            "a..b",
            "../x",
            "a/b",
            "a\\b",
            'a" OR state="DRAFT',
            "a'b",
            "a?b=1",
            "a#frag",
            "a b",
            " domains/a",
            "domains/a ",
            "a\u00a0b",
            "a\n",
            "domains/a\n",
            "a\x00b",
            "a\x7fb",
            "a\x85b",
            "a\x9fb",
        ],
    )
    def test_normalize_domain_invalid(self, raw):
        with pytest.raises(ValueError, match="domain"):
            normalize_domain(raw)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (PAGE_ID, PAGE_ID),
            (f"pages/{PAGE_ID}", PAGE_ID),
            ("page+1.0", "page+1.0"),
        ],
    )
    def test_normalize_page_id_valid(self, raw, expected):
        assert normalize_page_id(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            None,
            123,
            "",
            "   ",
            "pages/",
            "pages/pages/p1",
            "PAGES/p1",
            ".",
            "..",
            "pages/.",
            "pages/..",
            "../secret",
            "a..b",
            "a/b",
            "a\\b",
            "a?x=1",
            "a#x",
            "a b",
            "p1\n",
            "pages/p1\r",
            "p1\x00",
            "p1\x7f",
            "p1\x9f",
        ],
    )
    def test_normalize_page_id_invalid(self, raw):
        with pytest.raises(ValueError, match="page_id"):
            normalize_page_id(raw)

    @pytest.mark.parametrize("raw", [LINK_ID, "link_1.2", "link+1"])
    def test_validate_link_id_valid(self, raw):
        assert validate_link_id(raw) == raw

    @pytest.mark.parametrize(
        "raw",
        [
            None,
            123,
            "",
            ".",
            "..",
            "a..b",
            "asset-links/l1",
            "a\\b",
            "a?b",
            "a#b",
            "a b",
            "l1\n",
            "l1\x00",
            "l1\x7f",
            "l1\x85",
        ],
    )
    def test_validate_link_id_invalid(self, raw):
        with pytest.raises(ValueError, match="link_id"):
            validate_link_id(raw)

    @pytest.mark.parametrize("category", [ASSET_LINK_CATEGORY_SOURCE, ASSET_LINK_CATEGORY_RELATED_ASSETS])
    def test_validate_category_valid(self, category):
        assert validate_category(category) == category

    @pytest.mark.parametrize("category", ["", "OTHER", "source", None, 123, ["SOURCE"], {"SOURCE": 1}])
    def test_validate_category_invalid(self, category):
        with pytest.raises(ValueError, match="asset_link_category must be one of"):
            validate_category(category)

    @pytest.mark.parametrize("state", [PAGE_STATE_DRAFT, PAGE_STATE_PUBLISHED])
    def test_validate_state_valid(self, state):
        assert validate_state(state) == state

    @pytest.mark.parametrize("state", ["", "ARCHIVED", "draft", None, 123, ["DRAFT"], {"DRAFT": 1}])
    def test_validate_state_invalid(self, state):
        with pytest.raises(ValueError, match="state must be one of"):
            validate_state(state)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("Net Revenue", "Net Revenue"),
            ("  Net Revenue  ", "Net Revenue"),
            ("x" * 200, "x" * 200),
        ],
    )
    def test_validate_display_name_valid(self, raw, expected):
        assert validate_display_name(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            None,
            123,
            "",
            "   ",
            "\u00a0",
            "x" * 201,
            "Net\nRevenue",
            "Net Revenue\n",
            "\tNet Revenue",
            "Net\x00Revenue",
            "Net\x7fRevenue",
            "Net\x85Revenue",
        ],
    )
    def test_validate_display_name_invalid(self, raw):
        with pytest.raises(ValueError, match="display_name"):
            validate_display_name(raw)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ([], []),
            (["  NRR ", "Net Retention"], ["NRR", "Net Retention"]),
            (("A", "B"), ["A", "B"]),
            ([f"s{i}" for i in range(50)], [f"s{i}" for i in range(50)]),
            (["x" * 200], ["x" * 200]),
        ],
    )
    def test_validate_synonyms_valid(self, raw, expected):
        assert validate_synonyms(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            "NRR",
            b"NRR",
            bytearray(b"NRR"),
            {"NRR": 1},
            {"NRR"},
            (x for x in ["NRR"]),
            123,
            None,
        ],
    )
    def test_validate_synonyms_type_error(self, raw):
        with pytest.raises(TypeError, match="synonyms must be a sequence"):
            validate_synonyms(raw)

    @pytest.mark.parametrize(
        "raw",
        [
            [f"s{i}" for i in range(51)],
            [123],
            [None],
            [True],
            [""],
            ["   "],
            ["x" * 201],
            ["NRR\n"],
            ["a\x00b"],
            ["a\r\nb"],
            ["a\x7fb"],
            ["a\x85b"],
        ],
    )
    def test_validate_synonyms_value_error(self, raw):
        with pytest.raises(ValueError, match="synonym"):
            validate_synonyms(raw)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (["123456789"], ["123456789"]),
            ((" 98765 ",), ["98765"]),
        ],
    )
    def test_validate_owner_ids_valid(self, raw, expected):
        assert validate_owner_ids(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            "12345",
            b"12345",
            bytearray(b"12345"),
            {"12345": 1},
            {"12345"},
            (x for x in ["12345"]),
            12345,
            None,
        ],
    )
    def test_validate_owner_ids_type_error(self, raw):
        with pytest.raises(TypeError, match="owner_ids must be a sequence"):
            validate_owner_ids(raw)

    @pytest.mark.parametrize(
        "raw",
        [
            [],
            ["1", "2"],
            [12345],
            [True],
            [None],
            [""],
            ["   "],
            ["user@corp.com"],
            ["550e8400-e29b-41d4-a716-446655440000"],
            ["-123"],
            ["123.45"],
            ["²"],
            ["١٢٣"],
            ["123\n"],
            ["123\x00"],
            ["123\x85"],
        ],
    )
    def test_validate_owner_ids_value_error(self, raw):
        with pytest.raises(ValueError, match="owner_ids"):
            validate_owner_ids(raw)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("main.sales.orders", "main.sales.orders"),
            ("  main.sales.orders  ", "main.sales.orders"),
            ("`my.cat`.`my.sch`.`my_tbl`", "`my.cat`.`my.sch`.`my_tbl`"),
            ("`my cat`.`my sch`.`my tbl`", "`my cat`.`my sch`.`my tbl`"),
            ("`a``b`.sch.tbl", "`a``b`.sch.tbl"),
            ("`a```.`b`.`c`", "`a```.`b`.`c`"),
            ("````.sch.tbl", "````.sch.tbl"),
            ("main.`my.sch`.orders", "main.`my.sch`.orders"),
        ],
    )
    def test_validate_uc_table_name_valid(self, raw, expected):
        assert validate_uc_table_name(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            None,
            123,
            ["a", "b", "c"],
            "",
            "   ",
            "a.b.c\n",
            "a.\x00.c",
            "a.b.c\x7f",
            "a.b.c\x85",
            "a",
            "a.b",
            "a.b.c.d",
            ".b.c",
            "a..c",
            "a.b.",
            "a.b.c.",
            "a b.c.d",
            "a .b.c",
            "a. b.c",
            "``.b.c",
            "`   `.b.c",
            "`a.b.c",
            "a.`b.c",
            "```.b.c",
            "`a`b.c.d",
            "a`b`.c.d",
            "`a`.`b`.`c`x",
            "a`b.c.d",
        ],
    )
    def test_validate_uc_table_name_invalid(self, raw):
        with pytest.raises(ValueError, match="table_name"):
            validate_uc_table_name(raw)

    def test_extract_page_id_valid(self):
        assert extract_page_id({"name": f"pages/{PAGE_ID}"}) == PAGE_ID

    @pytest.mark.parametrize(
        "payload",
        [
            None,
            [],
            "pages/p1",
            {},
            {"name": None},
            {"name": 123},
            {"name": "domains/p1"},
            {"name": "page-1"},
            {"name": "pages/"},
            {"name": "pages/."},
            {"name": "pages/.."},
            {"name": "pages/a..b"},
            {"name": "pages/a/b"},
            {"name": "pages/p1\n"},
        ],
    )
    def test_extract_page_id_invalid(self, payload):
        with pytest.raises(DatabricksKnowledgeError):
            extract_page_id(payload)

    @pytest.mark.parametrize("category", [ASSET_LINK_CATEGORY_SOURCE, ASSET_LINK_CATEGORY_RELATED_ASSETS])
    def test_extract_link_id_valid(self, category):
        payload = {"name": f"pages/{PAGE_ID}/asset-link-categories/{category}/asset-links/{LINK_ID}"}
        assert extract_link_id(payload) == LINK_ID

    @pytest.mark.parametrize(
        "payload",
        [
            None,
            [],
            {},
            {"name": None},
            {"name": 123},
            {"name": f"pages/{PAGE_ID}/asset-links/{LINK_ID}"},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/SOURCE/asset-links/{LINK_ID}/extra"},
            {"name": f"domains/{PAGE_ID}/asset-link-categories/SOURCE/asset-links/{LINK_ID}"},
            {"name": f"pages/{PAGE_ID}/categories/SOURCE/asset-links/{LINK_ID}"},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/SOURCE/links/{LINK_ID}"},
            {"name": f"pages/../asset-link-categories/SOURCE/asset-links/{LINK_ID}"},
            {"name": f"pages//asset-link-categories/SOURCE/asset-links/{LINK_ID}"},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/UNKNOWN/asset-links/{LINK_ID}"},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/SOURCE/asset-links/.."},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/SOURCE/asset-links/"},
            {"name": f"pages/{PAGE_ID}/asset-link-categories/SOURCE/asset-links/{LINK_ID}\n"},
        ],
    )
    def test_extract_link_id_invalid(self, payload):
        with pytest.raises(DatabricksKnowledgeError):
            extract_link_id(payload)


class TestDatabricksKnowledgeHookInitAndRetries:
    @pytest.mark.parametrize("retry_limit", [0, -1, True, False, 1.5, "3"])
    def test_reject_invalid_retry_limit(self, retry_limit):
        with pytest.raises(ValueError, match="retry_limit"):
            DatabricksKnowledgeHook(retry_limit=retry_limit)

    @pytest.mark.parametrize(
        "retry_delay", [-1, -0.1, float("nan"), float("inf"), float("-inf"), True, False, "1"]
    )
    def test_reject_invalid_retry_delay(self, retry_delay):
        with pytest.raises(ValueError, match="retry_delay"):
            DatabricksKnowledgeHook(retry_delay=retry_delay)

    def test_retry_args_merge_preserves_stop_and_wait_defaults(self):
        default_hook = DatabricksKnowledgeHook(retry_limit=3, retry_delay=0)
        assert "stop" in default_hook.retry_args
        assert "wait" in default_hook.retry_args

        empty_hook = DatabricksKnowledgeHook(retry_limit=3, retry_delay=0.5, retry_args={})
        assert "stop" in empty_hook.retry_args
        assert "wait" in empty_hook.retry_args

        reraise_hook = DatabricksKnowledgeHook(retry_limit=2, retry_delay=0.25, retry_args={"reraise": True})
        assert reraise_hook.retry_args["reraise"] is True
        assert isinstance(reraise_hook.retry_args["stop"], stop_after_attempt)
        assert reraise_hook.retry_args["stop"].max_attempt_number == 2
        assert "wait" in reraise_hook.retry_args

        custom_stop = stop_after_attempt(5)
        override_hook = DatabricksKnowledgeHook(
            retry_limit=2, retry_delay=0.25, retry_args={"stop": custom_stop}
        )
        assert override_hook.retry_args["stop"] is custom_stop
        assert "wait" in override_hook.retry_args

    def test_create_page_retry_503_then_200_sends_identical_request_id(self, monkeypatch, requests_mock):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        requests_mock.post(
            "https://unit.invalid/api/2.0/knowledge/pages",
            [
                {"status_code": 503, "json": {"message": "temporarily unavailable"}},
                {"status_code": 200, "json": SAMPLE_PAGE},
            ],
        )

        hook = DatabricksKnowledgeHook(retry_limit=2, retry_delay=0, retry_args={"wait": wait_fixed(0)})
        result = hook.create_page(domain=DOMAIN_ID, display_name="Net Revenue")

        assert result == SAMPLE_PAGE
        assert len(requests_mock.request_history) == 2
        first_qs = parse_qs(urlsplit(requests_mock.request_history[0].url).query)
        second_qs = parse_qs(urlsplit(requests_mock.request_history[1].url).query)
        assert first_qs["request_id"] == second_qs["request_id"]
        parsed = uuid.UUID(first_qs["request_id"][0])
        assert parsed.version == 4
        assert first_qs["request_id"][0] == str(parsed)

    def test_retry_args_merge_stops_after_retry_limit_no_infinite_retry(self, monkeypatch, requests_mock):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        requests_mock.get(
            "https://unit.invalid/api/2.1/unity-catalog/metastore_summary",
            status_code=503,
            json={"message": "unavailable"},
        )

        hook = DatabricksKnowledgeHook(retry_limit=2, retry_delay=0, retry_args={"wait": wait_fixed(0)})
        with pytest.raises(AirflowException, match="failed 2 times"):
            hook.get_metastore_id()
        assert len(requests_mock.request_history) == 2

    def test_retry_args_reraise_raises_databricks_api_error_after_retry_limit(
        self, monkeypatch, requests_mock
    ):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        requests_mock.get(
            "https://unit.invalid/api/2.1/unity-catalog/metastore_summary",
            status_code=503,
            json={"error_code": "TEMPORARILY_UNAVAILABLE", "message": "unavailable"},
        )

        hook = DatabricksKnowledgeHook(
            retry_limit=2, retry_delay=0, retry_args={"wait": wait_fixed(0), "reraise": True}
        )
        with pytest.raises(DatabricksApiError) as exc_info:
            hook.get_metastore_id()
        assert exc_info.value.http_status_code == 503
        assert exc_info.value.error_code == "TEMPORARILY_UNAVAILABLE"
        assert len(requests_mock.request_history) == 2


class TestDatabricksKnowledgeHookMethods:
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_metastore_id_caches_result(self, mock_api):
        mock_api.return_value = {"metastore_id": f" {METASTORE_ID} "}
        hook = DatabricksKnowledgeHook()

        assert hook.get_metastore_id() == METASTORE_ID
        assert hook.get_metastore_id() == METASTORE_ID
        mock_api.assert_called_once_with(hook, ("GET", "2.1/unity-catalog/metastore_summary"))

    @pytest.mark.parametrize(
        "response",
        [
            None,
            [],
            "invalid",
            {},
            {"metastore_id": None},
            {"metastore_id": 123},
            {"metastore_id": ""},
            {"metastore_id": "   "},
            {"metastore_id": f"{METASTORE_ID}\n"},
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_metastore_id_invalid_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().get_metastore_id()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_no_filters_single_page(self, mock_api):
        mock_api.return_value = {"pages": [SAMPLE_PAGE]}
        hook = DatabricksKnowledgeHook()

        assert hook.list_pages() == [SAMPLE_PAGE]
        mock_api.assert_called_once_with(hook, ("GET", "2.0/knowledge/pages"), json={"page_size": 100})

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_pagination_and_combined_filter(self, mock_api):
        page2 = {**SAMPLE_PAGE, "name": "pages/page-2", "display_name": "Gross Margin"}
        mock_api.side_effect = [
            {"pages": [SAMPLE_PAGE], "next_page_token": "tok-1"},
            {"pages": [page2], "next_page_token": ""},
        ]
        hook = DatabricksKnowledgeHook()

        result = hook.list_pages(domain=DOMAIN_ID, state=PAGE_STATE_PUBLISHED, page_size=1)

        assert result == [SAMPLE_PAGE, page2]
        expected_filter = f'domain = "domains/{DOMAIN_ID}" AND state = "PUBLISHED"'
        assert mock_api.call_args_list == [
            mock.call(hook, ("GET", "2.0/knowledge/pages"), json={"page_size": 1, "filter": expected_filter}),
            mock.call(
                hook,
                ("GET", "2.0/knowledge/pages"),
                json={"page_size": 1, "filter": expected_filter, "page_token": "tok-1"},
            ),
        ]

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_state_only_filter(self, mock_api):
        mock_api.return_value = {"pages": [SAMPLE_PAGE]}
        hook = DatabricksKnowledgeHook()

        assert hook.list_pages(state=PAGE_STATE_DRAFT) == [SAMPLE_PAGE]
        mock_api.assert_called_once_with(
            hook,
            ("GET", "2.0/knowledge/pages"),
            json={"page_size": 100, "filter": 'state = "DRAFT"'},
        )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_exclude_subdomains(self, mock_api):
        exact_page = {**SAMPLE_PAGE, "domain": f"domains/{DOMAIN_ID}"}
        sub_page = {**SAMPLE_PAGE, "name": "pages/sub-1", "domain": "domains/child-domain"}
        mock_api.return_value = {"pages": [exact_page, sub_page]}
        hook = DatabricksKnowledgeHook()

        result = hook.list_pages(domain=f"domains/{DOMAIN_ID}", include_subdomains=False)

        assert result == [exact_page]
        mock_api.assert_called_once_with(
            hook,
            ("GET", "2.0/knowledge/pages"),
            json={"page_size": 100, "filter": f'domain = "domains/{DOMAIN_ID}"'},
        )

    @pytest.mark.parametrize("response", [{}, {"pages": None}, {"pages": []}])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_empty_responses(self, mock_api, response):
        mock_api.return_value = response
        assert DatabricksKnowledgeHook().list_pages() == []

    @pytest.mark.parametrize("page_size", [0, -1, 101, True, False, 1.5, "10"])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_invalid_page_size(self, mock_api, page_size):
        with pytest.raises(ValueError, match="page_size"):
            DatabricksKnowledgeHook().list_pages(page_size=page_size)
        mock_api.assert_not_called()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_include_subdomains_false_requires_domain(self, mock_api):
        with pytest.raises(ValueError, match="include_subdomains=False requires domain"):
            DatabricksKnowledgeHook().list_pages(include_subdomains=False)
        mock_api.assert_not_called()

    @pytest.mark.parametrize(
        "response",
        [
            None,
            [],
            {"pages": ""},
            {"pages": 0},
            {"pages": {}},
            {"pages": False},
            {"pages": "not-a-list"},
            {"pages": ["not-a-dict"]},
            {"pages": [None]},
            {"pages": [], "next_page_token": 0},
            {"pages": [], "next_page_token": False},
            {"pages": [], "next_page_token": []},
            {"pages": [], "next_page_token": {}},
            {"pages": [], "next_page_token": 123},
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_malformed_responses(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().list_pages()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_list_pages_repeated_next_page_token_raises(self, mock_api):
        mock_api.side_effect = [
            {"pages": [SAMPLE_PAGE], "next_page_token": "tok-loop"},
            {"pages": [SAMPLE_PAGE], "next_page_token": "tok-loop"},
        ]
        with pytest.raises(DatabricksKnowledgeError, match="repeated next_page_token"):
            DatabricksKnowledgeHook().list_pages()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_find_page_by_display_name_not_found(self, mock_api):
        mock_api.return_value = {
            "pages": [
                {"name": "pages/p1", "domain": f"domains/{DOMAIN_ID}", "display_name": "Other"},
                {"name": "pages/p2", "domain": f"domains/{DOMAIN_ID}", "display_name": None},
                {"name": "pages/p3", "domain": "domains/child", "display_name": "Net Revenue"},
            ]
        }
        assert DatabricksKnowledgeHook().find_page_by_display_name(DOMAIN_ID, "Net Revenue") is None

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_find_page_by_display_name_single_match_trimmed_exact_domain(self, mock_api):
        matched = {**SAMPLE_PAGE, "display_name": "  Net Revenue  "}
        subdomain_same_title = {
            "name": "pages/child-1",
            "domain": "domains/child",
            "display_name": "Net Revenue",
        }
        mock_api.return_value = {"pages": [subdomain_same_title, matched]}
        hook = DatabricksKnowledgeHook()

        result = hook.find_page_by_display_name(DOMAIN_ID, " Net Revenue ", state=PAGE_STATE_PUBLISHED)

        assert result == matched
        mock_api.assert_called_once_with(
            hook,
            ("GET", "2.0/knowledge/pages"),
            json={
                "page_size": 100,
                "filter": f'domain = "domains/{DOMAIN_ID}" AND state = "PUBLISHED"',
            },
        )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_find_page_by_display_name_ambiguous_raises(self, mock_api):
        p1 = {
            "name": "pages/p1",
            "domain": f"domains/{DOMAIN_ID}",
            "display_name": "Net Revenue",
            "state": "PUBLISHED",
        }
        p2 = {"name": None, "domain": f"domains/{DOMAIN_ID}", "display_name": "Net Revenue", "state": None}
        mock_api.return_value = {"pages": [p1, p2]}

        with pytest.raises(
            DatabricksKnowledgeError,
            match=r"Multiple knowledge pages.*pages/p1 \(PUBLISHED\), <unknown> \(UNKNOWN\)",
        ):
            DatabricksKnowledgeHook().find_page_by_display_name(DOMAIN_ID, "Net Revenue")

    @pytest.mark.parametrize("raw_id", ["page+1", "pages/page+1"])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_page_valid(self, mock_api, raw_id):
        page = {**SAMPLE_PAGE, "name": "pages/page+1"}
        mock_api.return_value = page
        hook = DatabricksKnowledgeHook()

        assert hook.get_page(raw_id) == page
        mock_api.assert_called_once_with(hook, ("GET", "2.0/knowledge/pages/page%2B1"))

    @pytest.mark.parametrize("response", [None, [], {}, {"name": "pages/.."}])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_page_malformed_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().get_page(PAGE_ID)

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_minimal_auto_request_id(self, mock_api):
        mock_api.return_value = SAMPLE_PAGE
        hook = DatabricksKnowledgeHook()

        result = hook.create_page(domain=DOMAIN_ID, display_name="  Net Revenue  ")

        assert result == SAMPLE_PAGE
        mock_api.assert_called_once()
        method, endpoint = mock_api.call_args.args[1]
        assert method == "POST"
        path, query = endpoint.split("?", 1)
        assert path == "2.0/knowledge/pages"
        qs = parse_qs(query)
        req_id = qs["request_id"][0]
        parsed = uuid.UUID(req_id)
        assert parsed.version == 4
        assert req_id == str(parsed)
        assert mock_api.call_args.kwargs == {
            "json": {"domain": f"domains/{DOMAIN_ID}", "display_name": "Net Revenue"}
        }

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_full_payload_and_uppercase_request_id(self, mock_api):
        mock_api.return_value = {**SAMPLE_PAGE, "state": PAGE_STATE_PUBLISHED}
        raw_req_id = "  550E8400-E29B-41D4-A716-446655440000  "
        hook = DatabricksKnowledgeHook()

        result = hook.create_page(
            domain=f"domains/{DOMAIN_ID}",
            display_name="Net Revenue",
            body="# Definition\nRevenue minus returns.",
            description="Metric definition",
            synonyms=[" NRR ", "Net Rev"],
            state=PAGE_STATE_PUBLISHED,
            owner_ids=[" 123456 "],
            request_id=raw_req_id,
        )

        assert result["state"] == PAGE_STATE_PUBLISHED
        mock_api.assert_called_once_with(
            hook,
            ("POST", "2.0/knowledge/pages?request_id=550e8400-e29b-41d4-a716-446655440000"),
            json={
                "domain": f"domains/{DOMAIN_ID}",
                "display_name": "Net Revenue",
                "body": "# Definition\nRevenue minus returns.",
                "description": "Metric definition",
                "synonyms": ["NRR", "Net Rev"],
                "state": "PUBLISHED",
                "owner_ids": ["123456"],
            },
        )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_preserves_empty_string_and_empty_synonyms(self, mock_api):
        mock_api.return_value = SAMPLE_PAGE
        req_id = "550e8400-e29b-41d4-a716-446655440000"
        hook = DatabricksKnowledgeHook()

        hook.create_page(
            domain=DOMAIN_ID,
            display_name="Net Revenue",
            body="",
            description="",
            synonyms=[],
            request_id=req_id,
        )

        mock_api.assert_called_once_with(
            hook,
            ("POST", f"2.0/knowledge/pages?request_id={req_id}"),
            json={
                "domain": f"domains/{DOMAIN_ID}",
                "display_name": "Net Revenue",
                "body": "",
                "description": "",
                "synonyms": [],
            },
        )

    @pytest.mark.parametrize(
        "bad_request_id",
        [
            123,
            uuid.UUID("550e8400-e29b-41d4-a716-446655440000"),
            "",
            "   ",
            "not-a-uuid",
            "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "cfbff0d1-9375-5685-968c-48ce8b15ae17",
            "00000000-0000-0000-0000-000000000000",
            "550e8400-e29b-41d4-0716-446655440000",
            "{550e8400-e29b-41d4-a716-446655440000}",
            "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
            "550e8400e29b41d4a716446655440000",
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_invalid_request_id(self, mock_api, bad_request_id):
        with pytest.raises(ValueError, match="request_id"):
            DatabricksKnowledgeHook().create_page(
                domain=DOMAIN_ID, display_name="Net Revenue", request_id=bad_request_id
            )
        mock_api.assert_not_called()

    @pytest.mark.parametrize("field_name", ["body", "description"])
    @pytest.mark.parametrize("bad_value", [123, ["text"], {"a": 1}, True])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_rejects_non_string_text_fields(self, mock_api, field_name, bad_value):
        with pytest.raises(TypeError, match=f"{field_name} must be a string"):
            DatabricksKnowledgeHook().create_page(
                domain=DOMAIN_ID, display_name="Net Revenue", **{field_name: bad_value}
            )
        mock_api.assert_not_called()

    @pytest.mark.parametrize("response", [None, [], {}, {"name": "invalid"}])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_page_malformed_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().create_page(domain=DOMAIN_ID, display_name="Net Revenue")

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_update_page_all_fields_unencoded_commas_in_update_mask(self, mock_api):
        mock_api.return_value = {**SAMPLE_PAGE, "state": PAGE_STATE_PUBLISHED}
        hook = DatabricksKnowledgeHook()

        result = hook.update_page(
            f"pages/{PAGE_ID}",
            domain=DOMAIN_ID,
            display_name="  Net Revenue v2 ",
            body="# Updated",
            description="New desc",
            synonyms=["NRR"],
            state=PAGE_STATE_PUBLISHED,
            owner_ids=["999"],
        )

        assert result["state"] == PAGE_STATE_PUBLISHED
        mock_api.assert_called_once_with(
            hook,
            (
                "PATCH",
                f"2.0/knowledge/pages/{PAGE_ID}"
                "?update_mask=domain,display_name,body,description,synonyms,state,owner_ids",
            ),
            json={
                "name": f"pages/{PAGE_ID}",
                "domain": f"domains/{DOMAIN_ID}",
                "display_name": "Net Revenue v2",
                "body": "# Updated",
                "description": "New desc",
                "synonyms": ["NRR"],
                "state": "PUBLISHED",
                "owner_ids": ["999"],
            },
        )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_update_page_clears_fields_and_unpublishes(self, mock_api):
        mock_api.return_value = SAMPLE_PAGE
        hook = DatabricksKnowledgeHook()

        hook.update_page(PAGE_ID, body="", description="", synonyms=[], state=PAGE_STATE_DRAFT)

        mock_api.assert_called_once_with(
            hook,
            ("PATCH", f"2.0/knowledge/pages/{PAGE_ID}?update_mask=body,description,synonyms,state"),
            json={
                "name": f"pages/{PAGE_ID}",
                "body": "",
                "description": "",
                "synonyms": [],
                "state": "DRAFT",
            },
        )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_update_page_requires_at_least_one_field(self, mock_api):
        with pytest.raises(ValueError, match="At least one field must be provided"):
            DatabricksKnowledgeHook().update_page(PAGE_ID)
        mock_api.assert_not_called()

    @pytest.mark.parametrize("field_name", ["body", "description"])
    @pytest.mark.parametrize("bad_value", [123, ["text"], False])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_update_page_rejects_non_string_text_fields(self, mock_api, field_name, bad_value):
        with pytest.raises(TypeError, match=f"{field_name} must be a string"):
            DatabricksKnowledgeHook().update_page(PAGE_ID, **{field_name: bad_value})
        mock_api.assert_not_called()

    @pytest.mark.parametrize("response", [None, [], {}, {"name": "domains/x"}])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_update_page_malformed_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().update_page(PAGE_ID, body="updated")

    @pytest.mark.parametrize("raw_id", ["page+1", "pages/page+1"])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_delete_page(self, mock_api, raw_id):
        mock_api.return_value = {}
        hook = DatabricksKnowledgeHook()

        assert hook.delete_page(raw_id) is None
        mock_api.assert_called_once_with(hook, ("DELETE", "2.0/knowledge/pages/page%2B1"))

    @pytest.mark.parametrize(
        ("category", "asset_type"),
        [
            (ASSET_LINK_CATEGORY_SOURCE, ASSET_TYPE_UC_TABLE),
            (ASSET_LINK_CATEGORY_RELATED_ASSETS, "ASSET_TYPE_FUTURE_CUSTOM"),
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_asset_link_valid(self, mock_api, category, asset_type):
        mock_api.return_value = SAMPLE_LINK
        hook = DatabricksKnowledgeHook()

        result = hook.create_asset_link(
            page_id=f"pages/{PAGE_ID}",
            category=category,
            asset_type=f" {asset_type} ",
            asset_scope_id=f" {METASTORE_ID} ",
            asset_id=" main.sales.orders ",
        )

        assert result == SAMPLE_LINK
        mock_api.assert_called_once_with(
            hook,
            ("POST", f"2.0/knowledge/pages/{PAGE_ID}/asset-link-categories/{category}/asset-links"),
            json={
                "asset_type": asset_type,
                "asset_scope_id": METASTORE_ID,
                "asset_id": "main.sales.orders",
            },
        )

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            (
                {"asset_type": "ASSET_TYPE_UNSPECIFIED", "asset_scope_id": METASTORE_ID, "asset_id": "a.b.c"},
                "ASSET_TYPE_UNSPECIFIED",
            ),
            ({"asset_type": "", "asset_scope_id": METASTORE_ID, "asset_id": "a.b.c"}, "asset_type"),
            ({"asset_type": None, "asset_scope_id": METASTORE_ID, "asset_id": "a.b.c"}, "asset_type"),
            (
                {"asset_type": "ASSET_TYPE_UC_TABLE\n", "asset_scope_id": METASTORE_ID, "asset_id": "a.b.c"},
                "control characters",
            ),
            (
                {"asset_type": ASSET_TYPE_UC_TABLE, "asset_scope_id": "   ", "asset_id": "a.b.c"},
                "asset_scope_id",
            ),
            (
                {"asset_type": ASSET_TYPE_UC_TABLE, "asset_scope_id": 123, "asset_id": "a.b.c"},
                "asset_scope_id",
            ),
            (
                {"asset_type": ASSET_TYPE_UC_TABLE, "asset_scope_id": "ms\x00id", "asset_id": "a.b.c"},
                "control characters",
            ),
            ({"asset_type": ASSET_TYPE_UC_TABLE, "asset_scope_id": METASTORE_ID, "asset_id": ""}, "asset_id"),
            (
                {"asset_type": ASSET_TYPE_UC_TABLE, "asset_scope_id": METASTORE_ID, "asset_id": "a.b.c\x85"},
                "control characters",
            ),
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_asset_link_invalid_fields(self, mock_api, kwargs, match):
        with pytest.raises(ValueError, match=match):
            DatabricksKnowledgeHook().create_asset_link(
                page_id=PAGE_ID, category=ASSET_LINK_CATEGORY_RELATED_ASSETS, **kwargs
            )
        mock_api.assert_not_called()

    @pytest.mark.parametrize("response", [None, [], "bad"])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_create_asset_link_malformed_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().create_asset_link(
                page_id=PAGE_ID,
                category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
                asset_type=ASSET_TYPE_UC_TABLE,
                asset_scope_id=METASTORE_ID,
                asset_id="main.sales.orders",
            )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_link_table_auto_metastore_lookup_cached(self, mock_api):
        mock_api.side_effect = [
            {"metastore_id": METASTORE_ID},
            SAMPLE_LINK,
            {**SAMPLE_LINK, "asset_id": "main.sales.customers"},
        ]
        hook = DatabricksKnowledgeHook()

        first = hook.link_table(page_id=f"pages/{PAGE_ID}", table_name="  main.sales.orders  ")
        second = hook.link_table(
            page_id=PAGE_ID,
            table_name="main.sales.customers",
            category=ASSET_LINK_CATEGORY_SOURCE,
        )

        assert first == SAMPLE_LINK
        assert second["asset_id"] == "main.sales.customers"
        assert mock_api.call_args_list == [
            mock.call(hook, ("GET", "2.1/unity-catalog/metastore_summary")),
            mock.call(
                hook,
                ("POST", f"2.0/knowledge/pages/{PAGE_ID}/asset-link-categories/RELATED_ASSETS/asset-links"),
                json={
                    "asset_type": ASSET_TYPE_UC_TABLE,
                    "asset_scope_id": METASTORE_ID,
                    "asset_id": "main.sales.orders",
                },
            ),
            mock.call(
                hook,
                ("POST", f"2.0/knowledge/pages/{PAGE_ID}/asset-link-categories/SOURCE/asset-links"),
                json={
                    "asset_type": ASSET_TYPE_UC_TABLE,
                    "asset_scope_id": METASTORE_ID,
                    "asset_id": "main.sales.customers",
                },
            ),
        ]

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_link_table_explicit_metastore_skips_lookup(self, mock_api):
        mock_api.return_value = SAMPLE_LINK
        hook = DatabricksKnowledgeHook()

        result = hook.link_table(
            page_id=PAGE_ID,
            table_name="`my.cat`.`my.sch`.`orders`",
            metastore_id=f" {METASTORE_ID} ",
        )

        assert result == SAMPLE_LINK
        mock_api.assert_called_once_with(
            hook,
            ("POST", f"2.0/knowledge/pages/{PAGE_ID}/asset-link-categories/RELATED_ASSETS/asset-links"),
            json={
                "asset_type": ASSET_TYPE_UC_TABLE,
                "asset_scope_id": METASTORE_ID,
                "asset_id": "`my.cat`.`my.sch`.`orders`",
            },
        )

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"page_id": "../bad", "table_name": "a.b.c"}, "page_id"),
            ({"page_id": PAGE_ID, "table_name": "a.b.c", "category": "INVALID"}, "asset_link_category"),
            ({"page_id": PAGE_ID, "table_name": "bad_table"}, "table_name"),
            ({"page_id": PAGE_ID, "table_name": "a.b.c", "metastore_id": "   "}, "metastore_id"),
            ({"page_id": PAGE_ID, "table_name": "a.b.c", "metastore_id": "ms\n"}, "control characters"),
        ],
    )
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_link_table_validates_before_any_http_call(self, mock_api, kwargs, match):
        with pytest.raises(ValueError, match=match):
            DatabricksKnowledgeHook().link_table(**kwargs)
        mock_api.assert_not_called()

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_asset_link_valid(self, mock_api):
        mock_api.return_value = SAMPLE_LINK
        hook = DatabricksKnowledgeHook()

        result = hook.get_asset_link(
            page_id="pages/page+1", category=ASSET_LINK_CATEGORY_SOURCE, link_id="link+1"
        )

        assert result == SAMPLE_LINK
        mock_api.assert_called_once_with(
            hook, ("GET", "2.0/knowledge/pages/page%2B1/asset-link-categories/SOURCE/asset-links/link%2B1")
        )

    @pytest.mark.parametrize("response", [None, [], "bad"])
    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_get_asset_link_malformed_response(self, mock_api, response):
        mock_api.return_value = response
        with pytest.raises(DatabricksKnowledgeError):
            DatabricksKnowledgeHook().get_asset_link(
                page_id=PAGE_ID, category=ASSET_LINK_CATEGORY_RELATED_ASSETS, link_id=LINK_ID
            )

    @mock.patch.object(DatabricksKnowledgeHook, "_do_api_call", autospec=True)
    def test_delete_asset_link(self, mock_api):
        mock_api.return_value = {}
        hook = DatabricksKnowledgeHook()

        assert (
            hook.delete_asset_link(
                page_id="pages/page+1", category=ASSET_LINK_CATEGORY_RELATED_ASSETS, link_id="link+1"
            )
            is None
        )
        mock_api.assert_called_once_with(
            hook,
            (
                "DELETE",
                "2.0/knowledge/pages/page%2B1/asset-link-categories/RELATED_ASSETS/asset-links/link%2B1",
            ),
        )
