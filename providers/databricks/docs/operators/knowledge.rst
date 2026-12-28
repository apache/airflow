 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/operator:DatabricksCreateOrUpdatePageOperator:

.. spelling:word-list::

    Genie
    Markdown
    Ontology
    UUIDv4
    curator
    curators
    idempotent
    subdomain
    subdomains
    unpublish
    unpublished
    unpublishing

Manage Unity Ontology knowledge pages
=====================================

Use :class:`~airflow.providers.databricks.operators.knowledge.DatabricksCreateOrUpdatePageOperator`
to create or update Databricks Unity Ontology knowledge pages and link Unity Catalog tables as part
of your data pipelines. Keeping business definitions synchronized with Dags ensures AI agents and
Databricks Genie read live definitions rather than stale manual entries.

The operator calls the `Databricks Knowledge REST API
<https://docs.databricks.com/api/workspace/knowledge>`_ through the
:ref:`Databricks connection <howto/connection:databricks>` (``databricks_default`` by default).

Create or update a page
-----------------------

Provide a Unity Ontology ``domain`` (either a bare domain ID or ``domains/<domain_id>``) and a
human-readable ``display_name`` (1 to 200 characters; leading and trailing whitespace is stripped),
or specify an existing ``page_id`` to update a page directly.

Optional content fields include Markdown ``body``, ``description``, ``synonyms`` (up to 50 entries,
each 1 to 200 characters), and ``owner_ids`` (a sequence containing a single decimal principal ID
string, such as ``["123456789"]``; leave ``None`` on creation to default to the calling principal
or to leave the owner unchanged on update). Passing ``body=""``, ``description=""``, or
``synonyms=[]`` explicitly clears those fields on update.

The ``domain``, ``page_id``, ``display_name``, ``body``, ``description``, ``synonyms``,
``owner_ids``, ``tables``, ``metastore_id``, and ``databricks_conn_id`` parameters are templated.
The operator intentionally does not set ``template_ext``, so literal Markdown strings in ``body``
that end with ``.md`` are not treated as template file paths.

To run the example Dag, set ``KNOWLEDGE_DOMAIN_ID`` to your Unity Ontology domain ID and
``KNOWLEDGE_TABLE_NAME`` to a three-level Unity Catalog table name.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_knowledge.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_databricks_create_or_update_page]
    :end-before: [END howto_operator_databricks_create_or_update_page]

The task returns a JSON-serializable summary dictionary through XCom with ``page_id``, ``name``,
``domain``, ``display_name``, ``state``, ``created``, and ``asset_links`` keys. The Markdown
``body`` is omitted from XCom to keep task outputs compact.

Matching existing pages
-----------------------

The operator supports two ways to target a page:

* **Explicit page ID** (``page_id``): Accepts a bare page ID or ``pages/<page_id>``. The operator
  updates that page directly with ``PATCH`` without listing pages, which enables in-place
  ``display_name`` renames and avoids requiring domain-listing permissions. If ``domain`` is also
  provided alongside ``page_id``, the operator includes ``domain`` in ``update_mask`` and moves the
  page to that domain. When ``page_id`` is passed only to link ``tables`` (all content fields
  ``None`` and ``publish=False``), the operator calls ``GET`` to verify the page exists rather than
  issuing an empty ``PATCH``. If the page does not exist, Databricks returns HTTP 404
  (:class:`~airflow.providers.databricks.exceptions.DatabricksApiError`) and no new page is created.
* **Exact domain and display name match** (``domain`` and ``display_name``): When ``page_id`` is
  omitted, both ``domain`` and ``display_name`` are required. The operator paginates
  ``GET /api/2.0/knowledge/pages`` filtered by ``domain`` and matches locally on the exact
  ``domain`` (excluding subdomains returned by Databricks's domain filter) and trimmed
  ``display_name``.

If more than one page in the exact domain matches ``display_name`` (for example, duplicate drafts
or a draft alongside a published page), the operator raises
:class:`~airflow.providers.databricks.exceptions.DatabricksKnowledgeError` listing the conflicting
page names and states rather than guessing. Pass ``page_id`` explicitly to select the target page.

When creating a new page, the hook sends a UUIDv4 ``request_id`` query parameter so transient
transport retries are idempotent and do not create duplicate drafts. If a concurrent run publishes
a page with the same ``(domain, display_name)`` between lookup and creation (HTTP 409
``ALREADY_EXISTS``), the operator re-queries the domain and updates the existing page. When a
matched page requires no content or state changes, the operator skips the no-op ``PATCH``.

Linking Unity Catalog tables
----------------------------

Pass three-level Unity Catalog table names (``catalog.schema.table``, including backtick-quoted
identifiers) in ``tables``. Duplicate table names are deduplicated while preserving order.
``asset_link_category`` defaults to ``"RELATED_ASSETS"`` and also supports ``"SOURCE"``.

When ``tables`` is non-empty and ``metastore_id`` is omitted, the hook automatically fetches the
workspace's Unity Catalog metastore UUID via
`Get metastore summary <https://docs.databricks.com/api/workspace/unitycatalog/metastores/summary>`_
(``GET /api/2.1/unity-catalog/metastore_summary``) and caches it on the hook instance. Pass
``metastore_id`` explicitly to avoid the extra request or to link tables in another metastore.

Asset links in the Databricks Knowledge API are additive and idempotent: there is no endpoint to
list existing links on a page, and creating a link for an existing
``(asset_type, asset_scope_id, asset_id)`` target in a category natively returns the existing link.
Tables linked previously that are not listed in ``tables`` are not removed.

Publishing, permissions, and retries
------------------------------------

``publish`` defaults to ``False``:

* On creation, omitting ``publish=True`` creates the page in ``DRAFT`` state for curator review.
* On update with ``publish=False``, ``state`` is omitted from ``update_mask`` so already-published
  pages stay ``PUBLISHED`` and are never silently unpublished.
* Setting ``publish=True`` creates or transitions the page to ``PUBLISHED`` (omitting a redundant
  ``state`` update if a matched page is already ``PUBLISHED``).

The connection principal needs Databricks Unity Ontology permissions matching the requested
operations:

* **Consumer**: Can create and edit own ``DRAFT`` pages, but cannot publish or edit published
  pages.
* **Page Manager** (``MANAGE PAGES``): Can edit, publish, unpublish, delete, and change owners on
  pages.
* **Domain Admin / Curator** (``MANAGE DOMAIN``): Required to list pages in a domain when matching
  by ``(domain, display_name)``. Callers without ``MANAGE DOMAIN`` can pass ``page_id`` directly to
  skip listing. Listing across all domains without a domain filter requires ``MANAGE DISCOVER`` or
  Account Admin.

When authenticating with Databricks OAuth, ensure the token has the ``knowledge`` and
``unity-catalog`` scopes (both are included in ``all-apis``).

Configure transient HTTP retries with ``databricks_retry_limit`` (default ``3``),
``databricks_retry_delay`` (default ``1``), and ``databricks_retry_args`` (merged with the default
stop and backoff policy). Non-retryable HTTP 4xx errors raise
:class:`~airflow.providers.databricks.exceptions.DatabricksApiError`, while exhausted transient
retries follow :class:`~airflow.providers.databricks.hooks.databricks_base.BaseDatabricksHook`
retry error handling.

Using ``DatabricksKnowledgeHook`` directly
------------------------------------------

For lower-level workflows outside the operator, use
:class:`~airflow.providers.databricks.hooks.knowledge.DatabricksKnowledgeHook`:

* **Page lifecycle**: ``list_pages`` (supports ``domain``, ``state``, ``page_size``, and
  ``include_subdomains``), ``find_page_by_display_name``, ``get_page``, ``create_page``,
  ``update_page`` (including unpublishing a page back to draft by passing ``state="DRAFT"``), and
  ``delete_page``.
* **Asset links and ID helpers**: ``get_metastore_id``, ``link_table``, ``create_asset_link``,
  ``get_asset_link``, ``delete_asset_link``, ``extract_page_id``, and ``extract_link_id`` (for
  extracting bare IDs from resource ``name`` values returned by Databricks).
* **Non-table asset types**: ``create_asset_link`` supports all ``ASSET_TYPE_*`` constants exported
  by ``airflow.providers.databricks.hooks.knowledge`` (``ASSET_TYPE_UC_TABLE``,
  ``ASSET_TYPE_WORKSPACE_DASHBOARD``, ``ASSET_TYPE_WORKSPACE_GENIE_AGENT``,
  ``ASSET_TYPE_WORKSPACE_NOTEBOOK``, ``ASSET_TYPE_WORKSPACE_APP``,
  ``ASSET_TYPE_WORKSPACE_DBSQL_QUERY``, ``ASSET_TYPE_ACCOUNT_PAGE``,
  ``ASSET_TYPE_ACCOUNT_USER``, and ``ASSET_TYPE_EXTERNAL_URL``) as well as future ``ASSET_TYPE_*``
  values accepted by Databricks.
