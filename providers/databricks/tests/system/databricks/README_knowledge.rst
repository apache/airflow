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

Unity Ontology Knowledge system test
====================================

The example Dag creates or updates a ``DRAFT`` Databricks Unity Ontology knowledge page in a target
domain and links a Unity Catalog table under the ``RELATED_ASSETS`` category. It does not create or
delete the domain or the Unity Catalog table, and it leaves the created page and asset link in
place for verification until you clean them up.

Before running it:

* Ensure Unity Catalog and Unity Ontology are enabled in the target Databricks workspace.
* Create or select an isolated Unity Ontology test domain and note its domain ID.
* Ensure a test Unity Catalog table exists in the workspace (three-level ``catalog.schema.table``
  name).
* Set ``KNOWLEDGE_DOMAIN_ID`` to the test domain ID and ``KNOWLEDGE_TABLE_NAME`` to the
  three-level Unity Catalog table name.
* Configure ``databricks_default`` for that workspace. Grant the connection principal
  ``MANAGE DOMAIN`` on the test domain (Domain Admin / Curator; required for ``ListPages`` when
  matching by ``(domain, display_name)`` and covers creating, updating, and deleting test pages, or
  pair ``MANAGE DOMAIN`` with ``MANAGE PAGES``). If using OAuth, include the ``knowledge`` and
  ``unity-catalog`` scopes (or ``all-apis``).

Breeze Docker Compose does not forward arbitrary host environment variables into the container.
Before running the example Dag, create a temporary ``chmod 600`` file at
``files/airflow-breeze-config/environment_variables.env`` (which Breeze automatically sources into
the container, and delete it immediately after the run):

.. code-block:: bash

    mkdir -p files/airflow-breeze-config
    umask 077
    cat <<'EOF' > files/airflow-breeze-config/environment_variables.env
    AIRFLOW_CONN_DATABRICKS_DEFAULT="databricks://:<PAT>@<host>"
    KNOWLEDGE_DOMAIN_ID="<test-domain-id>"
    KNOWLEDGE_TABLE_NAME="<catalog>.<schema>.<table>"
    EOF
    chmod 600 files/airflow-breeze-config/environment_variables.env

For OAuth authentication, set ``AIRFLOW_CONN_DATABRICKS_DEFAULT`` to the corresponding OAuth
connection URI instead of a PAT URI.

Run the example Dag through ``breeze testing system-tests`` with ``--no-db-cleanup`` so
``tests_common`` database cleanup does not reset ``AIRFLOW_CONN_DATABRICKS_DEFAULT`` to
``localhost``:

.. code-block:: bash

    breeze testing system-tests --no-db-cleanup -- \
        providers/databricks/tests/system/databricks/example_databricks_knowledge.py

Delete ``files/airflow-breeze-config/environment_variables.env`` immediately after the run.

After the run succeeds, independently verify the returned ``page_id`` and ``asset_links`` via the
Databricks Knowledge REST API (``GET /api/2.0/knowledge/pages/{page_id}`` and
``GET /api/2.0/knowledge/pages/{page_id}/asset-link-categories/RELATED_ASSETS/asset-links/{link_id}``)
and in the Databricks Unity Ontology UI to confirm the page exists in ``DRAFT`` state with the
expected content, synonyms, and linked Unity Catalog table. Note that Databricks returns
``synonyms`` in sorted order, and Knowledge ``GET`` endpoints (``get_page`` and ``get_asset_link``)
are eventually consistent for a few seconds after updates or deletes — retry briefly if an
immediate ``GET`` returns a stale snapshot or HTTP 200 after a delete.

After testing, remove every test asset link and knowledge page created during the run using
``DatabricksKnowledgeHook`` (where ``result`` is the XCom dictionary returned by the task) so no
test pages remain in the workspace:

.. code-block:: python

    from airflow.providers.databricks.hooks.knowledge import (
        ASSET_LINK_CATEGORY_RELATED_ASSETS,
        DatabricksKnowledgeHook,
        extract_link_id,
    )

    hook = DatabricksKnowledgeHook(databricks_conn_id="databricks_default")
    for link in result["asset_links"]:
        hook.delete_asset_link(
            page_id=result["page_id"],
            category=ASSET_LINK_CATEGORY_RELATED_ASSETS,
            link_id=extract_link_id(link),
        )
    hook.delete_page(result["page_id"])

Confirm ``hook.get_page(result["page_id"])`` returns HTTP 404 (retrying briefly if an immediate
``GET`` still returns HTTP 200 due to eventual consistency). Keep pre-existing domains, Unity
Catalog tables, pages, and workspace configuration intact.
