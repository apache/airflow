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

Access Control with FAB auth manager
====================================

FAB auth manager access control is handled by Flask AppBuilder (FAB).
Please read its related `security document <http://flask-appbuilder.readthedocs.io/en/latest/security.html>`_
regarding its security model.

.. spelling:word-list::
    clearTaskInstances
    dagRuns
    dagSources
    eventLogs
    importErrors
    taskInstances
    xcomEntries

Default Roles
'''''''''''''
FAB auth manager ships with a set of roles by default: Admin, User, Op, Viewer, and Public.
By default, only ``Admin`` users can configure/alter permissions for roles. However,
it is recommended that these default roles remain unaltered, and instead ``Admin`` users
create new roles with the desired permissions if changes are necessary.

Public
^^^^^^
``Public`` users (anonymous) don't have any permissions.

Viewer
^^^^^^
``Viewer`` users have limited read permissions:

.. exampleinclude:: /../../fab/src/airflow/providers/fab/auth_manager/security_manager/override.py
    :language: python
    :start-after: [START security_viewer_perms]
    :end-before: [END security_viewer_perms]

User
^^^^
``User`` users have ``Viewer`` permissions plus additional permissions:

.. exampleinclude:: /../../fab/src/airflow/providers/fab/auth_manager/security_manager/override.py
    :language: python
    :start-after: [START security_user_perms]
    :end-before: [END security_user_perms]

Op
^^
``Op`` users have ``User`` permissions plus additional permissions:

.. exampleinclude:: /../../fab/src/airflow/providers/fab/auth_manager/security_manager/override.py
    :language: python
    :start-after: [START security_op_perms]
    :end-before: [END security_op_perms]

Admin
^^^^^
``Admin`` users have all possible permissions, including granting or revoking permissions from
other users. ``Admin`` users have ``Op`` permission plus additional permissions:

.. exampleinclude:: /../../fab/src/airflow/providers/fab/auth_manager/security_manager/override.py
    :language: python
    :start-after: [START security_admin_perms]
    :end-before: [END security_admin_perms]

Custom Roles
'''''''''''''

Declarative custom roles
^^^^^^^^^^^^^^^^^^^^^^^^

Use ``[fab] custom_roles`` to create custom roles and their permissions when the API server starts:

.. code-block:: ini

    [fab]
    custom_roles = {"PythonTester": [{"action": "can_read", "resource": "DAGs"}], "Analyst": []}

The equivalent environment variable is:

.. code-block:: bash

    export AIRFLOW__FAB__CUSTOM_ROLES='{"PythonTester": [{"action": "can_read", "resource": "DAGs"}], "Analyst": []}'

The default is ``{}``, which creates no roles. Each role maps to a list of permission objects
containing exactly ``action`` and ``resource``. Use actual FAB names such as ``can_edit`` and
``DAGs``, not Python constant names such as ``ACTION_CAN_EDIT`` or a ``permission`` key.
Names must be non-empty strings: role names support up to 64 characters, actions up to 100,
and resources up to 250. Repeated permission pairs are applied once.

Action and resource names must already be registered in the FAB database when this
configuration is applied. They are validated independently: a new permission pairing an
existing action with an existing resource is allowed. This configuration does not create
actions or resources. Unknown names raise a configuration error before any configured
role is created.

Default-role permissions are synchronized before this validation. Permissions supplied by
plugins or individual Dags must have their action and resource names registered beforehand;
names registered later during startup are not available to this initialization step.

All entries are validated before any configured role is created, including entries for existing
and built-in roles. Invalid JSON or an invalid structure raises a configuration error.
After validation, built-in roles (``Admin``, ``Viewer``, ``User``, ``Op``, and ``Public``)
are skipped with a warning.

Only missing roles are created. Like ``airflow roles import``, an existing role name is skipped.
Changing the configuration does not update existing permissions, so UI and CLI edits are preserved.
Removing a role from the configuration does not delete it from the database. Deleting a configured
role from the database allows it to be created again at the next initialization.

Each new role and its declared permissions are committed together. If creation fails, that role's
transaction is rolled back; roles successfully created earlier are retained. If another process
creates the same role first, its role is left unchanged by this configuration.

An empty list, such as ``"Analyst": []``, declares no permissions. Normal FAB initialization still
adds ``can_read`` on ``Website`` to custom roles. The existing default-role and permission
maintenance behavior is unchanged.

Startup initialization follows ``[fab] update_fab_perms``. When it is disabled, configuration is
not applied on startup. Running ``airflow sync-perm`` explicitly applies it regardless of that flag.
This configuration does not create users or assign roles to them.

Registered names do not guarantee that every action-resource combination grants access to
an existing feature. For access to individual Dags, prefer the Dag's ``DAG(access_control=...)``
configuration rather than managing those permissions here.

Dag Level Role
^^^^^^^^^^^^^^
``Admin`` can create a set of roles which are only allowed to view a certain set of Dags. This is called Dag level access. Each Dag defined in the Dag model table
is treated as a ``View`` which has two permissions associated with it (``can_read`` and ``can_edit``. ``can_dag_read`` and ``can_dag_edit`` are deprecated since 2.0.0).
There is a special view called ``Dags`` (it was called ``all_dags`` in versions 1.10.*) which
allows the role to access all the Dags. The default ``Admin``, ``Viewer``, ``User``, ``Op`` roles can all access ``Dags`` view.

.. image:: /img/add-role.png
.. image:: /img/new-role.png

The image shows the creation of a role which can only write to
``example_python_operator``. You can also create roles via the CLI
using the ``airflow roles create`` command, e.g.:

.. code-block:: bash

  airflow roles create Role1 Role2

And we could assign the given role to a new user using the ``airflow
users add-role`` CLI command.


Permissions
'''''''''''


.. warning::

  FAB auth manager allows you to define custom Roles with fine-grained RBAC permissions for users. However, not all
  combinations of permissions are fully consistent, and there is no mechanism to make sure that the set of
  permissions assigned is fully consistent. There are a number of cases where permissions for
  particular resources are overlapping. A good example is menu access permissions - a lack of menu access
  does not automatically disable access to the functionality the menu is pointing at. Another example is access
  to the Role view, which allows access to User information even if the user does not have "user view" access.
  It is simply inconsistent to add access to Roles when you have no access to users.

  When you decide to use a custom set of resource-based permissions, the Deployment Manager should carefully
  review if the final set of permissions granted to roles is what they expect.


Resource-Based permissions
^^^^^^^^^^^^^^^^^^^^^^^^^^

Permissions are based on individual resources and a small subset of actions on those
resources. Resources match standard Airflow concepts, such as ``Dag``, ``DagRun``, ``Task``, and
``Connection``. Actions include ``can_create``, ``can_read``, ``can_edit``, and ``can_delete``.

Permissions (each consistent of a resource + action pair) are then added to roles.

**To access an endpoint, the user needs all permissions assigned to that endpoint**

There are five default roles: Public, Viewer, User, Op, and Admin. Each one has the permissions of the preceding role, as well as additional permissions.

Dag-level permissions
^^^^^^^^^^^^^^^^^^^^^

For Dag-level permissions exclusively, access can be controlled at the level of all Dags or individual Dag objects.
This includes ``DAGs.can_read``, ``DAGs.can_edit`` and ``DAGs.can_delete``.
When these permissions are listed, access is granted to users who either have the listed permission or the same permission for the specific Dag being acted upon.
For individual Dags, the resource name is ``Dag:`` + the Dag ID.

For example, if a user is trying to view Dag information for the ``example_dag_id``, and the endpoint requires ``DAGs.can_read`` access, access will be granted if the user has either ``DAGs.can_read`` or ``DAG:example_dag_id.can_read`` access.

Stable API Permissions
----------------------

.. BEGIN GENERATED PERMISSIONS TABLE

.. THE TABLE BELOW IS AUTO-GENERATED. DO NOT EDIT IT MANUALLY.
   Regenerate with:  uv run scripts/ci/prek/fab_permissions_doc.py
   Trigger:          prek run generate-fab-permissions-doc --all-files

.. list-table:: Stable REST API permissions (FAB auth manager)
   :header-rows: 1
   :widths: 45 8 32 15

   * - Endpoint
     - Method
     - Permissions
     - Minimum role
   * - ``/api/v2/assets``
     - GET
     - Asset Aliases.can_read
     - Viewer
   * - ``/api/v2/assets``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/aliases``
     - GET
     - Asset Aliases.can_read
     - Viewer
   * - ``/api/v2/assets/aliases/{asset_alias_id}``
     - GET
     - Asset Aliases.can_read
     - Viewer
   * - ``/api/v2/assets/events``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/events``
     - POST
     - Assets.can_create
     - User
   * - ``/api/v2/assets/{asset_id}``
     - GET
     - Asset Aliases.can_read
     - Viewer
   * - ``/api/v2/assets/{asset_id}``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/{asset_id}/materialize``
     - POST
     - Assets.can_create
     - User
   * - ``/api/v2/assets/{asset_id}/queuedEvents``
     - DELETE
     - Assets.can_delete
     - Op
   * - ``/api/v2/assets/{asset_id}/queuedEvents``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/{asset_id}/state-store``
     - DELETE
     - Assets.can_delete
     - Op
   * - ``/api/v2/assets/{asset_id}/state-store``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/{asset_id}/state-store/{key}``
     - DELETE
     - Assets.can_delete
     - Op
   * - ``/api/v2/assets/{asset_id}/state-store/{key}``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/assets/{asset_id}/state-store/{key}``
     - PUT
     - Assets.can_edit
     - Op
   * - ``/api/v2/auth/login``
     - GET
     - None
     - Public
   * - ``/api/v2/auth/logout``
     - GET
     - None
     - Public
   * - ``/api/v2/backfills``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/backfills``
     - POST
     - DAGs.can_edit, DAG Runs.can_create
     - User
   * - ``/api/v2/backfills/dry_run``
     - POST
     - DAGs.can_edit, DAG Runs.can_create
     - User
   * - ``/api/v2/backfills/{backfill_id}``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/backfills/{backfill_id}/cancel``
     - PUT
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/backfills/{backfill_id}/dag_runs``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/backfills/{backfill_id}/pause``
     - PUT
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/backfills/{backfill_id}/unpause``
     - PUT
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/config``
     - GET
     - Configurations.can_read
     - Op
   * - ``/api/v2/config/section/{section}/option/{option}``
     - GET
     - Configurations.can_read
     - Op
   * - ``/api/v2/connections``
     - GET
     - Connections.can_read
     - Op
   * - ``/api/v2/connections``
     - PATCH
     - Connections.can_read
     - Op
   * - ``/api/v2/connections``
     - POST
     - Connections.can_create
     - Op
   * - ``/api/v2/connections/defaults``
     - POST
     - Connections.can_create
     - Op
   * - ``/api/v2/connections/enqueue-test``
     - GET
     - None
     - Public
   * - ``/api/v2/connections/enqueue-test``
     - POST
     - None
     - Public
   * - ``/api/v2/connections/test``
     - POST
     - Connections.can_create
     - Op
   * - ``/api/v2/connections/{connection_id}``
     - DELETE
     - Connections.can_delete
     - Op
   * - ``/api/v2/connections/{connection_id}``
     - GET
     - Connections.can_read
     - Op
   * - ``/api/v2/connections/{connection_id}``
     - PATCH
     - Connections.can_edit
     - Op
   * - ``/api/v2/dagBundles``
     - GET
     - Dag Bundles.can_read
     - Op
   * - ``/api/v2/dagBundles/{bundle_name}``
     - GET
     - Dag Bundles.can_read
     - Op
   * - ``/api/v2/dagBundles/{bundle_name}/files``
     - GET
     - Dag Bundles.can_read
     - Op
   * - ``/api/v2/dagSources/{dag_id}``
     - GET
     - DAGs.can_read, DAG Code.can_read
     - Viewer
   * - ``/api/v2/dagStats``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dagTags``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dagWarnings``
     - GET
     - DAGs.can_read, DAG Warnings.can_read
     - Viewer
   * - ``/api/v2/dags``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags``
     - PATCH
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/bulk``
     - PATCH
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}``
     - DELETE
     - DAGs.can_delete
     - User
   * - ``/api/v2/dags/{dag_id}``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}``
     - PATCH
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/assets/queuedEvents``
     - DELETE
     - Assets.can_delete
     - Op
   * - ``/api/v2/dags/{dag_id}/assets/queuedEvents``
     - DELETE
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/assets/queuedEvents``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/assets/queuedEvents``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents``
     - DELETE
     - Assets.can_delete
     - Op
   * - ``/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents``
     - DELETE
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/clearDagRuns``
     - POST
     - DAGs.can_edit, DAG Runs.can_read
     - User
   * - ``/api/v2/dags/{dag_id}/clearPartitions``
     - POST
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/clearTaskInstances``
     - POST
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_read
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns``
     - POST
     - DAGs.can_edit, DAG Runs.can_create
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/list``
     - POST
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}``
     - DELETE
     - DAGs.can_edit, DAG Runs.can_delete
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear``
     - POST
     - DAGs.can_edit, DAG Runs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list``
     - POST
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}``
     - DELETE
     - DAGs.can_edit, DAG Runs.can_delete, Task Instances.can_delete
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}``
     - GET
     - DAGs.can_read, Task Logs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}``
     - GET
     - DAGs.can_read, Task Logs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store``
     - DELETE
     - DAGs.can_edit, DAG Runs.can_delete, Task Instances.can_delete
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}``
     - DELETE
     - DAGs.can_edit, DAG Runs.can_delete, Task Instances.can_delete
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}``
     - PUT
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries``
     - GET
     - DAGs.can_read, XComs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries``
     - POST
     - DAGs.can_edit, XComs.can_create
     - Op
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key}``
     - DELETE
     - DAGs.can_edit, XComs.can_delete
     - Op
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key}``
     - GET
     - DAGs.can_read, XComs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key}``
     - PATCH
     - DAGs.can_edit, XComs.can_edit
     - Op
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run``
     - PATCH
     - DAGs.can_edit, DAG Runs.can_edit, Task Instances.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails``
     - PATCH
     - DAGs.can_edit
     - User
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}``
     - GET
     - DAGs.can_read, DAG Runs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents``
     - GET
     - Assets.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait``
     - GET
     - DAGs.can_read, DAG Runs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagVersions``
     - GET
     - DAGs.can_read, DAG Versions.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagVersions/diff``
     - GET
     - DAGs.can_read, DAG Versions.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/dagVersions/{version_number}``
     - GET
     - DAGs.can_read, DAG Versions.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/details``
     - GET
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/favorite``
     - POST
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/tasks``
     - GET
     - DAGs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/tasks/{task_id}``
     - GET
     - DAGs.can_read, Task Instances.can_read
     - Viewer
   * - ``/api/v2/dags/{dag_id}/unfavorite``
     - POST
     - DAGs.can_read
     - Viewer
   * - ``/api/v2/eventLogs``
     - GET
     - DAGs.can_read, Audit Logs.can_read
     - Admin
   * - ``/api/v2/eventLogs/{event_log_id}``
     - GET
     - DAGs.can_read, Audit Logs.can_read
     - Admin
   * - ``/api/v2/importErrors``
     - GET
     - ImportError.can_read
     - Viewer
   * - ``/api/v2/importErrors/{import_error_id}``
     - GET
     - ImportError.can_read
     - Viewer
   * - ``/api/v2/jobs``
     - GET
     - Jobs.can_read
     - Viewer
   * - ``/api/v2/monitor/health``
     - GET
     - None
     - Public
   * - ``/api/v2/parseDagFile/{file_token}``
     - PUT
     - DAGs.can_edit
     - User
   * - ``/api/v2/plugins``
     - GET
     - Plugins.can_read
     - Op
   * - ``/api/v2/plugins/importErrors``
     - GET
     - Plugins.can_read
     - Op
   * - ``/api/v2/pools``
     - GET
     - Pools.can_read
     - Viewer
   * - ``/api/v2/pools``
     - PATCH
     - Pools.can_read
     - Viewer
   * - ``/api/v2/pools``
     - POST
     - Pools.can_create
     - Op
   * - ``/api/v2/pools/{pool_name}``
     - DELETE
     - Pools.can_delete
     - Op
   * - ``/api/v2/pools/{pool_name}``
     - GET
     - Pools.can_read
     - Viewer
   * - ``/api/v2/pools/{pool_name}``
     - PATCH
     - Pools.can_edit
     - Op
   * - ``/api/v2/providers``
     - GET
     - Providers.can_read
     - Op
   * - ``/api/v2/variables``
     - GET
     - Variables.can_read
     - Op
   * - ``/api/v2/variables``
     - PATCH
     - Variables.can_read
     - Op
   * - ``/api/v2/variables``
     - POST
     - Variables.can_create
     - Op
   * - ``/api/v2/variables/{variable_key}``
     - DELETE
     - Variables.can_delete
     - Op
   * - ``/api/v2/variables/{variable_key}``
     - GET
     - Variables.can_read
     - Op
   * - ``/api/v2/variables/{variable_key}``
     - PATCH
     - Variables.can_edit
     - Op
   * - ``/api/v2/version``
     - GET
     - None
     - Public
   * - ``/fab/v1/permissions``
     - GET
     - Roles.can_read
     - Admin
   * - ``/fab/v1/roles``
     - GET
     - Roles.can_read
     - Admin
   * - ``/fab/v1/roles``
     - POST
     - Roles.can_create
     - Admin
   * - ``/fab/v1/roles/{name}``
     - DELETE
     - Roles.can_delete
     - Admin
   * - ``/fab/v1/roles/{name}``
     - GET
     - Roles.can_read
     - Admin
   * - ``/fab/v1/roles/{name}``
     - PATCH
     - Roles.can_edit
     - Admin
   * - ``/fab/v1/users``
     - GET
     - Users.can_read
     - Admin
   * - ``/fab/v1/users``
     - POST
     - Users.can_create
     - Admin
   * - ``/fab/v1/users/{username}``
     - DELETE
     - Users.can_delete
     - Admin
   * - ``/fab/v1/users/{username}``
     - GET
     - Users.can_read
     - Admin
   * - ``/fab/v1/users/{username}``
     - PATCH
     - Users.can_edit
     - Admin

.. END GENERATED PERMISSIONS TABLE


====================================== ======================================================================= ============
Website Permissions
-------------------------------------- ------------------------------------------------------------------------------------
Action                                 Permissions                                                             Minimum Role
====================================== ======================================================================= ============
Access homepage                        Website.can_read                                                        Viewer
Show Browse menu                       Browse.menu_access                                                      Viewer
Show Dags menu                         Dags.menu_access                                                        Viewer
Get Dag stats                          Dags.can_read, Dag Runs.can_read                                        Viewer
Show Task Instances menu               Task Instances.menu_access                                              Viewer
Get Task stats                         Dags.can_read, Dag Runs.can_read, Task Instances.can_read               Viewer
Get last Dag runs                      Dags.can_read, Dag Runs.can_read                                        Viewer
Get Dag code                           Dags.can_read, Dag Code.can_read                                        Viewer
Get Dag details                        Dags.can_read, Dag Runs.can_read                                        Viewer
Show Dag Dependencies menu             Dag Dependencies.menu_access                                            Viewer
Get Dag Dependencies                   Dag Dependencies.can_read                                               Viewer
Get rendered Dag                       Dags.can_read, Task Instances.can_read                                  Viewer
Get Logs with metadata                 Dags.can_read, Task Instances.can_read, Task Logs.can_read              Viewer
Get Log                                Dags.can_read, Task Instances.can_read, Task Logs.can_read              Viewer
Redirect to external Log               Dags.can_read, Task Instances.can_read, Task Logs.can_read              Viewer
Get Task                               Dags.can_read, Task Instances.can_read                                  Viewer
Show XCom menu                         XComs.menu_access                                                       Op
Get XCom                               Dags.can_read, Task Instances.can_read, XComs.can_read                  Viewer
Create XCom                            XComs.can_create                                                        Op
Delete XCom                            XComs.can_delete                                                        Op
Triggers Task Instance                 Dags.can_edit, Task Instances.can_create                                User
Delete Dag                             Dags.can_delete                                                         User
Show Dag Runs menu                     Dag Runs.menu_access                                                    Viewer
Trigger Dag run                        Dags.can_edit, Dag Runs.can_create                                      User
Clear Dag                              Dags.can_edit, Task Instances.can_delete                                User
Clear Dag Run                          Dags.can_edit, Task Instances.can_delete                                User
Mark Dag as blocked                    DAGS.can_edit, Dag Runs.can_read                                        User
Mark Dag Run as failed                 DAGS.can_edit, Dag Runs.can_edit                                        User
Mark Dag Run as success                DAGS.can_edit, Dag Runs.can_edit                                        User
Mark Task as failed                    Dags.can_edit, Task Instances.can_edit                                  User
Mark Task as success                   Dags.can_edit, Task Instances.can_edit                                  User
Get Dag as grid                        Dags.can_read, Dag Runs.can_read, Task Instances.can_read               Viewer
Get Dag as graph                       Dags.can_read, Dag Runs.can_read, Task Instances.can_read,              Viewer
                                       Dag Dependencies.can_read
Get Dag as duration graph              Dags.can_read, Task Instances.can_read                                  Viewer
Show all tries                         Dags.can_read, Task Instances.can_read                                  Viewer
Show landing times                     Dags.can_read, Task Instances.can_read                                  Viewer
Toggle Dag paused status               Dags.can_edit                                                           User
Show Gantt Chart                       Dags.can_read, Task Instances.can_read                                  Viewer
Get external links                     Dags.can_read, Task Instances.can_read                                  Viewer
Show Task Instances                    Dags.can_read, Task Instances.can_read                                  Viewer
Show Configurations menu               Configurations.menu_access                                              Op
Show Configs                           Configurations.can_read                                                 Viewer
Delete multiple records                Dags.can_edit                                                           User
Set Task Instance as running           Dags.can_edit                                                           User
Set Task Instance as success           Dags.can_edit                                                           User
Set Task Instance as up_for_retry      Dags.can_edit                                                           User
Autocomplete                           Dags.can_read                                                           Viewer
Show Asset menu                        Assets.menu_access                                                      Viewer
Show Assets                            Assets.can_read                                                         Viewer
Show Docs menu                         Docs.menu_access                                                        Viewer
Show Documentation menu                Documentation.menu_access                                               Viewer
Show Jobs menu                         Jobs.menu_access                                                        Viewer
Show Audit Log                         Audit Logs.menu_access                                                  Viewer
Reset Password                         My Password.can_read, My Password.can_edit                              Viewer
Show Permissions menu                  Permission Views.menu_access                                            Admin
List Permissions                       Permission Views.can_read                                               Admin
Get My Profile                         My Profile.can_read                                                     Viewer
Update My Profile                      My Profile.can_edit                                                     Viewer
List Logs                              Audit Logs.can_read                                                     Viewer
List Jobs                              Jobs.can_read                                                           Viewer
Show SLA Misses menu                   SLA Misses.menu_access                                                  Viewer
List SLA Misses                        SLA Misses.can_read                                                     Viewer
List Plugins                           Plugins.can_read                                                        Viewer
Show Plugins menu                      Plugins.menu_access                                                     Viewer
Show Providers menu                    Providers.menu_access                                                   Op
List Providers                         Providers.can_read                                                      Op
List Task Reschedules                  Task Reschedules.can_read                                               Admin
Show Triggers menu                     Triggers.menu_access                                                    Admin
List Triggers                          Triggers.can_read                                                       Admin
Show Admin menu                        Admin.menu_access                                                       Viewer
Show Connections menu                  Connections.menu_access                                                 Op
Show Pools menu                        Pools.menu_access                                                       Viewer
Show Variables menu                    Variables.menu_access                                                   Op
Show Roles menu                        Roles.menu_access                                                       Admin
List Roles                             Roles.can_read                                                          Admin
Create Roles                           Roles.can_create                                                        Admin
Update Roles                           Roles.can_edit                                                          Admin
Delete Roles                           Roles.can_delete                                                        Admin
Show Users menu                        Users.menu_access                                                       Admin
Create Users                           Users.can_create                                                        Admin
Update Users                           Users.can_edit                                                          Admin
Delete Users                           Users.can_delete                                                        Admin
Reset user Passwords                   Passwords.can_edit, Passwords.can_read                                  Admin
====================================== ======================================================================= ============

The Grid and Graph views check Dag Runs.can_read and Task Instances.can_read on the resources
themselves. A Dag-specific ``DAG Run:example_dag_id.can_read`` permission does not replace
Dag Runs.can_read for these views. Granting these permissions does not expose other Dags, because
the Dag-level check (``DAGs.can_read`` or ``DAG:example_dag_id.can_read``) still applies.

These Dag-level controls can be set directly through the UI / CLI, or encoded in the dags themselves through the access_control arg.

Order of precedence for Dag-level permissions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Since Dag-level access control can be configured in multiple places, conflicts are inevitable and a clear resolution strategy is required. As a result,
Airflow considers the ``access_control`` argument supplied on a Dag itself to be completely authoritative if present, which has a few effects:

Setting ``access_control`` on a Dag will overwrite any previously existing Dag-level permissions if it is any value other than ``None``:

.. code-block:: python

    Dag(
        dag_id="example_fine_grained_access",
        start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
        access_control={
            "Viewer": {"can_edit", "can_read", "can_delete"},
        },
    )

It's also possible to add Dag Runs resource permissions in a similar way, but explicit adding the resource name to identify which resource the permissions are for:

.. code-block:: python

    Dag(
        dag_id="example_fine_grained_access",
        start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
        access_control={
            "Viewer": {"DAGs": {"can_edit", "can_read", "can_delete"}, "DAG Runs": {"can_create"}},
        },
    )

This also means that setting ``access_control={}`` will wipe any existing Dag-level permissions for a given Dag from the DB:

.. code-block:: python

    Dag(
        dag_id="example_no_fine_grained_access",
        start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
        access_control={},
    )

Conversely, removing the access_control block from a Dag altogether (or setting it to ``None``) won't make any changes and can leave dangling permissions.

.. code-block:: python

    Dag(
        dag_id="example_indifferent_to_fine_grained_access",
        start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    )

In the case that there is no ``access_control`` defined on the Dag itself, Airflow will defer to existing permissions defined in the DB, which
may have been set through the UI, CLI or by previous access_control args on the Dag in question.

In all cases, system-wide roles such as ``Can edit on DAG`` take precedence over dag-level access controls, such that they can be considered ``Can edit on DAG: *``
