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

==================================================
Manage user permissions with Keycloak auth manager
==================================================

You can set-up and manage user permissions with Keycloak auth manager in different ways:

1. Using Airflow CLI
2. Using Keycloak console

With Airflow CLI
----------------
Setting up the permissions can be done using CLI commands.
They can create the permissions and needed resources easily.

There are two options to create the permissions:

* Create all permissions (Scopes, Resources, Roles, Permissions) in one go using one CLI command
* Create all permissions (Scopes, Resources, Roles, Permissions) step-by-step using the CLI commands

CLI commands take the following parameters:

* ``--username``: Keycloak admin username
* ``--password``: Keycloak admin password. Specifying the parameter without a value will prompt for the password securely.
* ``--user-realm``: Keycloak user realm
* ``--client-id``: Keycloak client id (default: admin-cli)

They also take the following optional parameters:

* ``--dry-run``: If set, the command will check the connection to Keycloak and print the actions that would be performed, without actually executing them.
* ``--teams``: Comma-separated list of team names to create team-scoped resources and permissions.

Please check the `Keycloak auth manager CLI </cli-ref.html>`_ documentation for more information about accepted parameters.

.. warning::

    ``create-all``, ``create-permissions``, and ``create-team`` configure the
    Keycloak client's resource-server decision strategy as ``AFFIRMATIVE``,
    in both non-team and multi-team mode. This allows an applicable permission
    that permits access to authorize a request even when another applicable
    permission denies it.

    This setting applies to the entire client, including existing custom
    permissions. Authorization rules that rely on the ``UNANIMOUS`` strategy
    to combine a permit with a restrictive denial can therefore behave
    differently. Review existing custom permissions before running these
    commands against an existing client. Use ``--dry-run`` to preview the
    strategy change without applying it.

One-go creation of permissions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

There is a single command do all the magic for you.

This command will create scopes, resources, roles and permissions in one-go.

.. code-block:: bash

  airflow keycloak-auth-manager create-all

To create team-scoped resources and permissions (so Keycloak can enforce per-team access) pass ``--teams``:

.. code-block:: bash

  airflow keycloak-auth-manager create-all --teams team-a,team-b

Step-by-step creation of permissions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

First we need to create scopes for the permissions. These scopes later will be used in Keycloak authorization [1].

This command will create scopes for certain types of permissions.

.. code-block:: bash

  airflow keycloak-auth-manager create-scopes

This command will create resources for certain types of permissions.

.. code-block:: bash

  airflow keycloak-auth-manager create-resources --teams team-a,team-b

This command will create the ``Viewer``, ``User``, ``Op``, ``Admin`` and ``SuperAdmin`` roles as client
roles of the Airflow client. A role that already exists, as a realm role or as a client role, is left unchanged.

.. code-block:: bash

  airflow keycloak-auth-manager create-roles

The permissions use the realm role of that name when one exists, and the client role of the
Airflow client otherwise. When both exist, the policy uses the realm role only, so a user that has
only the client role does not get the permissions of that role.

Finally, with the command below, we create the permissions using the previously created scopes, resources and roles.

.. code-block:: bash

  airflow keycloak-auth-manager create-permissions --teams team-a,team-b

Without ``--teams``, the CLI creates resource-specific permissions for non-team installations.
It generates a ``<Resource>Read`` permission with ``GET`` and ``LIST`` scopes for each resource
except the generic ``Menu`` resource, and a ``<Resource>Write`` permission with ``POST``, ``PUT``,
and ``DELETE`` scopes for each of them except the ``View``, ``OpView`` and ``AdminView`` views,
which are only checked with ``GET``. It also creates ``DefaultMenuAccess`` and ``OpMenuAccess``
for individual menu resources with the ``MENU`` scope.

The generated non-team grants are:

.. list-table:: Non-team role grants
    :header-rows: 1
    :widths: 40 30 30

    * - Resources
      - Read roles
      - Write roles
    * - ``Dag``, ``Asset``
      - Viewer, User, Op, Admin, SuperAdmin
      - User, Op, Admin, SuperAdmin
    * - ``Backfill``, ``Pool``
      - Viewer, User, Op, Admin, SuperAdmin
      - Op, Admin, SuperAdmin
    * - ``Connection``, ``Variable``
      - Op, Admin, SuperAdmin
      - Op, Admin, SuperAdmin
    * - ``Configuration``
      - Op, Admin, SuperAdmin
      - Admin, SuperAdmin
    * - ``AssetAlias``, ``Custom``, ``Team``
      - Viewer, User, Op, Admin, SuperAdmin
      - Admin, SuperAdmin
    * - ``View``
      - Viewer, User, Op, Admin, SuperAdmin
      - None
    * - ``OpView``
      - Op, Admin, SuperAdmin
      - None
    * - ``AdminView``
      - Admin, SuperAdmin
      - None

Higher roles are explicitly attached to the appropriate permissions; composite roles are not
required. ``OpMenuAccess`` grants the ``Config``, ``Connections`` and ``Variables`` menu items, and from
Airflow 3.4.1 ``Dag Bundles``, to Op, Admin and SuperAdmin. ``DefaultMenuAccess`` grants the other menu items
to all five default roles. Which permission gets ``Dag Bundles`` depends on the Airflow version the command
runs with, so run it with the Airflow version of the API server, and re-run it after upgrading Airflow from
3.4.0.
These are Keycloak scope grants. Airflow endpoint checks and configuration exposure settings
can impose additional restrictions, and not every resource has an endpoint for every scope.

Views over records beyond the Dags a caller can read -- audit log entries not tied to a Dag, import errors
for files with no registered Dag and reparsing such files -- are checked against the ``AdminView`` resource.
From Airflow 3.4.1, the Dag bundles view is checked against the ``OpView`` resource. The other views are
checked against the ``View`` resource.

With ``--teams``, the CLI instead creates team-specific ``ReadOnly-<team>``, ``User-<team>``,
``Op-<team>``, ``Admin-<team>``, ``AdminViewAccess-<team>`` and ``OpViewAccess-<team>`` permissions, together with global
list, view, and menu permissions. Use ``create-team`` as described below to configure each team's group and policy
attachments.

.. note::

    In non-team mode, the commands detach the ``Allow-<role>`` policies from the ``ReadOnly``
    permission created by earlier versions, a scope permission on no resource that granted
    ``GET``, ``LIST`` and ``MENU`` on every resource, and delete it when no other policy is
    attached to it. Otherwise they keep it and print a warning, as the remaining policies still
    grant that access. A ``ReadOnly`` permission of another shape is left unchanged, with a
    warning. Other policy attachments, and the old ``User``, ``Op`` and ``Admin`` permissions, are
    left unchanged. Upgrading the provider alone does not migrate the client's authorization
    configuration: re-run ``create-all``, or ``create-resources`` then ``create-permissions``, as
    the permissions need the new ``OpView`` resource.

Managing teams with Keycloak
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When using team-scoped resources, create Keycloak groups that represent teams and attach them to the
team-specific permissions. The CLI provides helpers for this flow:

.. code-block:: bash

  airflow keycloak-auth-manager create-team team-a
  airflow keycloak-auth-manager add-user-to-team user-a team-a

These commands create a Keycloak group named ``team-a``, set up team-scoped resources and permissions,
and attach team-specific policies to the permissions for that team.
When using team-scoped permissions, the model is:

* Keycloak group represents the team (``<name>``)
* Keycloak roles (Admin/Op/User/Viewer) represent the role within that team
* Team policies require both group membership and role membership
* A separate ``SuperAdmin`` role can be used for global admin access across all teams

Note: the CLI creates groups, roles, resources, permissions, and policies, but **does not assign roles to users**.
You must assign the appropriate Keycloak roles (Admin/Op/User/Viewer or SuperAdmin) to each user separately.
In multi-team mode, the ``Admin`` role is **team-scoped** (group + role). Only ``SuperAdmin`` grants global
admin access across all teams.
Views over records beyond the Dags a caller can read -- audit log entries not tied to a Dag,
import errors for files with no registered Dag, reparsing such files, and Dag bundles (from Airflow 3.4.1) -- are checked against the
``AdminView`` resource. When the record belongs to a team, such as an import error in a team's Dag bundle,
the check is made on ``AdminView:<team>`` instead, which ``create-team`` grants to that team's ``Admin``
role and to ``SuperAdmin`` through the ``AdminViewAccess-<team>`` permission. A team's Dag bundles are
checked on ``OpView:<team>``, which ``create-team`` grants to that team's ``Op`` and ``Admin`` roles and
to ``SuperAdmin`` through the ``OpViewAccess-<team>`` permission, and the ``MenuAccess-Op-<team>`` permission
gives that team's ``Op`` and ``Admin`` the ``Dag Bundles`` menu item. The global ``AdminView``
resource is granted to ``SuperAdmin`` only. The other views are checked against the ``View`` resource,
which every team role can read.

A client provisioned by an earlier version of the CLI has no ``AdminView:<team>`` or ``OpView:<team>``
resource: the auth manager then checks ``AdminView`` instead of ``AdminView:<team>``, and
``AdminView:<team>`` instead of ``OpView:<team>``, and logs a warning. Re-run ``create-team`` for each
team to create them.

.. note::

    These commands do not migrate an existing non-team Keycloak client to multi-team mode.
    Provision a separate client for multi-team configuration. Reusing a non-team client can
    leave its existing grants active alongside the team-specific permissions.

Granting access to individual resources
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each request the auth manager sends to Keycloak names a resource and a scope, for example ``Dag#GET``, and
pushes claims about the request that Keycloak policies can read:

``resource_id``
  The id of the resource being accessed. It is not sent when Airflow checks access to a list of resources
  instead of one resource; the scope is then ``LIST`` instead of ``GET``.

``dag_entity``
  Sent for the ``Dag`` resource only, when the request is about a part of a Dag such as its runs or task logs.
  Its value is one of the ``DagAccessEntity`` values, for example ``RUN``, ``TASK_INSTANCE`` or ``TASK_LOGS``.

The value of ``resource_id`` depends on the resource:

=================  ====================================================
Resource           ``resource_id``
=================  ====================================================
``Dag``            Dag id
``Connection``     Connection id
``Variable``       Variable key
``Pool``           Pool name
``Asset``          Asset id
``AssetAlias``     Asset alias id
``Configuration``  Configuration section
``View``           View, for example ``CLUSTER_ACTIVITY`` or ``DOCS``
``AdminView``      View, for example ``AUDIT_LOGS_ALL``
``OpView``         View, i.e. ``DAG_BUNDLES``
``Custom``         Name of the custom view
=================  ====================================================

Requests on ``Team`` and on menu items do not push any claim.

From Keycloak 24, a regex policy can match these claims. In the Keycloak console, open the Airflow client, then
**Authorization**, **Policies**, **Create client policy** and choose **Regex**. Set **Target claim** to the name
of the claim, write the **Regex pattern** and turn on **Target Context Attributes**, which makes the policy read
the claims pushed by Airflow instead of the claims of the user's token. The pattern must match the whole value:
``dev_.*`` matches ``dev_etl``, but ``dev_`` does not. When a request does not push the claim, the policy does
not match.

With the ``Affirmative`` decision strategy (see :doc:`/auth-manager/setup/env`), a policy that reads claims
can only add access to what the CLI permissions grant. It cannot remove access they already grant: you cannot use
it to stop the ``User`` role from deleting some Dags, for example.

For example, the following steps let the ``Viewer`` role do these actions on the Dags whose id starts with
``dev_``:

- trigger a run
- create a backfill or a backfill dry run
- materialize an asset that one of these Dags produces

Airflow checks all three actions as ``Dag#POST`` with ``dag_entity`` set to ``RUN``, so the permission below
grants all of them.

1. Create a regex policy named ``dev-dags``, with **Target claim** ``resource_id``, **Regex pattern**
   ``dev_.*`` and **Target Context Attributes** turned on.
2. Create a regex policy named ``dag-runs``, with **Target claim** ``dag_entity``, **Regex pattern** ``RUN``
   and **Target Context Attributes** turned on.
3. In **Permissions**, create a scope-based permission named ``viewer-trigger-dev-dags`` on the resource
   ``Dag`` and the scope ``POST``. Add the policies ``Allow-Viewer``, ``dev-dags`` and ``dag-runs``, and set
   its **Decision strategy** to ``Unanimous`` so that all three must match.

In multi-team mode, use the resource of the team, for example ``Dag:team-a``, and replace ``Allow-Viewer`` with
the policy of the team, for example ``Allow-Viewer-team-a``. ``Allow-Viewer`` only checks the role, so it would let
the Viewers of every team trigger the ``dev_`` Dags of ``team-a``.

You can also create these policies with the Keycloak admin REST API. For the first policy:

.. code-block:: bash

  curl -X POST \
    "https://<keycloak>/admin/realms/<realm>/clients/<client-uuid>/authz/resource-server/policy/regex" \
    -H "Authorization: Bearer <admin-token>" \
    -H "Content-Type: application/json" \
    -d '{"name": "dev-dags", "targetClaim": "resource_id", "pattern": "dev_.*", "targetContextAttributes": true}'

A policy that reads ``resource_id`` cannot be used together with ``team_level_authorization``, see below.

Listing resources when permissions are granted per team
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Whenever Airflow lists Dags, assets, connections, pools or variables, the auth manager asks Keycloak which
of them the user may access. By default it sends one request per resource, with the id of the resource as a
claim, so that a Keycloak policy can grant access to individual resources. With many resources this makes
pages that list them slow: the Dag list sends one request per Dag and, from Airflow 3.4.0, one per asset.

The permissions created by the CLI are granted by role and group only, and no policy reads the id of the
resource. Keycloak then gives the same answer for every Dag of a team. When that holds for your realm, enable
``team_level_authorization`` in the ``[keycloak_auth_manager]`` section:

.. code-block:: ini

  [keycloak_auth_manager]
  team_level_authorization = True

The auth manager then sends one request per team and resource type and applies the answer to all resources of
that type in the team. Assets do not belong to a team, so one request decides for all assets. When multi-team
is disabled, one request decides for each resource type.

.. warning::

  Do not enable this setting when a policy of the realm grants or denies access to individual resources, for
  example a policy that reads the ``resource_id`` claim (see `Granting access to individual resources`_). Such
  a policy would then be evaluated for one resource only and its answer applied to all the others.

Checks of a single resource, such as opening or triggering one Dag, are not affected by this setting.

More resources about permissions can be found in the official documentation of Keycloak:

1- `Keycloak Authorization Process <https://www.keycloak.org/docs/latest/authorization_services/index.html#the-authorization-process>`_

2- `Keycloak Permission Overview <https://www.keycloak.org/docs/latest/authorization_services/index.html#_permission_overview>`_

3- `Keycloak Creating scope-based Permissions <https://www.keycloak.org/docs/latest/authorization_services/index.html#_policy_overview>`_
