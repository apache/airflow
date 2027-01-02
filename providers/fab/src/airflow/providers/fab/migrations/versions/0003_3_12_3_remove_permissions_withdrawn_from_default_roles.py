#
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

"""
Remove permissions withdrawn from default roles.

Revision ID: 1c043c8da0f3
Revises: 20f2f9e27083
Create Date: 2026-12-30 02:39:19.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "1c043c8da0f3"
down_revision = "20f2f9e27083"
branch_labels = None
depends_on = None
fab_version = "3.12.3"

# (resource, actions, default roles the actions were taken out of). The names are written out
# rather than taken from the security manager so that this revision keeps deleting exactly these
# rows whatever the role lists in code become later.
_WITHDRAWN_PERMISSIONS: tuple[tuple[str, tuple[str, ...], tuple[str, ...]], ...] = (
    ("Audit Logs", ("can_read", "menu_access"), ("Viewer", "User", "Op")),
    ("Plugins", ("can_read", "menu_access"), ("Viewer", "User")),
    ("Configurations", ("can_read",), ("Viewer", "User")),
)


def upgrade() -> None:
    """
    Revoke the permissions earlier releases took out of the lists of the default roles.

    Syncing the default roles only adds the permissions a role is missing, so a permission dropped
    from a role's list in code stays granted in every database created before the change. Only the
    named default roles lose these rows: Admin, the other default role grants and custom roles are
    not touched.
    """
    role = sa.table("ab_role", sa.column("id"), sa.column("name"))
    action = sa.table("ab_permission", sa.column("id"), sa.column("name"))
    resource = sa.table("ab_view_menu", sa.column("id"), sa.column("name"))
    permission = sa.table(
        "ab_permission_view", sa.column("id"), sa.column("permission_id"), sa.column("view_menu_id")
    )
    permission_role = sa.table(
        "ab_permission_view_role", sa.column("permission_view_id"), sa.column("role_id")
    )

    for resource_name, action_names, role_names in _WITHDRAWN_PERMISSIONS:
        op.execute(
            permission_role.delete().where(
                permission_role.c.role_id.in_(sa.select(role.c.id).where(role.c.name.in_(role_names))),
                permission_role.c.permission_view_id.in_(
                    sa.select(permission.c.id).where(
                        permission.c.permission_id.in_(
                            sa.select(action.c.id).where(action.c.name.in_(action_names))
                        ),
                        permission.c.view_menu_id.in_(
                            sa.select(resource.c.id).where(resource.c.name == resource_name)
                        ),
                    )
                ),
            )
        )


def downgrade() -> None:
    """
    Do nothing: a release that lists one of these permissions for a default role grants it again.

    Syncing the default roles adds every permission in the installed release's role lists. The
    deleted rows cannot be told apart from ones that were never granted, so restoring them here
    would grant permissions to databases that never had them.
    """
