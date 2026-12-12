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
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

schemes = ["smb"]


def get_fs(conn_id: str | None, storage_options: dict[str, Any] | None = None) -> AbstractFileSystem:
    # Imported here so that discovering filesystems does not load smbclient in every process.
    from airflow.providers.samba.fs._smb_filesystem import _IsolatedSMBFileSystem
    from airflow.providers.samba.hooks.samba import SambaHook

    if conn_id is None:
        manual_options = storage_options or {}
        if not manual_options.get("host"):
            raise ValueError(
                "An SMB path needs a connection id, for example smb://my_conn@/share/path/to/file."
            )
        return _IsolatedSMBFileSystem(**manual_options)

    conn = BaseHook.get_connection(conn_id)
    options: dict[str, Any] = {
        "host": conn.host,
        "port": conn.port or 445,
        "username": conn.login,
        "password": conn.password,
        "auth_protocol": SambaHook.resolve_auth_protocol(conn.extra_dejson),
    }
    options.update(storage_options or {})
    if not options["host"]:
        raise ValueError(f"SMB connection {conn_id!r} has no host to connect to.")
    return _IsolatedSMBFileSystem(**options)
