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

from unittest import mock

import pytest

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, ObjectStoragePath
from airflow.providers.samba.fs._smb_filesystem import _IsolatedSMBFileSystem
from airflow.providers.samba.fs.smb import get_fs

TEST_CONN_ID = "smb_fs_test_conn"
FS_CLASS = "airflow.providers.samba.fs._smb_filesystem._IsolatedSMBFileSystem"


@pytest.fixture
def smb_connection(monkeypatch):
    def _set(uri: str) -> None:
        monkeypatch.setenv(f"AIRFLOW_CONN_{TEST_CONN_ID}".upper(), uri)

    return _set


class TestSmbFilesystem:
    def test_object_storage_path_uses_this_filesystem(self, smb_connection):
        smb_connection("samba://testuser:testpass@testhost")

        path = ObjectStoragePath(f"smb://{TEST_CONN_ID}@/share/a.csv")

        assert isinstance(path.fs, _IsolatedSMBFileSystem)

    @pytest.mark.parametrize(
        ("extra", "auth_protocol"),
        [
            pytest.param("", "negotiate", id="default"),
            pytest.param("?auth_protocol=ntlm", "ntlm", id="auth-protocol-extra"),
        ],
    )
    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_with_connection(self, mock_smb_fs, smb_connection, extra, auth_protocol):
        smb_connection(f"samba://testuser:testpass@testhost:1445/share{extra}")

        get_fs(conn_id=TEST_CONN_ID)

        mock_smb_fs.assert_called_once_with(
            host="testhost",
            port=1445,
            username="testuser",
            password="testpass",
            auth_protocol=auth_protocol,
        )

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_defaults_to_port_445(self, mock_smb_fs, smb_connection):
        smb_connection("samba://testuser:testpass@testhost")

        get_fs(conn_id=TEST_CONN_ID)

        assert mock_smb_fs.call_args.kwargs["port"] == 445

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_storage_options_override_connection(self, mock_smb_fs, smb_connection):
        smb_connection("samba://testuser:testpass@testhost")

        get_fs(conn_id=TEST_CONN_ID, storage_options={"port": 1445, "encrypt": True})

        assert mock_smb_fs.call_args.kwargs["port"] == 1445
        assert mock_smb_fs.call_args.kwargs["encrypt"] is True

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_without_connection(self, mock_smb_fs):
        get_fs(conn_id=None, storage_options={"host": "testhost"})

        mock_smb_fs.assert_called_once_with(host="testhost")

    @pytest.mark.parametrize(
        ("conn_uri", "conn_id", "match"),
        [
            pytest.param(None, None, "needs a connection id", id="no-connection"),
            pytest.param(
                "samba://testuser:testpass@", TEST_CONN_ID, "has no host", id="connection-without-host"
            ),
        ],
    )
    def test_get_fs_without_host_raises(self, smb_connection, conn_uri, conn_id, match):
        if conn_uri:
            smb_connection(conn_uri)

        with pytest.raises(ValueError, match=match):
            get_fs(conn_id=conn_id)

    @pytest.mark.parametrize(
        "conn_id", [pytest.param(TEST_CONN_ID, id="connection"), pytest.param(None, id="no-connection")]
    )
    def test_get_fs_rejects_an_unknown_auth_protocol_from_storage_options(self, smb_connection, conn_id):
        smb_connection("samba://testuser:testpass@testhost")

        with pytest.raises(ValueError, match="Invalid auth_protocol 'basic'"):
            get_fs(conn_id=conn_id, storage_options={"host": "testhost", "auth_protocol": "basic"})

    @pytest.mark.parametrize(
        ("conn_uri", "conn_id", "storage_options"),
        [
            pytest.param(
                "samba://testuser:testpass@testhost?auth_protocol=kerberos",
                TEST_CONN_ID,
                None,
                id="connection-extra",
            ),
            pytest.param(None, None, {"host": "testhost", "auth_protocol": "kerberos"}, id="no-connection"),
        ],
    )
    def test_get_fs_names_the_kerberos_extra_without_krb5(
        self, smb_connection, conn_uri, conn_id, storage_options
    ):
        if conn_uri:
            smb_connection(conn_uri)

        with mock.patch.dict("sys.modules", {"krb5": None}):
            with pytest.raises(AirflowOptionalProviderFeatureException, match=r"samba\[kerberos\]"):
                get_fs(conn_id=conn_id, storage_options=storage_options)
