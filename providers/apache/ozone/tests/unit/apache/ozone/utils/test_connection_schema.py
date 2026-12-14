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

from unittest.mock import MagicMock

import pytest

from airflow.exceptions import AirflowException
from airflow.providers.apache.ozone.utils.connection_schema import (
    CORE_SITE_XML,
    KINIT_TIMEOUT_SECONDS,
    OZONE_SITE_XML,
    OzoneConnSnapshot,
)


def _conn(host: str | None, port: int | None, extra: object) -> MagicMock:
    conn = MagicMock()
    conn.host = host
    conn.port = port
    conn.extra_dejson = extra
    return conn


@pytest.mark.parametrize(
    ("host", "port", "error_substring"),
    [
        (None, 9862, "must define host"),
        ("om", None, "must define port"),
    ],
)
def test_from_connection_requires_host_and_port_in_strict_mode(
    host: str | None,
    port: int | None,
    error_substring: str,
) -> None:
    with pytest.raises(AirflowException, match=error_substring):
        OzoneConnSnapshot.from_connection(
            _conn(host, port, {}),
            conn_id="ozone_default",
            require_host_port=True,
        )


def test_from_connection_relaxed_mode_defaults_and_non_dict_extra() -> None:
    snapshot = OzoneConnSnapshot.from_connection(
        _conn(None, None, "not-a-dict"),
        conn_id="hdfs_admin_default",
        require_host_port=False,
    )
    assert snapshot.host == ""
    assert snapshot.port == 0
    assert snapshot.kinit_timeout_seconds == KINIT_TIMEOUT_SECONDS
    assert snapshot.core_site_xml == CORE_SITE_XML
    assert snapshot.ozone_site_xml == OZONE_SITE_XML
    assert snapshot.max_content_size_bytes is None


def test_from_connection_parses_security_contract_and_runtime_overrides() -> None:
    snapshot = OzoneConnSnapshot.from_connection(
        _conn(
            "om",
            9862,
            {
                "ozone_security_enabled": "true",
                "hdfs_ssl_enabled": "1",
                "hadoop_security_authentication": "kerberos",
                "kerberos_principal": "user@REALM",
                "kerberos_keytab": "/tmp/user.keytab",
                "kerberos_password": "secret://vault/ozone/kerberos_password",
                "krb5_conf": "/tmp/krb5.conf",
                "ozone_conf_dir": "/opt/airflow/ozone-conf",
                "hdfs_kerberos_principal": "hdfs@REALM",
                "hdfs_kerberos_keytab": "/tmp/hdfs.keytab",
                "hdfs_kerberos_password": "secret://vault/hdfs/kerberos_password",
                "hdfs_distcp_mapreduce_local": "true",
                "hdfs_distcp_renewer_principal": "yarn-rm/_HOST@REALM",
                "kinit_timeout_seconds": "42",
                "core_site_xml": "core-custom.xml",
                "ozone_site_xml": "ozone-custom.xml",
                "max_content_size_bytes": "2048",
            },
        ),
        conn_id="ozone_default",
        require_host_port=True,
    )
    assert snapshot.ozone_security_enabled is True
    assert snapshot.hdfs_ssl_enabled is True
    assert snapshot.hadoop_security_authentication == "kerberos"
    assert snapshot.kerberos_principal == "user@REALM"
    assert snapshot.kerberos_keytab == "/tmp/user.keytab"
    assert snapshot.kerberos_password == "secret://vault/ozone/kerberos_password"
    assert snapshot.krb5_conf == "/tmp/krb5.conf"
    assert snapshot.ozone_conf_dir == "/opt/airflow/ozone-conf"
    assert snapshot.hdfs_kerberos_principal == "hdfs@REALM"
    assert snapshot.hdfs_kerberos_keytab == "/tmp/hdfs.keytab"
    assert snapshot.hdfs_kerberos_password == "secret://vault/hdfs/kerberos_password"
    assert snapshot.hdfs_distcp_mapreduce_local is True
    assert snapshot.hdfs_distcp_renewer_principal == "yarn-rm/_HOST@REALM"
    assert snapshot.kinit_timeout_seconds == 42
    assert snapshot.core_site_xml == "core-custom.xml"
    assert snapshot.ozone_site_xml == "ozone-custom.xml"
    assert snapshot.max_content_size_bytes == 2048


@pytest.mark.parametrize(
    ("extra", "expected_timeout", "expected_size_limit"),
    [
        ({"kinit_timeout_seconds": "not-int", "max_content_size_bytes": "2048"}, KINIT_TIMEOUT_SECONDS, 2048),
    ],
)
def test_from_connection_invalid_numeric_overrides_fall_back_to_defaults(
    extra: dict[str, str],
    expected_timeout: int,
    expected_size_limit: int | None,
) -> None:
    snapshot = OzoneConnSnapshot.from_connection(
        _conn("om", 9862, extra),
        conn_id="ozone_default",
        require_host_port=True,
    )
    assert snapshot.kinit_timeout_seconds == expected_timeout
    assert snapshot.max_content_size_bytes == expected_size_limit


@pytest.mark.parametrize("raw_limit", ["-1", "0", "abc"])
def test_from_connection_rejects_invalid_size_limit(raw_limit: str) -> None:
    with pytest.raises(AirflowException, match="max_content_size_bytes must be a positive integer"):
        OzoneConnSnapshot.from_connection(
            _conn("om", 9862, {"kinit_timeout_seconds": "15", "max_content_size_bytes": raw_limit}),
            conn_id="ozone_default",
            require_host_port=True,
        )
