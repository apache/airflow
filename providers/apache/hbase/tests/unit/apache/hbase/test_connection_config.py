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

import pytest

from airflow.providers.apache.hbase.connection_config import HBaseConnectionConfig, create_connection_config


@pytest.mark.parametrize("create_config", [HBaseConnectionConfig, create_connection_config])
def test_connection_config_defaults(create_config):
    config = create_config(host="hbase")

    assert isinstance(config, HBaseConnectionConfig)
    assert config.host == "hbase"
    assert config.port == 9090
    assert config.timeout == 30000
    assert config.ssl_options is None
    assert config.namespace == "default"
    assert config.retry_max_attempts == 3
    assert config.retry_delay == 1.0
    assert config.retry_backoff_factor == 2.0
    assert config.use_http is False


@pytest.mark.parametrize("create_config", [HBaseConnectionConfig, create_connection_config])
def test_connection_config_custom_values(create_config):
    ssl_options = {"ca_certs": "/path/to/ca.pem", "validate": True}
    config = create_config(
        host="hbase.example.com",
        port=9091,
        timeout=12000,
        ssl_options=ssl_options,
        namespace="sales",
        retry_max_attempts=5,
        retry_delay=0.5,
        retry_backoff_factor=3.0,
        use_http=True,
    )

    assert isinstance(config, HBaseConnectionConfig)
    assert config.host == "hbase.example.com"
    assert config.port == 9091
    assert config.timeout == 12000
    assert config.ssl_options == ssl_options
    assert config.namespace == "sales"
    assert config.retry_max_attempts == 5
    assert config.retry_delay == 0.5
    assert config.retry_backoff_factor == 3.0
    assert config.use_http is True
