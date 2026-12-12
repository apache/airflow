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

from airflow.exceptions import AirflowConfigException
from airflow.utils.platform import getuser


@mock.patch(
    "airflow.utils.platform.getpass.getuser",
    autospec=True,
    side_effect=OSError("No username set in the environment"),
)
def test_getuser_handles_username_lookup_oserror(mock_getuser):
    getuser.cache_clear()
    try:
        with pytest.raises(AirflowConfigException, match="has no username"):
            getuser()
    finally:
        getuser.cache_clear()
