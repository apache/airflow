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

import importlib
from pathlib import Path
from unittest.mock import patch

import pytest

from airflow.providers.common.compat.sdk import AirflowPlugin
from airflow.providers.edge3.plugins import edge_executor_plugin

from tests_common.test_utils.config import conf_vars


def test_plugin_inactive():
    with conf_vars({("edge", "api_enabled"): "false"}):
        importlib.reload(edge_executor_plugin)

        from airflow.providers.edge3.plugins.edge_executor_plugin import (
            EDGE_EXECUTOR_ACTIVE,
            EdgeExecutorPlugin,
        )

        rep = EdgeExecutorPlugin()
        assert not EDGE_EXECUTOR_ACTIVE
        assert len(rep.flask_blueprints) == 0
        assert len(rep.appbuilder_views) == 0


def test_plugin_inactive_on_non_boolean_api_enabled():
    with conf_vars({("edge", "api_enabled"): "yes"}):
        importlib.reload(edge_executor_plugin)

        assert edge_executor_plugin.EDGE_EXECUTOR_ACTIVE is False


@pytest.mark.db_test
def test_plugin_active_apiserver():
    mock_cli = ["airflow", "api-server"]
    # create dist folder if not built locally
    (Path(edge_executor_plugin.__file__).parent / "www" / "dist").mkdir(parents=True, exist_ok=True)

    with (
        conf_vars({("edge", "api_enabled"): "true"}),
        patch("sys.argv", mock_cli),
        patch("airflow.providers.edge3.models.db.check_db_manager_config", autospec=True),
    ):
        importlib.reload(edge_executor_plugin)

        from airflow.providers.edge3.plugins.edge_executor_plugin import (
            EDGE_EXECUTOR_ACTIVE,
            RUNNING_ON_APISERVER,
            EdgeExecutorPlugin,
        )

        rep = EdgeExecutorPlugin()
        assert EDGE_EXECUTOR_ACTIVE
        assert RUNNING_ON_APISERVER
        assert len(rep.appbuilder_views) == 0
        assert len(rep.flask_blueprints) == 0
        assert len(rep.fastapi_apps) == 1


@patch("sys.argv", ["airflow", "some-other-command"])
def test_plugin_active_non_apiserver():
    with (
        conf_vars({("edge", "api_enabled"): "true"}),
        patch("airflow.providers.edge3.models.db.check_db_manager_config", autospec=True),
    ):
        importlib.reload(edge_executor_plugin)

        from airflow.providers.edge3.plugins.edge_executor_plugin import (
            EDGE_EXECUTOR_ACTIVE,
            RUNNING_ON_APISERVER,
            EdgeExecutorPlugin,
        )

        rep = EdgeExecutorPlugin()
        assert EDGE_EXECUTOR_ACTIVE
        assert not RUNNING_ON_APISERVER
        assert len(rep.appbuilder_views) == 0
        assert len(rep.flask_blueprints) == 0
        assert len(rep.appbuilder_views) == 0
        assert len(rep.fastapi_apps) == 0


@pytest.fixture
def plugin():
    from airflow.providers.edge3.plugins.edge_executor_plugin import EdgeExecutorPlugin

    return EdgeExecutorPlugin()


def test_plugin_is_airflow_plugin(plugin):
    assert isinstance(plugin, AirflowPlugin)
