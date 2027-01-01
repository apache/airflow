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

from unittest.mock import patch

import pytest

from airflow.models import Connection
from airflow.providers.papermill.get_provider_info import get_provider_info

KERNEL_MODULE = "airflow.providers.papermill.hooks.kernel"


class TestKernelHook:
    """
    Tests for Kernel connection
    """

    def test_kernel_connection(self):
        """
        Test that fetches kernelConnection with configured host and ports
        """
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel", host="test_host", extra='{"shell_port": 60000, "session_key": "key"}'
        )
        with patch(f"{KERNEL_MODULE}.BaseHook.get_connection", autospec=True, return_value=conn):
            hook = KernelHook()
        assert hook.get_conn().ip == "test_host"
        assert hook.get_conn().shell_port == 60000
        assert hook.get_conn().session_key == "key"

    def test_kernel_connection_null_session_key(self):
        """A session key saved as null from the connection form is treated as empty."""
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(conn_type="jupyter_kernel", host="test_host", extra='{"session_key": null}')
        with patch(f"{KERNEL_MODULE}.BaseHook.get_connection", autospec=True, return_value=conn):
            hook = KernelHook()
        assert hook.get_conn().session_key == ""


def test_session_key_conn_field_is_password():
    (conn_type_info,) = (
        info
        for info in get_provider_info()["connection-types"]
        if info["connection-type"] == "jupyter_kernel"
    )
    assert conn_type_info["conn-fields"]["session_key"]["schema"]["format"] == "password"


class TestRemoteKernelEngine:
    @pytest.mark.parametrize("log_output", [True, False])
    def test_execute_managed_notebook_passes_log_output(self, log_output):
        """``log_output`` from ``PapermillOperator`` reaches the notebook client for remote kernels."""
        from airflow.providers.papermill.hooks.kernel import RemoteKernelEngine

        remote_kernel_kwargs = {
            "kernel_ip": "test_host",
            "kernel_shell_port": 60316,
            "kernel_iopub_port": 60317,
            "kernel_stdin_port": 60318,
            "kernel_control_port": 60319,
            "kernel_hb_port": 60320,
            "kernel_session_key": "key",
        }
        with patch(f"{KERNEL_MODULE}.PapermillNotebookClient", autospec=True) as mock_client:
            RemoteKernelEngine.execute_managed_notebook(
                nb_man=None, kernel_name=None, log_output=log_output, **remote_kernel_kwargs
            )

        assert mock_client.call_args.kwargs["log_output"] is log_output
