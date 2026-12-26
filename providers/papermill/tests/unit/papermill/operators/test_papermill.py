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

from unittest.mock import MagicMock, patch

import pytest

from airflow.models import Connection
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.papermill.hooks.kernel import KernelHook
from airflow.providers.papermill.operators.papermill import PapermillOperator

DEFAULT_DATE = timezone.datetime(2021, 1, 1)
TEST_INPUT_URL = "/foo/bar"
TEST_OUTPUT_URL = "/spam/egg"


class TestNoteBook:
    """Test NoteBook object."""

    def test_templated_fields(self):
        from airflow.providers.papermill.operators.papermill import NoteBook

        assert hasattr(NoteBook, "template_fields")
        assert "parameters" in NoteBook.template_fields


class TestPapermillOperator:
    """Test PapermillOperator."""

    def test_init_does_not_validate_notebooks(self):
        """__init__ must not validate template fields; input_nb/output_nb are rendered after construction."""
        op = PapermillOperator(task_id="missing_input_nb", output_nb="foo-bar")
        assert op.input_nb is None
        op = PapermillOperator(task_id="missing_output_nb", input_nb="foo-bar")
        assert op.output_nb is None

    def test_mandatory_attributes(self):
        """Test missing Input or Output notebooks are validated at execute() time, after templating."""
        with pytest.raises(ValueError, match="Input notebook is not specified"):
            PapermillOperator(task_id="missing_input_nb", output_nb="foo-bar").execute(context={})

        with pytest.raises(ValueError, match="Output notebook is not specified"):
            PapermillOperator(task_id="missing_output_nb", input_nb="foo-bar").execute(context={})

    @pytest.mark.parametrize(
        ("output_nb_url", "output_as_object"),
        [
            pytest.param(TEST_OUTPUT_URL, False, id="output-as-string"),
            pytest.param(TEST_OUTPUT_URL, True, id="output-as-notebook-object"),
        ],
    )
    @pytest.mark.parametrize(
        ("input_nb_url", "input_as_object"),
        [
            pytest.param(TEST_INPUT_URL, False, id="input-as-string"),
            pytest.param(TEST_INPUT_URL, True, id="input-as-notebook-object"),
        ],
    )
    @patch("airflow.providers.papermill.operators.papermill.pm", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.PapermillOperator.hook", spec=KernelHook)
    def test_notebooks_objects(
        self,
        mock_papermill,
        mock_hook,
        input_nb_url: str,
        output_nb_url: str,
        input_as_object: bool,
        output_as_object: bool,
    ):
        """Test different type of Input/Output notebooks arguments."""
        from airflow.providers.papermill.operators.papermill import NoteBook, PapermillOperator

        input_nb: NoteBook | str = NoteBook(input_nb_url) if input_as_object else input_nb_url
        output_nb: NoteBook | str = NoteBook(output_nb_url) if output_as_object else output_nb_url

        op = PapermillOperator(task_id="test_notebooks_objects", input_nb=input_nb, output_nb=output_nb)

        op.execute(context={})

        assert op.input_nb.url == TEST_INPUT_URL  # type: ignore
        assert op.output_nb.url == TEST_OUTPUT_URL  # type: ignore

    @patch("airflow.providers.papermill.operators.papermill.pm", autospec=True)
    def test_execute(self, mock_papermill):
        in_nb = "/tmp/does_not_exist"
        out_nb = "/tmp/will_not_exist"
        kernel_name = "python3"
        language_name = "python"
        parameters = {"msg": "hello_world", "train": 1}

        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb=in_nb,
            output_nb=out_nb,
            parameters=parameters,
            task_id="papermill_operator_test",
            kernel_name=kernel_name,
            language_name=language_name,
            dag=None,
        )

        op.execute(context={})

        mock_papermill.execute_notebook.assert_called_once_with(
            in_nb,
            out_nb,
            parameters=parameters,
            kernel_name=kernel_name,
            language=language_name,
            progress_bar=False,
            report_mode=True,
            log_output=False,
            engine_name=None,
        )

    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm", autospec=True)
    def test_execute_remote_kernel(self, mock_papermill, kernel_hook):
        in_nb = "/tmp/does_not_exist"
        out_nb = "/tmp/will_not_exist"
        kernel_name = "python3"
        language_name = "python"
        parameters = {"msg": "hello_world", "train": 1}
        conn = MagicMock(spec=Connection)
        conn.host = "127.0.0.1"
        conn.extra_dejson = {"session_key": "notebooks"}
        kernel_hook.return_value = conn

        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb=in_nb,
            output_nb=out_nb,
            parameters=parameters,
            task_id="papermill_operator_test",
            kernel_name=kernel_name,
            language_name=language_name,
            kernel_conn_id="jupyter_kernel_default",
            dag=None,
        )

        op.execute(context={})

        from airflow.providers.papermill.hooks.kernel import (
            JUPYTER_KERNEL_CONTROL_PORT,
            JUPYTER_KERNEL_HB_PORT,
            JUPYTER_KERNEL_IOPUB_PORT,
            JUPYTER_KERNEL_SHELL_PORT,
            JUPYTER_KERNEL_STDIN_PORT,
            REMOTE_KERNEL_ENGINE,
        )

        mock_papermill.execute_notebook.assert_called_once_with(
            in_nb,
            out_nb,
            parameters=parameters,
            kernel_name=kernel_name,
            language=language_name,
            progress_bar=False,
            report_mode=True,
            log_output=False,
            engine_name=REMOTE_KERNEL_ENGINE,
            kernel_session_key="notebooks",
            kernel_shell_port=JUPYTER_KERNEL_SHELL_PORT,
            kernel_iopub_port=JUPYTER_KERNEL_IOPUB_PORT,
            kernel_stdin_port=JUPYTER_KERNEL_STDIN_PORT,
            kernel_control_port=JUPYTER_KERNEL_CONTROL_PORT,
            kernel_hb_port=JUPYTER_KERNEL_HB_PORT,
            kernel_ip="127.0.0.1",
        )

    @patch("airflow.providers.papermill.operators.papermill.pm", autospec=True)
    def test_execute_with_log_output(self, mock_papermill):
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_log_output",
            log_output=True,
        )
        op.execute(context={})
        call_kwargs = mock_papermill.execute_notebook.call_args
        assert call_kwargs.kwargs["log_output"] is True

    @pytest.mark.parametrize(
        ("nbconvert_args", "expected_tail"),
        [
            pytest.param(None, [], id="no-extra-args"),
            pytest.param(["--template", "lab"], ["--template", "lab"], id="extra-args-appended"),
        ],
    )
    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_converts_the_output_notebook(
        self, mock_papermill, mock_run, nbconvert_args, expected_tail
    ):
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_nbconvert",
            nbconvert=True,
            nbconvert_args=nbconvert_args,
        )

        op.execute(context={})

        assert mock_run.call_args.args[0] == [
            "jupyter",
            "nbconvert",
            "--to",
            "html",
            "--log-level",
            "WARN",
            "/tmp/out.ipynb",
            *expected_tail,
        ]

    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_does_not_convert_unless_requested(self, mock_papermill, mock_run):
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_no_nbconvert",
        )

        op.execute(context={})

        mock_run.assert_not_called()

    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_rejects_nbconvert_args_that_is_not_a_list(self, mock_papermill, mock_run):
        """Jinja renders a templated list to a string, which must not be spliced per character."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_nbconvert_args_string",
            nbconvert=True,
            nbconvert_args="--template lab",  # type: ignore[arg-type]
        )

        with pytest.raises(TypeError, match="nbconvert_args must be a list, got str"):
            op.execute(context={})

        mock_run.assert_not_called()
        mock_papermill.execute_notebook.assert_not_called()

    @pytest.mark.parametrize(
        "output_nb",
        [
            pytest.param("s3://bucket/out.ipynb", id="s3"),
            pytest.param("gs://bucket/out.ipynb", id="gcs"),
            pytest.param("hdfs://namenode/out.ipynb", id="hdfs"),
            pytest.param("file:///tmp/out.ipynb", id="file-url"),
        ],
    )
    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_rejects_a_remote_output_notebook_before_running_it(
        self, mock_papermill, mock_run, output_nb
    ):
        """papermill can write the output notebook remotely, but nbconvert reads local paths only."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb=output_nb,
            task_id="test_nbconvert_remote_output",
            nbconvert=True,
        )

        with pytest.raises(ValueError, match="nbconvert cannot convert the remote output notebook"):
            op.execute(context={})

        # The notebook must not have run: failing afterwards would discard the execution and a
        # retry would repeat it.
        mock_papermill.execute_notebook.assert_not_called()
        mock_run.assert_not_called()

    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_allows_a_remote_output_notebook_without_nbconvert(self, mock_papermill, mock_run):
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="s3://bucket/out.ipynb",
            task_id="test_remote_output_no_nbconvert",
        )

        op.execute(context={})

        mock_papermill.execute_notebook.assert_called_once()
        mock_run.assert_not_called()

    @pytest.mark.parametrize(
        ("nbconvert", "should_convert"),
        [
            pytest.param(True, True, id="bool-true"),
            pytest.param(False, False, id="bool-false"),
            pytest.param("True", True, id="rendered-true"),
            pytest.param("False", False, id="rendered-false"),
            pytest.param("", False, id="rendered-empty"),
        ],
    )
    @patch("airflow.providers.papermill.operators.papermill.subprocess.run", autospec=True)
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_reads_a_rendered_nbconvert_as_a_boolean(
        self, mock_papermill, mock_run, nbconvert, should_convert
    ):
        """nbconvert is templated, and Jinja renders it to a string, where "False" is truthy."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_nbconvert_rendered",
            nbconvert=nbconvert,  # type: ignore[arg-type]
        )

        op.execute(context={})

        assert mock_run.called is should_convert

    @pytest.mark.db_test
    def test_render_template(self, create_task_instance_of_operator):
        """Test rendering fields."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        ti = create_task_instance_of_operator(
            PapermillOperator,
            input_nb="/tmp/{{ dag.dag_id }}.ipynb",
            output_nb="/tmp/out-{{ dag.dag_id }}.ipynb",
            parameters={"msgs": "dag id is {{ dag.dag_id }}!", "test_dt": "{{ ds }}"},
            kernel_name="{{ params.kernel_name }}",
            language_name="{{ params.language_name }}",
            # Additional parameters for render fields
            params={
                "kernel_name": "python3",
                "language_name": "python",
            },
            # TI Settings
            dag_id="test_render_template",
            task_id="render_dag_test",
        )
        task = ti.render_templates()

        # Test render Input/Output notebook attributes
        assert task.input_nb == "/tmp/test_render_template.ipynb"
        assert task.output_nb == "/tmp/out-test_render_template.ipynb"

        # Test render other templated attributes
        assert task.kernel_name == "python3"
        assert task.language_name == "python"
