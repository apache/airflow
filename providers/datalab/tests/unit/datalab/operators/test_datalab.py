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

import json
import logging
from datetime import timedelta
from pathlib import Path
from unittest import mock

import pytest
import time_machine
from datalab_sdk import (
    ConversionResult,
    ConvertOptions,
    DatalabAPIError,
    DatalabAuthenticationError,
    DatalabClient,
    DatalabFileError,
    DatalabNotFoundError,
    DatalabPollingTimeoutError,
    DatalabProcessingError,
    DatalabRateLimitError,
    DatalabServerError,
    DatalabTransferTimeoutError,
    DatalabValidationError,
    ExtractOptions,
    FileResult,
    PipelineExecution,
    PipelineExecutionStepResult,
    RequestStatus,
    SubmittedRequest,
    UploadedFileMetadata,
)
from fsspec.implementations.memory import MemoryFileSystem

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowTaskTimeout,
    BaseOperator,
    ObjectStoragePath,
    TaskDeferred,
)
from airflow.providers.datalab.exceptions import (
    DatalabRequestFailedError,
    DatalabResultNotFoundError,
    DatalabWaitTimeoutError,
)
from airflow.providers.datalab.hooks.datalab import DEFAULT_BASE_URL, DatalabClientSettings, DatalabHook
from airflow.providers.datalab.operators.datalab import (
    _DEFERRAL_TIMEOUT_ERRORS,
    DatalabConvertOperator,
    DatalabExtractOperator,
    DatalabRunPipelineOperator,
    DatalabSegmentOperator,
)
from airflow.providers.datalab.triggers.datalab import DatalabPipelineTrigger, DatalabRequestTrigger

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_3_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.io.store import _STORE_CACHE, attach
else:
    from airflow.io.store import _STORE_CACHE, attach  # type: ignore[no-redef]

NOW = 1_800_000_000.0
CHECK_URL = "https://www.datalab.to/api/v1/convert/req-1"
SUBMITTED = SubmittedRequest(request_id="req-1", check_url=CHECK_URL)

requires_task_state_store = pytest.mark.skipif(
    not AIRFLOW_V_3_3_PLUS, reason="task_state_store, which lets a retry reconnect, is Airflow 3.3+"
)


@pytest.fixture
def operator_log():
    """Replace the operators' logger with an autospecced one the test can inspect."""
    logger = mock.create_autospec(logging.Logger, instance=True)
    with mock.patch.object(DatalabConvertOperator, "log", new=property(lambda _: logger)):
        yield logger


@pytest.fixture(autouse=True)
def memory_object_storage():
    """Serve ``memory://`` paths from an in-memory filesystem, as object storage stands in."""
    cache = _STORE_CACHE.copy()
    fs = MemoryFileSystem()
    attach(protocol="memory", fs=fs)
    yield
    fs.store.clear()
    _STORE_CACHE.clear()
    _STORE_CACHE.update(cache)


# A failure to write a finished job's result: only a retry that reconnects to the job may handle it.
WRITE_FAILURE_OUTCOMES = [
    pytest.param(True, PermissionError, id="retry-reconnects"),
    pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
]


def fail_writing_output(operator_class):
    return mock.patch.object(
        operator_class,
        "_write_output",
        new=staticmethod(
            mock.create_autospec(operator_class._write_output, side_effect=PermissionError("denied"))
        ),
    )


class FakeTaskStateStore:
    def __init__(self, **values):
        self.values = dict(values)

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)


def with_client(operator, *, direct_upload=False):
    """Give the operator a hook whose client is an autospecced DatalabClient."""
    client = mock.create_autospec(DatalabClient, instance=True)
    hook = mock.create_autospec(DatalabHook, instance=True)
    hook.get_conn.return_value = client
    hook.settings = DatalabClientSettings(
        api_key="dl-test-key", base_url=DEFAULT_BASE_URL, timeout=300, direct_upload=direct_upload
    )
    operator.hook = hook
    return operator, client


def conversion(**fields):
    defaults = {
        "success": True,
        "output_format": "markdown",
        "markdown": "# Report",
        "request_id": "req-1",
        "page_count": 3,
        "parse_quality_score": 4.5,
        "cost_breakdown": {"total_cost_cents": 6},
        "checkpoint_id": "ckpt-1",
        "images": {"page_1.png": "aGVsbG8="},
    }
    return ConversionResult(**{**defaults, **fields})


class TestArguments:
    @pytest.mark.parametrize(
        "inputs",
        [
            pytest.param({}, id="neither"),
            pytest.param({"file_url": "https://x", "file_path": "/a"}, id="both"),
        ],
    )
    def test_exactly_one_input_is_required(self, inputs):
        operator, client = with_client(DatalabConvertOperator(task_id="t", **inputs))

        with pytest.raises(ValueError, match="exactly one of file_url and file_path"):
            operator.execute({})

        client.submit_convert.assert_not_called()

    @pytest.mark.parametrize("operator_class", [DatalabExtractOperator, DatalabSegmentOperator])
    def test_checkpoint_replaces_the_file(self, operator_class):
        operator, client = with_client(operator_class(task_id="t", options={"checkpoint_id": "ckpt-1"}))
        submit = getattr(client, f"submit_{operator.endpoint}")
        submit.return_value = SUBMITTED
        client.get_result.return_value = conversion()

        operator.execute({})

        kwargs = submit.call_args.kwargs
        assert (kwargs["file_path"], kwargs["file_url"], kwargs["options"].checkpoint_id) == (
            None,
            None,
            "ckpt-1",
        )

    @pytest.mark.parametrize("operator_class", [DatalabExtractOperator, DatalabSegmentOperator])
    @pytest.mark.parametrize(
        "inputs",
        [
            pytest.param({}, id="none"),
            pytest.param({"file_url": "https://x", "options": {"checkpoint_id": "ckpt-1"}}, id="both"),
        ],
    )
    def test_checkpoint_and_file_are_exclusive(self, operator_class, inputs):
        operator, client = with_client(operator_class(task_id="t", **inputs))

        with pytest.raises(ValueError, match="exactly one of file_url, file_path and options.checkpoint_id"):
            operator.execute({})

        getattr(client, f"submit_{operator.endpoint}").assert_not_called()

    def test_template_fields_are_rendered(self):
        operator = DatalabExtractOperator(
            task_id="t",
            file_url="https://x/{{ ds }}.pdf",
            options={"page_schema": "{{ params.schema }}"},
            output_path="memory://results/{{ ds }}.json",
            datalab_conn_id="{{ params.conn }}",
        )

        operator.render_template_fields({"ds": "2024-01-01", "params": {"schema": "{}", "conn": "dl"}})

        assert (operator.file_url, operator.options, operator.output_path, operator.datalab_conn_id) == (
            "https://x/2024-01-01.pdf",
            {"page_schema": "{}"},
            "memory://results/2024-01-01.json",
            "dl",
        )

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            pytest.param({"poll_interval": 0}, "poll_interval", id="poll-interval"),
            pytest.param({"poll_interval": 10, "wait_timeout": 5}, "wait_timeout", id="wait-timeout"),
            pytest.param({"max_xcom_content_bytes": -1}, "max_xcom_content_bytes", id="content-limit"),
        ],
    )
    def test_invalid_arguments_raise(self, kwargs, match):
        with pytest.raises((ValueError, TypeError), match=match):
            DatalabConvertOperator(task_id="t", file_url="https://x", **kwargs)

    def test_dict_options_become_the_options_class(self):
        operator = DatalabExtractOperator(
            task_id="t", file_url="https://x", options={"page_schema": "{}", "checkpoint_id": "ckpt-1"}
        )

        assert operator.resolved_options() == ExtractOptions(page_schema="{}", checkpoint_id="ckpt-1")

    def test_options_of_another_type_raise(self):
        operator = DatalabConvertOperator(task_id="t", file_url="https://x", options=["markdown"])

        with pytest.raises(TypeError, match="options must be a ConvertOptions or a dict"):
            operator.resolved_options()

    def test_unknown_option_raises(self):
        operator = DatalabConvertOperator(task_id="t", file_url="https://x", options={"no_such": 1})

        with pytest.raises(ValueError, match="Invalid ConvertOptions"):
            operator.resolved_options()


class TestSubmit:
    def test_file_url_and_options_are_sent(self):
        options = ConvertOptions(output_format="html")
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://example.com/a.pdf", options=options)
        )
        client.submit_convert.return_value = SUBMITTED

        assert operator.submit_job({}) == CHECK_URL
        client.submit_convert.assert_called_once_with(
            file_path=None, file_url="https://example.com/a.pdf", options=options
        )

    @pytest.mark.parametrize(
        ("file_path", "expected"),
        [
            pytest.param("/data/a.pdf", "/data/a.pdf", id="path"),
            pytest.param(Path("/data/a.pdf"), "/data/a.pdf", id="pathlike"),
            pytest.param("file:///data/a.pdf", "/data/a.pdf", id="file-uri"),
        ],
    )
    def test_local_file_is_sent_as_is(self, file_path, expected):
        operator, client = with_client(DatalabSegmentOperator(task_id="t", file_path=file_path))
        client.submit_segment.return_value = SUBMITTED

        operator.submit_job({})

        assert client.submit_segment.call_args.kwargs["file_path"] == expected

    @pytest.mark.parametrize("as_path", [True, False], ids=["object-storage-path", "uri"])
    def test_object_storage_file_is_downloaded_with_its_name(self, as_path):
        source = ObjectStoragePath("memory://inputs/report.pdf")
        source.write_bytes(b"%PDF-1.7")
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_path=source if as_path else str(source))
        )
        seen = {}

        def submit_convert(file_path, file_url, options):
            seen["name"] = Path(file_path).name
            seen["bytes"] = Path(file_path).read_bytes()
            return SUBMITTED

        client.submit_convert.side_effect = submit_convert

        operator.submit_job({})

        assert seen == {"name": "report.pdf", "bytes": b"%PDF-1.7"}


class TestOutput:
    def test_content_and_summary_are_pushed_without_images(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.get_result.return_value = conversion()

        output = operator.fetch_output(CHECK_URL)

        assert output == {
            "request_id": "req-1",
            "check_url": CHECK_URL,
            "status": "complete",
            "success": True,
            "output_format": "markdown",
            "page_count": 3,
            "parse_quality_score": 4.5,
            "cost_breakdown": {"total_cost_cents": 6},
            "checkpoint_id": "ckpt-1",
            "content": "# Report",
            "content_omitted": False,
            "output_path": None,
        }
        json.dumps(output)

    def test_waits_up_to_wait_timeout(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", poll_interval=10, wait_timeout=95)
        )
        client.get_result.return_value = conversion()

        operator.fetch_output(CHECK_URL)

        client.get_result.assert_called_once_with(CHECK_URL, max_polls=10, poll_interval=10)

    def test_block_images_in_json_content_are_left_out(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", options={"output_format": "json"})
        )
        block = {"id": "/page/0/Figure/1", "html": "<img>", "images": {"fig.png": "aGVsbG8="}}
        client.get_result.return_value = conversion(output_format="json", json={"children": [block]})

        output = operator.fetch_output(CHECK_URL)

        assert output["content"] == {"children": [{"id": "/page/0/Figure/1", "html": "<img>"}]}

    def test_nan_score_becomes_none(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.get_result.return_value = conversion(parse_quality_score=float("nan"))

        output = operator.fetch_output(CHECK_URL)

        assert output["parse_quality_score"] is None
        json.dumps(output, allow_nan=False)

    def test_several_formats_are_keyed_by_format(self):
        operator, client = with_client(
            DatalabConvertOperator(
                task_id="t", file_url="https://x", options={"output_format": "markdown, html"}
            )
        )
        client.get_result.return_value = conversion(html="<h1>Report</h1>")

        assert operator.fetch_output(CHECK_URL)["content"] == {
            "markdown": "# Report",
            "html": "<h1>Report</h1>",
        }

    @pytest.mark.parametrize("limit", [0, 5])
    def test_large_content_is_left_out(self, limit):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", max_xcom_content_bytes=limit)
        )
        client.get_result.return_value = conversion()

        output = operator.fetch_output(CHECK_URL)

        assert output["content"] is None
        assert output["content_omitted"] is True
        assert output["checkpoint_id"] == "ckpt-1"

    @pytest.mark.parametrize(
        ("extracted", "expected"),
        [
            pytest.param('{"total": 12}', {"total": 12}, id="json-string"),
            pytest.param("not json", "not json", id="plain-string"),
        ],
    )
    def test_extract_content_is_the_extracted_data(self, extracted, expected):
        operator, client = with_client(
            DatalabExtractOperator(task_id="t", file_url="https://x", options={"page_schema": "{}"})
        )
        client.get_result.return_value = conversion(extraction_schema_json=extracted)

        assert operator.fetch_output(CHECK_URL)["content"] == expected

    def test_segment_content_is_the_segmentation_results(self):
        operator, client = with_client(DatalabSegmentOperator(task_id="t", file_url="https://x"))
        client.get_result.return_value = conversion(segmentation_results={"segments": [{"name": "a"}]})

        assert operator.fetch_output(CHECK_URL)["content"] == {"segments": [{"name": "a"}]}

    def test_output_path_streams_the_full_result_to_object_storage(self):
        destination = ObjectStoragePath("memory://results/report.json")
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", output_path=str(destination))
        )

        def get_result(check_url, stream_response_to, max_polls, poll_interval):
            Path(stream_response_to).write_text('{"markdown": "# Report"}')
            return FileResult(
                success=True, status="complete", output_path=stream_response_to, request_id="req-1"
            )

        client.get_result.side_effect = get_result

        output = operator.fetch_output(CHECK_URL)

        assert destination.read_text() == '{"markdown": "# Report"}'
        assert output["output_path"] == str(destination)
        assert output["content"] is None
        assert output["content_omitted"] is False

    @pytest.mark.parametrize("error_in", ["INFERENCE", "VALIDATION"])
    def test_failed_request_fails_without_retrying(self, error_in):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.get_result.return_value = conversion(success=False, error="OCR failed", error_in=error_in)

        with pytest.raises(DatalabRequestFailedError, match="OCR failed") as info:
            operator.fetch_output(CHECK_URL)

        assert isinstance(info.value, AirflowFailException)

    @pytest.mark.parametrize(
        "scheme", [pytest.param("file://", id="file-uri"), pytest.param("", id="bare-path")]
    )
    def test_local_output_path_gets_its_directories(self, tmp_path, scheme):
        operator, client = with_client(
            DatalabConvertOperator(
                task_id="t", file_url="https://x", output_path=f"{scheme}{tmp_path}/run-1/report.json"
            )
        )

        def get_result(check_url, stream_response_to, max_polls, poll_interval):
            Path(stream_response_to).write_text('{"markdown": "# Report"}')
            return FileResult(
                success=True, status="complete", output_path=stream_response_to, request_id="req-1"
            )

        client.get_result.side_effect = get_result

        output = operator.fetch_output(CHECK_URL)

        assert (tmp_path / "run-1" / "report.json").read_text() == '{"markdown": "# Report"}'
        assert output["output_path"].endswith("run-1/report.json")


class TestExecute:
    def test_submits_waits_and_downloads_once(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion()

        output = operator.execute({})

        assert output["content"] == "# Report"
        client.submit_convert.assert_called_once()
        client.get_result.assert_called_once()

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(DatalabAuthenticationError("Invalid API key", 401), id="auth"),
            pytest.param(DatalabProcessingError("Processing failed: expired", 200), id="processing"),
        ],
    )
    def test_error_the_sdk_says_is_final_fails_without_retrying(self, error):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.submit_convert.side_effect = error
        assert not error.retryable

        with pytest.raises(AirflowFailException) as info:
            operator.execute({})

        assert info.value.__cause__ is error

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabWaitTimeoutError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_wait_timeout_is_retried_only_when_a_retry_reconnects(self, durable, expected):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        operator.durable = durable
        client.submit_convert.return_value = SUBMITTED
        error = DatalabPollingTimeoutError("still running", status="processing")
        client.get_result.side_effect = error

        with pytest.raises(expected, match="still running") as info:
            operator.execute({})

        assert info.value.__cause__ is error
        assert isinstance(info.value, AirflowFailException) is not durable

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabServerError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_retryable_error_after_submitting_is_retried_only_when_a_retry_reconnects(
        self, durable, expected
    ):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        operator.durable = durable
        client.submit_convert.return_value = SUBMITTED
        error = DatalabServerError("Service unavailable", 503)
        client.get_result.side_effect = error
        assert error.retryable

        with pytest.raises(expected, match="Service unavailable"):
            operator.execute({})

    @requires_task_state_store
    def test_check_url_is_stored_before_waiting(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.submit_convert.return_value = SUBMITTED
        store = FakeTaskStateStore()
        stored_while_waiting = []

        def get_result(*args, **kwargs):
            stored_while_waiting.append(store.get("datalab_check_url"))
            return conversion()

        client.get_result.side_effect = get_result

        operator.execute({"task_state_store": store})

        assert stored_while_waiting == [CHECK_URL]

    @requires_task_state_store
    def test_retry_reconnects_to_a_running_request(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.check_status.return_value = RequestStatus(
            request_id="req-1", check_url=CHECK_URL, status="processing"
        )
        client.get_result.return_value = conversion()

        output = operator.execute({"task_state_store": FakeTaskStateStore(datalab_check_url=CHECK_URL)})

        assert output["content"] == "# Report"
        client.submit_convert.assert_not_called()
        client.get_result.assert_called_once()

    @requires_task_state_store
    def test_retry_takes_the_result_of_a_finished_request(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.check_status.return_value = RequestStatus(
            request_id="req-1", check_url=CHECK_URL, status="complete", success=True
        )
        client.get_result.return_value = conversion()

        operator.execute({"task_state_store": FakeTaskStateStore(datalab_check_url=CHECK_URL)})

        client.submit_convert.assert_not_called()
        client.get_result.assert_called_once()


class TestDocumentJobStatus:
    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            pytest.param(RequestStatus("r", CHECK_URL, "processing"), "processing", id="running"),
            pytest.param(RequestStatus("r", CHECK_URL, "complete", success=True), "succeeded", id="ok"),
            pytest.param(RequestStatus("r", CHECK_URL, "complete", success=None), "succeeded", id="unknown"),
            pytest.param(RequestStatus("r", CHECK_URL, "complete", success=False), "failed", id="failed"),
        ],
    )
    def test_status_maps_to_resume_decision(self, status, expected):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.check_status.return_value = status

        assert operator.get_job_status(CHECK_URL, {}) == expected

    def test_request_datalab_no_longer_has_is_resubmitted(self):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
        client.check_status.side_effect = DatalabNotFoundError("Not found", 404)

        status = operator.get_job_status(CHECK_URL, {})

        assert not operator.is_job_active(status)
        assert not operator.is_job_succeeded(status)


def execution(status="completed", steps=None):
    return PipelineExecution(
        execution_id="pex_1",
        pipeline_id="pl_1",
        pipeline_version=2,
        status=status,
        steps=steps
        if steps is not None
        else [PipelineExecutionStepResult(step_index=0, step_type="convert", status="completed")],
    )


class TestRunPipeline:
    def test_starts_the_execution_and_returns_its_summary(self):
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", version=2, checkpoint_id="ckpt-1"
            )
        )
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution()

        output = operator.execute({})

        client.run_pipeline.assert_called_once_with(
            "pl_1",
            file_path=None,
            file_url="https://x",
            page_range=None,
            output_format=None,
            version=2,
            checkpoint_id="ckpt-1",
            processing_location=None,
            max_polls=1,
        )
        assert output == {
            "execution_id": "pex_1",
            "pipeline_id": "pl_1",
            "pipeline_version": 2,
            "status": "completed",
            "steps": [
                {
                    "step_index": 0,
                    "step_type": "convert",
                    "status": "completed",
                    "checkpoint_id": None,
                    "error_message": None,
                }
            ],
            "output_path": None,
        }
        client.get_pipeline_execution.assert_called_once_with("pex_1")

    @mock.patch("airflow.providers.datalab.operators.datalab.time", autospec=True)
    def test_waits_through_unknown_statuses_and_transient_errors(self, mock_time):
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", poll_interval=60, wait_timeout=120
            )
        )
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.side_effect = [
            execution(status="queued"),
            DatalabServerError("Service unavailable", 503),
            execution(),
        ]

        output = operator.execute({})

        assert output["status"] == "completed"
        assert mock_time.sleep.call_args_list == [mock.call(60), mock.call(60)]

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabWaitTimeoutError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    @mock.patch("airflow.providers.datalab.operators.datalab.time", autospec=True)
    def test_sleeps_add_up_to_wait_timeout_before_timing_out(self, mock_time, durable, expected):
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", poll_interval=4, wait_timeout=10
            )
        )
        operator.durable = durable
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution(status="running")

        with pytest.raises(expected, match="still running"):
            operator.execute({})

        assert mock_time.sleep.call_args_list == [mock.call(4), mock.call(4), mock.call(2)]
        assert client.get_pipeline_execution.call_count == 4

    def test_failed_execution_raises_with_step_errors(self):
        operator, client = with_client(
            DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")
        )
        failed_step = PipelineExecutionStepResult(
            step_index=1, step_type="extract", status="failed", error_message="schema invalid"
        )

        with pytest.raises(
            DatalabRequestFailedError, match="ended failed: step 1 \\(extract\\): schema invalid"
        ) as info:
            operator.finish(execution(status="failed", steps=[failed_step]))

        assert isinstance(info.value, AirflowFailException)

    @pytest.mark.parametrize("status", ["running", "queued"])
    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabWaitTimeoutError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_unfinished_execution_times_out(self, durable, expected, status):
        operator, _ = with_client(
            DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")
        )
        operator.durable = durable

        with pytest.raises(expected, match=f"still {status}"):
            operator.finish(execution(status=status))

    @pytest.mark.parametrize(("durable", "expected"), WRITE_FAILURE_OUTCOMES)
    @fail_writing_output(DatalabRunPipelineOperator)
    def test_writing_the_last_step_result_fails(self, durable, expected):
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", output_path="memory://out/r.json"
            )
        )
        operator.durable = durable
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution(
            steps=[PipelineExecutionStepResult(step_index=0, step_type="extract", status="completed")]
        )
        client.get_step_result.return_value = {"total": 12}

        with pytest.raises(expected, match="denied"):
            operator.execute({})

    def test_output_path_gets_the_last_step_result(self):
        destination = ObjectStoragePath("memory://results/pipeline.json")
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", output_path=destination
            )
        )
        steps = [
            PipelineExecutionStepResult(step_index=0, step_type="convert", status="completed"),
            PipelineExecutionStepResult(step_index=1, step_type="extract", status="completed"),
        ]
        client.get_step_result.return_value = {"total": 12}

        output = operator.finish(execution(steps=steps))

        client.get_step_result.assert_called_once_with("pex_1", 1)
        assert json.loads(destination.read_text()) == {"total": 12}
        assert output["output_path"] == str(destination)

    @pytest.mark.parametrize(
        ("status", "active", "succeeded"),
        [
            ("pending", True, False),
            ("running", True, False),
            pytest.param("queued", True, False, id="unknown-status"),
            ("not_found", False, False),
            ("completed", False, True),
            ("needs_review", False, True),
            ("completed_with_errors", False, False),
            ("failed", False, False),
        ],
    )
    def test_execution_status_maps_to_resume_decision(self, status, active, succeeded):
        operator = DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")

        assert (operator.is_job_active(status), operator.is_job_succeeded(status)) == (active, succeeded)

    @requires_task_state_store
    def test_retry_reconnects_to_a_running_execution(self):
        operator, client = with_client(
            DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")
        )
        client.get_pipeline_execution.side_effect = [execution(status="running"), execution()]

        operator.execute({"task_state_store": FakeTaskStateStore(datalab_pipeline_execution_id="pex_1")})

        client.run_pipeline.assert_not_called()


class TestDeferrable:
    @time_machine.travel(NOW, tick=False)
    def test_submits_stores_the_check_url_and_defers_without_downloading(self):
        operator, client = with_client(
            DatalabConvertOperator(
                task_id="t", file_url="https://x", deferrable=True, poll_interval=7, wait_timeout=600
            )
        )
        client.submit_convert.return_value = SUBMITTED
        store = FakeTaskStateStore()

        with pytest.raises(TaskDeferred) as info:
            operator.execute({"task_state_store": store})

        trigger = info.value.trigger
        assert isinstance(trigger, DatalabRequestTrigger)
        assert (trigger.check_url, trigger.datalab_conn_id, trigger.poll_interval) == (
            CHECK_URL,
            "datalab_default",
            7,
        )
        assert trigger.end_time == NOW + 600
        assert info.value.method_name == "execute_complete"
        assert info.value.timeout == timedelta(seconds=600) + timedelta(hours=1)
        if AIRFLOW_V_3_3_PLUS:
            assert store.get("datalab_check_url") == CHECK_URL
        client.get_result.assert_not_called()
        client.check_status.assert_not_called()

    @requires_task_state_store
    def test_retry_defers_on_the_running_request_without_submitting(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        client.check_status.return_value = RequestStatus(
            request_id="req-1", check_url=CHECK_URL, status="processing"
        )

        with pytest.raises(TaskDeferred) as info:
            operator.execute({"task_state_store": FakeTaskStateStore(datalab_check_url=CHECK_URL)})

        assert info.value.trigger.check_url == CHECK_URL
        client.submit_convert.assert_not_called()

    @requires_task_state_store
    def test_retry_takes_the_result_of_a_finished_request_without_deferring(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        client.check_status.return_value = RequestStatus(
            request_id="req-1", check_url=CHECK_URL, status="complete", success=True
        )
        client.get_result.return_value = conversion()

        output = operator.execute({"task_state_store": FakeTaskStateStore(datalab_check_url=CHECK_URL)})

        assert output["content"] == "# Report"
        client.submit_convert.assert_not_called()

    def test_execute_complete_downloads_the_result_once(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        client.get_result.return_value = conversion()

        output = operator.execute_complete(
            {}, {"status": "done", "external_id": CHECK_URL, "message": "done", "success": True}
        )

        assert output["content"] == "# Report"
        client.get_result.assert_called_once_with(CHECK_URL, max_polls=17280, poll_interval=5)

    def test_execute_complete_raises_when_the_request_failed(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        client.get_result.return_value = conversion(success=False, error="bad page", markdown=None)

        with pytest.raises(DatalabRequestFailedError, match="bad page"):
            operator.execute_complete({}, {"status": "done", "external_id": CHECK_URL, "message": "done"})

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            pytest.param("failed", DatalabRequestFailedError, id="failed"),
            pytest.param("error", AirflowFailException, id="error"),
            pytest.param("not_found", DatalabResultNotFoundError, id="not-found"),
        ],
    )
    def test_execute_complete_raises_without_downloading_on_a_failure_event(self, status, expected):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        event = {"status": status, "external_id": CHECK_URL, "message": "boom"}

        with pytest.raises(expected, match="boom") as info:
            operator.execute_complete({}, event)

        assert isinstance(info.value, AirflowFailException)
        client.get_result.assert_not_called()

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabWaitTimeoutError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_timeout_event_is_handled_like_a_wait_timeout_on_the_worker(self, durable, expected):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        operator.durable = durable
        event = {"status": "timeout", "external_id": CHECK_URL, "message": "still running"}

        with pytest.raises(expected, match="still running") as info:
            operator.execute_complete({}, event)

        assert isinstance(info.value, AirflowFailException) is not durable
        client.get_result.assert_not_called()

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param("Trigger timeout", id="airflow-3"),
            pytest.param("Trigger/execution timeout", id="airflow-2"),
        ],
    )
    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabWaitTimeoutError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_deferral_timeout_is_handled_like_a_wait_timeout(self, durable, expected, error):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        operator.durable = durable

        with pytest.raises(expected, match="deferral timeout fired") as info:
            operator.resume_execution("__fail__", {"error": error}, {})

        assert isinstance(info.value, AirflowFailException) is not durable
        client.get_result.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 2.11 sends a literal string")
    def test_deferral_timeout_errors_include_the_one_core_sends(self):
        from airflow.sdk.bases.operator import TriggerFailureReason

        assert TriggerFailureReason.TRIGGER_TIMEOUT in _DEFERRAL_TIMEOUT_ERRORS

    @pytest.mark.parametrize(
        "durable", [pytest.param(True, id="retry-reconnects"), pytest.param(False, id="retry-would-resubmit")]
    )
    def test_trigger_failure_is_retried_only_when_a_retry_reconnects(self, durable):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        operator.durable = durable

        with pytest.raises(AirflowException, match="Trigger failure") as info:
            operator.resume_execution("__fail__", {"error": "Trigger failure", "traceback": ["boom"]}, {})

        assert isinstance(info.value, AirflowFailException) is not durable
        client.get_result.assert_not_called()

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, DatalabServerError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_retryable_error_fetching_the_result_is_retried_only_when_a_retry_reconnects(
        self, durable, expected
    ):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        operator.durable = durable
        client.get_result.side_effect = DatalabServerError("Service unavailable", 503)
        event = {"status": "done", "external_id": CHECK_URL, "message": "done"}

        with pytest.raises(expected, match="Service unavailable"):
            operator.execute_complete({}, event)

    def test_pipeline_defers_on_the_execution_and_completes_with_its_summary(self):
        operator, client = with_client(
            DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x", deferrable=True)
        )
        client.run_pipeline.return_value = execution(status="pending")

        with pytest.raises(TaskDeferred) as info:
            operator.execute({})

        trigger = info.value.trigger
        assert isinstance(trigger, DatalabPipelineTrigger)
        assert trigger.execution_id == "pex_1"
        client.get_pipeline_execution.assert_not_called()

        client.get_pipeline_execution.return_value = execution()
        output = operator.execute_complete(
            {}, {"status": "done", "external_id": "pex_1", "message": "done", "pipeline_status": "completed"}
        )

        assert output["status"] == "completed"
        client.get_pipeline_execution.assert_called_once_with("pex_1")


UPLOADED = UploadedFileMetadata(
    file_id=42,
    original_filename="a.pdf",
    content_type="application/pdf",
    reference="datalab://file-abc",
    upload_status="completed",
)


def with_upload_client(operator, **kwargs):
    operator, client = with_client(operator, **kwargs)
    client.upload_files.return_value = UPLOADED
    return operator, client


class TestDirectUpload:
    @pytest.mark.parametrize(
        ("options", "direct_upload", "expected_location"),
        [
            pytest.param({"processing_location": "eu"}, False, "eu", id="processing-location"),
            pytest.param({}, True, None, id="direct-upload-extra"),
            pytest.param({"processing_location": "us"}, True, "us", id="both"),
        ],
    )
    def test_file_path_is_uploaded_then_submitted_as_its_reference(
        self, options, direct_upload, expected_location
    ):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf", options=options),
            direct_upload=direct_upload,
        )
        client.submit_convert.return_value = SUBMITTED

        operator.submit_job({})

        client.upload_files.assert_called_once_with("/data/a.pdf", processing_location=expected_location)
        kwargs = client.submit_convert.call_args.kwargs
        assert (kwargs["file_path"], kwargs["file_url"]) == (None, "datalab://file-abc")
        assert kwargs["options"].processing_location == expected_location

    def test_file_path_is_sent_with_the_request_by_default(self):
        operator, client = with_upload_client(DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"))
        client.submit_convert.return_value = SUBMITTED

        operator.submit_job({})

        client.upload_files.assert_not_called()
        assert client.submit_convert.call_args.kwargs["file_path"] == "/data/a.pdf"

    def test_file_url_is_never_uploaded(self):
        operator, client = with_upload_client(
            DatalabConvertOperator(
                task_id="t", file_url="https://x/a.pdf", options={"processing_location": "eu"}
            ),
            direct_upload=True,
        )
        client.submit_convert.return_value = SUBMITTED

        operator.submit_job({})

        client.upload_files.assert_not_called()
        assert client.submit_convert.call_args.kwargs["file_url"] == "https://x/a.pdf"

    def test_upload_is_deleted_after_the_result_is_downloaded(self):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion()

        output = operator.execute({})

        assert output["content"] == "# Report"
        names = [c[0] for c in client.mock_calls]
        assert names.index("delete_file") > names.index("get_result")
        client.delete_file.assert_called_once_with(42)

    def test_upload_is_deleted_when_the_request_failed(self):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion(success=False, error="bad page", markdown=None)

        with pytest.raises(DatalabRequestFailedError):
            operator.execute({})

        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize("durable", [True, False])
    def test_upload_is_kept_while_the_request_may_still_run(self, durable):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        operator.durable = durable
        client.submit_convert.return_value = SUBMITTED
        client.get_result.side_effect = DatalabPollingTimeoutError("still running", status="processing")

        with pytest.raises((DatalabWaitTimeoutError, AirflowFailException), match="still running"):
            operator.execute({})

        client.delete_file.assert_not_called()

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(DatalabRateLimitError("slow down", status_code=429), id="429"),
            pytest.param(DatalabAPIError("bad request", status_code=400), id="400"),
            pytest.param(DatalabAuthenticationError("forbidden", status_code=403), id="403"),
            pytest.param(DatalabAPIError("unprocessable", status_code=422), id="422"),
            pytest.param(DatalabValidationError("page_schema or schema_id is required"), id="validation"),
        ],
    )
    def test_upload_is_deleted_when_the_api_did_not_accept_the_request(self, error):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.side_effect = error

        with pytest.raises((type(error), AirflowFailException)):
            operator.execute({})

        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(DatalabServerError("bad gateway", status_code=502), id="502"),
            pytest.param(DatalabAPIError("request timeout", status_code=408), id="408"),
            pytest.param(DatalabAPIError("conflict", status_code=409), id="409"),
            pytest.param(DatalabAPIError("connection reset"), id="no-response"),
        ],
    )
    def test_upload_is_kept_when_the_api_may_have_accepted_the_request(self, error):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        error._retryable = False
        client.submit_convert.side_effect = error

        with pytest.raises(AirflowFailException):
            operator.execute({})

        client.delete_file.assert_not_called()

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(DatalabProcessingError("page quota exceeded", status_code=429), id="processing"),
            pytest.param(DatalabNotFoundError("gone", status_code=404), id="not-found"),
            pytest.param(DatalabTransferTimeoutError("slow download"), id="transfer-timeout"),
        ],
    )
    def test_upload_is_deleted_when_the_sdk_says_the_request_ended(self, error):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.return_value = SUBMITTED
        client.get_result.side_effect = error

        with pytest.raises(AirflowFailException):
            operator.execute({})

        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize(("durable", "expected"), WRITE_FAILURE_OUTCOMES)
    @fail_writing_output(DatalabConvertOperator)
    def test_writing_the_finished_result_fails_and_deletes_the_upload(self, durable, expected):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf", output_path="memory://out/r.json"),
            direct_upload=True,
        )
        operator.durable = durable
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion()

        with pytest.raises(expected, match="denied"):
            operator.execute({})

        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize(("durable", "expected"), WRITE_FAILURE_OUTCOMES)
    @fail_writing_output(DatalabConvertOperator)
    def test_writing_the_result_after_deferring_fails_and_deletes_the_upload(self, durable, expected):
        operator, client = with_client(
            DatalabConvertOperator(
                task_id="t", file_path="/data/a.pdf", output_path="memory://out/r.json", deferrable=True
            )
        )
        operator.durable = durable
        client.get_result.return_value = conversion()
        event = {"status": "done", "external_id": CHECK_URL, "message": "done", "success": True}

        with pytest.raises(expected, match="denied"):
            operator.execute_complete({}, event, uploaded_file_id=42)

        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize(
        ("retryable", "raised"),
        [
            pytest.param(True, DatalabFileError, id="retryable"),
            pytest.param(False, AirflowFailException, id="final"),
        ],
    )
    def test_failed_upload_follows_the_sdk_on_retrying(self, retryable, raised):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        error = DatalabFileError("Failed to upload file to storage: reset")
        error._retryable = retryable
        client.upload_files.side_effect = error

        with pytest.raises(raised):
            operator.execute({})

        client.submit_convert.assert_not_called()

    @pytest.mark.parametrize("undeleted_file_id", [7, None], ids=["left", "deleted-by-sdk"])
    def test_partial_upload_is_reported_unless_the_sdk_deleted_it(self, operator_log, undeleted_file_id):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        error = DatalabFileError("Failed to upload file to storage: reset")
        error.undeleted_file_id = undeleted_file_id
        client.upload_files.side_effect = error

        with pytest.raises(AirflowFailException):
            operator.execute({})

        reported = [c for c in operator_log.warning.call_args_list if 7 in c.args]
        assert bool(reported) is (undeleted_file_id is not None)
        client.delete_file.assert_not_called()

    def test_unsuccessful_delete_is_reported_with_the_file_id(self, operator_log):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion()
        client.delete_file.return_value = {"success": False, "message": "file is in a collection"}

        operator.execute({})

        assert operator_log.warning.call_args.args[1:] == (42, "file is in a collection", 42)

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(DatalabServerError("unavailable", status_code=503), id="api-error"),
            # The SDK reads an empty response body as None.
            pytest.param(
                AttributeError("'NoneType' object has no attribute 'get'"), id="unreadable-response"
            ),
        ],
    )
    def test_failed_delete_does_not_fail_the_task(self, error):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"), direct_upload=True
        )
        client.submit_convert.return_value = SUBMITTED
        client.get_result.return_value = conversion()
        client.delete_file.side_effect = error

        assert operator.execute({})["content"] == "# Report"

    def test_pipeline_uploads_and_runs_in_the_same_region(self):
        operator, client = with_upload_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_path="/data/a.pdf", processing_location="eu"
            )
        )
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution()

        operator.execute({})

        client.upload_files.assert_called_once_with("/data/a.pdf", processing_location="eu")
        kwargs = client.run_pipeline.call_args.kwargs
        assert (kwargs["file_path"], kwargs["file_url"], kwargs["processing_location"]) == (
            None,
            "datalab://file-abc",
            "eu",
        )
        client.delete_file.assert_called_once_with(42)

    def test_pipeline_sends_processing_location_with_a_file_url(self):
        operator, client = with_upload_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x/a.pdf", processing_location="eu"
            )
        )
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution()

        operator.execute({})

        client.upload_files.assert_not_called()
        assert client.run_pipeline.call_args.kwargs["processing_location"] == "eu"

    def test_pipeline_sends_an_empty_processing_location_as_none(self):
        operator, client = with_upload_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_path="/data/a.pdf", processing_location=""
            )
        )
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution()

        operator.execute({})

        client.upload_files.assert_not_called()
        assert client.run_pipeline.call_args.kwargs["processing_location"] is None

    @mock.patch.object(
        DatalabConvertOperator, "persist_job_id", autospec=True, side_effect=OSError("state store down")
    )
    def test_upload_is_reported_when_storing_the_job_fails_before_deferring(self, _, operator_log):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf", deferrable=True),
            direct_upload=True,
        )
        client.submit_convert.return_value = SUBMITTED

        with pytest.raises(OSError, match="state store down"):
            operator.execute({})

        client.delete_file.assert_not_called()
        assert operator_log.warning.call_args.args[1:3] == (42, "the Datalab job may still be running")

    def test_deferral_carries_the_upload_to_the_resumed_task(self):
        operator, client = with_upload_client(
            DatalabConvertOperator(task_id="t", file_path="/data/a.pdf", deferrable=True),
            direct_upload=True,
        )
        client.submit_convert.return_value = SUBMITTED

        with pytest.raises(TaskDeferred) as info:
            operator.execute({})

        assert info.value.kwargs == {"uploaded_file_id": 42}
        client.delete_file.assert_not_called()

    def test_deferral_without_an_upload_carries_nothing(self):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=True)
        )
        client.submit_convert.return_value = SUBMITTED

        with pytest.raises(TaskDeferred) as info:
            operator.execute({})

        assert info.value.kwargs is None

    @pytest.mark.parametrize(
        ("status", "raised", "deleted"),
        [
            pytest.param("done", None, True, id="done"),
            pytest.param("failed", DatalabRequestFailedError, True, id="failed"),
            pytest.param("not_found", DatalabResultNotFoundError, True, id="not-found"),
            pytest.param("error", AirflowFailException, False, id="error"),
            pytest.param("timeout", DatalabWaitTimeoutError, False, id="timeout"),
        ],
    )
    def test_execute_complete_deletes_the_upload_once_the_request_finished(self, status, raised, deleted):
        operator, client = with_client(DatalabConvertOperator(task_id="t", file_path="/data/a.pdf"))
        operator.durable = True
        client.get_result.return_value = conversion()
        event = {"status": status, "external_id": CHECK_URL, "message": status}

        if raised is None:
            operator.execute_complete({}, event, uploaded_file_id=42)
        else:
            with pytest.raises(raised):
                operator.execute_complete({}, event, uploaded_file_id=42)

        assert client.delete_file.called is deleted


def durable_upload_operator(deferrable):
    operator, client = with_upload_client(
        DatalabConvertOperator(task_id="t", file_path="/data/a.pdf", deferrable=deferrable),
        direct_upload=True,
    )
    operator.durable = True
    client.submit_convert.return_value = SUBMITTED
    return operator, client


def stored_upload(file_id, external_id=CHECK_URL):
    return {"external_id": external_id, "file_id": file_id}


def request_status(status, success=None):
    return RequestStatus(request_id="req-1", check_url=CHECK_URL, status=status, success=success)


class TestUploadAcrossRetries:
    def test_upload_is_stored_next_to_the_submitted_job(self):
        operator, _ = durable_upload_operator(deferrable=True)
        store = FakeTaskStateStore()

        with pytest.raises(TaskDeferred):
            operator.execute({"task_state_store": store})

        assert (store.get("datalab_check_url"), store.get("datalab_upload")) == (
            CHECK_URL,
            stored_upload(42),
        )

    def test_upload_is_not_stored_when_a_retry_cannot_reconnect(self):
        operator, client = durable_upload_operator(deferrable=True)
        operator.durable = False
        store = FakeTaskStateStore(datalab_upload=stored_upload(7))

        with pytest.raises(TaskDeferred) as info:
            operator.execute({"task_state_store": store})

        assert info.value.kwargs == {"uploaded_file_id": 42}
        assert (store.get("datalab_check_url"), store.get("datalab_upload")) == (
            None,
            stored_upload(7),
        )
        client.delete_file.assert_not_called()

    @requires_task_state_store
    def test_retry_that_reconnects_deletes_the_earlier_upload_once_the_job_finishes(self):
        operator, client = durable_upload_operator(deferrable=False)
        client.check_status.return_value = request_status("processing")
        client.get_result.return_value = conversion()
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))

        operator.execute({"task_state_store": store})

        client.submit_convert.assert_not_called()
        client.delete_file.assert_called_once_with(42)
        assert "datalab_upload" not in store.values

    @requires_task_state_store
    def test_deferred_retry_that_reconnects_carries_the_earlier_upload(self):
        operator, client = durable_upload_operator(deferrable=True)
        client.check_status.return_value = request_status("processing")
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))

        with pytest.raises(TaskDeferred) as info:
            operator.execute({"task_state_store": store})

        client.submit_convert.assert_not_called()
        assert info.value.kwargs == {"uploaded_file_id": 42}
        client.delete_file.assert_not_called()

    def test_execute_complete_forgets_the_upload_it_deletes(self):
        operator, client = durable_upload_operator(deferrable=True)
        client.get_result.return_value = conversion()
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))
        event = {"status": "done", "external_id": CHECK_URL, "message": "done", "success": True}

        operator.execute_complete({"task_state_store": store}, event, uploaded_file_id=42)

        client.delete_file.assert_called_once_with(42)
        assert "datalab_upload" not in store.values

    @requires_task_state_store
    def test_deferred_retry_deletes_the_earlier_upload_of_a_finished_job(self):
        operator, client = durable_upload_operator(deferrable=True)
        client.check_status.return_value = request_status("complete", success=True)
        client.get_result.return_value = conversion()
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))

        output = operator.execute({"task_state_store": store})

        assert output["content"] == "# Report"
        client.delete_file.assert_called_once_with(42)
        assert "datalab_upload" not in store.values

    @requires_task_state_store
    def test_resubmitting_deletes_the_upload_of_the_ended_job(self):
        operator, client = durable_upload_operator(deferrable=True)
        client.check_status.return_value = request_status("complete", success=False)
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(7))

        with pytest.raises(TaskDeferred) as info:
            operator.execute({"task_state_store": store})

        client.delete_file.assert_called_once_with(7)
        client.submit_convert.assert_called_once()
        assert info.value.kwargs == {"uploaded_file_id": 42}
        assert (store.get("datalab_check_url"), store.get("datalab_upload")) == (
            CHECK_URL,
            stored_upload(42),
        )

    @requires_task_state_store
    @pytest.mark.parametrize(
        "stored_job",
        [
            pytest.param({}, id="no-job-stored"),
            # The earlier try submitted a job to replace the failed one, but stopped before storing it.
            pytest.param({"datalab_check_url": CHECK_URL}, id="replaced-job-stored"),
        ],
    )
    def test_resubmitting_keeps_an_upload_whose_job_was_never_stored(self, operator_log, stored_job):
        operator, client = durable_upload_operator(deferrable=True)
        client.check_status.return_value = request_status("complete", success=False)
        store = FakeTaskStateStore(
            datalab_upload=stored_upload(7, "https://www.datalab.to/api/v1/convert/req-2"),
            **stored_job,
        )

        with pytest.raises(TaskDeferred):
            operator.execute({"task_state_store": store})

        client.delete_file.assert_not_called()
        assert operator_log.warning.call_args_list[0].args[1:3] == (
            7,
            "an earlier try may have submitted a Datalab job that uses it",
        )
        assert (store.get("datalab_check_url"), store.get("datalab_upload")) == (
            CHECK_URL,
            stored_upload(42),
        )

    @mock.patch.object(FakeTaskStateStore, "delete", autospec=True, side_effect=OSError("store down"))
    @fail_writing_output(DatalabConvertOperator)
    def test_failing_to_forget_the_upload_still_deletes_it_and_keeps_the_error(self, _, operator_log):
        operator, client = with_client(
            DatalabConvertOperator(
                task_id="t", file_path="/data/a.pdf", output_path="memory://out/r.json", deferrable=True
            )
        )
        operator.durable = True
        client.get_result.return_value = conversion()
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))
        event = {"status": "done", "external_id": CHECK_URL, "message": "done", "success": True}

        with pytest.raises(PermissionError, match="denied"):
            operator.execute_complete({"task_state_store": store}, event, uploaded_file_id=42)

        client.delete_file.assert_called_once_with(42)
        assert "store down" in str(operator_log.warning.call_args.args[1])

    def test_pipeline_stores_its_upload_next_to_the_execution(self):
        operator, client = with_upload_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_path="/data/a.pdf", deferrable=True
            ),
            direct_upload=True,
        )
        operator.durable = True
        client.run_pipeline.return_value = execution(status="pending")
        store = FakeTaskStateStore()

        with pytest.raises(TaskDeferred):
            operator.execute({"task_state_store": store})

        assert (store.get("datalab_pipeline_execution_id"), store.get("datalab_upload")) == (
            "pex_1",
            stored_upload(42, "pex_1"),
        )


DISK_FULL = OSError(28, "No space left on device")


class TestStagingTheResult:
    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, OSError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    def test_document_result_that_cannot_be_streamed_to_disk(self, durable, expected):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", output_path="memory://out/r.json")
        )
        operator.durable = durable
        client.submit_convert.return_value = SUBMITTED
        client.get_result.side_effect = DISK_FULL

        with pytest.raises(expected, match="No space left on device"):
            operator.execute({})

    @pytest.mark.parametrize(
        ("durable", "expected"),
        [
            pytest.param(True, OSError, id="retry-reconnects"),
            pytest.param(False, AirflowFailException, id="retry-would-resubmit"),
        ],
    )
    @mock.patch("airflow.providers.datalab.operators.datalab.tempfile", autospec=True)
    def test_pipeline_result_that_cannot_be_staged(self, mock_tempfile, durable, expected):
        mock_tempfile.TemporaryDirectory.side_effect = DISK_FULL
        operator, client = with_client(
            DatalabRunPipelineOperator(
                task_id="t", pipeline_id="pl_1", file_url="https://x", output_path="memory://out/r.json"
            )
        )
        operator.durable = durable
        client.run_pipeline.return_value = execution(status="pending")
        client.get_pipeline_execution.return_value = execution(
            steps=[PipelineExecutionStepResult(step_index=0, step_type="extract", status="completed")]
        )
        client.get_step_result.return_value = {"total": 12}

        with pytest.raises(expected, match="No space left on device"):
            operator.execute({})


def fail_storing_the_upload(store, key, value, **kwargs):
    if key == "datalab_upload":
        raise OSError("store down")
    store.values[key] = value


class TestUploadEdgeCases:
    @mock.patch.object(FakeTaskStateStore, "set", autospec=True, side_effect=fail_storing_the_upload)
    def test_failing_to_store_the_upload_still_stores_the_job(self, _, operator_log):
        operator, _ = durable_upload_operator(deferrable=True)
        store = FakeTaskStateStore()

        with pytest.raises(TaskDeferred):
            operator.execute({"task_state_store": store})

        assert store.get("datalab_check_url") == CHECK_URL
        warning = operator_log.warning.call_args.args
        assert (warning[1], str(warning[2])) == (42, "store down")

    def test_deferred_retry_deletes_the_upload_of_a_job_that_failed_processing(self):
        operator, client = durable_upload_operator(deferrable=True)
        client.check_status.side_effect = DatalabProcessingError("Processing failed: bad page", 200)
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL, datalab_upload=stored_upload(42))

        with pytest.raises((DatalabProcessingError, AirflowFailException), match="bad page"):
            operator.execute({"task_state_store": store})

        client.delete_file.assert_called_once_with(42)
        client.submit_convert.assert_not_called()


class TestExecutionTimeout:
    @pytest.mark.parametrize("pipeline", [False, True])
    @pytest.mark.parametrize("durable", [False, pytest.param(True, marks=requires_task_state_store)])
    def test_timeout_while_waiting_retries_only_with_a_stored_job(self, pipeline, durable):
        error = AirflowTaskTimeout("time is up")
        if pipeline:
            operator, client = with_client(
                DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")
            )
            client.run_pipeline.return_value = execution(status="pending")
            client.get_pipeline_execution.side_effect = error
        else:
            operator, client = with_client(DatalabConvertOperator(task_id="t", file_url="https://x"))
            client.submit_convert.return_value = SUBMITTED
            client.get_result.side_effect = error
        operator.durable = durable
        store = FakeTaskStateStore()

        with pytest.raises(AirflowTaskTimeout if durable else AirflowFailException) as info:
            operator.execute({"task_state_store": store})

        if durable:
            assert info.value is error
            assert store.get(operator.external_id_key) == ("pex_1" if pipeline else CHECK_URL)
        else:
            assert info.value.__cause__ is error

    @pytest.mark.parametrize("cleanup", [False, True])
    @pytest.mark.parametrize("durable", [False, True])
    def test_timeout_after_deferral(self, cleanup, durable):
        operator, client = durable_upload_operator(deferrable=True)
        operator.durable = durable
        error = AirflowTaskTimeout("time is up")
        if cleanup:
            client.get_result.return_value = conversion()
            client.delete_file.side_effect = error
        else:
            client.get_result.side_effect = error
        event = {"status": "done", "external_id": CHECK_URL, "message": "done"}
        store = FakeTaskStateStore(datalab_check_url=CHECK_URL)

        with pytest.raises(AirflowTaskTimeout if durable else AirflowFailException) as info:
            operator.execute_complete({"task_state_store": store}, event, uploaded_file_id=42)

        assert (info.value if durable else info.value.__cause__) is error
        client.delete_file.assert_called_once_with(42)

    @pytest.mark.parametrize("deferrable", [False, True])
    def test_timeout_before_submission_can_retry(self, deferrable):
        operator, client = durable_upload_operator(deferrable)
        operator.durable = False
        client.upload_files.side_effect = AirflowTaskTimeout("upload interrupted")

        with pytest.raises(AirflowTaskTimeout, match="upload interrupted"):
            operator.execute({})

        client.submit_convert.assert_not_called()

    @pytest.mark.parametrize("pipeline", [False, True])
    def test_timeout_during_submission_cannot_retry_even_with_a_state_store(self, pipeline):
        error = AirflowTaskTimeout("submission interrupted")
        if pipeline:
            operator, client = with_client(
                DatalabRunPipelineOperator(task_id="t", pipeline_id="pl_1", file_url="https://x")
            )
            client.run_pipeline.side_effect = error
        else:
            operator, client = durable_upload_operator(deferrable=True)
            client.submit_convert.side_effect = error

        with pytest.raises(AirflowFailException) as info:
            operator.execute({"task_state_store": FakeTaskStateStore()})

        assert info.value.__cause__ is error
        client.delete_file.assert_not_called()

    @requires_task_state_store
    @pytest.mark.parametrize("deferrable", [False, True])
    @mock.patch.object(FakeTaskStateStore, "set", autospec=True, side_effect=AirflowTaskTimeout("storing ID"))
    def test_timeout_persisting_job_cannot_retry(self, _, deferrable):
        operator, client = with_client(
            DatalabConvertOperator(task_id="t", file_url="https://x", deferrable=deferrable)
        )
        client.submit_convert.return_value = SUBMITTED

        with pytest.raises(AirflowFailException) as info:
            operator.execute({"task_state_store": FakeTaskStateStore()})

        assert isinstance(info.value.__cause__, AirflowTaskTimeout)

    @pytest.mark.parametrize("durable", [False, pytest.param(True, marks=requires_task_state_store)])
    @mock.patch.object(
        DatalabConvertOperator, "build_trigger", autospec=True, side_effect=AirflowTaskTimeout()
    )
    def test_timeout_handing_off_to_trigger(self, _, durable):
        operator, _client = durable_upload_operator(deferrable=True)
        operator.durable = durable
        store = FakeTaskStateStore()

        with pytest.raises(AirflowTaskTimeout if durable else AirflowFailException):
            operator.execute({"task_state_store": store})

        assert store.get(operator.external_id_key) == (CHECK_URL if durable else None)

    @mock.patch.object(BaseOperator, "resume_execution", autospec=True, side_effect=AirflowTaskTimeout())
    def test_timeout_handling_trigger_failure_cannot_resubmit(self, _):
        operator, _client = durable_upload_operator(deferrable=True)
        operator.durable = False

        with pytest.raises(AirflowFailException) as info:
            operator.resume_execution("__fail__", {"error": "Trigger failure"}, {})

        assert isinstance(info.value.__cause__, AirflowTaskTimeout)
