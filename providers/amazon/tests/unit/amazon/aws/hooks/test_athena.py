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

import io
import json
import logging
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import ANY
from urllib.parse import urlsplit

import pytest
from botocore.awsrequest import AWSResponse
from botocore.exceptions import IncompleteReadError
from botocore.httpsession import URLLib3Session
from botocore.response import StreamingBody
from moto import mock_aws
from urllib3.response import HTTPResponse

from airflow.providers.amazon.aws.exceptions import (
    AthenaQueryNotSucceededError,
    WaiterMaxAttemptsError,
    WaiterTerminalFailure,
)
from airflow.providers.amazon.aws.hooks.athena import (
    ARROW_STREAM_CONTENT_TYPE,
    MULTI_LINE_QUERY_LOG_PREFIX,
    AthenaHook,
    query_params_to_string,
)
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

if TYPE_CHECKING:
    import pyarrow as pa

MULTILINE_QUERY = """
SELECT * FROM TEST_TABLE
WHERE Success='True';"""

MOCK_DATA = {
    "query": "SELECT * FROM TEST_TABLE",
    "database": "TEST_DATABASE",
    "output_location": "s3://test_s3_bucket/",
    "client_request_token": "eac427d0-1c6d-4dfb-96aa-2835d3ac6595",
    "workgroup": "primary",
    "query_execution_id": "eac427d0-1c6d-4dfb-96aa-2835d3ac6595",
    "next_token_id": "eac427d0-1c6d-4dfb-96aa-2835d3ac6595",
    "max_items": 1000,
    "code_block": "print('hello spark')",
    "calculation_execution_id": "calc-123456",
    "session_id": "session-123456",
    "description": "spark-calc",
}

mock_query_context = {"Database": MOCK_DATA["database"]}
mock_result_configuration = {"OutputLocation": MOCK_DATA["output_location"]}

MOCK_RUNNING_QUERY_EXECUTION = {"QueryExecution": {"Status": {"State": "RUNNING"}}}
MOCK_SUCCEEDED_QUERY_EXECUTION = {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

MOCK_QUERY_EXECUTION = {"QueryExecutionId": MOCK_DATA["query_execution_id"]}

MOCK_QUERY_EXECUTION_OUTPUT = {
    "QueryExecution": {
        "QueryExecutionId": MOCK_DATA["query_execution_id"],
        "ResultConfiguration": {"OutputLocation": "s3://test_bucket/test.csv"},
        "Status": {"StateChangeReason": "Terminated by user."},
    }
}

MOCK_CALCULATION_EXECUTION = {"CalculationExecutionId": MOCK_DATA["calculation_execution_id"]}

MOCK_RUNNING_CALC_EXECUTION = {"Status": {"State": "RUNNING"}}
MOCK_SUCCEEDED_CALC_EXECUTION = {"Status": {"State": "COMPLETED"}}

ARROW_READ_METHODS = ["get_query_results_arrow", "get_query_results_arrow_reader"]


def _arrow_ipc_bytes(table: pa.Table, max_chunksize: int | None = None) -> bytes:
    from pyarrow import ipc

    sink = io.BytesIO()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table, max_chunksize=max_chunksize)
    return sink.getvalue()


def _streaming_body(data: bytes) -> tuple[StreamingBody, io.BytesIO]:
    raw = io.BytesIO(data)
    return StreamingBody(raw, len(data)), raw


@pytest.fixture
def pyarrow():
    return pytest.importorskip("pyarrow")


@pytest.fixture
def athena_client():
    with mock.patch.object(AthenaHook, "get_conn", autospec=True) as get_conn:
        client = get_conn.return_value
        model = client.meta.service_model
        model.operation_model.return_value.input_shape.members = {
            "EngineVersion": mock.sentinel.engine_version
        }
        model.operation_names = ["StartQueryExecution", "GetQueryResultStream"]
        yield client


@mock.patch.object(URLLib3Session, "send", autospec=True)
def test_run_query_and_read_arrow_with_athena_client(send, pyarrow):
    hook = AthenaHook(aws_conn_id=None, region_name="us-west-2")
    model = hook.get_conn().meta.service_model
    if (
        "EngineVersion" not in model.operation_model("StartQueryExecution").input_shape.members
        or "GetQueryResultStream" not in model.operation_names
    ):
        pytest.skip("Requires EngineVersion and GetQueryResultStream, bundled with botocore 1.44.17.")

    table = pyarrow.table({"id": pyarrow.array([1, None], type=pyarrow.int32())})
    query_id = MOCK_DATA["query_execution_id"]
    query_path = f"/query-executions/{query_id}"

    def response(path, body, content_type="application/json"):
        headers = {"content-type": content_type, "content-length": str(len(body))}
        raw = HTTPResponse(body=io.BytesIO(body), headers=headers, preload_content=False)
        return AWSResponse(f"https://athena.us-west-2.amazonaws.com{path}", 200, headers, raw)

    arrow_response = response(
        f"{query_path}/result-stream", _arrow_ipc_bytes(table), ARROW_STREAM_CONTENT_TYPE
    )
    send.side_effect = [
        response("/query-executions", json.dumps(MOCK_QUERY_EXECUTION).encode()),
        response(query_path, json.dumps(MOCK_SUCCEEDED_QUERY_EXECUTION).encode()),
        arrow_response,
    ]

    assert (
        hook.run_query(query=MOCK_DATA["query"], query_context=mock_query_context, engine_version="DuckDB")
        == query_id
    )
    result = hook.get_query_results_arrow(query_id)
    assert result.equals(table)
    assert arrow_response.raw.closed

    requests = [call.args[1] for call in send.call_args_list]
    assert [(request.method, urlsplit(request.url).path) for request in requests] == [
        ("POST", "/query-executions"),
        ("GET", query_path),
        ("GET", f"{query_path}/result-stream"),
    ]
    assert json.loads(requests[0].body)["EngineVersion"] == "DuckDB"


@mock_aws
class TestAthenaHook:
    def setup_method(self, _):
        self.athena = AthenaHook()

    def test_init(self):
        assert self.athena.aws_conn_id == "aws_default"

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_without_token(self, mock_conn):
        mock_conn.return_value.start_query_execution.return_value = MOCK_QUERY_EXECUTION
        result = self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
        )
        expected_call_params = {
            "QueryString": MOCK_DATA["query"],
            "QueryExecutionContext": mock_query_context,
            "ResultConfiguration": mock_result_configuration,
            "WorkGroup": MOCK_DATA["workgroup"],
        }
        mock_conn.return_value.start_query_execution.assert_called_with(**expected_call_params)
        assert result == MOCK_DATA["query_execution_id"]

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_with_token(self, mock_conn):
        mock_conn.return_value.start_query_execution.return_value = MOCK_QUERY_EXECUTION
        result = self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
            client_request_token=MOCK_DATA["client_request_token"],
        )
        expected_call_params = {
            "QueryString": MOCK_DATA["query"],
            "QueryExecutionContext": mock_query_context,
            "ResultConfiguration": mock_result_configuration,
            "ClientRequestToken": MOCK_DATA["client_request_token"],
            "WorkGroup": MOCK_DATA["workgroup"],
        }
        mock_conn.return_value.start_query_execution.assert_called_with(**expected_call_params)
        assert result == MOCK_DATA["query_execution_id"]

    @pytest.mark.parametrize(
        "extra_kwargs",
        [
            pytest.param({}, id="omitted"),
            pytest.param({"result_configuration": {}}, id="empty-dict"),
        ],
    )
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_omits_unset_result_configuration(self, mock_conn, extra_kwargs):
        mock_conn.return_value.start_query_execution.return_value = MOCK_QUERY_EXECUTION
        self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            **extra_kwargs,
        )
        mock_conn.return_value.start_query_execution.assert_called_with(
            QueryString=MOCK_DATA["query"],
            QueryExecutionContext=mock_query_context,
            WorkGroup=MOCK_DATA["workgroup"],
        )

    @pytest.mark.parametrize("engine_version", ["DuckDB", " \tDuckDB\n"], ids=["plain", "padded"])
    def test_hook_run_query_with_engine_version(self, athena_client, engine_version):
        athena_client.start_query_execution.return_value = MOCK_QUERY_EXECUTION
        self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
            engine_version=engine_version,
        )
        athena_client.start_query_execution.assert_called_once_with(
            QueryString=MOCK_DATA["query"],
            QueryExecutionContext=mock_query_context,
            ResultConfiguration=mock_result_configuration,
            WorkGroup=MOCK_DATA["workgroup"],
            EngineVersion="DuckDB",
        )
        athena_client.meta.service_model.operation_model.assert_called_once_with("StartQueryExecution")

    def test_hook_run_query_rejects_override_without_engine_version_in_model(self, athena_client):
        athena_client.meta.service_model.operation_model.return_value.input_shape.members = {}

        with pytest.raises(
            RuntimeError, match="does not support EngineVersion in StartQueryExecution"
        ) as error:
            self.athena.run_query(
                query=MOCK_DATA["query"], query_context=mock_query_context, engine_version="DuckDB"
            )
        athena_client.start_query_execution.assert_not_called()
        assert "pip install --upgrade 'boto3>=1.44.17' 'botocore>=1.44.17'" in str(error.value)

    @pytest.mark.parametrize("engine_version", ["", " \t"], ids=["empty", "whitespace"])
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_rejects_blank_engine_version(self, mock_conn, engine_version):
        with pytest.raises(ValueError, match="engine_version cannot be blank"):
            self.athena.run_query(
                query=MOCK_DATA["query"], query_context=mock_query_context, engine_version=engine_version
            )
        mock_conn.assert_not_called()

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_rejects_non_string_engine_version(self, mock_conn):
        with pytest.raises(TypeError, match="engine_version must be a string or None"):
            self.athena.run_query(
                query=MOCK_DATA["query"], query_context=mock_query_context, engine_version=4
            )
        mock_conn.assert_not_called()

    @pytest.mark.parametrize("end_marker", [True, False], ids=["end-marker", "eof"])
    def test_get_query_results_arrow(self, athena_client, pyarrow, end_marker):
        table = pyarrow.table(
            {"id": pyarrow.array([1, 2], pyarrow.int64()), "name": pyarrow.array(["a", None])}
        )
        data = _arrow_ipc_bytes(table)
        if end_marker:
            body, raw = _streaming_body(data)
        else:
            raw = io.BytesIO(data[:-8])
            body = StreamingBody(raw, None)
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = {
            "Body": body,
            "ContentType": ARROW_STREAM_CONTENT_TYPE,
        }

        result = self.athena.get_query_results_arrow(query_execution_id=MOCK_DATA["query_execution_id"])

        assert result.equals(table)
        assert raw.closed
        athena_client.get_query_result_stream.assert_called_once_with(
            QueryExecutionId=MOCK_DATA["query_execution_id"]
        )

    def test_get_query_results_arrow_reader(self, athena_client, pyarrow):
        table = pyarrow.table({"id": pyarrow.array(range(5), pyarrow.int64())})
        data = _arrow_ipc_bytes(table, max_chunksize=2)
        body, raw = _streaming_body(data)
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = {
            "Body": body,
            "ContentType": ARROW_STREAM_CONTENT_TYPE,
        }

        with self.athena.get_query_results_arrow_reader(
            query_execution_id=MOCK_DATA["query_execution_id"]
        ) as reader:
            assert reader.schema.equals(table.schema)
            first_batch = reader.read_next_batch()
            assert first_batch.num_rows == 2
            assert raw.tell() < len(data)
            assert not raw.closed
            rest = list(reader)

        assert [batch.num_rows for batch in rest] == [2, 1]
        assert pyarrow.Table.from_batches([first_batch, *rest]).equals(table)
        assert raw.closed
        athena_client.get_query_result_stream.assert_called_once_with(
            QueryExecutionId=MOCK_DATA["query_execution_id"]
        )

    @pytest.mark.parametrize("read_batch", [False, True], ids=["no-batches-read", "partial-read"])
    def test_get_query_results_arrow_reader_closes_on_early_exit(self, athena_client, pyarrow, read_batch):
        data = _arrow_ipc_bytes(pyarrow.table({"id": [1, 2]}), max_chunksize=1)
        body, raw = _streaming_body(data)
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = {
            "Body": body,
            "ContentType": ARROW_STREAM_CONTENT_TYPE,
        }

        with self.athena.get_query_results_arrow_reader(MOCK_DATA["query_execution_id"]) as reader:
            if read_batch:
                assert reader.read_next_batch().num_rows == 1
            assert raw.tell() < len(data)

        assert raw.closed

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    @pytest.mark.parametrize(
        ("missing_bytes", "error"),
        [
            pytest.param(8, IncompleteReadError, id="batch-boundary"),
            pytest.param(9, OSError, id="inside-batch"),
        ],
    )
    def test_get_query_results_arrow_with_incomplete_stream(
        self, athena_client, pyarrow, method, missing_bytes, error
    ):
        data = _arrow_ipc_bytes(pyarrow.table({"id": list(range(5))}), max_chunksize=2)
        # Dropping eight bytes removes the end marker. Dropping one more cuts into the final batch.
        raw = io.BytesIO(data[:-missing_bytes])
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = {
            "Body": StreamingBody(raw, len(data)),
            "ContentType": ARROW_STREAM_CONTENT_TYPE,
        }

        with pytest.raises(error):
            self._read_arrow_results(method)
        assert raw.closed

    def _read_arrow_results(self, method: str):
        query_execution_id = MOCK_DATA["query_execution_id"]
        if method == "get_query_results_arrow":
            return self.athena.get_query_results_arrow(query_execution_id)
        with self.athena.get_query_results_arrow_reader(query_execution_id) as reader:
            return reader.read_all()

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    @pytest.mark.parametrize(
        ("status", "state_in_message"),
        [
            pytest.param({"State": "QUEUED"}, "the query is in state QUEUED, not SUCCEEDED.", id="queued"),
            pytest.param({"State": "RUNNING"}, "the query is in state RUNNING, not SUCCEEDED.", id="running"),
            pytest.param(
                {"State": "FAILED", "StateChangeReason": "TABLE_NOT_FOUND: no such table"},
                "the query is in state FAILED, not SUCCEEDED. Reason: TABLE_NOT_FOUND: no such table",
                id="failed",
            ),
            pytest.param(
                {"State": "CANCELLED", "StateChangeReason": "Query was cancelled by user"},
                "the query is in state CANCELLED, not SUCCEEDED. Reason: Query was cancelled by user",
                id="cancelled",
            ),
            pytest.param({}, "the query is in state None, not SUCCEEDED.", id="no-state"),
        ],
    )
    @pytest.mark.usefixtures("pyarrow")
    def test_get_query_results_arrow_with_non_succeeded_query(
        self, athena_client, status, state_in_message, method
    ):
        athena_client.get_query_execution.return_value = {"QueryExecution": {"Status": status}}

        with pytest.raises(AthenaQueryNotSucceededError) as error:
            self._read_arrow_results(method)

        assert str(error.value) == (
            f"Cannot read the results of query execution ID {MOCK_DATA['query_execution_id']} "
            f"as Apache Arrow: {state_in_message}"
        )
        assert error.value.query_execution_id == MOCK_DATA["query_execution_id"]
        assert error.value.state == status.get("State")
        assert error.value.reason == status.get("StateChangeReason")
        athena_client.get_query_result_stream.assert_not_called()

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    @pytest.mark.parametrize("content_type", ["text/csv", None])
    @pytest.mark.usefixtures("pyarrow")
    def test_get_query_results_arrow_other_content_type(self, athena_client, content_type, method):
        body, raw = _streaming_body(b"id,name\n1,a\n")
        response = {"Body": body}
        if content_type:
            response["ContentType"] = content_type
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = response

        with pytest.raises(ValueError, match="not as an Arrow IPC stream"):
            self._read_arrow_results(method)
        assert raw.closed

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    def test_get_query_results_arrow_invalid_stream(self, athena_client, method, pyarrow):
        body, raw = _streaming_body(b"id,name\n1,a\n")
        athena_client.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        athena_client.get_query_result_stream.return_value = {
            "Body": body,
            "ContentType": ARROW_STREAM_CONTENT_TYPE,
        }

        with pytest.raises(pyarrow.ArrowInvalid):
            self._read_arrow_results(method)
        assert raw.closed

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    @pytest.mark.usefixtures("pyarrow")
    def test_get_query_results_arrow_without_stream_operation_in_model(self, athena_client, method):
        athena_client.meta.service_model.operation_names = ["StartQueryExecution"]

        with pytest.raises(RuntimeError, match="does not support GetQueryResultStream") as error:
            self._read_arrow_results(method)
        athena_client.get_query_execution.assert_not_called()
        athena_client.get_query_result_stream.assert_not_called()
        assert "pip install --upgrade 'boto3>=1.44.17' 'botocore>=1.44.17'" in str(error.value)

    @pytest.mark.parametrize("method", ARROW_READ_METHODS)
    @mock.patch.dict("sys.modules", {"pyarrow": None})
    def test_get_query_results_arrow_without_pyarrow(self, athena_client, method):
        with pytest.raises(AirflowOptionalProviderFeatureException, match="pyarrow is required"):
            self._read_arrow_results(method)
        athena_client.get_query_result_stream.assert_not_called()

    @mock.patch.object(AthenaHook, "log", spec=logging.Logger)
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_log_query(self, mock_conn, log):
        self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
        )
        assert self.athena.log.info.call_count == 2

    @mock.patch.object(AthenaHook, "log", spec=logging.Logger)
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_run_query_no_log_query(self, mock_conn, log):
        athena_hook_no_log_query = AthenaHook(log_query=False)
        athena_hook_no_log_query.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
        )
        assert athena_hook_no_log_query.log.info.call_count == 1

    @mock.patch("airflow.providers.amazon.aws.hooks.athena.send_sql_hook_lineage", autospec=True)
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_run_query_hook_lineage(self, mock_conn, mock_send_lineage):
        mock_conn.return_value.start_query_execution.return_value = MOCK_QUERY_EXECUTION
        self.athena.run_query(
            query=MOCK_DATA["query"],
            query_context=mock_query_context,
            result_configuration=mock_result_configuration,
        )
        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.athena
        assert call_kw["sql"] == MOCK_DATA["query"]
        assert call_kw["job_id"] == MOCK_DATA["query_execution_id"]

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_query_results_with_non_succeeded_query(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_RUNNING_QUERY_EXECUTION
        result = self.athena.get_query_results(query_execution_id=MOCK_DATA["query_execution_id"])
        assert result is None

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_query_results_with_default_params(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        self.athena.get_query_results(query_execution_id=MOCK_DATA["query_execution_id"])
        expected_call_params = {"QueryExecutionId": MOCK_DATA["query_execution_id"], "MaxResults": 1000}
        mock_conn.return_value.get_query_results.assert_called_with(**expected_call_params)

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_query_results_with_next_token(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        self.athena.get_query_results(
            query_execution_id=MOCK_DATA["query_execution_id"], next_token_id=MOCK_DATA["next_token_id"]
        )
        expected_call_params = {
            "QueryExecutionId": MOCK_DATA["query_execution_id"],
            "NextToken": MOCK_DATA["next_token_id"],
            "MaxResults": 1000,
        }
        mock_conn.return_value.get_query_results.assert_called_with(**expected_call_params)

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_paginator_with_non_succeeded_query(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_RUNNING_QUERY_EXECUTION
        result = self.athena.get_query_results_paginator(query_execution_id=MOCK_DATA["query_execution_id"])
        assert result is None

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_paginator_with_default_params(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        self.athena.get_query_results_paginator(query_execution_id=MOCK_DATA["query_execution_id"])
        expected_call_params = {
            "QueryExecutionId": MOCK_DATA["query_execution_id"],
            "PaginationConfig": {"MaxItems": None, "PageSize": None, "StartingToken": None},
        }
        mock_conn.return_value.get_paginator.return_value.paginate.assert_called_with(**expected_call_params)

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_paginator_with_pagination_config(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        self.athena.get_query_results_paginator(
            query_execution_id=MOCK_DATA["query_execution_id"],
            max_items=MOCK_DATA["max_items"],
            page_size=MOCK_DATA["max_items"],
            starting_token=MOCK_DATA["next_token_id"],
        )
        expected_call_params = {
            "QueryExecutionId": MOCK_DATA["query_execution_id"],
            "PaginationConfig": {
                "MaxItems": MOCK_DATA["max_items"],
                "PageSize": MOCK_DATA["max_items"],
                "StartingToken": MOCK_DATA["next_token_id"],
            },
        }
        mock_conn.return_value.get_paginator.return_value.paginate.assert_called_with(**expected_call_params)

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_poll_query_when_final(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        result = self.athena.poll_query_status(
            query_execution_id=MOCK_DATA["query_execution_id"], sleep_time=0
        )
        mock_conn.return_value.get_query_execution.assert_called_once()
        assert result == "SUCCEEDED"

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_poll_query_with_timeout(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_RUNNING_QUERY_EXECUTION
        result = self.athena.poll_query_status(
            query_execution_id=MOCK_DATA["query_execution_id"], max_polling_attempts=1, sleep_time=0
        )
        mock_conn.return_value.get_query_execution.assert_called_once()
        assert result == "RUNNING"

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_poll_query_with_exception(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_QUERY_EXECUTION_OUTPUT
        result = self.athena.poll_query_status(
            query_execution_id=MOCK_DATA["query_execution_id"], max_polling_attempts=1, sleep_time=0
        )
        mock_conn.return_value.get_query_execution.assert_called_once()
        assert not result

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_output_location(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_QUERY_EXECUTION_OUTPUT
        result = self.athena.get_output_location(query_execution_id=MOCK_DATA["query_execution_id"])
        assert result == "s3://test_bucket/test.csv"

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_output_location_managed_query_results(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = {
            "QueryExecution": {
                "QueryExecutionId": MOCK_DATA["query_execution_id"],
                "ManagedQueryResultsConfiguration": {"Enabled": True},
            }
        }
        assert self.athena.get_output_location(query_execution_id=MOCK_DATA["query_execution_id"]) is None

    @pytest.mark.parametrize(
        "query_execution",
        [
            pytest.param({"QueryExecutionId": MOCK_DATA["query_execution_id"]}, id="no-result-config"),
            pytest.param(
                {
                    "QueryExecutionId": MOCK_DATA["query_execution_id"],
                    "ManagedQueryResultsConfiguration": {"Enabled": False},
                    "ResultConfiguration": {},
                },
                id="managed-results-disabled",
            ),
        ],
    )
    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_output_location_raises_without_managed_query_results(self, mock_conn, query_execution):
        mock_conn.return_value.get_query_execution.return_value = {"QueryExecution": query_execution}
        with pytest.raises(KeyError):
            self.athena.get_output_location(query_execution_id=MOCK_DATA["query_execution_id"])

    @pytest.mark.parametrize(
        "query_execution_id", [pytest.param("", id="empty-string"), pytest.param(None, id="none")]
    )
    def test_hook_get_output_location_empty_execution_id(self, query_execution_id):
        with pytest.raises(ValueError, match="Invalid Query execution id"):
            self.athena.get_output_location(query_execution_id=query_execution_id)

    @pytest.mark.parametrize("response", [pytest.param({}, id="empty-dict"), pytest.param(None, id="none")])
    def test_hook_get_output_location_no_response(self, response):
        with mock.patch.object(AthenaHook, "get_query_info", return_value=response, autospec=True) as m:
            with pytest.raises(ValueError, match="Unable to get query information"):
                self.athena.get_output_location(query_execution_id="PLACEHOLDER")
            m.assert_called_once_with(ANY, query_execution_id="PLACEHOLDER", use_cache=True)

    def test_hook_get_output_location_invalid_response(self, caplog):
        with mock.patch.object(AthenaHook, "get_query_info", autospec=True) as m:
            m.return_value = {"foo": "bar"}
            caplog.clear()
            caplog.set_level("ERROR")
            with pytest.raises(KeyError):
                self.athena.get_output_location(query_execution_id="PLACEHOLDER")
            assert "Error retrieving OutputLocation" in caplog.text

    @mock.patch.object(AthenaHook, "get_query_info", autospec=True)
    def test_check_query_status_normal(self, mock_get_query_info):
        mock_get_query_info.return_value = MOCK_SUCCEEDED_QUERY_EXECUTION
        state = self.athena.check_query_status(query_execution_id=MOCK_DATA["query_execution_id"])
        assert state == "SUCCEEDED"

    @mock.patch.object(AthenaHook, "get_query_info", autospec=True)
    def test_check_query_status_exception(self, mock_get_query_info):
        mock_get_query_info.return_value = MOCK_QUERY_EXECUTION_OUTPUT
        state = self.athena.check_query_status(query_execution_id=MOCK_DATA["query_execution_id"])
        assert not state

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_query_info_caching(self, mock_conn):
        mock_conn.return_value.get_query_execution.return_value = MOCK_QUERY_EXECUTION_OUTPUT
        self.athena.get_state_change_reason(query_execution_id=MOCK_DATA["query_execution_id"])
        assert not self.athena._AthenaHook__query_results
        # get_output_location uses cache
        self.athena.get_output_location(query_execution_id=MOCK_DATA["query_execution_id"])
        assert MOCK_DATA["query_execution_id"] in self.athena._AthenaHook__query_results
        mock_conn.return_value.get_query_execution.assert_called_with(
            QueryExecutionId=MOCK_DATA["query_execution_id"]
        )
        self.athena.get_state_change_reason(
            query_execution_id=MOCK_DATA["query_execution_id"], use_cache=False
        )
        mock_conn.return_value.get_query_execution.assert_called_with(
            QueryExecutionId=MOCK_DATA["query_execution_id"]
        )

    def test_single_line_query_log_formatting(self):
        params = {
            "QueryString": MOCK_DATA["query"],
            "QueryExecutionContext": {"Database": MOCK_DATA["database"]},
            "ResultConfiguration": {"OutputLocation": MOCK_DATA["output_location"]},
            "WorkGroup": MOCK_DATA["workgroup"],
        }

        result = query_params_to_string(params)

        assert isinstance(result, str)
        assert result.count("\n") == len(params.keys())

    def test_multi_line_query_log_formatting(self):
        params = {
            "QueryString": MULTILINE_QUERY,
            "QueryExecutionContext": {"Database": MOCK_DATA["database"]},
            "ResultConfiguration": {"OutputLocation": MOCK_DATA["output_location"]},
            "WorkGroup": MOCK_DATA["workgroup"],
        }
        num_query_lines = MULTILINE_QUERY.count("\n")

        result = query_params_to_string(params)

        assert isinstance(result, str)
        assert result.count("\n") == len(params.keys()) + num_query_lines
        # All lines except the first line of the multiline query log message get the double prefix/indent.
        assert result.count(MULTI_LINE_QUERY_LOG_PREFIX) == (num_query_lines * 2) - 1

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    @pytest.mark.parametrize(
        ("optional_kwargs", "expected_optional_params"),
        [
            ({}, {}),
            (
                {
                    "description": MOCK_DATA["description"],
                    "client_request_token": MOCK_DATA["client_request_token"],
                },
                {
                    "Description": MOCK_DATA["description"],
                    "ClientRequestToken": MOCK_DATA["client_request_token"],
                },
            ),
        ],
    )
    def test_hook_start_spark_calculation(self, mock_conn, optional_kwargs, expected_optional_params):
        mock_conn.return_value.start_calculation_execution.return_value = MOCK_CALCULATION_EXECUTION

        result = self.athena.start_spark_calculation(
            session_id=MOCK_DATA["session_id"],
            code_block=MOCK_DATA["code_block"],
            **optional_kwargs,
        )

        mock_conn.return_value.start_calculation_execution.assert_called_once_with(
            SessionId=MOCK_DATA["session_id"],
            CodeBlock=MOCK_DATA["code_block"],
            **expected_optional_params,
        )
        assert result == MOCK_DATA["calculation_execution_id"]

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_spark_calculation_info(self, mock_conn):
        mock_conn.return_value.get_calculation_execution.return_value = MOCK_SUCCEEDED_CALC_EXECUTION

        result = self.athena.get_spark_calculation_info(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"]
        )

        mock_conn.return_value.get_calculation_execution.assert_called_once_with(
            CalculationExecutionId=MOCK_DATA["calculation_execution_id"]
        )
        assert result == MOCK_SUCCEEDED_CALC_EXECUTION

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_get_spark_calculation_info_uses_cache(self, mock_conn):
        mock_conn.return_value.get_calculation_execution.return_value = MOCK_SUCCEEDED_CALC_EXECUTION

        self.athena.get_spark_calculation_info(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"],
            use_cache=True,
        )
        result = self.athena.get_spark_calculation_info(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"],
            use_cache=True,
        )

        mock_conn.return_value.get_calculation_execution.assert_called_once_with(
            CalculationExecutionId=MOCK_DATA["calculation_execution_id"]
        )
        assert result == MOCK_SUCCEEDED_CALC_EXECUTION

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    @pytest.mark.parametrize(
        ("response", "expected_state"),
        [
            ({"Status": {"State": "RUNNING"}}, "RUNNING"),
            ({"Status": {"State": "COMPLETED"}}, "COMPLETED"),
            (None, None),
            ({}, None),
            ({"Status": None}, None),
            ({"Status": {}}, None),
        ],
    )
    def test_hook_check_spark_calculation_status(self, mock_conn, response, expected_state):
        mock_conn.return_value.get_calculation_execution.return_value = response

        state = self.athena.check_spark_calculation_status(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"]
        )

        assert state == expected_state

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    @pytest.mark.parametrize(
        ("response", "expected_reason"),
        [
            (
                {
                    "Status": {
                        "State": "FAILED",
                        "StateChangeReason": "Calculation failed",
                    }
                },
                "Calculation failed",
            ),
            ({"Status": {"State": "FAILED"}}, None),
            ({"Status": {"State": "COMPLETED"}}, None),
            (None, None),
            ({}, None),
            ({"Status": None}, None),
            ({"Status": {}}, None),
        ],
    )
    def test_hook_get_spark_calculation_state_change_reason(self, mock_conn, response, expected_reason):
        mock_conn.return_value.get_calculation_execution.return_value = response

        reason = self.athena.get_spark_calculation_state_change_reason(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"]
        )

        assert reason == expected_reason

    @mock.patch("airflow.providers.amazon.aws.hooks.athena.wait", autospec=True)
    @mock.patch.object(AthenaHook, "get_waiter", autospec=True)
    @mock.patch.object(
        AthenaHook,
        "check_spark_calculation_status",
        return_value="COMPLETED",
        autospec=True,
    )
    def test_hook_poll_spark_calculation_status(
        self,
        mock_check_status,
        mock_get_waiter,
        mock_wait,
    ):
        result = self.athena.poll_spark_calculation_status(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"],
            waiter_delay=5,
            waiter_max_attempts=10,
        )

        mock_get_waiter.assert_called_once_with(ANY, "calculation_complete")
        mock_wait.assert_called_once_with(
            waiter=mock_get_waiter.return_value,
            waiter_delay=5,
            waiter_max_attempts=10,
            args={
                "CalculationExecutionId": MOCK_DATA["calculation_execution_id"],
            },
            failure_message=(
                f"Error while waiting for calculation {MOCK_DATA['calculation_execution_id']} to complete"
            ),
            status_message=(
                f"Calculation execution ID "
                f"{MOCK_DATA['calculation_execution_id']} is still in a non-terminal state"
            ),
            status_args=["Status.State"],
        )
        mock_check_status.assert_called_once_with(ANY, MOCK_DATA["calculation_execution_id"])
        assert result == "COMPLETED"

    @mock.patch("airflow.providers.amazon.aws.hooks.athena.wait", autospec=True)
    @mock.patch.object(AthenaHook, "get_waiter", autospec=True)
    @mock.patch.object(AthenaHook, "check_spark_calculation_status", autospec=True)
    @pytest.mark.parametrize("state", ["FAILED", "CANCELED"])
    def test_hook_poll_spark_calculation_status_returns_terminal_failure_state(
        self,
        mock_check_status,
        mock_get_waiter,
        mock_wait,
        state,
    ):
        mock_wait.side_effect = WaiterTerminalFailure(
            "Athena Spark calculation failed",
            last_response={"Status": {"State": state}},
        )

        result = self.athena.poll_spark_calculation_status(
            calculation_execution_id=MOCK_DATA["calculation_execution_id"],
            waiter_delay=5,
            waiter_max_attempts=10,
        )

        mock_get_waiter.assert_called_once_with(ANY, "calculation_complete")
        mock_wait.assert_called_once()
        mock_check_status.assert_not_called()
        assert result == state

    @mock.patch(
        "airflow.providers.amazon.aws.hooks.athena.wait",
        side_effect=WaiterMaxAttemptsError("Waiter error: max attempts reached"),
        autospec=True,
    )
    @mock.patch.object(AthenaHook, "get_waiter", autospec=True)
    @mock.patch.object(AthenaHook, "check_spark_calculation_status", autospec=True)
    def test_hook_poll_spark_calculation_status_raises_after_max_attempts(
        self,
        mock_check_status,
        mock_get_waiter,
        mock_wait,
    ):
        with pytest.raises(WaiterMaxAttemptsError, match="max attempts reached"):
            self.athena.poll_spark_calculation_status(
                calculation_execution_id=MOCK_DATA["calculation_execution_id"],
                waiter_delay=0,
                waiter_max_attempts=1,
            )

        mock_get_waiter.assert_called_once_with(ANY, "calculation_complete")
        mock_wait.assert_called_once()
        mock_check_status.assert_not_called()

    @mock.patch.object(AthenaHook, "get_conn", autospec=True)
    def test_hook_stop_spark_calculation(self, mock_conn):
        self.athena.stop_spark_calculation(calculation_execution_id=MOCK_DATA["calculation_execution_id"])

        mock_conn.return_value.stop_calculation_execution.assert_called_once_with(
            CalculationExecutionId=MOCK_DATA["calculation_execution_id"]
        )
