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

import builtins
import gzip
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic_ai.messages import BinaryContent

from airflow.providers.common.ai.exceptions import (
    LLMFileAnalysisLimitExceededError,
    LLMFileAnalysisMultimodalRequiredError,
    LLMFileAnalysisUnsupportedFormatError,
)
from airflow.providers.common.ai.utils.file_analysis import (
    _DECOMPRESSORS,
    FileAnalysisRequest,
    _infer_partitions,
    _render_avro,
    _render_parquet,
    _resolve_paths,
    _truncate_text,
    build_file_analysis_request,
    detect_file_format,
    read_bytes,
)
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, ObjectStoragePath

AIRFLOW_PNG_PATH = Path(__file__).resolve().parents[1] / "assets" / "airflow-3-task-sdk.png"


class TestBuildFileAnalysisRequest:
    def test_text_file_analysis(self, tmp_path):
        path = tmp_path / "app.log"
        path.write_text("first line\nsecond line\n", encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Summarize the log",
            multi_modal=False,
            max_files=20,
            max_file_size_bytes=1024,
            max_total_size_bytes=2048,
            max_text_chars=500,
            sample_rows=10,
        )

        assert isinstance(request, FileAnalysisRequest)
        assert request.resolved_paths == [str(path)]
        assert "Summarize the log" in request.user_content
        assert "first line" in request.user_content
        assert "format=log" in request.user_content

    def test_txt_file_analysis(self, tmp_path):
        path = tmp_path / "notes.txt"
        path.write_text("first line\nsecond line\n", encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Summarize the notes",
            multi_modal=False,
            max_files=20,
            max_file_size_bytes=1024,
            max_total_size_bytes=2048,
            max_text_chars=500,
            sample_rows=10,
        )

        assert isinstance(request, FileAnalysisRequest)
        assert request.resolved_paths == [str(path)]
        assert "Summarize the notes" in request.user_content
        assert "first line" in request.user_content
        assert "format=txt" in request.user_content

    def test_markdown_file_analysis(self, tmp_path):
        path = tmp_path / "notes.md"
        path.write_text("# Notes\n\nFirst finding.\n", encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Summarize the notes",
            multi_modal=False,
            max_files=20,
            max_file_size_bytes=1024,
            max_total_size_bytes=2048,
            max_text_chars=500,
            sample_rows=10,
        )

        assert isinstance(request, FileAnalysisRequest)
        assert request.resolved_paths == [str(path)]
        assert "Summarize the notes" in request.user_content
        assert "First finding" in request.user_content
        assert "format=md" in request.user_content

    def test_file_conn_id_overrides_embedded_connection(self, tmp_path):
        path = tmp_path / "data.json"
        path.write_text('{"status": "ok"}', encoding="utf-8")

        with patch(
            "airflow.providers.common.ai.utils.file_analysis.ObjectStoragePath", autospec=True
        ) as mock_path:
            mock_instance = MagicMock(spec=ObjectStoragePath)
            mock_handle = MagicMock(spec=["read"])
            mock_handle.read.side_effect = [b'{"status": "ok"}', b""]
            mock_instance.is_file.return_value = True
            mock_instance.stat.return_value.st_size = 16
            mock_instance.suffixes = [".json"]
            mock_instance.path = str(path)
            mock_instance.open.return_value.__enter__.return_value = mock_handle
            mock_path.return_value = mock_instance

            build_file_analysis_request(
                file_path="s3://embedded_conn@bucket/data.json",
                file_conn_id="override_conn",
                prompt="Inspect",
                multi_modal=False,
                max_files=1,
                max_file_size_bytes=1024,
                max_total_size_bytes=1024,
                max_text_chars=500,
                sample_rows=10,
            )

        mock_path.assert_called_once_with("s3://embedded_conn@bucket/data.json", conn_id="override_conn")

    def test_sample_rows_must_be_positive(self, tmp_path):
        path = tmp_path / "metrics.csv"
        path.write_text("name,value\nalpha,1\n", encoding="utf-8")

        with pytest.raises(ValueError, match="sample_rows must be greater than zero"):
            build_file_analysis_request(
                file_path=str(path),
                file_conn_id=None,
                prompt="Analyze",
                multi_modal=False,
                max_files=1,
                max_file_size_bytes=1024,
                max_total_size_bytes=1024,
                max_text_chars=500,
                sample_rows=0,
            )

    def test_prefix_aggregation_is_sorted_and_omits_extra_files(self, tmp_path):
        (tmp_path / "b.log").write_text("b", encoding="utf-8")
        (tmp_path / "a.log").write_text("a", encoding="utf-8")
        (tmp_path / "c.log").write_text("c", encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(tmp_path),
            file_conn_id=None,
            prompt="Summarize",
            multi_modal=False,
            max_files=2,
            max_file_size_bytes=1024,
            max_total_size_bytes=2048,
            max_text_chars=500,
            sample_rows=10,
        )

        assert request.resolved_paths == [str(tmp_path / "a.log"), str(tmp_path / "b.log")]
        assert request.omitted_files == 1
        assert "omitted_files=1" in request.user_content

    def test_multi_modal_image_creates_binary_attachment(self):
        request = build_file_analysis_request(
            file_path=str(AIRFLOW_PNG_PATH),
            file_conn_id=None,
            prompt="Check for anomalies",
            multi_modal=True,
            max_files=1,
            max_file_size_bytes=256 * 1024,
            max_total_size_bytes=256 * 1024,
            max_text_chars=500,
            sample_rows=10,
        )

        assert isinstance(request.user_content, list)
        assert isinstance(request.user_content[1], BinaryContent)
        assert request.user_content[1].media_type == "image/png"
        assert request.resolved_paths == [str(AIRFLOW_PNG_PATH)]
        assert "attached_as_binary=True" in request.user_content[0]

    def test_multimodal_required_for_image_and_pdf(self, tmp_path):
        path = tmp_path / "report.pdf"
        path.write_bytes(b"%PDF-1.7")

        with pytest.raises(LLMFileAnalysisMultimodalRequiredError, match="multi_modal=True"):
            build_file_analysis_request(
                file_path=str(path),
                file_conn_id=None,
                prompt="Analyze",
                multi_modal=False,
                max_files=1,
                max_file_size_bytes=1024,
                max_total_size_bytes=1024,
                max_text_chars=500,
                sample_rows=10,
            )

    def test_unsupported_suffix_raises(self, tmp_path):
        path = tmp_path / "payload.bin"
        path.write_bytes(b"abc")

        with pytest.raises(LLMFileAnalysisUnsupportedFormatError, match="Unsupported file format"):
            build_file_analysis_request(
                file_path=str(path),
                file_conn_id=None,
                prompt="Analyze",
                multi_modal=False,
                max_files=1,
                max_file_size_bytes=1024,
                max_total_size_bytes=1024,
                max_text_chars=500,
                sample_rows=10,
            )

    def test_single_file_limit_failure(self, tmp_path):
        path = tmp_path / "big.log"
        path.write_text("abcdef", encoding="utf-8")

        with patch(
            "airflow.providers.common.ai.utils.file_analysis._prepare_file", autospec=True
        ) as mock_prepare:
            with pytest.raises(LLMFileAnalysisLimitExceededError, match="per-file limit"):
                build_file_analysis_request(
                    file_path=str(path),
                    file_conn_id=None,
                    prompt="Analyze",
                    multi_modal=False,
                    max_files=1,
                    max_file_size_bytes=5,
                    max_total_size_bytes=1024,
                    max_text_chars=500,
                    sample_rows=10,
                )

        mock_prepare.assert_not_called()

    def test_total_size_limit_failure(self, tmp_path):
        (tmp_path / "a.log").write_text("abc", encoding="utf-8")
        (tmp_path / "b.log").write_text("def", encoding="utf-8")

        with patch(
            "airflow.providers.common.ai.utils.file_analysis._prepare_file", autospec=True
        ) as mock_prepare:
            with pytest.raises(LLMFileAnalysisLimitExceededError, match="Total input size exceeds"):
                build_file_analysis_request(
                    file_path=str(tmp_path),
                    file_conn_id=None,
                    prompt="Analyze",
                    multi_modal=False,
                    max_files=10,
                    max_file_size_bytes=1024,
                    max_total_size_bytes=5,
                    max_text_chars=500,
                    sample_rows=10,
                )

        mock_prepare.assert_not_called()

    @pytest.mark.parametrize(
        ("suffix", "module_name"),
        [("gz", "gzip"), ("bz2", "bz2"), ("xz", "lzma")],
    )
    def test_compressed_expansion_respects_processed_content_limit(self, tmp_path, suffix, module_name):
        codec = pytest.importorskip(module_name)
        path = tmp_path / f"big.log.{suffix}"
        path.write_bytes(codec.compress(b"A" * 20_000))

        with pytest.raises(LLMFileAnalysisLimitExceededError, match="processed-content limit"):
            build_file_analysis_request(
                file_path=str(path),
                file_conn_id=None,
                prompt="Analyze",
                multi_modal=False,
                max_files=1,
                max_file_size_bytes=256,
                max_total_size_bytes=256,
                max_text_chars=500,
                sample_rows=10,
            )

    def test_gzip_expansion_respects_total_processed_content_limit(self, tmp_path):
        (tmp_path / "a.log.gz").write_bytes(gzip.compress(b"A" * 1_000))
        (tmp_path / "b.log.gz").write_bytes(gzip.compress(b"B" * 1_000))

        with pytest.raises(LLMFileAnalysisLimitExceededError, match="processed-content limit"):
            build_file_analysis_request(
                file_path=str(tmp_path),
                file_conn_id=None,
                prompt="Analyze",
                multi_modal=False,
                max_files=10,
                max_file_size_bytes=2_048,
                max_total_size_bytes=1_500,
                max_text_chars=500,
                sample_rows=10,
            )

    def test_json_is_pretty_printed(self, tmp_path):
        path = tmp_path / "data.json"
        path.write_text('{"b": 2, "a": 1}', encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=1024,
            max_total_size_bytes=1024,
            max_text_chars=500,
            sample_rows=10,
        )

        assert '"a": 1' in request.user_content
        assert '"b": 2' in request.user_content

    @pytest.mark.enable_redact
    def test_json_holding_a_secret_that_json_escapes_is_masked(self, tmp_path, register_secret):
        secret = register_secret("db-p\u00e4ss-91c3")
        path = tmp_path / "config.json"
        path.write_text(json.dumps({"password": secret}), encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=1024,
            max_total_size_bytes=1024,
            max_text_chars=500,
            sample_rows=10,
        )

        assert '"password": "***"' in request.user_content

    def test_text_context_truncation_is_marked(self, tmp_path):
        path = tmp_path / "huge.log"
        path.write_text("line\n" * 400, encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=16_384,
            max_total_size_bytes=16_384,
            max_text_chars=100,
            sample_rows=10,
        )

        assert request.text_truncated is True
        assert "text_context_truncated=True" in request.user_content

    @pytest.mark.parametrize(
        ("filename", "content"),
        [
            pytest.param("app.log", "x" * 10_001, id="text"),
            pytest.param("data.json", json.dumps(["x" * 10_001]), id="json"),
            pytest.param("data.csv", "name\n" + "x" * 10_001 + "\n", id="csv"),
        ],
    )
    def test_per_file_truncation_is_marked(self, tmp_path, filename, content):
        path = tmp_path / filename
        path.write_text(content, encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=65_536,
            max_total_size_bytes=65_536,
            max_text_chars=100_000,
            sample_rows=10,
        )

        assert request.text_truncated is True
        assert "content_truncated=True" in request.user_content
        assert "text_context_truncated=True" in request.user_content

    def test_only_the_file_over_the_per_file_limit_is_marked(self, tmp_path):
        (tmp_path / "a.log").write_text("short", encoding="utf-8")
        (tmp_path / "b.log").write_text("x" * 10_001, encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(tmp_path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=2,
            max_file_size_bytes=65_536,
            max_total_size_bytes=65_536,
            max_text_chars=100_000,
            sample_rows=10,
        )

        [a_line] = [line for line in request.user_content.splitlines() if "a.log, format=" in line]
        [b_line] = [line for line in request.user_content.splitlines() if "b.log, format=" in line]
        assert "content_truncated=True" not in a_line
        assert "content_truncated=True" in b_line
        assert request.text_truncated is True

    def test_file_at_per_file_limit_is_not_marked_truncated(self, tmp_path):
        path = tmp_path / "app.log"
        path.write_text("x" * 10_000, encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=65_536,
            max_total_size_bytes=65_536,
            max_text_chars=100_000,
            sample_rows=10,
        )

        assert request.text_truncated is False
        assert "truncated=True" not in request.user_content

    def test_csv_sample_rows_is_configurable(self, tmp_path):
        path = tmp_path / "metrics.csv"
        path.write_text("name,value\nalpha,1\nbeta,2\ngamma,3\n", encoding="utf-8")

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=1024,
            max_total_size_bytes=1024,
            max_text_chars=500,
            sample_rows=1,
        )

        assert "alpha, 1" in request.user_content
        assert "beta, 2" not in request.user_content
        assert "gamma, 3" not in request.user_content

    @pytest.mark.parametrize(
        ("csv_value", "expected_row"),
        [
            pytest.param('"Smith, John"', '"Smith, John"', id="comma"),
            pytest.param('"5"" pipe"', '"5"" pipe"', id="quote"),
            pytest.param('"said hi\nthen left"', '"said hi\nthen left"', id="line-feed"),
            pytest.param('"said hi\rthen left"', '"said hi\rthen left"', id="carriage-return"),
            pytest.param("plain value", "plain value", id="no-special-character"),
        ],
    )
    def test_csv_values_keep_their_quotes(self, tmp_path, csv_value, expected_row):
        path = tmp_path / "people.csv"
        path.write_bytes(f"name,note\nSmith,{csv_value}\n".encode())

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=1024,
            max_total_size_bytes=1024,
            max_text_chars=500,
            sample_rows=10,
        )

        assert f"Header: name, note\nSample rows:\nSmith, {expected_row}" in request.user_content

    @pytest.mark.parametrize(
        ("filename", "content", "expected"),
        [
            pytest.param("people.csv", "name,city\nSmith,Oslo\n", "Header: name, city\n", id="csv"),
            pytest.param("people.json", '[{"name": "Smith"}]', '[\n  {\n    "name": "Smith"', id="json"),
            pytest.param("notes.txt", "first line", "\nfirst line", id="txt"),
        ],
    )
    @pytest.mark.parametrize(
        ("byte_order_mark", "codec"),
        [
            pytest.param(b"\xef\xbb\xbf", "utf-8", id="utf-8"),
            pytest.param(b"\xff\xfe", "utf-16-le", id="utf-16-le"),
            pytest.param(b"\xfe\xff", "utf-16-be", id="utf-16-be"),
        ],
    )
    def test_byte_order_mark_is_not_part_of_the_content(
        self, tmp_path, filename, content, expected, byte_order_mark, codec
    ):
        # Excel's "CSV UTF-8" and Windows PowerShell's UTF-8 files start with a byte order mark.
        # Windows PowerShell 5.1 ``>`` and ``Out-File`` write UTF-16LE with a byte order mark.
        # The bytes are written explicitly: ``encoding="utf-16"`` would use the host's byte order.
        path = tmp_path / filename
        path.write_bytes(byte_order_mark + content.encode(codec))

        request = build_file_analysis_request(
            file_path=str(path),
            file_conn_id=None,
            prompt="Analyze",
            multi_modal=False,
            max_files=1,
            max_file_size_bytes=1024,
            max_total_size_bytes=1024,
            max_text_chars=500,
            sample_rows=10,
        )

        assert expected in request.user_content
        assert "\ufeff" not in request.user_content


class TestFileAnalysisHelpers:
    @pytest.mark.parametrize(
        ("filename", "expected_format", "expected_compression"),
        [
            ("events.csv", "csv", None),
            ("events.csv.gz", "csv", "gzip"),
            ("events.csv.bz2", "csv", "bzip2"),
            ("events.json.xz", "json", "xz"),
            ("dashboard.jpg", "jpg", None),
            ("report.pdf", "pdf", None),
            ("app", "log", None),
            ("notes.txt", "txt", None),
            ("notes.txt.gz", "txt", "gzip"),
            ("notes.md", "md", None),
            ("notes.md.gz", "md", "gzip"),
        ],
    )
    def test_detect_file_format(self, tmp_path, filename, expected_format, expected_compression):
        path = tmp_path / filename
        path.write_bytes(b"content")

        file_format, compression = detect_file_format(ObjectStoragePath(str(path)))

        assert file_format == expected_format
        assert compression == expected_compression

    def test_detect_file_format_rejects_unsupported_compression(self, tmp_path):
        path = tmp_path / "events.csv.zst"
        path.write_bytes(b"content")

        with pytest.raises(LLMFileAnalysisUnsupportedFormatError, match="Compression"):
            detect_file_format(ObjectStoragePath(str(path)))

    @pytest.mark.parametrize(
        ("filename", "codec", "module_name"),
        [("events.csv.bz2", "bzip2", "bz2"), ("events.json.xz", "xz", "lzma")],
    )
    def test_detect_file_format_without_codec_module(self, tmp_path, filename, codec, module_name):
        path = tmp_path / filename
        path.write_bytes(b"content")
        gz_path = tmp_path / "events.csv.gz"
        gz_path.write_bytes(b"content")
        plain_path = tmp_path / "events.csv"
        plain_path.write_bytes(b"content")

        with patch.dict(_DECOMPRESSORS, {"gzip": gzip.open}, clear=True):
            with pytest.raises(
                AirflowOptionalProviderFeatureException,
                match=f"Compression '{codec}' requires the '{module_name}' module",
            ):
                detect_file_format(ObjectStoragePath(str(path)))
            assert detect_file_format(ObjectStoragePath(str(gz_path))) == ("csv", "gzip")
            assert detect_file_format(ObjectStoragePath(str(plain_path))) == ("csv", None)

    @pytest.mark.parametrize(
        "filename", ["sample.parquet.gz", "sample.avro.bz2", "sample.png.xz", "sample.pdf.gz"]
    )
    def test_detect_file_format_rejects_unsupported_compression_format_combinations(self, tmp_path, filename):
        path = tmp_path / filename
        path.write_bytes(b"content")

        with pytest.raises(
            LLMFileAnalysisUnsupportedFormatError, match=r"not supported for '\w+' file analysis"
        ):
            detect_file_format(ObjectStoragePath(str(path)))

    @pytest.mark.parametrize(
        ("suffix", "compression", "module_name"),
        [
            ("gz", "gzip", "gzip"),
            ("bz2", "bzip2", "bz2"),
            ("xz", "xz", "lzma"),
        ],
    )
    def test_read_raw_bytes_decompresses(self, tmp_path, suffix, compression, module_name):
        codec = pytest.importorskip(module_name)
        path = tmp_path / f"events.log.{suffix}"
        path.write_bytes(codec.compress(b"line one\nline two\n"))

        content = read_bytes(ObjectStoragePath(str(path)), compression=compression, max_bytes=1_024)

        assert content == b"line one\nline two\n"

    @pytest.mark.parametrize(
        ("suffix", "compression", "module_name", "separator", "expected"),
        [
            ("bz2", "bzip2", "bz2", b"", b"first\nsecond\n"),
            ("bz2", "bzip2", "bz2", b"GARBAGE", b"first\n"),
            ("xz", "xz", "lzma", b"", b"first\nsecond\n"),
            ("xz", "xz", "lzma", b"\x00\x00\x00\x00", b"first\n"),
        ],
        ids=["bz2-concatenated", "bz2-trailing-garbage", "xz-concatenated", "xz-stream-padding"],
    )
    def test_read_raw_bytes_multi_stream_behavior(
        self, tmp_path, suffix, compression, module_name, separator, expected
    ):
        codec = pytest.importorskip(module_name)
        path = tmp_path / f"events.log.{suffix}"
        path.write_bytes(codec.compress(b"first\n") + separator + codec.compress(b"second\n"))

        content = read_bytes(ObjectStoragePath(str(path)), compression=compression, max_bytes=1_024)

        assert content == expected

    def test_truncate_text_preserves_head_and_tail(self):
        text = "A" * 9_000 + "B" * 3_000

        truncated = _truncate_text(text)

        assert truncated.startswith("A" * 8_000)
        assert truncated.endswith("B" * 1_995)
        assert "\n...\n" in truncated

    def test_truncate_text_with_small_max_chars_returns_prefix_only(self):
        assert _truncate_text("abcdefghij", max_chars=8) == "abcdefgh"

    def test_infer_partitions(self, tmp_path):
        path = tmp_path / "dt=2024-01-15" / "region=us" / "events.csv"
        path.parent.mkdir(parents=True)
        path.write_text("id\n1\n", encoding="utf-8")

        partitions = _infer_partitions(ObjectStoragePath(str(path)))

        assert partitions == ("dt=2024-01-15", "region=us")

    def test_resolve_paths_raises_when_no_files_found(self, tmp_path):
        empty_dir = ObjectStoragePath(str(tmp_path / "missing"))

        with pytest.raises(FileNotFoundError, match="No files found"):
            _resolve_paths(root=empty_dir, max_files=10)


class TestFormatReaders:
    def test_render_parquet_uses_lazy_import(self, tmp_path):
        pyarrow = pytest.importorskip("pyarrow")
        pq = pytest.importorskip("pyarrow.parquet")

        path = tmp_path / "sample.parquet"
        table = pyarrow.Table.from_pylist([{"id": 1}, {"id": 2}])
        pq.write_table(table, path)

        result = _render_parquet(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=1_024)

        assert result.estimated_rows == 2
        assert "Schema: id: int64" in result.text
        assert '"id": 1' in result.text
        assert '"id": 2' not in result.text

    def test_render_parquet_does_not_materialize_full_table(self, tmp_path):
        pyarrow = pytest.importorskip("pyarrow")
        pq = pytest.importorskip("pyarrow.parquet")

        path = tmp_path / "sample.parquet"
        table = pyarrow.Table.from_pylist([{"id": 1}, {"id": 2}, {"id": 3}])
        pq.write_table(table, path, row_group_size=1)

        with patch("pyarrow.parquet.ParquetFile.read", autospec=True, side_effect=AssertionError):
            result = _render_parquet(ObjectStoragePath(str(path)), sample_rows=2, max_content_bytes=4_096)

        assert result.estimated_rows == 3
        assert '"id": 1' in result.text
        assert '"id": 2' in result.text
        assert '"id": 3' not in result.text

    def test_render_parquet_enforces_processed_content_limit_before_read(self, tmp_path):
        pyarrow = pytest.importorskip("pyarrow")
        pq = pytest.importorskip("pyarrow.parquet")

        path = tmp_path / "sample.parquet"
        table = pyarrow.Table.from_pylist([{"id": 1}, {"id": 2}])
        pq.write_table(table, path)

        with pytest.raises(LLMFileAnalysisLimitExceededError, match="processed-content limit"):
            _render_parquet(
                ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=path.stat().st_size - 1
            )

    def test_render_parquet_records_truncation(self, tmp_path):
        pyarrow = pytest.importorskip("pyarrow")
        pq = pytest.importorskip("pyarrow.parquet")

        path = tmp_path / "sample.parquet"
        pq.write_table(pyarrow.Table.from_pylist([{"note": "x" * 10_001}]), path)

        result = _render_parquet(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=65_536)

        assert result.is_truncated is True

    def test_render_parquet_missing_dependency_raises(self, tmp_path):
        path = tmp_path / "sample.parquet"
        path.write_bytes(b"parquet")
        real_import = builtins.__import__

        def failing_import(name, *args, **kwargs):
            if name in {"pyarrow", "pyarrow.parquet"}:
                raise ImportError("missing pyarrow")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=failing_import, autospec=True):
            with pytest.raises(AirflowOptionalProviderFeatureException, match="parquet"):
                _render_parquet(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=1_024)

    def test_render_avro_uses_lazy_import(self, tmp_path):
        fastavro = pytest.importorskip("fastavro")

        path = tmp_path / "sample.avro"
        schema = {
            "type": "record",
            "name": "sample",
            "fields": [{"name": "id", "type": "long"}],
        }
        with path.open("wb") as handle:
            fastavro.writer(handle, schema, [{"id": 1}, {"id": 2}])

        result = _render_avro(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=1_024)

        assert result.estimated_rows is None
        assert '"name": "sample"' in result.text
        assert '"id": 1' in result.text
        assert '"id": 2' not in result.text

    def test_render_avro_estimates_rows_when_fully_read(self, tmp_path):
        fastavro = pytest.importorskip("fastavro")

        path = tmp_path / "sample.avro"
        schema = {
            "type": "record",
            "name": "sample",
            "fields": [{"name": "id", "type": "long"}],
        }
        with path.open("wb") as handle:
            fastavro.writer(handle, schema, [{"id": 1}, {"id": 2}])

        result = _render_avro(ObjectStoragePath(str(path)), sample_rows=5, max_content_bytes=1_024)

        assert result.estimated_rows == 2
        assert '"id": 2' in result.text

    def test_render_avro_enforces_processed_content_limit_before_scan(self, tmp_path):
        fastavro = pytest.importorskip("fastavro")

        path = tmp_path / "sample.avro"
        schema = {
            "type": "record",
            "name": "sample",
            "fields": [{"name": "id", "type": "long"}],
        }
        with path.open("wb") as handle:
            fastavro.writer(handle, schema, [{"id": 1}, {"id": 2}])

        with pytest.raises(LLMFileAnalysisLimitExceededError, match="processed-content limit"):
            _render_avro(
                ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=path.stat().st_size - 1
            )

    def test_render_avro_records_truncation(self, tmp_path):
        fastavro = pytest.importorskip("fastavro")

        path = tmp_path / "sample.avro"
        schema = {
            "type": "record",
            "name": "sample",
            "fields": [{"name": "note", "type": "string"}],
        }
        with path.open("wb") as handle:
            fastavro.writer(handle, schema, [{"note": "x" * 10_001}])

        result = _render_avro(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=65_536)

        assert result.is_truncated is True

    def test_render_avro_missing_dependency_raises(self, tmp_path):
        path = tmp_path / "sample.avro"
        path.write_bytes(b"avro")
        real_import = builtins.__import__

        def failing_import(name, *args, **kwargs):
            if name == "fastavro":
                raise ImportError("missing fastavro")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=failing_import, autospec=True):
            with pytest.raises(AirflowOptionalProviderFeatureException, match="avro"):
                _render_avro(ObjectStoragePath(str(path)), sample_rows=1, max_content_bytes=1_024)
