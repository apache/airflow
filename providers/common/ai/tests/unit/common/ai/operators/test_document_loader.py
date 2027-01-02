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

import csv
import hashlib
import importlib.util
import io
import json
import logging
import re
import struct
import types
import zipfile
import zlib
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, create_autospec, patch

import pytest

from airflow.providers.common.ai.operators.document_loader import (
    DocumentLoaderOperator,
    _format_page_numbers,
)
from airflow.providers.common.compat.sdk import (
    DAG,
    AirflowFailException,
    AirflowOptionalProviderFeatureException,
    ObjectStoragePath,
)


class TestDocumentLoaderInit:
    def test_template_fields_render_source_path_and_metadata(self):
        """The templated fields are substituted by render_template_fields, not merely listed."""
        op = DocumentLoaderOperator(
            task_id="test",
            source_path="/data/{{ ds }}/*.pdf",
            file_type="{{ params.preferred_ext }}",
            metadata_fields={"run_id": "{{ run_id }}"},
        )

        op.render_template_fields(
            context={"ds": "2026-01-01", "run_id": "manual__1", "params": {"preferred_ext": ".pdf"}}
        )

        assert op.source_path == "/data/2026-01-01/*.pdf"
        assert op.file_type == ".pdf"
        assert op.metadata_fields == {"run_id": "manual__1"}
        # source_bytes intentionally not templated -- Jinja stringifies bytes
        # to their repr, which would break binary parsing.
        assert "source_bytes" not in op.template_fields

    def test_both_sources_raises(self):
        # source_path/source_bytes provision is a constructor-time check now.
        with pytest.raises(ValueError, match="not both"):
            DocumentLoaderOperator(task_id="test", source_path="/tmp/file.txt", source_bytes=b"hello")

    def test_neither_source_raises(self):
        with pytest.raises(ValueError, match="Provide exactly one"):
            DocumentLoaderOperator(task_id="test")

    def test_source_bytes_without_file_type_raises_at_construction(self):
        # Whether file_type was supplied at all is knowable without rendering, so it is a
        # Dag-parse-time error like the source_path/source_bytes pair above it.
        with pytest.raises(ValueError, match="'file_type' is required"):
            DocumentLoaderOperator(task_id="test", source_bytes=b"hello")

    def test_empty_bytes_without_file_type_raises_at_construction(self):
        with pytest.raises(ValueError, match="'file_type' is required"):
            DocumentLoaderOperator(task_id="test", source_bytes=b"")

    def test_source_path_rendering_to_none_raises(self):
        """A supplied source_path that renders to None raises ValueError, not TypeError.

        Driven through real templating rather than by assigning the attribute, so the test
        fails if the field ever stops being rendered.
        """
        with DAG(dag_id="native", schedule=None, render_template_as_native_obj=True):
            op = DocumentLoaderOperator(task_id="test", source_path="{{ none }}")

        op.render_template_fields(context={})
        assert op.source_path is None

        with pytest.raises(ValueError, match="'source_path' was supplied but rendered to None"):
            op.execute(context={})

    def test_file_type_rendering_to_none_raises(self):
        """file_type passes the __init__ guard when supplied, then renders away to None."""
        with DAG(dag_id="native", schedule=None, render_template_as_native_obj=True):
            op = DocumentLoaderOperator(task_id="test", source_bytes=b"hello", file_type="{{ none }}")

        op.render_template_fields(context={})
        assert op.file_type is None

        with pytest.raises(ValueError, match="'file_type' was supplied but rendered to None"):
            op.execute(context={})


class TestTextParser:
    def test_txt_file(self, tmp_path):
        f = tmp_path / "doc.txt"
        f.write_text("Hello world", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "Hello world"
        assert result[0]["metadata"]["file_name"] == "doc.txt"

    def test_md_file(self, tmp_path):
        f = tmp_path / "readme.md"
        f.write_text("# Title\n\nSome content", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 1
        assert "# Title" in result[0]["text"]


class TestCsvParser:
    def test_csv_one_doc_per_row(self, tmp_path):
        f = tmp_path / "data.csv"
        f.write_text("name,age\nAlice,30\nBob,25\n", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 2
        assert "Alice" in result[0]["text"]
        assert "Bob" in result[1]["text"]
        assert result[0]["metadata"]["row_index"] == 0
        assert result[1]["metadata"]["row_index"] == 1

    def test_csv_empty_cells_skipped(self, tmp_path):
        f = tmp_path / "data.csv"
        # Bob has no age -- "age: " should not appear in his row text.
        f.write_text("name,age\nAlice,30\nBob,\n", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert "age: " not in result[1]["text"]
        assert "Bob" in result[1]["text"]

    def test_csv_from_bytes(self):
        raw = b"col1,col2\nval1,val2\n"
        op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".csv")
        result = op.execute(context={})

        assert len(result) == 1
        assert "val1" in result[0]["text"]


class TestJsonParser:
    def test_json_array_flattens_dicts(self, tmp_path):
        f = tmp_path / "items.json"
        data = [{"title": "First", "tag": "alpha"}, {"title": "Second", "tag": "beta"}]
        f.write_text(json.dumps(data), encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 2
        # Embedding should see "title: First, tag: alpha" rather than the raw
        # JSON syntax tokens.
        assert "title: First" in result[0]["text"]
        assert "tag: alpha" in result[0]["text"]
        assert result[0]["text"].startswith("title:")  # no leading "{"
        assert result[0]["metadata"]["item_index"] == 0

    def test_json_single_object_flattens(self, tmp_path):
        f = tmp_path / "config.json"
        f.write_text('{"key": "value", "other": "thing"}', encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 1
        assert "key: value" in result[0]["text"]
        assert "other: thing" in result[0]["text"]

    def test_json_string_primitives(self, tmp_path):
        f = tmp_path / "strings.json"
        f.write_text('["alpha", "beta", "gamma"]', encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 3
        assert result[0]["text"] == "alpha"
        assert result[1]["text"] == "beta"
        assert result[2]["text"] == "gamma"

    def test_json_text_field_pulls_body_keeps_rest_as_metadata(self, tmp_path):
        f = tmp_path / "articles.json"
        data = [
            {"title": "Hello", "body": "First article body.", "author": "Alice"},
            {"title": "World", "body": "Second article body.", "author": "Bob"},
        ]
        f.write_text(json.dumps(data), encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f), json_text_field="body")
        result = op.execute(context={})

        assert len(result) == 2
        assert result[0]["text"] == "First article body."
        assert result[0]["metadata"]["title"] == "Hello"
        assert result[0]["metadata"]["author"] == "Alice"
        assert "body" not in result[0]["metadata"]

    def test_json_from_bytes(self):
        raw = b'[{"a": 1}, {"b": 2}]'
        op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".json")
        result = op.execute(context={})

        assert len(result) == 2


class TestJsonLinesParser:
    def test_one_document_per_non_empty_line(self, tmp_path):
        f = tmp_path / "items.jsonl"
        f.write_text('{"title": "First"}\n\n[1, 2]\n', encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 2
        assert result[0]["text"] == "title: First"
        assert result[1]["text"] == "[1, 2]"
        assert [doc["metadata"]["item_index"] for doc in result] == [0, 1]

    def test_source_bytes_uses_json_text_field(self):
        raw = b'{"body": "First", "source": "a"}\n{"body": "Second", "source": "b"}\n'
        op = DocumentLoaderOperator(
            task_id="test",
            source_bytes=raw,
            file_type=".jsonl",
            json_text_field="body",
        )
        result = op.execute(context={})

        assert [doc["text"] for doc in result] == ["First", "Second"]
        assert [doc["metadata"]["source"] for doc in result] == ["a", "b"]

    def test_invalid_json_line(self):
        raw = b'{"valid": true}\n\n{"invalid": }\n'
        op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".jsonl")

        with pytest.raises(
            ValueError, match=r"^Failed to parse <bytes:\.jsonl>: invalid JSON on line 3, column 13"
        ):
            op.execute(context={})

    def test_invalid_json_line_in_file_names_source(self, tmp_path):
        f = tmp_path / "invalid.jsonl"
        f.write_text('{"valid": true}\n{"invalid": }\n', encoding="utf-8")
        op = DocumentLoaderOperator(task_id="test", source_path=str(f))

        with pytest.raises(ValueError, match=r"invalid JSON on line 2, column 13") as exc_info:
            op.execute(context={})

        assert str(exc_info.value).count(str(f)) == 1

    def test_line_separator_inside_string_is_not_a_record_break(self):
        # U+2028 is a legal unescaped character inside a JSON string, but str.splitlines()
        # breaks on it, which would tear this record in two and shift every later line number.
        raw = '{"a": "x\u2028y"}\n{"b": 1}\n'.encode()
        op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".jsonl")

        result = op.execute(context={})

        assert len(result) == 2
        assert result[0]["text"] == "a: x\u2028y"
        assert result[1]["text"] == "b: 1"

    def test_directory_recognizes_jsonl_extension(self, tmp_path):
        (tmp_path / "items.jsonl").write_text('{"name": "kept"}\n', encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path))
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "name: kept"


class TestHtmlParser:
    @pytest.mark.parametrize("name", ["page.html", "filing.htm", "UPPER.HTML"])
    def test_html_file(self, tmp_path, name):
        f = tmp_path / name
        f.write_text("<html><body><h1>Annual report</h1><p>First paragraph.</p></body></html>")

        result = DocumentLoaderOperator(task_id="test", source_path=str(f)).execute(context={})

        assert result == [
            {
                "text": "Annual report\n\nFirst paragraph.",
                "metadata": {"file_name": name, "file_path": str(f)},
            }
        ]

    def test_html_decoded_with_encoding(self):
        op = DocumentLoaderOperator(
            task_id="test",
            source_bytes="<p>Fa\u00e7ade \u2013 na\u00efve</p>".encode("cp1252"),
            file_type=".htm",
            encoding="cp1252",
        )

        assert op.execute(context={})[0]["text"] == "Fa\u00e7ade \u2013 na\u00efve"

    def test_html_file_with_a_byte_order_mark(self, tmp_path):
        f = tmp_path / "page.html"
        f.write_bytes(b"\xef\xbb\xbf<p>Shown</p>")

        assert (
            DocumentLoaderOperator(task_id="test", source_path=str(f)).execute(context={})[0]["text"]
            == "Shown"
        )

    def test_directory_recognizes_html_extensions(self, tmp_path):
        (tmp_path / "a.html").write_text("<p>From html</p>")
        (tmp_path / "b.htm").write_text("<p>From htm</p>")

        result = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path)).execute(context={})

        assert sorted(doc["text"] for doc in result) == ["From htm", "From html"]

    def test_directory_of_xhtml_files_needs_file_extensions(self, tmp_path):
        # Directory mode leaves out extensions without a built-in parser, whatever ``parser`` says.
        (tmp_path / "page.xhtml").write_text("<p>From xhtml</p>")
        with pytest.raises(FileNotFoundError):
            DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), parser="html").execute(
                context={}
            )

        result = DocumentLoaderOperator(
            task_id="test", source_path=str(tmp_path), parser="html", file_extensions=[".xhtml"]
        ).execute(context={})

        assert [doc["text"] for doc in result] == ["From xhtml"]


class _PypdfDependencyError(Exception):
    """Stands in for ``pypdf.errors.DependencyError``."""


class _PypdfReadError(Exception):
    """Stands in for ``pypdf.errors.PdfReadError``."""


def _pdf_reader(stream, strict=False, password=None):
    """Has the signature of ``pypdf.PdfReader``, which the ``pdf`` extra installs."""


def _make_mock_pypdf_module(mock_reader):
    """Create fake pypdf modules, for ``sys.modules``, with a PdfReader that returns mock_reader."""
    module = types.ModuleType("pypdf")
    module.PdfReader = create_autospec(_pdf_reader, return_value=mock_reader)  # type: ignore[attr-defined]
    errors = types.ModuleType("pypdf.errors")
    errors.DependencyError = _PypdfDependencyError  # type: ignore[attr-defined]
    return {"pypdf": module, "pypdf.errors": errors}


def _create_docx():
    return pytest.importorskip("docx", reason="needs the 'docx' extra").Document()


def _get_docx_bytes(doc) -> bytes:
    buffer = io.BytesIO()
    doc.save(buffer)
    return buffer.getvalue()


def _fill_docx_table(table, rows: list[list[str]]) -> None:
    for r, values in enumerate(rows):
        for c, value in enumerate(values):
            table.cell(r, c).text = value


def _build_docx_bytes(*blocks: str | list[list[str]]) -> bytes:
    """Build a DOCX in memory: a ``str`` adds a paragraph, a list of rows adds a table."""
    doc = _create_docx()
    for block in blocks:
        if isinstance(block, str):
            doc.add_paragraph(block)
        else:
            _fill_docx_table(doc.add_table(rows=len(block), cols=len(block[0])), block)
    return _get_docx_bytes(doc)


def _build_docx_bytes_from_xml(body_xml: str) -> bytes:
    """Build a DOCX whose body holds ``body_xml``, WordprocessingML written without namespaces."""
    from docx.oxml import parse_xml
    from docx.oxml.ns import nsdecls

    doc = _create_docx()
    sect_pr = doc.element.body.sectPr
    for element in list(parse_xml(f"<w:body {nsdecls('w')}>{body_xml}</w:body>")):
        sect_pr.addprevious(element)
    return _get_docx_bytes(doc)


def _load_docx(raw: bytes) -> dict:
    op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".docx")
    (document,) = op.execute(context={})
    return document


def _load_docx_text(raw: bytes) -> str:
    return _load_docx(raw)["text"]


def _rewrite_docx_parts(
    raw: bytes, *, replace: dict[str, bytes] | None = None, add: dict[str, bytes] | None = None
) -> bytes:
    """Copy a DOCX zip, replacing the content of some parts and adding new ones."""
    replace = replace or {}
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(raw)) as src, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for info in src.infolist():
            dst.writestr(info.filename, replace.get(info.filename, src.read(info.filename)))
        for name, data in (add or {}).items():
            dst.writestr(name, data)
    return out.getvalue()


def _edit_docx_part(raw: bytes, name: str, old: bytes, new: bytes) -> bytes:
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        data = zf.read(name)
    assert old in data
    return _rewrite_docx_parts(raw, replace={name: data.replace(old, new, 1)})


def _set_declared_size(raw: bytes, name: str, *, file_size: int, crc: int) -> bytes:
    """Overwrite the uncompressed size and CRC that the central directory declares for one part."""
    buf = bytearray(raw)
    (pos,) = struct.unpack_from("<I", buf, len(buf) - 22 + 16)  # central directory offset in the end record
    while buf[pos : pos + 4] == b"PK\x01\x02":
        name_len, extra_len, comment_len = struct.unpack_from("<HHH", buf, pos + 28)
        if buf[pos + 46 : pos + 46 + name_len] == name.encode():
            struct.pack_into("<I", buf, pos + 16, crc)
            struct.pack_into("<I", buf, pos + 24, file_size)
            return bytes(buf)
        pos += 46 + name_len + extra_len + comment_len
    raise KeyError(name)


_CONTENT_TYPES = "[Content_Types].xml"
_RELS_DEFAULT = (
    b'<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
)
_HEADER_OVERRIDE = (
    b'<Override PartName="/word/media/a.png" '
    b'ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.header+xml"/>'
)
_HEADER_DEFAULT_UPPERCASE = (
    b'<Default Extension="PNG" '
    b'ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.header+xml"/>'
)
_SVG_DEFAULT = b'<Default Extension="svg" ContentType="image/svg+xml"/>'
# python-docx does not expand entities, so it never sees this Override for the document part.
_HIDE_DOCUMENT_DOCTYPE = (
    b'<!DOCTYPE Types [<!ENTITY hide \'<Override PartName="/word/document.xml" '
    b'ContentType="application/octet-stream"/>\'>]><Types'
)


class TestPdfParser:
    def test_pdf_parsing(self, tmp_path):
        mock_page_1 = MagicMock(spec=["extract_text"])
        mock_page_1.extract_text.return_value = "Page one content"
        mock_page_2 = MagicMock(spec=["extract_text"])
        mock_page_2.extract_text.return_value = "Page two content"

        mock_reader = MagicMock(spec=["pages"])
        mock_reader.pages = [mock_page_1, mock_page_2]

        f = tmp_path / "report.pdf"
        f.write_bytes(b"fake pdf bytes")

        with patch.dict("sys.modules", _make_mock_pypdf_module(mock_reader)):
            op = DocumentLoaderOperator(task_id="test", source_path=str(f))
            result = op.execute(context={})

        assert len(result) == 2
        assert result[0]["text"] == "Page one content"
        assert result[0]["metadata"]["page_number"] == 1
        assert result[1]["metadata"]["page_number"] == 2

    def test_pdf_from_bytes_uses_stream_no_tempfile(self, tmp_path):
        """Bytes-mode parsing should go through BytesIO, never a temp file."""
        mock_page = MagicMock(spec=["extract_text"])
        mock_page.extract_text.return_value = "Streamed content"
        mock_reader = MagicMock(spec=["pages"])
        mock_reader.pages = [mock_page]
        modules = _make_mock_pypdf_module(mock_reader)

        with patch.dict("sys.modules", modules):
            op = DocumentLoaderOperator(task_id="test", source_bytes=b"%PDF-1.4 ...", file_type=".pdf")
            result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "Streamed content"
        # PdfReader should have been called once with a stream (BytesIO),
        # not a file path string.
        modules["pypdf"].PdfReader.assert_called_once()
        (call_arg,) = modules["pypdf"].PdfReader.call_args.args
        import io as _io

        assert isinstance(call_arg, _io.BytesIO)

    @staticmethod
    def _load_pages(tmp_path, page_texts, **kwargs):
        """Load a PDF whose pages have the given text; return the file and each document's text and metadata."""
        pages = [MagicMock(spec=["extract_text"], **{"extract_text.return_value": t}) for t in page_texts]
        f = tmp_path / "scanned.pdf"
        f.write_bytes(b"fake pdf")
        reader = MagicMock(spec=["pages"], pages=pages)
        with patch.dict("sys.modules", _make_mock_pypdf_module(reader)):
            result = DocumentLoaderOperator(task_id="test", source_path=str(f), **kwargs).execute(context={})
        return f, [
            (d["text"], {k: v for k, v in d["metadata"].items() if k not in ("file_name", "file_path")})
            for d in result
        ]

    @pytest.mark.parametrize(
        ("on_empty_page", "expected", "outcome"),
        [
            pytest.param("skip", [("Page one", {"page_number": 1, "has_text": True})], "skipped", id="skip"),
            pytest.param(
                "keep",
                [
                    ("Page one", {"page_number": 1, "has_text": True}),
                    ("", {"page_number": 2, "has_text": False}),
                ],
                "kept with has_text=False",
                id="keep",
            ),
        ],
    )
    def test_pdf_page_without_text(self, tmp_path, caplog, on_empty_page, expected, outcome):
        f, result = self._load_pages(tmp_path, ["Page one", "   "], on_empty_page=on_empty_page)

        assert result == expected
        assert (
            f"{f}: no text layer on 1 of 2 pages (page 2), for example scanned pages; {outcome}."
        ) in caplog.messages

    def test_pdf_page_without_text_fails_without_retry(self, tmp_path, caplog):
        with pytest.raises(AirflowFailException) as exc_info:
            self._load_pages(tmp_path, ["Page one", "   "], on_empty_page="fail")

        assert str(exc_info.value) == (
            f"{tmp_path / 'scanned.pdf'}: no text layer on 1 of 2 pages (page 2), for example scanned "
            "pages. Set on_empty_page='keep' to pass them on for OCR."
        )
        assert caplog.messages == []

    def test_pdf_page_without_text_fails_even_when_skipping_files(self, tmp_path, caplog):
        # on_file_error="skip" leaves out files that cannot be parsed. A page without text is
        # on_empty_page's to handle, so "fail" still fails the task instead of skipping the file.
        with pytest.raises(AirflowFailException) as exc_info:
            self._load_pages(tmp_path, ["Page one", "   "], on_empty_page="fail", on_file_error="skip")

        assert str(exc_info.value) == (
            f"{tmp_path / 'scanned.pdf'}: no text layer on 1 of 2 pages (page 2), for example scanned "
            "pages. Set on_empty_page='keep' to pass them on for OCR."
        )
        assert caplog.messages == []

    def test_pdf_has_text_in_metadata_fields_does_not_override(self, tmp_path):
        _, result = self._load_pages(
            tmp_path, ["Page one", ""], on_empty_page="keep", metadata_fields={"has_text": "yes"}
        )

        assert [metadata["has_text"] for _, metadata in result] == [True, False]

    @pytest.mark.parametrize(
        ("pages", "expected"),
        [
            pytest.param([2], "page 2", id="one-page"),
            pytest.param([2, 3], "pages 2-3", id="one-range"),
            pytest.param(list(range(1, 501)), "pages 1-500", id="fully-scanned"),
            pytest.param([2, 4, 5, 6, 9, 10, 20], "pages 2, 4-6, 9-10, 20", id="ranges-and-pages"),
            pytest.param([1, 3, 5, 7, 9], "pages 1, 3, 5, 7, 9", id="five-ranges-all-shown"),
            pytest.param([1, 3, 5, 7, 9, 11], "pages 1, 3, 5, 7, 9, ...", id="six-ranges-capped"),
        ],
    )
    def test_format_page_numbers(self, pages, expected):
        assert _format_page_numbers(pages) == expected

    def test_invalid_on_empty_page(self):
        kwargs: dict[str, Any] = {"on_empty_page": "ocr"}
        with pytest.raises(ValueError, match="on_empty_page must be"):
            DocumentLoaderOperator(task_id="test", source_path="/x.pdf", **kwargs)

    def test_pdf_missing_raises_optional_feature_exception(self, tmp_path):
        f = tmp_path / "doc.pdf"
        f.write_bytes(b"fake pdf")

        with patch.dict("sys.modules", {"pypdf": None}):
            op = DocumentLoaderOperator(task_id="test", source_path=str(f))
            with pytest.raises(AirflowOptionalProviderFeatureException):
                op.execute(context={})


_ELEMENTS_REASON = "it has more than 15 elements, such as paragraphs, runs, tables, rows and cells"
_ONE_COLUMN = "<w:tblGrid><w:gridCol/></w:tblGrid>"
_GRID_BEFORE_3_ROW = '<w:tr><w:trPr><w:gridBefore w:val="3"/></w:trPr></w:tr>'
_GRID_SPAN_3_ROW = '<w:tr><w:tc><w:tcPr><w:gridSpan w:val="3"/></w:tcPr></w:tc></w:tr>'
# 21 elements: the table, 5 rows and 5 cells, then 2 more columns for the span in each row.
_GRID_SPAN_TABLE = f"<w:tbl><w:tblGrid>{'<w:gridCol/>' * 3}</w:tblGrid>{_GRID_SPAN_3_ROW * 5}</w:tbl>"
_LATE = "<w:p><w:r><w:t>late</w:t></w:r></w:p>"
_PAGE_BREAK = '<w:br w:type="page"/>'


def _build_merged_table_docx_bytes() -> bytes:
    """Build a DOCX of 14 characters: 4 + 2 + 3, then the merge repeats "ab" on the second row: + 2 + 3."""
    doc = _create_docx()
    doc.add_paragraph("keep")
    merged = doc.add_table(rows=2, cols=1)
    merged.cell(0, 0).merge(merged.cell(1, 0)).text = "ab"
    return _get_docx_bytes(doc)


class TestDocxParser:
    def test_docx_parsing(self, tmp_path):
        f = tmp_path / "doc.docx"
        f.write_bytes(_build_docx_bytes("First paragraph", "    ", "Second paragraph"))

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert len(result) == 1
        assert "First paragraph" in result[0]["text"]
        assert "Second paragraph" in result[0]["text"]

    def test_docx_from_bytes_uses_stream_no_tempfile(self):
        docx = pytest.importorskip("docx", reason="needs the 'docx' extra")
        raw = _build_docx_bytes("Stream paragraph")

        with patch("docx.Document", autospec=True, side_effect=docx.Document) as mock_document:
            op = DocumentLoaderOperator(task_id="test", source_bytes=raw, file_type=".docx")
            result = op.execute(context={})

        assert "Stream paragraph" in result[0]["text"]
        mock_document.assert_called_once()
        (call_arg,) = mock_document.call_args.args
        assert isinstance(call_arg, io.BytesIO)

    def test_docx_missing_raises_optional_feature_exception(self, tmp_path):
        f = tmp_path / "doc.docx"
        f.write_bytes(b"fake docx")

        with patch.dict("sys.modules", {"docx": None}):
            op = DocumentLoaderOperator(task_id="test", source_path=str(f))
            with pytest.raises(AirflowOptionalProviderFeatureException):
                op.execute(context={})

    @pytest.mark.parametrize(
        ("blocks", "expected"),
        [
            pytest.param(
                ("Intro", "   ", [["Name", "Qty"], ["Apple", "3"]], "Outro"),
                "Intro\n\n| Name | Qty |\n| Apple | 3 |\n\nOutro",
                id="tables-in-document-order",
            ),
            pytest.param(([["a", "", "c"]],), "| a |  | c |", id="empty-cell-keeps-its-column"),
            pytest.param(
                ([["h1", "h2"], ["", ""], ["x", "y"]],),
                "| h1 | h2 |\n| x | y |",
                id="empty-row-skipped",
            ),
            pytest.param(
                ("Before", [["", ""]], "After", [["Name", "Qty"]]),
                "Before\n\nAfter\n\n| Name | Qty |",
                id="empty-table-skipped",
            ),
            pytest.param(
                ([["line1\nline2", "b"]],),
                "| line1 line2 | b |",
                id="cell-line-break-stays-on-row",
            ),
            pytest.param(
                ([["0", "0"], ["x", "x"]],),
                "| 0 | 0 |\n| x | x |",
                id="equal-adjacent-unmerged-cells-kept",
            ),
        ],
    )
    def test_docx_tables(self, blocks, expected):
        assert _load_docx_text(_build_docx_bytes(*blocks)) == expected

    def test_docx_merged_cells_horizontal_once_vertical_repeated(self):
        doc = _create_docx()
        table = doc.add_table(rows=3, cols=3)
        _fill_docx_table(table, [["", "", "Note"], ["a", "", "c"], ["d", "", "f"]])
        table.cell(0, 0).merge(table.cell(0, 1)).text = "Title"
        table.cell(1, 1).merge(table.cell(2, 1)).text = "Shared"

        assert _load_docx_text(_get_docx_bytes(doc)) == (
            "| Title |  | Note |\n| a | Shared | c |\n| d | Shared | f |"
        )

    def test_docx_long_vertical_merge_read_in_full(self):
        # python-docx's row.cells recurses once per merged row above, so it fails before 1000 rows.
        # The merge starts in an empty row, which is left out, and the rows below still continue it.
        row_count = 1100
        doc = _create_docx()
        table = doc.add_table(rows=row_count, cols=2)
        for index, row in enumerate(table.rows):
            if index:
                row.cells[1].text = f"r{index}"
            row._tr.tc_lst[0].vMerge = "continue" if index else "restart"

        assert _load_docx_text(_get_docx_bytes(doc)) == "\n".join(
            f"|  | r{index} |" for index in range(1, row_count)
        )

    @patch.object(
        DocumentLoaderOperator,
        "_get_docx_cell_text",
        autospec=True,
        side_effect=DocumentLoaderOperator._get_docx_cell_text,
    )
    def test_docx_vertical_merge_text_extracted_once(self, mock_get_cell_text):
        doc = _create_docx()
        table = doc.add_table(rows=3, cols=2)
        _fill_docx_table(table, [["", "r0"], ["", "r1"], ["", "r2"]])
        table.cell(0, 0).merge(table.cell(2, 0)).text = "Dept"

        assert _load_docx_text(_get_docx_bytes(doc)) == "| Dept | r0 |\n| Dept | r1 |\n| Dept | r2 |"
        assert [call.args[1].text for call in mock_get_cell_text.call_args_list] == ["Dept", "r0", "r1", "r2"]

    def test_docx_grid_before_and_after_keep_columns(self):
        doc = _create_docx()
        table = doc.add_table(rows=3, cols=3)
        _fill_docx_table(table, [["Product", "Revenue", "Cost"], ["", "100", "80"], ["Widget", "5", ""]])
        starts_late, ends_early = table.rows[1]._tr, table.rows[2]._tr
        starts_late.remove(starts_late.tc_lst[0])
        starts_late.get_or_add_trPr().get_or_add_gridBefore().val = 1
        ends_early.remove(ends_early.tc_lst[-1])
        ends_early.get_or_add_trPr().get_or_add_gridAfter().val = 1

        assert _load_docx_text(_get_docx_bytes(doc)) == (
            "| Product | Revenue | Cost |\n|  | 100 | 80 |\n| Widget | 5 |  |"
        )

    @pytest.mark.parametrize(
        ("grid_before", "grid_after", "expected_row"),
        [
            pytest.param(1000, 0, "|  | x |", id="grid-before"),
            pytest.param(0, 1000, "| x |  |", id="grid-after"),
            pytest.param(1000, 1000, "|  | x |", id="grid-before-and-after"),
            pytest.param(-5, 1000, "| x |  |", id="negative-grid-before"),
        ],
    )
    def test_docx_grid_values_capped_at_column_count(self, grid_before, grid_after, expected_row):
        doc = _create_docx()
        table = doc.add_table(rows=2, cols=2)
        _fill_docx_table(table, [["a", "b"], ["x", ""]])
        row = table.rows[1]._tr
        row.remove(row.tc_lst[1])
        tr_pr = row.get_or_add_trPr()
        tr_pr.get_or_add_gridBefore().val = grid_before
        tr_pr.get_or_add_gridAfter().val = grid_after

        assert _load_docx_text(_get_docx_bytes(doc)) == f"| a | b |\n{expected_row}"

    @pytest.mark.parametrize(
        ("grid_before", "grid_after", "expected_row"),
        [
            pytest.param(1, 0, "|  | c | d |", id="grid-before"),
            pytest.param(0, 1, "| c | d |  |", id="grid-after"),
        ],
    )
    def test_docx_table_without_grid_sized_by_widest_row(self, grid_before, grid_after, expected_row):
        doc = _create_docx()
        table = doc.add_table(rows=2, cols=2)
        _fill_docx_table(table, [["a", "b"], ["c", "d"]])
        tr_pr = table.rows[1]._tr.get_or_add_trPr()
        tr_pr.get_or_add_gridBefore().val = grid_before
        tr_pr.get_or_add_gridAfter().val = grid_after
        table._tbl.remove(table._tbl.tblGrid)

        assert _load_docx_text(_get_docx_bytes(doc)) == f"| a | b |\n{expected_row}"

    @pytest.mark.parametrize(
        ("grid_before", "grid_after"),
        [
            pytest.param(-1, 0, id="negative-grid-before"),
            pytest.param(0, -1, id="negative-grid-after"),
        ],
    )
    def test_docx_table_without_grid_ignores_negative_grid_values(self, grid_before, grid_after):
        doc = _create_docx()
        table = doc.add_table(rows=1, cols=2)
        _fill_docx_table(table, [["c", "d"]])
        tr_pr = table.rows[0]._tr.get_or_add_trPr()
        tr_pr.get_or_add_gridBefore().val = grid_before
        tr_pr.get_or_add_gridAfter().val = grid_after
        table._tbl.remove(table._tbl.tblGrid)

        assert _load_docx_text(_get_docx_bytes(doc)) == "| c | d |"

    def test_docx_table_without_grid_or_rows_left_out_without_warning(self, caplog):
        doc = _create_docx()
        tbl = doc.add_table(rows=1, cols=2)._tbl
        tbl.remove(tbl.tr_lst[0])
        tbl.remove(tbl.tblGrid)

        assert _load_docx(_get_docx_bytes(doc)) == {"text": "", "metadata": {}}
        assert not [message for message in caplog.messages if message.startswith("Skipping a table")]

    @pytest.mark.parametrize(
        "remove_grid",
        [
            pytest.param(False, id="with-grid"),
            pytest.param(True, id="without-grid"),
        ],
    )
    def test_docx_table_wider_than_limit_skipped_with_warning(self, remove_grid, caplog):
        doc = _create_docx()
        for column_count in (1000, 1001):
            table = doc.add_table(rows=1, cols=column_count)
            table.cell(0, 0).text = "x"
            if remove_grid:
                table._tbl.remove(table._tbl.tblGrid)

        assert _load_docx_text(_get_docx_bytes(doc)) == f"| {' | '.join(['x'] + [''] * 999)} |"
        assert (
            "Skipping a table in <bytes:.docx>: "
            "ValueError('the table has 1001 columns, which exceeds the maximum of 1000')"
        ) in caplog.messages

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_TABLE_MAX_CHARS", 12)
    def test_docx_table_text_over_limit_skipped_with_warning(self, caplog):
        # A row counts its text plus 3 characters per cell, so 6 + 6 fits the limit and 6 + 7 does not.
        raw = _build_docx_bytes([["abc"], ["abc"]], [["abc"], ["abcd"]])

        assert _load_docx(raw) == {"text": "| abc |\n| abc |", "metadata": {"truncated": True}}
        assert (
            "Skipping a table in <bytes:.docx>: "
            "ValueError('the table text exceeds the maximum of 12 characters')"
        ) in caplog.messages

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_TABLE_MAX_CHARS", 12)
    def test_docx_padding_and_repeated_merge_text_count_toward_text_limit(self, caplog):
        doc = _create_docx()
        # "x" padded with w:gridAfter to 4 columns counts 1 + 4 * 3.
        padded = doc.add_table(rows=1, cols=4)
        padded.cell(0, 0).text = "x"
        tr = padded.rows[0]._tr
        for tc in tr.tc_lst[1:]:
            tr.remove(tc)
        tr.get_or_add_trPr().get_or_add_gridAfter().val = 3
        # A vertical merge repeats its text on each row it spans: 7 + 7.
        merged = doc.add_table(rows=2, cols=1)
        merged.cell(0, 0).merge(merged.cell(1, 0)).text = "abcd"

        assert _load_docx_text(_get_docx_bytes(doc)) == ""
        assert (
            caplog.messages.count(
                "Skipping a table in <bytes:.docx>: "
                "ValueError('the table text exceeds the maximum of 12 characters')"
            )
            == 2
        )

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_TABLE_MAX_CHARS", 20)
    def test_docx_nested_table_text_counts_toward_parent_table_limit(self, caplog):
        doc = _create_docx()
        outer = doc.add_table(rows=1, cols=2)
        outer.cell(0, 0).text = "keep"
        # The inner table fits (8 + 3), but its parent repeats it on both merged rows: 11 + 11.
        parent = outer.cell(0, 1).add_table(rows=2, cols=1)
        parent.cell(0, 0).merge(parent.cell(1, 0)).add_table(rows=1, cols=1).cell(0, 0).text = "aaaaaaaa"

        assert _load_docx_text(_get_docx_bytes(doc)) == "| keep |  |"
        assert (
            "Skipping a table in <bytes:.docx>: "
            "ValueError('the table text exceeds the maximum of 20 characters')"
        ) in caplog.messages

    def test_docx_paragraph_text_read_like_python_docx(self):
        # The run elements that python-docx turns into text, a hyperlink, and elements it skips,
        # including deleted text and a run inside a tracked insertion.
        raw = _build_docx_bytes_from_xml(
            "<w:p><w:pPr/><w:proofErr/>"
            "<w:r><w:rPr/><w:t>a</w:t><w:tab/><w:t>b</w:t><w:br/><w:t>c</w:t>"
            f"{_PAGE_BREAK}<w:cr/><w:t>d</w:t><w:noBreakHyphen/><w:t>e</w:t>"
            '<w:ptab w:relativeTo="margin" w:alignment="right" w:leader="none"/><w:lastRenderedPageBreak/></w:r>'
            "<w:r><w:delText>deleted</w:delText></w:r>"
            "<w:hyperlink><w:r><w:t>link</w:t></w:r></w:hyperlink>"
            '<w:ins w:id="1" w:author="a"><w:r><w:t>inserted</w:t></w:r></w:ins>'
            '<w:r><w:t xml:space="preserve"> z </w:t></w:r></w:p>'
        )
        docx = pytest.importorskip("docx", reason="needs the 'docx' extra")
        (paragraph,) = docx.Document(io.BytesIO(raw)).paragraphs

        # The literal keeps the comparison from passing on two empty strings.
        assert _load_docx_text(raw) == paragraph.text == "a\tb\nc\nd-e\tlink z "

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_CHARS", 12)
    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_ELEMENTS", 15)
    @pytest.mark.parametrize(
        ("build", "expected", "reason"),
        [
            # Each paragraph is 3 elements: the paragraph, its run and the run's w:t.
            pytest.param(
                lambda: _build_docx_bytes("aaaa", "bbbb", "cccc", "dddd"),
                "aaaa\n\nbbbb\n\ncccc",
                "its text exceeds 12 characters",
                id="text-over-limit",
            ),
            # 4 + 3 + 3 separators + 3 is over the limit in the table's second row, and the
            # paragraph after the table is left out too.
            pytest.param(
                lambda: _build_docx_bytes("keep", [["abc"], ["abc"]], "after"),
                "keep",
                "its text exceeds 12 characters",
                id="text-over-limit-inside-table",
            ),
            pytest.param(
                lambda: _build_docx_bytes(*[""] * 16, "late"),
                "",
                _ELEMENTS_REASON,
                id="empty-paragraphs",
            ),
            # The table, its row and 4 cells, then 3 for each cell paragraph.
            pytest.param(
                lambda: _build_docx_bytes([["a", "b", "c", "d"]]),
                "",
                _ELEMENTS_REASON,
                id="cells-and-their-paragraphs",
            ),
            pytest.param(
                lambda: _build_docx_bytes_from_xml("<w:tbl/>" * 16 + _LATE),
                "",
                _ELEMENTS_REASON,
                id="empty-tables",
            ),
            pytest.param(
                lambda: _build_docx_bytes_from_xml(f"<w:tbl>{_ONE_COLUMN}{'<w:tr/>' * 15}</w:tbl>{_LATE}"),
                "",
                _ELEMENTS_REASON,
                id="empty-rows",
            ),
            # Without a paragraph in any of them, so only the w:tc elements are counted.
            pytest.param(
                lambda: _build_docx_bytes_from_xml(
                    f"<w:tbl>{_ONE_COLUMN}<w:tr>{'<w:tc/>' * 14}</w:tr></w:tbl>{_LATE}"
                ),
                "",
                _ELEMENTS_REASON,
                id="cells-in-a-row",
            ),
            # The table and 4 rows, then 3 empty cells of padding in each row.
            pytest.param(
                lambda: _build_docx_bytes_from_xml(
                    f"<w:tbl><w:tblGrid>{'<w:gridCol/>' * 3}</w:tblGrid>"
                    f"{_GRID_BEFORE_3_ROW * 4}</w:tbl>{_LATE}"
                ),
                "",
                _ELEMENTS_REASON,
                id="grid-before-padding",
            ),
            pytest.param(
                lambda: _build_docx_bytes_from_xml(_GRID_SPAN_TABLE + _LATE),
                "",
                _ELEMENTS_REASON,
                id="grid-span-columns",
            ),
            pytest.param(
                lambda: _build_docx_bytes_from_xml(f"<w:p>{'<w:r/>' * 15}</w:p>{_LATE}"),
                "",
                _ELEMENTS_REASON,
                id="runs-in-a-paragraph",
            ),
            pytest.param(
                lambda: _build_docx_bytes_from_xml(
                    f"<w:p><w:hyperlink>{'<w:r/>' * 14}</w:hyperlink></w:p>{_LATE}"
                ),
                "",
                _ELEMENTS_REASON,
                id="runs-in-a-hyperlink",
            ),
            # Page breaks add no text, so only the element count stops them.
            pytest.param(
                lambda: _build_docx_bytes_from_xml(f"<w:p><w:r>{_PAGE_BREAK * 14}</w:r></w:p>{_LATE}"),
                "",
                _ELEMENTS_REASON,
                id="breaks-in-a-run",
            ),
            # The table, its row and cell, then the cell paragraph and its 12 runs.
            pytest.param(
                lambda: _build_docx_bytes_from_xml(
                    f"<w:tbl>{_ONE_COLUMN}<w:tr><w:tc><w:p>{'<w:r/>' * 12}</w:p></w:tc></w:tr></w:tbl>{_LATE}"
                ),
                "",
                _ELEMENTS_REASON,
                id="runs-in-a-cell-paragraph",
            ),
        ],
    )
    def test_docx_document_over_limit_stops_with_warning(self, build, expected, reason, caplog):
        assert _load_docx(build()) == {"text": expected, "metadata": {"truncated": True}}
        assert f"Stopped reading <bytes:.docx> because {reason}; the rest is left out." in caplog.messages

    @pytest.mark.parametrize(
        ("limit", "value", "build", "expected"),
        [
            # 12 characters, and 9 elements: each paragraph, its run and the run's w:t.
            pytest.param(
                "_DOCX_MAX_CHARS",
                12,
                lambda: _build_docx_bytes("aaaa", "bbbb", "cccc"),
                "aaaa\n\nbbbb\n\ncccc",
                id="text",
            ),
            pytest.param(
                "_DOCX_MAX_ELEMENTS",
                9,
                lambda: _build_docx_bytes("aaaa", "bbbb", "cccc"),
                "aaaa\n\nbbbb\n\ncccc",
                id="elements",
            ),
            pytest.param(
                "_DOCX_MAX_CHARS",
                14,
                _build_merged_table_docx_bytes,
                "keep\n\n| ab |\n| ab |",
                id="text-with-repeated-merge",
            ),
            # The 21 elements of the table, then 3 for the paragraph after it.
            pytest.param(
                "_DOCX_MAX_ELEMENTS",
                24,
                lambda: _build_docx_bytes_from_xml(_GRID_SPAN_TABLE + _LATE),
                "late",
                id="elements-with-grid-span-columns",
            ),
        ],
    )
    def test_docx_document_at_limit_read_in_full(self, limit, value, build, expected, caplog):
        raw = build()
        with patch(f"airflow.providers.common.ai.operators.document_loader.{limit}", value):
            document = _load_docx(raw)

        assert document == {"text": expected, "metadata": {}}
        assert not [message for message in caplog.messages if message.startswith("Stopped reading")]

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_CHARS", 12)
    def test_docx_repeated_merge_text_counts_toward_document_limit(self):
        assert _load_docx_text(_build_merged_table_docx_bytes()) == "keep"

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_CHARS", 10)
    @patch.object(
        DocumentLoaderOperator,
        "_get_docx_table_rows",
        autospec=True,
        side_effect=DocumentLoaderOperator._get_docx_table_rows,
    )
    def test_docx_document_limit_stops_inside_a_cell_before_its_other_tables(self, read_table):
        doc = _create_docx()
        cell = doc.add_table(rows=1, cols=1).cell(0, 0)
        for _ in range(5):
            cell.add_table(rows=1, cols=1).cell(0, 0).text = "aaaa"

        assert _load_docx_text(_get_docx_bytes(doc)) == ""
        # The outer table and the first two nested ones: the second nested table goes over 10.
        assert read_table.call_count == 3

    def test_docx_vmerge_continuation_lines_up_after_capped_grid_before(self):
        doc = _create_docx()
        table = doc.add_table(rows=2, cols=2)
        _fill_docx_table(table, [["a", "b"], ["", ""]])
        row = table.rows[1]._tr
        row.remove(row.tc_lst[0])
        row.get_or_add_trPr().get_or_add_gridBefore().val = 1000
        table.rows[0]._tr.tc_lst[1].vMerge = "restart"
        row.tc_lst[0].vMerge = "continue"

        assert _load_docx_text(_get_docx_bytes(doc)) == "| a | b |\n|  | b |"

    @pytest.mark.parametrize(
        ("break_first_cell", "error"),
        [
            pytest.param(
                # A vMerge continuation in the first row has no cell above it to continue.
                lambda tc_pr: tc_pr.get_or_add_vMerge(),
                "ValueError('w:vMerge continuation of cell 1 does not line up with a cell above it')",
                id="first-row-vmerge-continuation",
            ),
            pytest.param(
                lambda tc_pr: tc_pr.get_or_add_gridSpan(),
                "InvalidXmlError(\"required 'w:val' attribute not present on element "
                '{http://schemas.openxmlformats.org/wordprocessingml/2006/main}gridSpan")',
                id="gridspan-without-val",
            ),
            pytest.param(
                lambda tc_pr: setattr(tc_pr.get_or_add_gridSpan(), "val", 100_000_000),
                "ValueError('w:gridSpan 100000000 of cell 1 does not fit the 2 table columns')",
                id="gridspan-wider-than-table",
            ),
            pytest.param(
                lambda tc_pr: setattr(tc_pr.get_or_add_gridSpan(), "val", 0),
                "ValueError('w:gridSpan 0 of cell 1 does not fit the 2 table columns')",
                id="gridspan-zero",
            ),
            pytest.param(
                # The first cell spans both columns on its own, so the second cell is one too many.
                lambda tc_pr: setattr(tc_pr.get_or_add_gridSpan(), "val", 2),
                "ValueError('w:gridSpan 1 of cell 2 does not fit the 2 table columns')",
                id="gridspans-together-wider-than-table",
            ),
        ],
    )
    def test_docx_unreadable_table_skipped_with_warning(self, break_first_cell, error, caplog):
        doc = _create_docx()
        doc.add_paragraph("Before")
        unreadable = doc.add_table(rows=2, cols=2)
        break_first_cell(unreadable.cell(0, 0)._tc.get_or_add_tcPr())
        doc.add_paragraph("After")
        _fill_docx_table(doc.add_table(rows=1, cols=2), [["Name", "Qty"]])

        assert _load_docx(_get_docx_bytes(doc)) == {
            "text": "Before\n\nAfter\n\n| Name | Qty |",
            "metadata": {"truncated": True},
        }
        assert f"Skipping a table in <bytes:.docx>: {error}" in caplog.messages

    @pytest.mark.parametrize(
        "merged_row",
        [
            pytest.param(0, id="continuation-narrower-than-cell-above"),
            pytest.param(1, id="continuation-wider-than-cell-above"),
        ],
    )
    def test_docx_vmerge_continuation_not_lining_up_skipped_with_warning(self, merged_row, caplog):
        doc = _create_docx()
        doc.add_paragraph("Before")
        unreadable = doc.add_table(rows=2, cols=3)
        _fill_docx_table(unreadable, [["a", "b", "c"], ["d", "e", "f"]])
        # The merged row's first cell spans 2 columns while the other row's first cell spans 1.
        unreadable.cell(merged_row, 0).merge(unreadable.cell(merged_row, 1))
        unreadable.rows[1]._tr.tc_lst[0].vMerge = "continue"
        doc.add_paragraph("After")

        assert _load_docx_text(_get_docx_bytes(doc)) == "Before\n\nAfter"
        assert (
            "Skipping a table in <bytes:.docx>: "
            "ValueError('w:vMerge continuation of cell 1 does not line up with a cell above it')"
        ) in caplog.messages

    def test_docx_unreadable_nested_table_skipped_with_warning(self, caplog):
        doc = _create_docx()
        doc.add_paragraph("Before")
        outer = doc.add_table(rows=2, cols=2)
        _fill_docx_table(outer, [["Name", "Qty"], ["Apple", ""]])
        nested = outer.cell(1, 1).add_table(rows=2, cols=2)
        nested.cell(0, 0)._tc.get_or_add_tcPr().get_or_add_vMerge()
        doc.add_paragraph("After")

        assert _load_docx(_get_docx_bytes(doc)) == {
            "text": "Before\n\n| Name | Qty |\n| Apple |  |\n\nAfter",
            "metadata": {"truncated": True},
        }
        assert (
            "Skipping a table in <bytes:.docx>: "
            "ValueError('w:vMerge continuation of cell 1 does not line up with a cell above it')"
        ) in caplog.messages

    def test_docx_nested_table_flattened_into_its_cell(self):
        doc = _create_docx()
        table = doc.add_table(rows=1, cols=2)
        _fill_docx_table(table, [["Outer", "Right"]])
        _fill_docx_table(table.cell(0, 0).add_table(rows=2, cols=2), [["n1", "n2"], ["n3", "n4"]])

        assert _load_docx_text(_get_docx_bytes(doc)) == "| Outer n1 / n2; n3 / n4 | Right |"

    # python-docx parses about 360 KB of the XML in its template, so the limits sit above it.
    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_XML_BYTES", 500_000)
    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_UNCOMPRESSED_BYTES", 2_000_000)
    @pytest.mark.parametrize(
        ("build", "match"),
        [
            pytest.param(
                lambda raw: _edit_docx_part(
                    raw, "word/document.xml", b"<w:body>", b"<w:body>" + b"<w:p/>" * 50_000
                ),
                "XML parts total",
                id="xml-parts-over-limit-together",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(raw, _CONTENT_TYPES, b"</Types>", _HEADER_OVERRIDE + b"</Types>"),
                    add={"word/media/a.png": b" " * 300_000},
                ),
                "XML parts total",
                id="xml-content-type-under-image-name",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(raw, _CONTENT_TYPES, b"</Types>", _HEADER_OVERRIDE + b"</Types>"),
                    add={"word/media/A.png": b" " * 300_000},
                ),
                "XML parts total",
                id="zip-member-name-matched-ignoring-case",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(
                        raw,
                        _CONTENT_TYPES,
                        b"</Types>",
                        _HEADER_OVERRIDE.replace(b"/word/media/a.png", b"/WORD/MEDIA/A.PNG") + b"</Types>",
                    ),
                    add={"word/media/a.png": b" " * 300_000},
                ),
                "XML parts total",
                id="override-matched-ignoring-case",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(
                        raw, _CONTENT_TYPES, b"</Types>", _HEADER_DEFAULT_UPPERCASE + b"</Types>"
                    ),
                    add={"word/media/a.png": b" " * 300_000},
                ),
                "XML parts total",
                id="default-extension-matched-ignoring-case",
            ),
            pytest.param(
                lambda raw: _edit_docx_part(
                    _edit_docx_part(
                        _edit_docx_part(
                            raw, "word/document.xml", b"<w:body>", b"<w:body>" + b"<w:p/>" * 50_000
                        ),
                        _CONTENT_TYPES,
                        b"<Types",
                        _HIDE_DOCUMENT_DOCTYPE,
                    ),
                    _CONTENT_TYPES,
                    b"</Types>",
                    b"&hide;</Types>",
                ),
                "XML parts total",
                id="entity-overriding-the-document-type",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(raw, _CONTENT_TYPES, _RELS_DEFAULT, b""),
                    add={"word/_rels/padding.xml.rels": b" " * 300_000},
                ),
                "XML parts total",
                id="rels-part-without-content-type",
            ),
            pytest.param(
                lambda raw: _edit_docx_part(raw, _CONTENT_TYPES, b"</Types>", b"</Types>" + b"x" * 1_100_000),
                "XML parts total",
                id="content-types-over-limit-not-parsed",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(raw, add={"word/media/padding.bin": bytes(1_300_000)}),
                "parts total",
                id="all-parts-over-limit",
            ),
        ],
    )
    def test_docx_over_uncompressed_size_limit_raises(self, build, match):
        raw = build(_get_docx_bytes(_create_docx()))

        with pytest.raises(ValueError, match=match):
            _load_docx_text(raw)

    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_XML_BYTES", 500_000)
    @patch("airflow.providers.common.ai.operators.document_loader._DOCX_MAX_UNCOMPRESSED_BYTES", 2_000_000)
    @pytest.mark.parametrize(
        "build",
        [
            pytest.param(
                lambda raw: _rewrite_docx_parts(raw, add={"word/media/padding.bin": bytes(500_000)}),
                id="binary-part",
            ),
            pytest.param(
                lambda raw: _rewrite_docx_parts(
                    _edit_docx_part(raw, _CONTENT_TYPES, b"</Types>", _SVG_DEFAULT + b"</Types>"),
                    add={"word/media/a.svg": b" " * 500_000},
                ),
                id="svg-image",
            ),
        ],
    )
    def test_docx_parts_not_parsed_stay_out_of_xml_limit(self, build):
        raw = build(_build_docx_bytes("Body text"))

        assert _load_docx_text(raw) == "Body text"

    @pytest.mark.parametrize("compress_type", [zipfile.ZIP_BZIP2, zipfile.ZIP_LZMA], ids=["bzip2", "lzma"])
    def test_docx_part_with_other_compression_raises(self, compress_type):
        buffer = io.BytesIO(_get_docx_bytes(_create_docx()))
        with zipfile.ZipFile(buffer, "a") as zf:
            zf.writestr("word/media/a.bin", b"x", compress_type=compress_type)

        with pytest.raises(ValueError, match="only stored and deflated parts"):
            _load_docx_text(buffer.getvalue())

    @pytest.mark.parametrize(
        ("crc_bytes", "error", "match"),
        [
            pytest.param(0, zipfile.BadZipFile, "Bad CRC-32", id="crc-matches-declared-size"),
            pytest.param(1, ValueError, "more data than its declared size", id="crc-matches-longer-data"),
        ],
    )
    def test_docx_part_longer_than_declared_size_raises(self, crc_bytes, error, match):
        doc = _create_docx()
        doc.add_paragraph("Declared part")
        raw = _get_docx_bytes(doc)
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            document_xml = zf.read("word/document.xml")
        data = document_xml + bytes(1_000_000)
        raw = _set_declared_size(
            _rewrite_docx_parts(raw, replace={"word/document.xml": data}),
            "word/document.xml",
            file_size=len(document_xml),
            crc=zlib.crc32(data[: len(document_xml) + crc_bytes]),
        )

        with pytest.raises(error, match=match):
            _load_docx_text(raw)


class TestFileDiscovery:
    def test_glob_multiple_files(self, tmp_path):
        (tmp_path / "a.txt").write_text("file a", encoding="utf-8")
        (tmp_path / "b.txt").write_text("file b", encoding="utf-8")
        (tmp_path / "c.md").write_text("file c", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path / "*.txt"))
        result = op.execute(context={})

        assert len(result) == 2
        texts = {doc["text"] for doc in result}
        assert texts == {"file a", "file b"}

    def test_recursive_glob(self, tmp_path):
        nested = tmp_path / "year" / "month"
        nested.mkdir(parents=True)
        (tmp_path / "top.txt").write_text("top", encoding="utf-8")
        (nested / "deep.txt").write_text("deep", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path / "**" / "*.txt"))
        result = op.execute(context={})

        texts = {doc["text"] for doc in result}
        assert texts == {"top", "deep"}

    def test_directory_source(self, tmp_path):
        (tmp_path / "x.txt").write_text("hello", encoding="utf-8")
        (tmp_path / "y.md").write_text("world", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path))
        result = op.execute(context={})

        assert len(result) == 2

    def test_directory_mode_skips_dotfiles(self, tmp_path):
        (tmp_path / "keep.txt").write_text("keep", encoding="utf-8")
        (tmp_path / ".DS_Store").write_bytes(b"\x00\x00")
        (tmp_path / ".hidden.txt").write_text("nope", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path))
        result = op.execute(context={})

        # Only the non-dotfile is parsed; .DS_Store and .hidden.txt are ignored.
        assert len(result) == 1
        assert result[0]["text"] == "keep"

    def test_directory_mode_warns_and_skips_unknown_extensions(self, tmp_path, caplog):
        (tmp_path / "keep.txt").write_text("keep", encoding="utf-8")
        (tmp_path / "stray.xyz").write_text("ignored", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path))
        with caplog.at_level(logging.WARNING):
            result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "keep"
        assert any(".xyz" in record.message for record in caplog.records)

    def test_file_extensions_filter(self, tmp_path):
        (tmp_path / "keep.txt").write_text("keep me", encoding="utf-8")
        (tmp_path / "skip.md").write_text("skip me", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), file_extensions=[".txt"])
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "keep me"

    def test_empty_directory_raises_file_not_found(self, tmp_path):
        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path))
        with pytest.raises(FileNotFoundError, match="No files found"):
            op.execute(context={})

    def test_unknown_extension_on_single_file_raises(self, tmp_path):
        f = tmp_path / "data.xyz"
        f.write_text("some data", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        with pytest.raises(AirflowFailException, match="No parser registered"):
            op.execute(context={})

    def test_unknown_parser_on_source_bytes_raises(self):
        op = DocumentLoaderOperator(task_id="test", source_bytes=b"a,b\n1,2", file_type=".csv", parser="cvs")
        with pytest.raises(AirflowFailException, match="No parser found"):
            op.execute(context={})

    def test_nonexistent_glob_raises_file_not_found(self, tmp_path):
        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path / "*.nope"))
        with pytest.raises(FileNotFoundError, match="No files found"):
            op.execute(context={})

    def test_file_extensions_case_insensitive(self, tmp_path):
        (tmp_path / "keep.txt").write_text("keep me", encoding="utf-8")
        (tmp_path / "skip.md").write_text("skip me", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), file_extensions=[".TXT"])
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "keep me"


class TestCloudUriDispatch:
    """``source_path`` containing a URI scheme routes through ObjectStoragePath."""

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    def test_single_object_uri_returns_one_document(self, mock_osp_cls):
        # `str(mock_obj)` returns whatever MagicMock renders; we only assert
        # the file_name field, not file_path, so leaving __str__ default is
        # fine and avoids mypy's method-assign complaint.
        mock_obj = MagicMock(spec=ObjectStoragePath)
        mock_obj.is_file.return_value = True
        mock_obj.suffix = ".txt"
        mock_obj.name = "report.txt"
        mock_obj.read_bytes.return_value = b"cloud content"
        mock_osp_cls.return_value = mock_obj

        op = DocumentLoaderOperator(
            task_id="test",
            source_path="s3://bucket/dir/report.txt",
            source_conn_id="aws_default",
        )
        result = op.execute(context={})

        mock_osp_cls.assert_called_once_with("s3://bucket/dir/report.txt", conn_id="aws_default")
        assert len(result) == 1
        assert result[0]["text"] == "cloud content"
        assert result[0]["metadata"]["file_name"] == "report.txt"

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    def test_directory_uri_iterates_children(self, mock_osp_cls):
        # Root is a directory; iterdir yields two text files.
        def _mock_child(name: str, content: bytes):
            child = MagicMock(spec=ObjectStoragePath)
            child.is_file.return_value = True
            child.name = name
            child.suffix = "." + name.rsplit(".", 1)[-1]
            child.read_bytes.return_value = content
            return child

        a = _mock_child("a.txt", b"alpha")
        b = _mock_child("b.txt", b"beta")

        root = MagicMock(spec=ObjectStoragePath)
        root.is_file.return_value = False
        root.is_dir.return_value = True
        root.iterdir.return_value = [a, b]
        mock_osp_cls.return_value = root

        op = DocumentLoaderOperator(task_id="test", source_path="s3://bucket/dir/")
        result = op.execute(context={})

        assert {doc["text"] for doc in result} == {"alpha", "beta"}

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    def test_neither_file_nor_dir_uri_raises(self, mock_osp_cls):
        bad = MagicMock(spec=ObjectStoragePath)
        bad.is_file.return_value = False
        bad.is_dir.return_value = False
        mock_osp_cls.return_value = bad

        op = DocumentLoaderOperator(task_id="test", source_path="s3://bucket/missing")
        with pytest.raises(FileNotFoundError, match="neither a file nor a directory"):
            op.execute(context={})

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    def test_glob_uri_matches_across_directories(self, mock_osp_cls):
        def _mock_match(name: str, content: bytes):
            match = MagicMock(spec=ObjectStoragePath)
            match.is_file.return_value = True
            match.name = name
            match.suffix = "." + name.rsplit(".", 1)[-1]
            match.read_bytes.return_value = content
            return match

        root = MagicMock(spec=ObjectStoragePath)
        root.glob.return_value = [_mock_match("a.txt", b"alpha"), _mock_match("b.txt", b"beta")]
        mock_osp_cls.return_value = root

        op = DocumentLoaderOperator(
            task_id="test",
            source_path="s3://bucket/logs/**/*.txt",
            source_conn_id="aws_default",
        )
        result = op.execute(context={})

        mock_osp_cls.assert_called_once_with("s3://bucket/logs", conn_id="aws_default")
        root.glob.assert_called_once_with("**/*.txt")
        assert {doc["text"] for doc in result} == {"alpha", "beta"}

    @patch("airflow.providers.common.compat.sdk.ObjectStoragePath", autospec=True)
    def test_glob_in_bucket_segment_raises(self, mock_osp_cls):
        op = DocumentLoaderOperator(task_id="test", source_path="s3://bucket-*/dir/a.txt")
        with pytest.raises(ValueError, match="scheme or bucket segment"):
            op.execute(context={})

        mock_osp_cls.assert_not_called()


class TestEncoding:
    def test_strict_utf8_default_raises_with_path_context(self, tmp_path):
        f = tmp_path / "latin1.csv"
        # \xff is invalid in UTF-8; surface the file path in the error.
        f.write_bytes(b"\xff\xfe header\nrow\n")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        with pytest.raises(ValueError, match=str(f)) as exc_info:
            op.execute(context={})

        assert str(exc_info.value).count(str(f)) == 1

    def test_encoding_errors_replace_tolerates_garbage(self, tmp_path):
        f = tmp_path / "mixed.txt"
        f.write_bytes(b"hello \xff world")

        op = DocumentLoaderOperator(
            task_id="test",
            source_path=str(f),
            encoding_errors="replace",
        )
        result = op.execute(context={})

        assert "hello" in result[0]["text"]
        assert "world" in result[0]["text"]

    def test_alternative_encoding_succeeds(self, tmp_path):
        f = tmp_path / "latin1.txt"
        f.write_bytes("café".encode("latin-1"))

        op = DocumentLoaderOperator(task_id="test", source_path=str(f), encoding="latin-1")
        result = op.execute(context={})

        assert "café" in result[0]["text"]

    @pytest.mark.parametrize(
        ("file_name", "content", "expected"),
        [
            pytest.param("notes.txt", "Hello", "Hello", id="txt"),
            pytest.param("notes.md", "# Title", "# Title", id="md"),
            pytest.param("people.csv", "name\nAlice\n", "name: Alice", id="csv"),
            pytest.param("person.json", '{"name": "Alice"}', "name: Alice", id="json"),
            pytest.param("people.jsonl", '{"name": "Alice"}\n', "name: Alice", id="jsonl"),
        ],
    )
    def test_leading_byte_order_mark_is_removed(self, tmp_path, file_name, content, expected):
        f = tmp_path / file_name
        f.write_text(content, encoding="utf-8-sig")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert [doc["text"] for doc in result] == [expected]


class TestOutputShape:
    def test_every_item_has_text_and_metadata(self, tmp_path):
        (tmp_path / "a.txt").write_text("doc a", encoding="utf-8")
        (tmp_path / "b.txt").write_text("doc b", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(tmp_path / "*.txt"))
        result = op.execute(context={})

        for doc in result:
            assert "text" in doc
            assert "metadata" in doc
            assert isinstance(doc["text"], str)
            assert isinstance(doc["metadata"], dict)

    def test_metadata_fields_appended(self, tmp_path):
        f = tmp_path / "doc.txt"
        f.write_text("content", encoding="utf-8")

        op = DocumentLoaderOperator(
            task_id="test",
            source_path=str(f),
            metadata_fields={"source": "test_suite", "version": 2},
        )
        result = op.execute(context={})

        assert result[0]["metadata"]["source"] == "test_suite"
        assert result[0]["metadata"]["version"] == 2

    def test_metadata_fields_do_not_override_auto_extracted(self, tmp_path):
        """Auto-extracted file_name wins over a same-key entry in metadata_fields."""
        f = tmp_path / "report.txt"
        f.write_text("content", encoding="utf-8")

        op = DocumentLoaderOperator(
            task_id="test",
            source_path=str(f),
            metadata_fields={"file_name": "spoofed", "extra": "kept"},
        )
        result = op.execute(context={})

        assert result[0]["metadata"]["file_name"] == "report.txt"
        assert result[0]["metadata"]["extra"] == "kept"

    def test_file_metadata_included(self, tmp_path):
        f = tmp_path / "report.txt"
        f.write_text("content", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f))
        result = op.execute(context={})

        assert result[0]["metadata"]["file_name"] == "report.txt"
        assert "file_path" in result[0]["metadata"]

    def test_source_bytes_no_file_metadata(self):
        op = DocumentLoaderOperator(task_id="test", source_bytes=b"hello", file_type=".txt")
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "hello"
        assert "file_name" not in result[0]["metadata"]

    def test_explicit_parser_override(self, tmp_path):
        f = tmp_path / "data.log"
        f.write_text("log line", encoding="utf-8")

        op = DocumentLoaderOperator(task_id="test", source_path=str(f), parser="text")
        result = op.execute(context={})

        assert len(result) == 1
        assert result[0]["text"] == "log line"


# A file that each parser cannot read, and the error the loader gets from it.
_CORRUPT_FILES = [
    pytest.param("notes.txt", b"total \xa35", ValueError, id="text"),  # "£5" in Latin-1, not UTF-8
    # Markup that is not well formed still parses, so only bytes that cannot be decoded fail.
    pytest.param("page.html", b"<p>total \xa35</p>", ValueError, id="html"),
    pytest.param(
        "rows.csv",
        # An unclosed quote pulls the rest of the file into one field, past the reader's limit.
        b'name,notes\na,"unclosed\n' + b"b,fine\n" * 20_000,
        csv.Error,
        id="csv",
    ),
    pytest.param("items.json", b"{not json", json.JSONDecodeError, id="json"),
    pytest.param("items.jsonl", b'{"a": 1}\n{not json\n', ValueError, id="jsonl"),
    pytest.param("report.pdf", b"%PDF-1.7 truncated", _PypdfReadError, id="pdf"),
    pytest.param(
        "memo.docx",
        b"not a docx",
        zipfile.BadZipFile,
        id="docx",
        marks=pytest.mark.skipif(importlib.util.find_spec("docx") is None, reason="needs the 'docx' extra"),
    ),
]


class TestOnFileError:
    @pytest.fixture
    def files(self, tmp_path):
        (tmp_path / "good.txt").write_text("fine")
        (tmp_path / "bad.json").write_text("{not json")
        return tmp_path

    @staticmethod
    def _pypdf_that_cannot_read():
        # pypdf is an optional extra and not a dev dependency, so a stand-in reads the PDF. The
        # other parsers never import it.
        modules = _make_mock_pypdf_module(None)
        modules["pypdf"].PdfReader.side_effect = _PypdfReadError("EOF marker not found")
        return patch.dict("sys.modules", modules)

    @pytest.mark.parametrize(("file_name", "content", "error"), _CORRUPT_FILES)
    def test_raise_raises_each_parsers_error(self, tmp_path, file_name, content, error):
        f = tmp_path / file_name
        f.write_bytes(content)

        with self._pypdf_that_cannot_read():
            with pytest.raises(error) as exc_info:
                DocumentLoaderOperator(task_id="test", source_path=str(f)).execute({})

        assert type(exc_info.value) is error

    @pytest.mark.parametrize(("file_name", "content", "error"), _CORRUPT_FILES)
    def test_fail_fails_without_retrying_for_each_parser(self, tmp_path, file_name, content, error):
        f = tmp_path / file_name
        f.write_bytes(content)

        with self._pypdf_that_cannot_read():
            with pytest.raises(AirflowFailException) as exc_info:
                DocumentLoaderOperator(task_id="test", source_path=str(f), on_file_error="fail").execute({})

        assert str(f) in str(exc_info.value)
        assert type(exc_info.value.__cause__) is error

    @pytest.mark.parametrize(("file_name", "content", "error"), _CORRUPT_FILES)
    def test_skip_leaves_out_and_reports_a_corrupt_file_for_each_parser(
        self, tmp_path, file_name, content, error
    ):
        (tmp_path / "good.md").write_text("fine")
        f = tmp_path / file_name
        f.write_bytes(content)
        ti = MagicMock(spec=["xcom_push"])

        with self._pypdf_that_cannot_read():
            documents = DocumentLoaderOperator(
                task_id="test", source_path=str(tmp_path), on_file_error="skip"
            ).execute({"ti": ti})

        assert [doc["text"] for doc in documents] == ["fine"]
        ti.xcom_push.assert_called_once()
        (skipped,) = ti.xcom_push.call_args.kwargs["value"]
        assert skipped["file_path"] == str(f)
        assert skipped["error"].startswith(f"{error.__name__}(")

    def test_skip_keeps_going_and_reports_the_file(self, files, caplog):
        ti = MagicMock(spec=["xcom_push"])

        documents = DocumentLoaderOperator(
            task_id="test", source_path=str(files), on_file_error="skip"
        ).execute({"ti": ti})

        assert [doc["text"] for doc in documents] == ["fine"]
        ti.xcom_push.assert_called_once_with(
            key="skipped_files",
            value=[
                {
                    "file_path": str(files / "bad.json"),
                    "error": "JSONDecodeError('Expecting property name enclosed in double quotes: "
                    "line 1 column 2 (char 1)')",
                }
            ],
        )
        assert caplog.messages == [
            f"Skipped 1 of 2 files that could not be parsed: {files / 'bad.json'}; "
            "each file's error is in the skipped_files XCom",
            "Parsed 1 documents from 2 file(s)",
        ]

    def test_the_warning_names_only_the_first_five_skipped_files(self, tmp_path, caplog):
        for i in range(7):
            (tmp_path / f"bad{i}.json").write_text("{not json")
        (tmp_path / "good.txt").write_text("fine")
        ti = MagicMock(spec=["xcom_push"])

        DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), on_file_error="skip").execute(
            {"ti": ti}
        )

        shown = ", ".join(str(tmp_path / f"bad{i}.json") for i in range(5))
        assert caplog.messages == [
            f"Skipped 7 of 8 files that could not be parsed: {shown} and 2 more; "
            "each file's error is in the skipped_files XCom",
            "Parsed 1 documents from 8 file(s)",
        ]
        assert [item["file_path"] for item in ti.xcom_push.call_args.kwargs["value"]] == [
            str(tmp_path / f"bad{i}.json") for i in range(7)
        ]

    def test_without_a_task_instance_the_warning_does_not_point_to_xcom(self, files, caplog):
        DocumentLoaderOperator(task_id="test", source_path=str(files), on_file_error="skip").execute({})

        assert caplog.messages == [
            f"Skipped 1 of 2 files that could not be parsed: {files / 'bad.json'}",
            "Parsed 1 documents from 2 file(s)",
        ]

    def test_raise_by_default_raises_the_parsers_error_so_retries_apply(self, files, caplog):
        # A file read while its producer is still writing it can parse on a later try.
        with pytest.raises(json.JSONDecodeError):
            DocumentLoaderOperator(task_id="test", source_path=str(files)).execute({})

        assert caplog.messages == []

    def test_fail_fails_without_retrying(self, files, caplog):
        with pytest.raises(AirflowFailException) as exc_info:
            DocumentLoaderOperator(task_id="test", source_path=str(files), on_file_error="fail").execute({})

        assert str(exc_info.value) == (
            f"Could not parse {files / 'bad.json'}: "
            "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
        )
        assert isinstance(exc_info.value.__cause__, json.JSONDecodeError)
        assert caplog.messages == []

    def test_source_bytes_that_cannot_be_parsed_fail_without_retrying(self):
        with pytest.raises(AirflowFailException) as exc_info:
            DocumentLoaderOperator(
                task_id="test", source_bytes=b"{not json", file_type=".json", on_file_error="fail"
            ).execute({})

        assert str(exc_info.value) == (
            "Could not parse <bytes:.json>: "
            "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
        )

    def test_skip_leaves_out_source_bytes_that_cannot_be_parsed(self):
        ti = MagicMock(spec=["xcom_push"])

        documents = DocumentLoaderOperator(
            task_id="test", source_bytes=b"{not json", file_type=".json", on_file_error="skip"
        ).execute({"ti": ti})

        assert documents == []
        (call,) = ti.xcom_push.call_args_list
        assert [item["file_path"] for item in call.kwargs["value"]] == ["<bytes:.json>"]

    @pytest.mark.parametrize(
        ("setting", "message"),
        [
            pytest.param({"parser": "ocr"}, "No parser found for backend 'ocr'.", id="parser"),
            pytest.param({"file_type": ".xyz"}, "No parser registered for extension '.xyz'.", id="file_type"),
        ],
    )
    @pytest.mark.parametrize("on_file_error", ["raise", "fail", "skip"])
    def test_a_setting_with_no_parser_fails_without_retrying_and_is_never_skipped(
        self, files, on_file_error, setting, message
    ):
        # A setting to fix, not a bad file: skipping it would leave out every file, and a retry
        # renders the same setting.
        with pytest.raises(AirflowFailException, match=re.escape(message)):
            DocumentLoaderOperator(
                task_id="test", source_path=str(files), on_file_error=on_file_error, **setting
            ).execute({})

    @pytest.mark.parametrize("on_file_error", ["raise", "fail", "skip"])
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(MemoryError(), id="out-of-memory"),
            pytest.param(
                AirflowOptionalProviderFeatureException("pypdf is not installed"), id="missing-extra"
            ),
        ],
    )
    def test_an_error_that_is_not_about_the_file_raises_as_it_is(self, files, on_file_error, error):
        with patch.object(DocumentLoaderOperator, "_parse_json_text", autospec=True, side_effect=error):
            with pytest.raises(type(error)) as exc_info:
                DocumentLoaderOperator(
                    task_id="test", source_path=str(files), on_file_error=on_file_error
                ).execute({})

        assert exc_info.value is error

    def test_invalid_value(self):
        # Through a dict, as a mistyped value reaches it at run time; mypy rejects the literal.
        kwargs: dict[str, Any] = {"on_file_error": "ignore"}
        with pytest.raises(
            ValueError, match=re.escape("on_file_error must be 'raise', 'fail' or 'skip', got 'ignore'.")
        ):
            DocumentLoaderOperator(task_id="test", source_path="/x", **kwargs)

    def test_skip_pushes_an_empty_list_when_nothing_is_skipped(self, tmp_path):
        # So a downstream xcom_pull(key="skipped_files") gets [] on a clean run, not None.
        (tmp_path / "good.txt").write_text("fine")
        ti = MagicMock(spec=["xcom_push"])

        DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), on_file_error="skip").execute(
            {"ti": ti}
        )

        ti.xcom_push.assert_called_once_with(key="skipped_files", value=[])

    def test_skip_fails_when_no_file_of_a_directory_can_be_parsed(self, tmp_path):
        # A folder with no file that parses points to a setting or an export to fix.
        for name in ("a.json", "b.json"):
            (tmp_path / name).write_text("{not json")
        ti = MagicMock(spec=["xcom_push"])

        with pytest.raises(
            AirflowFailException, match=re.escape(f"Could not parse any of the 2 files in {tmp_path}: ")
        ) as exc_info:
            DocumentLoaderOperator(task_id="test", source_path=str(tmp_path), on_file_error="skip").execute(
                {"ti": ti}
            )

        assert str(exc_info.value).endswith("; each file's error is in the skipped_files XCom")
        assert [item["file_path"] for item in ti.xcom_push.call_args.kwargs["value"]] == [
            str(tmp_path / "a.json"),
            str(tmp_path / "b.json"),
        ]

    @pytest.mark.parametrize("pattern", ["", "*.json"], ids=["directory", "glob"])
    def test_skip_fails_on_a_directory_or_glob_even_when_it_holds_one_file(self, tmp_path, pattern):
        # The author asked for whatever the folder or glob holds, not for this file, and
        # nothing in it could be parsed.
        (tmp_path / "bad.json").write_text("{not json")
        source_path = str(tmp_path / pattern) if pattern else str(tmp_path)

        with pytest.raises(
            AirflowFailException, match=re.escape(f"Could not parse the only file in {source_path}: ")
        ):
            DocumentLoaderOperator(task_id="test", source_path=source_path, on_file_error="skip").execute({})

    def test_skip_leaves_out_a_single_named_file_that_cannot_be_parsed(self, tmp_path):
        # Asking to skip the one file named means no documents rather than a failure, as in a
        # task mapped over files one at a time, whose downstream task sees an empty list.
        f = tmp_path / "bad.json"
        f.write_text("{not json")

        documents = DocumentLoaderOperator(task_id="test", source_path=str(f), on_file_error="skip").execute(
            {}
        )

        assert documents == []

    def test_files_that_parse_to_no_documents_are_not_skipped(self, tmp_path):
        (tmp_path / "a.csv").write_text("name,amount\n")
        (tmp_path / "b.csv").write_text("name,amount\n")
        ti = MagicMock(spec=["xcom_push"])

        documents = DocumentLoaderOperator(
            task_id="test", source_path=str(tmp_path), on_file_error="skip"
        ).execute({"ti": ti})

        assert documents == []
        ti.xcom_push.assert_called_once_with(key="skipped_files", value=[])

    @pytest.mark.parametrize("on_file_error", ["raise", "fail", "skip"])
    @pytest.mark.parametrize(
        "setting",
        [
            pytest.param({"encoding": "utf8x"}, id="mistyped-encoding"),
            pytest.param({"encoding": "base64"}, id="not-a-text-encoding"),
            pytest.param({"encoding_errors": "lenient"}, id="unknown-error-handler"),
        ],
    )
    def test_an_encoding_python_cannot_use_fails_without_retrying_and_is_never_skipped(
        self, tmp_path, on_file_error, setting
    ):
        # A setting to fix: skipping would leave out every text file, and a retry renders the
        # same setting.
        f = tmp_path / "notes.txt"
        # Not UTF-8, so an unknown error handler is looked up too.
        f.write_bytes(b"\xff text")

        with pytest.raises(AirflowFailException, match=re.escape(f"Cannot decode {f} with encoding=")):
            DocumentLoaderOperator(
                task_id="test", source_path=str(f), on_file_error=on_file_error, **setting
            ).execute({})

    @pytest.mark.parametrize("on_file_error", ["raise", "fail", "skip"])
    def test_an_encrypted_pdf_without_cryptography_is_a_missing_extra_not_a_bad_file(
        self, tmp_path, on_file_error
    ):
        f = tmp_path / "encrypted.pdf"
        f.write_bytes(b"%PDF-1.7 ...")
        modules = _make_mock_pypdf_module(None)
        modules["pypdf"].PdfReader.side_effect = _PypdfDependencyError(
            "cryptography>=3.1 is required for AES algorithm"
        )

        with patch.dict("sys.modules", modules):
            with pytest.raises(
                AirflowOptionalProviderFeatureException,
                match=re.escape(f"{f}: cryptography>=3.1 is required"),
            ):
                DocumentLoaderOperator(
                    task_id="test", source_path=str(f), on_file_error=on_file_error
                ).execute({})

    def test_a_file_with_no_parser_fails_before_it_is_read(self, tmp_path):
        # On object storage, reading the file would download it whole first.
        (tmp_path / "export.xyz").write_text("data")

        with patch.object(Path, "read_bytes", autospec=True) as read_bytes:
            with pytest.raises(AirflowFailException, match="No parser registered for extension '.xyz'"):
                DocumentLoaderOperator(task_id="test", source_path=str(tmp_path / "*.xyz")).execute({})

        read_bytes.assert_not_called()

    def test_a_file_that_cannot_be_read_is_not_skipped(self, files):
        # A read error, such as a dropped connection to object storage, is not a problem with
        # the file, so a retry should read it again rather than this attempt leaving it out.
        with patch.object(Path, "read_bytes", autospec=True, side_effect=OSError("connection reset")):
            with pytest.raises(OSError, match="connection reset"):
                DocumentLoaderOperator(task_id="test", source_path=str(files), on_file_error="skip").execute(
                    {}
                )


class TestContentHash:
    def test_adds_hash_and_size_to_every_document_of_a_file(self, tmp_path):
        f = tmp_path / "rows.csv"
        f.write_bytes(b"name,amount\na,1\nb,2\n")

        documents = DocumentLoaderOperator(task_id="test", source_path=str(f), content_hash=True).execute({})

        file_info = {
            "file_name": "rows.csv",
            "file_path": str(f),
            "content_sha256": hashlib.sha256(b"name,amount\na,1\nb,2\n").hexdigest(),
            "file_size": 20,
        }
        assert [doc["metadata"] for doc in documents] == [
            {"row_index": 0, **file_info},
            {"row_index": 1, **file_info},
        ]

    def test_hashes_source_bytes(self):
        raw = b"some text"

        (doc,) = DocumentLoaderOperator(
            task_id="test", source_bytes=raw, file_type=".txt", content_hash=True
        ).execute({})

        assert doc["metadata"] == {"content_sha256": hashlib.sha256(raw).hexdigest(), "file_size": 9}

    def test_hashes_the_bytes_that_were_parsed_reading_the_file_once(self, tmp_path):
        f = tmp_path / "rows.csv"
        f.write_bytes(b"name,amount\na,1\n")

        with patch.object(Path, "open", autospec=True, side_effect=Path.open) as opened:
            (doc,) = DocumentLoaderOperator(task_id="test", source_path=str(f), content_hash=True).execute({})

        # Python 3.14 opens with buffering=0 as well, so only the call and its file are checked.
        assert opened.call_count == 1
        assert opened.call_args.args == (f,)
        assert doc["metadata"]["content_sha256"] == hashlib.sha256(b"name,amount\na,1\n").hexdigest()

    def test_off_by_default(self, tmp_path):
        f = tmp_path / "a.txt"
        f.write_text("hello")

        (doc,) = DocumentLoaderOperator(task_id="test", source_path=str(f)).execute({})

        assert doc["metadata"] == {"file_name": "a.txt", "file_path": str(f)}

    def test_metadata_fields_cannot_override_the_hash_or_the_size(self, tmp_path):
        f = tmp_path / "a.txt"
        f.write_text("hello")

        (doc,) = DocumentLoaderOperator(
            task_id="test",
            source_path=str(f),
            content_hash=True,
            metadata_fields={"content_sha256": "stale", "file_size": 0, "source": "crm"},
        ).execute({})

        assert doc["metadata"] == {
            "file_name": "a.txt",
            "file_path": str(f),
            "content_sha256": hashlib.sha256(b"hello").hexdigest(),
            "file_size": 5,
            "source": "crm",
        }
