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
from fastapi import HTTPException, status

from airflow.api_fastapi.common.headers import (
    header_accept_json_or_ndjson_depends,
    header_accept_json_or_text_depends,
    header_content_type_json_or_form_depends,
)
from airflow.api_fastapi.common.types import Mimetype


class TestHeaderAcceptJsonOrText:
    @pytest.mark.parametrize(
        ("accept", "expected"),
        [
            ("*/*", Mimetype.ANY),
            ("application/json", Mimetype.JSON),
            ("application/json; charset=utf-8", Mimetype.JSON),
            ("text/plain", Mimetype.TEXT),
            ("text/plain; charset=utf-8", Mimetype.TEXT),
        ],
    )
    def test_supported_mimetypes(self, accept, expected):
        assert header_accept_json_or_text_depends(accept=accept) == expected

    def test_defaults_to_any(self):
        assert header_accept_json_or_text_depends() == Mimetype.ANY

    @pytest.mark.parametrize("accept", ["application/x-ndjson", "application/xml", "text/html"])
    def test_unsupported_mimetype_is_not_acceptable(self, accept):
        with pytest.raises(HTTPException) as exc_info:
            header_accept_json_or_text_depends(accept=accept)
        assert exc_info.value.status_code == status.HTTP_406_NOT_ACCEPTABLE
        assert exc_info.value.detail == "Only application/json or text/plain is supported"


class TestHeaderAcceptJsonOrNdjson:
    @pytest.mark.parametrize(
        ("accept", "expected"),
        [
            ("*/*", Mimetype.ANY),
            ("application/json", Mimetype.JSON),
            ("application/json; charset=utf-8", Mimetype.JSON),
            ("application/x-ndjson", Mimetype.NDJSON),
            ("application/x-ndjson; charset=utf-8", Mimetype.NDJSON),
        ],
    )
    def test_supported_mimetypes(self, accept, expected):
        assert header_accept_json_or_ndjson_depends(accept=accept) == expected

    def test_defaults_to_any(self):
        assert header_accept_json_or_ndjson_depends() == Mimetype.ANY

    @pytest.mark.parametrize("accept", ["text/plain", "application/xml", "text/html"])
    def test_unsupported_mimetype_is_not_acceptable(self, accept):
        with pytest.raises(HTTPException) as exc_info:
            header_accept_json_or_ndjson_depends(accept=accept)
        assert exc_info.value.status_code == status.HTTP_406_NOT_ACCEPTABLE
        assert exc_info.value.detail == "Only application/json or application/x-ndjson is supported"


class TestHeaderContentTypeJsonOrForm:
    @pytest.mark.parametrize(
        ("content_type", "expected"),
        [
            ("application/json", Mimetype.JSON),
            ("application/json; charset=utf-8", Mimetype.JSON),
            ("application/x-www-form-urlencoded", Mimetype.FORM),
            ("application/x-www-form-urlencoded; charset=utf-8", Mimetype.FORM),
        ],
    )
    def test_supported_mimetypes(self, content_type, expected):
        assert header_content_type_json_or_form_depends(content_type=content_type) == expected

    def test_defaults_to_json(self):
        assert header_content_type_json_or_form_depends() == Mimetype.JSON

    @pytest.mark.parametrize("content_type", ["text/plain", "application/x-ndjson", "*/*"])
    def test_unsupported_mimetype_is_unsupported_media_type(self, content_type):
        with pytest.raises(HTTPException) as exc_info:
            header_content_type_json_or_form_depends(content_type=content_type)
        assert exc_info.value.status_code == status.HTTP_415_UNSUPPORTED_MEDIA_TYPE
        assert (
            exc_info.value.detail == "Only application/json or application/x-www-form-urlencoded is supported"
        )
