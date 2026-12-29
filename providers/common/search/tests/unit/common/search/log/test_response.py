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

from airflow.providers.common.search.log.response import (
    AttributeDict,
    AttributeList,
    Hit,
    HitMeta,
    SearchResponse,
    _wrap,
)


class _DummySearch:
    def _get_result(self, hit):
        return Hit(hit)


class TestResponseWrappers:
    def test_wrap_dict_and_scalar(self):
        wrapped = _wrap({"k": "v"})
        assert isinstance(wrapped, AttributeDict)
        assert wrapped.k == "v"
        assert _wrap(42) == 42

    def test_attribute_list_operations(self):
        items = AttributeList(({"a": 1}, {"a": 2}, "plain"))
        assert len(items) == 3
        assert bool(items) is True
        assert items[0].a == 1
        assert items[2] == "plain"
        sliced = items[0:2]
        assert isinstance(sliced, AttributeList)
        assert [x.a for x in sliced] == [1, 2]
        assert bool(AttributeList([])) is False

    def test_attribute_dict_missing_attr_raises(self):
        d = AttributeDict({"nested": {"x": 1}})
        assert d.nested.x == 1
        assert d.to_dict() == {"nested": {"x": 1}}
        with pytest.raises(AttributeError, match="no attribute 'missing'"):
            _ = d.missing

    def test_hit_and_hit_meta(self):
        doc = {
            "_index": "airflow-logs",
            "_type": "_doc",
            "_id": "1",
            "_source": {"message": "hello"},
            "fields": {"extra": ["v"]},
        }
        hit = Hit(doc)
        assert hit.message == "hello"
        assert hit.extra == ["v"]
        assert isinstance(hit.meta, HitMeta)
        assert hit.meta.index == "airflow-logs"
        assert hit.meta.doc_type == "_doc"

    def test_search_response_iteration_indexing_and_errors(self):
        raw = {
            "took": 2,
            "hits": {
                "total": {"value": 2},
                "hits": [
                    {"_source": {"offset": 1, "event": "first"}},
                    {"_source": {"offset": 2, "event": "second"}},
                ],
            },
        }
        resp = SearchResponse(_DummySearch(), raw)
        assert bool(resp) is True
        assert resp["took"] == 2
        assert resp[0].event == "first"
        assert len(resp[0:1]) == 1
        assert [h.offset for h in resp] == [1, 2]
        assert resp.hits.total.value == 2

        empty_resp = SearchResponse(_DummySearch(), {"hits": {"hits": []}})
        assert bool(empty_resp) is False

        bad_resp = SearchResponse(object(), {"hits": {"hits": [{"_source": {}}]}})
        with pytest.raises(TypeError, match="Could not parse hits"):
            _ = bad_resp.hits
