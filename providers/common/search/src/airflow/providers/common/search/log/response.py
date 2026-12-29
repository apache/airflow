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

from collections.abc import Iterator
from typing import Any


def _wrap(val: Any) -> Any:
    if isinstance(val, dict):
        return AttributeDict(val)
    return val


class AttributeList:
    """List wrapper exposing dict elements as :class:`AttributeDict` instances."""

    def __init__(self, _list: Any) -> None:
        if not isinstance(_list, list):
            _list = list(_list)
        self._l_ = _list

    def __getitem__(self, k: Any) -> Any:
        val = self._l_[k]
        if isinstance(k, slice):
            return AttributeList(val)
        return _wrap(val)

    def __iter__(self) -> Iterator[Any]:
        return (_wrap(i) for i in self._l_)

    def __len__(self) -> int:
        return len(self._l_)

    def __bool__(self) -> bool:
        return bool(self._l_)


class AttributeDict:
    """Dictionary wrapper supporting attribute-style key access."""

    def __init__(self, d: dict[Any, Any]) -> None:
        super().__setattr__("_d_", d)

    def __getattr__(self, attr_name: str) -> Any:
        try:
            return self.__getitem__(attr_name)
        except KeyError:
            raise AttributeError(f"{self.__class__.__name__!r} object has no attribute {attr_name!r}")

    def __getitem__(self, key: Any) -> Any:
        return _wrap(self._d_[key])

    def to_dict(self) -> dict[Any, Any]:
        return self._d_


class Hit(AttributeDict):
    """Search document hit combining ``_source`` fields with ``meta`` attributes."""

    def __init__(self, document: dict[Any, Any]) -> None:
        data = dict(document.get("_source", {}))
        if "fields" in document:
            data.update(document["fields"])

        super().__init__(data)
        super().__setattr__("meta", HitMeta(document))


class HitMeta(AttributeDict):
    """Metadata fields of a search hit with leading underscores stripped."""

    def __init__(self, document: dict[Any, Any], exclude: tuple[str, ...] = ("_source", "_fields")) -> None:
        d = {k[1:] if k.startswith("_") else k: v for (k, v) in document.items() if k not in exclude}
        if "type" in d:
            d["doc_type"] = d.pop("type")
        super().__init__(d)


class SearchResponse(AttributeDict):
    """Wrapper around an Elasticsearch/OpenSearch ``/_search`` JSON response."""

    def __init__(self, search: Any, response: dict[Any, Any]) -> None:
        super().__setattr__("_search", search)
        super().__init__(response)

    def __iter__(self) -> Iterator[Hit]:
        return iter(self.hits)

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, (slice, int)):
            return self.hits[key]
        return super().__getitem__(key)

    def __bool__(self) -> bool:
        return bool(self.hits)

    @property
    def hits(self) -> AttributeList:
        if not hasattr(self, "_hits"):
            h = self._d_["hits"]

            try:
                hits = AttributeList(map(self._search._get_result, h["hits"]))
            except AttributeError as e:
                raise TypeError("Could not parse hits.", e)

            super().__setattr__("_hits", hits)
            for k in h:
                setattr(self._hits, k, _wrap(h[k]))
        return self._hits
