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

import json
from typing import Any


class XComEncoder(json.JSONEncoder):
    """This encoder serializes any object that has attr, dataclass or a custom serializer."""

    def default(self, o: object) -> Any:
        try:
            from airflow.sdk.serde import serialize
        except ImportError as e:
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomEncoder."
            ) from e
        try:
            return serialize(o)
        except TypeError:
            return super().default(o)

    def encode(self, o: Any) -> str:
        try:
            from airflow.sdk.serde import CLASSNAME, SCHEMA_ID
        except ImportError as e:
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomEncoder."
            ) from e
        # checked here and in serialize
        objects = [o]
        seen = set()
        while objects:
            value = objects.pop()
            if isinstance(value, dict):
                if CLASSNAME in value or SCHEMA_ID in value:
                    raise AttributeError(f"reserved key {CLASSNAME} found in dict to serialize")
                if id(value) not in seen:
                    seen.add(id(value))
                    objects.extend(value.values())
            elif isinstance(value, (list, tuple)) and id(value) not in seen:
                seen.add(id(value))
                objects.extend(value)

        # tuples are not preserved by std python serializer
        if isinstance(o, tuple):
            o = self.default(o)

        return super().encode(o)


class XComDecoder(json.JSONDecoder):
    """Deserialize dicts to objects if they contain the `__classname__` key, otherwise return the dict."""

    def __init__(self, *args, **kwargs) -> None:
        try:
            import airflow.sdk.serde  # noqa: F401
        except (ImportError, AttributeError, ModuleNotFoundError) as e:
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        if not kwargs.get("object_hook"):
            kwargs["object_hook"] = self.object_hook

        super().__init__(*args, **kwargs)

    def object_hook(self, dct: dict) -> object:
        try:
            from airflow.sdk.serde import deserialize
        except ImportError as e:
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        return deserialize(dct)

    @staticmethod
    def orm_object_hook(dct: dict) -> object:
        """Create a readable representation of a serialized object."""
        try:
            from airflow.sdk.serde import deserialize
        except ImportError as e:
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        return deserialize(dct, False)
