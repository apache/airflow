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
from abc import ABCMeta, abstractmethod
from typing import TYPE_CHECKING
from uuid import UUID

import attrs

from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.models.xcom import XComModel, xcom_entity
from airflow.sdk import BaseOperatorLink, StaticOperatorLink
from airflow.serialization.stringify import stringify as stringify_xcom
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import create_session

if TYPE_CHECKING:
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.serialization.definitions.mappedoperator import Operator

STATIC_LINK_PREFIX = "static:"
"""Marks a serialized operator extra link entry as a static URL instead of an XCom key.

An ``xcom_key`` that starts with this prefix is therefore never looked up in XCom.
"""


@attrs.define()
class SerializedOperatorLink(metaclass=ABCMeta):
    """An operator link as the server rebuilds it from a serialized Dag."""

    name: str

    @abstractmethod
    def get_link(self, operator: Operator, *, ti_key: TaskInstanceKey) -> str:
        """Return the URL of the link for the given task instance."""


@attrs.define()
class SerializedXComOperatorLink(SerializedOperatorLink, LoggingMixin):
    """
    Generic operator link class that can retrieve link only using XCOMs.

    Used while deserializing operators.
    """

    xcom_key: str

    def get_link(
        self, operator: Operator, *, ti_key: TaskInstanceKey, region_id: UUID = SENTINEL_REGION_ID
    ) -> str:
        """
        Retrieve the link from the XComs.

        :param operator: The Airflow operator object this link is associated to.
        :param ti_key: TaskInstance ID to return link for.
        :param region_id: Region owning the selected execution's link data.
        :return: link to external system, but by pulling it from XComs
        """
        self.log.info(
            "Attempting to retrieve link from XComs with key: %s for task id: %s", self.xcom_key, ti_key
        )
        with create_session() as session:
            read = XComModel.get_many(
                key=self.xcom_key,
                run_id=ti_key.run_id,
                dag_ids=ti_key.dag_id,
                task_ids=ti_key.task_id,
                map_indexes=ti_key.map_index,
                region_id=region_id,
                try_number=ti_key.try_number,
            )
            entity = xcom_entity(read)
            result = session.execute(read.with_only_columns(entity.value).limit(1)).first()
        if not result:
            self.log.debug(
                "No link with name: %s present in XCom as key: %s, returning empty link",
                self.name,
                self.xcom_key,
            )
            return ""

        try:
            parsed_value = json.loads(result.value)
        except (ValueError, TypeError):
            # Handling for cases when types do not need to be deserialized (e.g. when value is a simple string link)
            parsed_value = result.value

        return str(stringify_xcom(parsed_value))


@attrs.define()
class SerializedStaticOperatorLink(SerializedOperatorLink):
    """
    Generic operator link class that returns a URL which does not depend on the task instance.

    Used while deserializing operators that define a ``StaticOperatorLink``.
    """

    url: str

    def get_link(self, operator: Operator, *, ti_key: TaskInstanceKey) -> str:
        """
        Return the link stored in the serialized Dag.

        :param operator: The Airflow operator object this link is associated to.
        :param ti_key: TaskInstance ID to return link for.
        :return: link to external system
        """
        return self.url


def serialize_operator_extra_link(link: BaseOperatorLink) -> str:
    """Store one link as the string the serialized Dag keeps next to its name."""
    if isinstance(link, StaticOperatorLink):
        # A plain string keeps the entry readable by cores that do not know static links: they treat
        # it as an XCom key without a value, so the link renders empty instead of the Dag failing.
        return f"{STATIC_LINK_PREFIX}{link.static_url}"
    return link.xcom_key


def deserialize_operator_extra_link(name: str, locator: str) -> SerializedOperatorLink:
    """Rebuild one link from its name and the string stored next to it."""
    # An entry maps the name of the link to the XCom key that holds it, or for a static link to
    # its URL prefixed with STATIC_LINK_PREFIX.
    #
    # Example:
    # enc_operator['_operator_extra_links'] =
    # {
    #     'airflow': 'airflow_link_key',
    #     'foo-bar': 'link-key',
    #     'no_response': 'key',
    #     'raise_error': 'key',
    #     'docs': 'static:https://docs.example.com/operator'
    # }

    if locator.startswith(STATIC_LINK_PREFIX):
        return SerializedStaticOperatorLink(name=name, url=locator.removeprefix(STATIC_LINK_PREFIX))
    return SerializedXComOperatorLink(name=name, xcom_key=locator)
