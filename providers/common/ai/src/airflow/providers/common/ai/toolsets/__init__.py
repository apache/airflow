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
"""Toolsets for exposing Airflow hooks as pydantic-ai agent tools."""

from __future__ import annotations

from airflow.providers.common.ai.toolsets.hook import HookToolset
from airflow.providers.common.ai.toolsets.llamaindex_retrieval import LlamaIndexRetrievalToolset
from airflow.providers.common.ai.toolsets.managed_agent import (
    BaseManagedAgentToolset,
    ManagedAgentToolset,
)
from airflow.providers.common.ai.toolsets.object_storage import ObjectStorageToolset
from airflow.providers.common.ai.toolsets.sandbox import SandboxToolset
from airflow.providers.common.ai.toolsets.skills import AgentSkillsToolset

__all__ = [
    "AgentSkillsToolset",
    "BaseManagedAgentToolset",
    "DataFusionToolset",
    "HookToolset",
    "HttpToolset",
    "LlamaIndexRetrievalToolset",
    "MCPToolset",
    "ManagedAgentToolset",
    "ObjectStorageToolset",
    "SQLToolset",
    "SandboxToolset",
    "airflow_toolset_to_langchain_tools",
]


def __getattr__(name: str):
    if name == "airflow_toolset_to_langchain_tools":
        from airflow.providers.common.ai.toolsets.langchain_bridge import (
            airflow_toolset_to_langchain_tools,
        )

        return airflow_toolset_to_langchain_tools
    if name == "SQLToolset":
        try:
            from airflow.providers.common.ai.toolsets.sql import SQLToolset
        except ImportError as e:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(e)
        return SQLToolset
    if name == "HttpToolset":
        try:
            from airflow.providers.common.ai.toolsets.http import HttpToolset
        except ImportError as e:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(e)
        return HttpToolset
    if name == "MCPToolset":
        try:
            from airflow.providers.common.ai.toolsets.mcp import MCPToolset
        except ImportError as e:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(e)
        return MCPToolset
    if name == "DataFusionToolset":
        from airflow.providers.common.ai.toolsets.datafusion import DataFusionToolset

        return DataFusionToolset
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
