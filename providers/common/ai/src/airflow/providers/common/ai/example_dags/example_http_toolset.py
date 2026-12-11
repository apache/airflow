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

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.toolsets import HttpToolset
from airflow.providers.common.compat.sdk import dag


# [START howto_toolset_http]
@dag(tags=["example"])
def example_http_toolset():
    AgentOperator(
        task_id="check_service",
        prompt="Is the orders service healthy in the eu-west region?",
        llm_conn_id="pydanticai_default",
        toolsets=[
            HttpToolset(
                http_conn_id="status_api",
                # The one endpoint the agent may call, with GET. The model cannot change it.
                endpoint="api/v1/status",
                name="get_status",
                description="Get the health status of a service. Returns JSON.",
                # The only arguments the model may pass, sent as query parameters.
                query_schema={
                    "type": "object",
                    "properties": {
                        "service": {"type": "string", "description": "Service name, e.g. orders"},
                        "region": {"type": "string", "enum": ["eu-west", "us-east"]},
                    },
                    "required": ["service"],
                },
                # Set by the Dag author; not part of the tool schema.
                headers={"Accept": "application/json"},
                # Hand the model at most 16 KiB of a response.
                max_response_bytes=16 * 1024,
            )
        ],
    )


# [END howto_toolset_http]

example_http_toolset()
