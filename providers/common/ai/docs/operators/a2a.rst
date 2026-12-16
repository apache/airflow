 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Deferrable A2A execution
========================

This experimental integration targets A2A 0.3.0 JSON-RPC servers.
Configure an Airflow generic connection with the exact HTTPS RPC endpoint
in the host field and optional bearer token in the password field. The
public Agent Card must advertise that same endpoint. Redirects are disabled.

.. code-block:: python

    from airflow.providers.common.ai.operators.a2a import A2AAgentOperator

    send = A2AAgentOperator(
        task_id="send", a2a_conn_id="external_agent",
        prompt="Summarize this approved sample", retries=0,
    )

    monitor = A2AAgentOperator(
        task_id="monitor", a2a_conn_id="external_agent",
        remote_task_id="known-remote-task-id", retries=2,
    )

The trigger polls an existing task and returns control to the worker when
the task completes. The worker retrieves the completed task and its artifacts.
The operator rejects interactive or failed states. Optional timeout cancellation
is best effort. Automatic reattachment after a submission crash is not provided:
the remote protocol does not guarantee idempotent submission. Do not manually
clear a submission task if its prior remote execution may still be running.
Keep returned task payloads small enough for XCom. This initial version does
not support A2A 1.x, streaming, push notifications or cancellation on kill.
