<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Dag processing

Parse Dag files in separate processes and pass serialized Dags to the scheduler through
the metadata database. Keep user code isolated from the scheduler and API server.
The parser's database guards steer user code through the Execution API, but do not prevent
deliberate bypasses. See the [security model](../../../docs/security/security_model.rst).

For a change to the `ToManager` or `ToDagProcessor` messages in [processor.py](processor.py),
follow the [Supervisor schema guide](../../../../task-sdk/src/airflow/sdk/execution_time/schema/AGENTS.md).
These messages are versioned separately from the worker HTTP API.
