<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# ADR-0029: Resumable Jobs Across Lang SDKs

## Status

Proposed.

## Context

`ResumableJobMixin` (`airflow.sdk.bases.resumablejobmixin`) lets a synchronous operator that submits one external
job survive a worker crash. It stores the job's ID in the task state store before polling. The next try reads the ID
back and reconnects to the job instead of submitting a duplicate. Operators in the amazon, google, databricks, dbt
cloud, snowflake, apache spark, apache livy and cncf.kubernetes providers use it.

The mixin needs only the task state store, and every Lang SDK client already has one. Lang SDKs can offer the same
behavior with no new Execution API endpoint or supervisor message.

## Decision

1. Each SDK ships a resumable job helper. An operator's `execute` (ADR-0026) or a task handler calls it, so the
   operator lifecycle does not change.
2. A job implements the Python contract. `submitJob`, `getJobStatus`, `isJobActive`, `isJobSucceeded`,
   `pollUntilComplete` and `getJobResult` are required. `resumeFailedJob` is optional: it returns the ID to poll, or
   nothing to submit a new job. Statuses are the external system's raw strings.
3. Options keep the Python names and defaults: `externalIdKey` (`remote_job_id`), `durable` (true) and
   `resumeOnRetry` (true). With `durable` off, the helper only submits, polls and returns the result.
4. Each try takes the same path as in Python:

   ```
   get externalIdKey from the task state store
     missing                     -> submit, store ID, poll, result
     active                      -> poll the stored ID, result         (reconnect)
     succeeded                   -> result                             (no poll)
     failed, resumeFailedJob set -> poll the returned ID, result       (store it if new)
     failed, otherwise           -> submit, store ID, poll, result
   ```

   If `resumeFailedJob` throws, the helper reads the status again before it submits. If it cannot read the status,
   the try fails, because a guess could start a second job.
5. The helper writes the same `__airflow_durable__` record as Python, so the durable execution banner on the task logs
   page shows Lang SDK tasks too. A failed write is logged and never fails the task.
6. The job ID is a JSON value.

Out of scope:

- Operators that defer after `get_resume_decision`. Lang SDKs do not defer (ADR-0028).
- The metrics and traces the Python mixin emits.
- Python provider operators in a Lang SDK Dag ([ADR-0009](0009-provider-operators-as-generated-dsl.md)). They run in
  Python and keep the Python mixin.

## Consequences

- The work is SDK-only. Core and the protocol do not change.
- The `__airflow_durable__` record becomes a contract between four SDKs and the UI. A change to it lands in all of
  them.
- The task still holds a worker slot while it polls, as in Python.
- The Python gap stays: if the worker dies after submit and before the ID is stored, the next try submits again.
- Renaming `externalIdKey` on a deployed operator loses track of in-flight jobs, as in Python.
