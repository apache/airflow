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

# ADR-0030: Resumable Jobs Across Lang SDKs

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

1. Each SDK ships a resumable job helper. An operator's `execute`
   ([ADR-0027](0027-operator-interface-and-lifecycle-across-lang-sdks.md)) or a task handler calls it, so the operator
   lifecycle does not change.
2. A job implements the Python contract. `submitJob`, `getJobStatus`, `isJobActive`, `isJobSucceeded`,
   `pollUntilComplete` and `getJobResult` are required. `resumeFailedJob` is optional: it returns the ID to poll, or
   nothing to submit a new job. Statuses are the external system's raw strings.
3. Options keep the Python names and defaults: `externalIdKey` (`remote_job_id`), `durable` (true), `resumeOnRetry`
   (true), `resumeStatusChecks` (3) and `resumeStatusCheckInterval` (10 seconds). With `durable` off, the helper stores
   no ID and writes no record, so a retry always submits a new job. `resumeOnRetry` only decides whether
   `resumeFailedJob` is called. An active job is reconnected either way.
4. Each try takes the same path as in Python, except that a reconnect also calls `getJobResult`:

   ```
   get externalIdKey from the task state store
     missing                     -> submit, store ID, poll, result
     active                      -> poll the stored ID, result         (reconnect; Python skips result)
     succeeded                   -> result                             (no poll)
     failed, resumeFailedJob set -> poll the returned ID, result       (store it if new)
     failed, otherwise           -> submit, store ID, poll, result
   ```

   On a reconnect, Python returns what `poll_until_complete` returns and does not call `get_job_result`
   ([code](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/bases/resumablejobmixin.py#L167-L174)).
   The Lang SDKs call `getJobResult`, so a reconnected try returns the same value as a first try.

   If `resumeFailedJob` throws, the helper reads the status up to `resumeStatusChecks` times, waiting
   `resumeStatusCheckInterval` between reads, because an engine can take a few seconds to show an accepted resume as
   active ([code](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/bases/resumablejobmixin.py#L385-L406)).
   It keeps the job if a read shows it active or succeeded, and submits a new one only if every read shows it failed.
   If it cannot read the status, the try fails, because a guess could start a second job.
5. The helper writes the same `__airflow_durable__` record as Python, so the durable execution banner on the task logs
   page shows Lang SDK tasks too. A failed write is logged and never fails the task. The record is one JSON value in
   the task state store, with one entry per try:

   ```json
   {"tries": [
     {"try_number": 1, "decision": "submitted", "external_id": "job-1", "status": null,
      "submitted_at": "2026-01-01T00:00:00+00:00", "saved_seconds": null},
     {"try_number": 2, "decision": "reconnected", "external_id": "job-1", "status": "success",
      "submitted_at": "2026-01-01T00:00:00+00:00", "saved_seconds": 123.0}
   ]}
   ```

   | Field | Value |
   |---|---|
   | `try_number` | The try's number. A write replaces the entry of the same try and keeps the others |
   | `decision` | `submitted`, `resubmitted`, `reconnected`, `already_succeeded` or `resumed` |
   | `external_id` | The ID of the job this try used, as stored under `externalIdKey` |
   | `status` | An Airflow state, never the external system's raw status. See below |
   | `submitted_at` | ISO 8601 time with an offset. A submit writes the current time. Any other decision copies it from the latest earlier entry with the same `external_id`, or writes null |
   | `saved_seconds` | Seconds since `submitted_at`, only for `reconnected` with status `success`. Null otherwise |
   | `previous_external_id` | Left out unless this try replaced a job: the failed job's ID, for `resubmitted` and for `resumed` under a new ID |

   `status` is null for `submitted` and `resubmitted`, and `success` for `already_succeeded`. A `reconnected` or
   `resumed` entry is written as `running` before the poll. After the poll the helper reads the job status again. It
   writes `success` if the poll returned and the job is no longer active, and `failed` if the poll threw and the job
   ended without success. Otherwise the entry stays `running`.

   The API server reads the record with `DurableTryResponse`
   ([code](https://github.com/apache/airflow/blob/fce468b0b91d9116da756525df09d70c185e9757/airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/durable_execution.py#L28-L37)),
   and leaves out any try that does not match it.
6. The job ID is a JSON value. An SDK with a typed ID decodes the stored value into that type, so the ID has the same
   type on a retry as on the first try.
7. `pollUntilComplete` stops on the SDK's cancel signal, which fires when the task is killed or times out, and throws.
   If it returned, the helper would report success for a job that has not finished. After a cancel the helper stops its
   own waits and never submits a job. It does not cancel the external job either. An operator that wants that does it
   in `onKill` (ADR-0027).
8. Once `submitJob` or `resumeFailedJob` returns an ID, the helper stores it even after a cancel, and only then stops.
   Otherwise the next try, for example after an `execution_timeout`, submits a second job. For the same reason a
   `submitJob` should not drop its request on a cancel, since the reply carries the ID.

Out of scope:

- Operators that defer after `get_resume_decision`. Lang SDKs do not defer
  ([ADR-0029](0029-lang-sdk-tasks-cannot-defer-yet.md)).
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
