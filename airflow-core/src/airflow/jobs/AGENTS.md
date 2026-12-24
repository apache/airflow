<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Job runners

Read the [job lifecycle](JOB_LIFECYCLE.md) when changing how a runner starts or stops.
The scheduler creates Dag runs and task instances from serialized Dags. Never run user code
in the scheduler. Keep trigger evaluation and [Dag parsing](../dag_processing/AGENTS.md)
in separate processes. The triggerer's database guards steer user code through the Execution
API, but do not prevent deliberate bypasses.

## Batch writes

In the scheduler loop and synchronous interval callbacks such as `call_regular_interval`,
batch bulk `UPDATE` and `DELETE` operations on user-driven tables. Select a bounded set of
rows with `LIMIT` and use indexed filter columns. An unbounded write can hold locks and stall
the scheduler. See [batch selection in db_cleanup.py](../utils/db_cleanup.py).

The transaction owner commits between batches. A helper receiving a [session](../../../AGENTS.md#database-sessions)
processes one batch and returns control to its caller without committing.
