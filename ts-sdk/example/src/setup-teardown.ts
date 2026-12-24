/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Setup and teardown tasks declared in TypeScript. The TypeScript spelling of the Python Dag
// in Airflow's "Setup and teardown" guide.
//
// A setup prepares what the tasks after it use, and a teardown cleans up once they are done. A teardown
// runs even when the work between them fails, as long as its setup succeeded, and by default its own
// failure does not fail the Dag run: `onFailureFailDagrun` says it should.
//
// `typescript_setup_teardown_example` pairs a setup with a teardown at the top level, and again in a task
// group whose teardown fails. `typescript_setup_teardown_strict` does the same with a teardown that fails
// the Dag run, and `typescript_setup_teardown_work_fails` has work that fails, which its teardown still
// cleans up after. None has a schedule, as Python's example_setup_teardown has none: a task fails on
// purpose, so they run only when triggered.

import { Dag, getContext } from "@apache-airflow/ts-sdk";

export const dag = new Dag("typescript_setup_teardown_example", {
  tags: ["typescript", "setup-teardown"],
  description: "Setup and teardown tasks declared in TypeScript.",
  queue: "typescript",
});

const createCluster = async (): Promise<string> => `cluster-${getContext().runId}`;

const runQuery = async ({ clusterId }: { clusterId: string }) => ({ clusterId, rows: 12 });

const deleteCluster = async ({ clusterId }: { clusterId: string }) => ({ deleted: clusterId });

// The setup returns the cluster, the work reads it, and the teardown deletes it once the work is done.
// The teardown is paired with the setup by reading its result, and runs after the work.
const clusterId = dag.setup("create_cluster", createCluster);
const queried = dag.task("run_query", runQuery, { clusterId });
dag.teardown("delete_cluster", deleteCluster, { clusterId }).after(queried);

// A group holds its own setup and teardown. Its teardown fails here, which leaves the Dag run
// succeeded, since `onFailureFailDagrun` is not set.
const scratch = dag.taskGroup("scratch");
const scratchId = scratch.setup("create_scratch", async () => "scratch-1");
const used = scratch.task("use_scratch", async ({ id }: { id: string }) => id, { id: scratchId });
scratch
  .teardown(
    "drop_scratch",
    async ({ id }: { id: string }) => {
      throw new Error(`could not drop ${id}`);
    },
    { id: scratchId },
  )
  .after(used);

// An edge out of the group leaves from its last task that is not a teardown, so `report` runs beside
// `drop_scratch` and does not wait for it.
scratch.before(dag.task("report", async () => "reported"));

export const strictDag = new Dag("typescript_setup_teardown_strict", {
  tags: ["typescript", "setup-teardown"],
  description: "A teardown that fails the Dag run when it fails.",
  queue: "typescript",
});

const strictCluster = strictDag.setup("create_cluster", createCluster);
const strictQuery = strictDag.task("run_query", runQuery, { clusterId: strictCluster });
strictDag
  .teardown(
    "delete_cluster",
    async ({ clusterId: id }: { clusterId: string }) => {
      throw new Error(`could not delete ${id}`);
    },
    { clusterId: strictCluster },
    { onFailureFailDagrun: true },
  )
  .after(strictQuery);

export const workFailsDag = new Dag("typescript_setup_teardown_work_fails", {
  tags: ["typescript", "setup-teardown"],
  description: "A teardown that runs after the work between it and its setup fails.",
  queue: "typescript",
});

// The work fails, and the teardown still runs and deletes the cluster, since its setup succeeded. The
// failed work fails the Dag run.
const failingCluster = workFailsDag.setup("create_cluster", createCluster);
const failedQuery = workFailsDag.task(
  "run_query",
  async ({ clusterId: id }: { clusterId: string }) => {
    throw new Error(`the query failed on ${id}`);
  },
  { clusterId: failingCluster },
);
workFailsDag
  .teardown("delete_cluster", deleteCluster, { clusterId: failingCluster })
  .after(failedQuery);
