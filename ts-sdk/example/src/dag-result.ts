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

// Dag result tasks in both authoring modes.
//
// `typescript_dag_result_example` marks `total` and `labels` with `returnsDagResult`, so the Dag
// run's `/wait` answer holds their values and leaves out `extract` and `audit`. `total` also writes
// an extra XCom, which is flagged but never returned. `typescript_dag_result_stub_example` in
// `dags/` is a Python Dag whose `@result` stub task runs `summarizeResult`.

import { Dag, getClient } from "@apache-airflow/ts-sdk";

export const dag = new Dag("typescript_dag_result_example", {
  catchup: false,
  tags: ["typescript", "dag-result"],
  description: "A Dag whose run reports the return values of two of its tasks as its result.",
  queue: "typescript",
});

const extract = dag.task("extract", async (): Promise<number[]> => [3, 5, 8]);

dag.task(
  "total",
  async ({ rows }: { rows: number[] }) => {
    await getClient().setXCom({ key: "debug_sum", value: rows.length });
    return rows.reduce((sum, row) => sum + row, 0);
  },
  { rows: extract },
  { returnsDagResult: true },
);

dag.task(
  "labels",
  async ({ rows }: { rows: number[] }) => ({ count: rows.length }),
  { rows: extract },
  { returnsDagResult: true },
);

dag.task("audit", async () => "audited");

/** The handler of the `summarize` stub task of `typescript_dag_result_stub_example`. */
export async function summarizeResult() {
  return { ok: true };
}
