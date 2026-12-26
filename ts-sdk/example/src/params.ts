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

// A Dag that declares params: the values a run may set through its `conf`, each with a default, a
// description and a JSON Schema. Airflow checks a run's `conf` against them when the run is
// triggered, and builds the trigger form from them.
//
// `owner` has no default, so a run that leaves it out is rejected. A task's own `params` are added
// on top of the Dag's.

import { Dag } from "@apache-airflow/ts-sdk";

export const dag = new Dag("typescript_params_example", {
  catchup: false,
  tags: ["typescript", "params"],
  description: "A Dag that declares params, which Airflow checks a run's conf against.",
  queue: "typescript",
  params: {
    region: {
      value: "us",
      description: "Region to report on",
      schema: { type: "string", enum: ["us", "eu"] },
    },
    days: {
      value: 7,
      description: "Days to report",
      schema: { type: "integer", minimum: 1 },
    },
    owner: {
      required: true,
      description: "Who asked for the report",
      schema: { type: "string", minLength: 1 },
    },
  },
});

dag.task(
  "report",
  async () => {
    console.log("Report run");
  },
  undefined,
  { params: { dryRun: { value: false, schema: { type: "boolean" } } } },
);
