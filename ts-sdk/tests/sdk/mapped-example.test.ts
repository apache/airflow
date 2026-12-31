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

// The shipped mapped-task examples, built and serialized, and the stub handlers checked against the
// Python Dag that maps them. The e2e suite runs them; this catches one that fails to load.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { serializeDag } from "../../src/coordinator/serde.js";
import { finalizeDag, type Dag } from "../../src/sdk/dag.js";
import { mappedDag, mappedFailuresDag, mappedLoopDag } from "../../example/src/mapped-tasks.js";
import { mappedStubHandlers } from "../../example/src/mapped-stubs.js";

const FILELOC = "/bundles/example/bundle.min.mjs";

function serializedTaskIds(target: Dag): string[] {
  finalizeDag(target);
  const json = serializeDag(target, FILELOC, "bundle.min.mjs") as Record<string, unknown>;
  return (json["tasks"] as { __var: Record<string, unknown> }[]).map(
    ({ __var }) => __var["task_id"] as string,
  );
}

describe("the mapped task examples", () => {
  it.each([
    { target: mappedDag, count: 15 },
    { target: mappedFailuresDag, count: 5 },
    { target: mappedLoopDag, count: 8 },
  ])("reads and serializes $target.dagId", ({ target, count }) => {
    expect(serializedTaskIds(target)).toHaveLength(count);
  });

  it("has a handler for each stub task of the Python Dag, and no other", () => {
    const source = readFileSync(
      fileURLToPath(new URL("../../example/dags/mapped_tasks_stub.py", import.meta.url)),
      "utf8",
    );
    const stubs = [...source.matchAll(/@task\.stub\([^)]*\)\s*\n\s*def (\w+)\(/g)].map(
      (match) => match[1],
    );
    const handled = mappedStubHandlers.map((handler) => handler.taskId.split(".").at(-1));

    expect(new Set(mappedStubHandlers.map((handler) => handler.dagId))).toEqual(
      new Set(["ts_mapped_tasks_stub"]),
    );
    expect([...handled].sort()).toEqual([...stubs].sort());
  });
});
