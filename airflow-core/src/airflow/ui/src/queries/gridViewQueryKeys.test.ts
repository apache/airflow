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
import { QueryClient } from "@tanstack/react-query";
import { describe, expect, it } from "vitest";

import { useGetDagStructureKey, UseGetGanttDataKeyFn, UseGetGridRunsKeyFn } from "openapi/queries";

import { ganttQueryKey, gridQueryKeys } from "./gridViewQueryKeys";

const filteredGridKey = (dagId: string) =>
  UseGetGridRunsKeyFn({ path: { dag_id: dagId }, query: { limit: 10, state: ["running"] } });

const filteredGanttKey = (runId: string) =>
  UseGetGanttDataKeyFn({ path: { dag_id: "dag_1", run_id: runId }, query: { map_index_gte: 1 } });

describe("gridQueryKeys", () => {
  it("includes the Dag structure key so structure refreshes on invalidation instead of polling", () => {
    const keys = gridQueryKeys("dag_1");

    expect(keys.some((key) => key[0] === useGetDagStructureKey)).toBe(true);
  });

  it("scopes every key to the given dagId", () => {
    const keys = gridQueryKeys("dag_1");

    keys.forEach((key) => {
      expect(key[1]).toMatchObject({ path: { dag_id: "dag_1" } });
    });
  });

  it("invalidates filtered Grid runs only for the selected Dag", async () => {
    const client = new QueryClient();

    client.setQueryData(filteredGridKey("dag_1"), []);
    client.setQueryData(filteredGridKey("dag_2"), []);
    await Promise.all(gridQueryKeys("dag_1").map((queryKey) => client.invalidateQueries({ queryKey })));

    expect(client.getQueryState(filteredGridKey("dag_1"))?.isInvalidated).toBe(true);
    expect(client.getQueryState(filteredGridKey("dag_2"))?.isInvalidated).toBe(false);
  });
});

it("invalidates filtered Gantt data only for the selected run", async () => {
  const client = new QueryClient();

  client.setQueryData(filteredGanttKey("run_1"), {});
  client.setQueryData(filteredGanttKey("run_2"), {});
  await client.invalidateQueries({ queryKey: ganttQueryKey("dag_1", "run_1") });

  expect(client.getQueryState(filteredGanttKey("run_1"))?.isInvalidated).toBe(true);
  expect(client.getQueryState(filteredGanttKey("run_2"))?.isInvalidated).toBe(false);
});
