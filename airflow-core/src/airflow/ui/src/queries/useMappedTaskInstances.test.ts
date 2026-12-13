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
import { renderHook } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { DagRunState, TaskInstanceState } from "openapi/requests/types.gen";

import { useMappedTaskInstances } from "./useMappedTaskInstances";

type RefetchInterval = (query: {
  state: { data?: { task_instances: Array<{ state: TaskInstanceState | null }> } };
}) => number | false;

const { mockUseQueries } = vi.hoisted(() => ({
  mockUseQueries: vi.fn((_options: { queries: Array<{ refetchInterval: RefetchInterval }> }) => []),
}));

vi.mock("@tanstack/react-query", () => ({ useQueries: mockUseQueries }));
vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useAutoRefresh: () => 3000,
}));

const getRefetchInterval = (runState: DagRunState) => {
  mockUseQueries.mockClear();
  renderHook(() =>
    useMappedTaskInstances({
      dagId: "dag",
      requests: [{ page: 0, runId: "run", runState, taskId: "mapped" }],
    }),
  );

  return mockUseQueries.mock.calls[0]?.[0].queries[0]?.refetchInterval as RefetchInterval;
};

describe("useMappedTaskInstances", () => {
  it("polls while the run is pending", () => {
    expect(
      getRefetchInterval("running")({ state: { data: { task_instances: [{ state: "success" }] } } }),
    ).toBe(3000);
  });

  it("stops polling a finished run whose map indexes have all finished", () => {
    expect(
      getRefetchInterval("success")({ state: { data: { task_instances: [{ state: "success" }] } } }),
    ).toBe(false);
  });

  it("polls a finished run while a listed map index is still pending", () => {
    expect(getRefetchInterval("failed")({ state: { data: { task_instances: [{ state: null }] } } })).toBe(
      3000,
    );
  });
});
