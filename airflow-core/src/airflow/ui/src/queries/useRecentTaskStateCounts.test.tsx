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
import { describe, expect, it, vi, type Mock } from "vitest";

import { useGetRecentTaskInstanceStateCountsUi } from "openapi/queries";
import type { DagWithLatestDagRunsResponse } from "openapi/requests/types.gen";

import { useRecentTaskStateCounts } from "./useRecentTaskStateCounts";

vi.mock("openapi/queries", () => ({
  useGetRecentTaskInstanceStateCountsUi: vi.fn(() => ({ data: undefined, isLoading: false })),
}));

vi.mock("src/utils", () => ({
  useAutoRefresh: () => 3000,
}));

const makeDag = (overrides: Partial<DagWithLatestDagRunsResponse>) =>
  ({
    dag_id: "my_dag",
    has_unfinished_runs: false,
    is_paused: false,
    // The latest run already finished; any unfinished run is an older one.
    latest_dag_runs: [{ id: 1, state: "success" }],
    ...overrides,
  }) as DagWithLatestDagRunsResponse;

describe("useRecentTaskStateCounts", () => {
  it.each([false, true])("discards deleted-run counts when another Dag has runs: %s", (hasOtherDag) => {
    const cachedResponse = {
      data: { dags: [{ dag_id: "my_dag", run_ids: ["run"], state_counts: { success: 60 } }] },
      isLoading: false,
    } as ReturnType<typeof useGetRecentTaskInstanceStateCountsUi>;

    vi.mocked(useGetRecentTaskInstanceStateCountsUi)
      .mockReturnValueOnce(cachedResponse)
      .mockReturnValueOnce(cachedResponse);
    const { rerender, result } = renderHook(({ dags }) => useRecentTaskStateCounts(dags), {
      initialProps: { dags: [makeDag({})] },
    });

    expect(result.current.entriesByDag.my_dag?.state_counts).toEqual({ success: 60 });
    rerender({
      dags: [makeDag({ latest_dag_runs: [] }), ...(hasOtherDag ? [makeDag({ dag_id: "other_dag" })] : [])],
    });
    expect(result.current.entriesByDag).toEqual({});
  });

  it.each([
    { expected: 3000, has_unfinished_runs: true, is_paused: false },
    { expected: false, has_unfinished_runs: false, is_paused: false },
    { expected: false, has_unfinished_runs: true, is_paused: true },
  ])(
    "refetches every $expected when has_unfinished_runs=$has_unfinished_runs and is_paused=$is_paused",
    ({ expected, ...dag }) => {
      renderHook(() => useRecentTaskStateCounts([makeDag(dag)]));

      const [, , options] = (useGetRecentTaskInstanceStateCountsUi as Mock).mock.lastCall as [
        unknown,
        unknown,
        { refetchInterval: number | false },
      ];

      expect(options.refetchInterval).toBe(expected);
    },
  );
});
