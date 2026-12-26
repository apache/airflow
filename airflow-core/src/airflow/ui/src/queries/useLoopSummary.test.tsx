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
import { renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useGetDagRun, useGetLoopSummary } from "openapi/queries";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import { useIsLoopGroup } from "./useIsLoopGroup";
import { useLoopFilterOptions } from "./useLoopFilterOptions";
import { useLoopSummary } from "./useLoopSummary";

const refetch = vi.fn();

vi.mock("openapi/queries", { spy: true });
vi.mock("./useIsLoopGroup", () => ({ useIsLoopGroup: vi.fn(), useLoopGroupIds: () => ["loop"] }));
vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<object>()),
  useAutoRefresh: () => 3000,
}));

const mockRunState = (state: string) =>
  vi.mocked(useGetDagRun).mockReturnValue({ data: { state } } as ReturnType<typeof useGetDagRun>);

describe("useLoopSummary", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useIsLoopGroup).mockReturnValue(true);
    vi.mocked(useGetLoopSummary).mockReturnValue({
      data: { status: "failed" },
      refetch,
    } as unknown as ReturnType<typeof useGetLoopSummary>);
  });

  it.each([
    ["running", 3000],
    ["success", false],
  ] as const)("uses DagRun %s liveness even when the loop has a failed body task", (state, interval) => {
    mockRunState(state);
    renderHook(() => useLoopSummary({ dagId: "dag", groupId: "loop", runId: "run" }), { wrapper: Wrapper });
    expect(useGetLoopSummary).toHaveBeenLastCalledWith(
      { path: { dag_id: "dag", group_id: "loop", run_id: "run" } },
      undefined,
      expect.objectContaining({ enabled: true, refetchInterval: interval, retry: false }),
    );
  });

  it("does not request the summary of a group that is not a loop", () => {
    vi.mocked(useIsLoopGroup).mockReturnValue(false);
    mockRunState("running");
    renderHook(() => useLoopSummary({ dagId: "dag", groupId: "plain", runId: "run" }), { wrapper: Wrapper });
    expect(useGetLoopSummary).toHaveBeenLastCalledWith(
      expect.anything(),
      undefined,
      expect.objectContaining({ enabled: false }),
    );
  });

  it("shares the final summary with the iteration switcher when no region is pinned", async () => {
    vi.mocked(useGetLoopSummary).mockReset();
    mockRunState("running");
    const params = { dagId: "dag", groupId: "loop", runId: "run" };
    let finished = false;
    const getSummary = vi.fn(() =>
      HttpResponse.json({
        iterations: finished ? [{ index: 0 }, { index: 1 }] : [{ index: 0 }],
        iterations_ran: finished ? 2 : 1,
        status: finished ? "ran_to_cap" : "running",
      }),
    );

    server.use(http.get("/ui/grid/loop/dag/run/loop", getSummary));
    const { rerender, result } = renderHook(
      () => ({
        options: useLoopFilterOptions(params).options,
        summary: useLoopSummary(params).data,
      }),
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(result.current.summary?.iterations_ran).toBe(1));
    await waitFor(() => expect(result.current.options[0]?.state).toBe("running"));

    finished = true;
    mockRunState("success");
    rerender();

    await waitFor(() => expect(result.current.summary?.iterations_ran).toBe(2));
    await waitFor(() => expect(result.current.options[0]?.state).toBe("success"));
    expect(result.current.options[1]?.iteration).toBe(1);
    expect(getSummary).toHaveBeenCalledTimes(2);
  });

  it("refetches once when the run goes from pending to terminal", () => {
    mockRunState("running");
    const { rerender } = renderHook(() => useLoopSummary({ dagId: "dag", groupId: "loop", runId: "run" }), {
      wrapper: Wrapper,
    });

    expect(refetch).not.toHaveBeenCalled();
    mockRunState("success");
    rerender();
    expect(refetch).toHaveBeenCalledTimes(1);
    rerender();
    expect(refetch).toHaveBeenCalledTimes(1);
  });
});
