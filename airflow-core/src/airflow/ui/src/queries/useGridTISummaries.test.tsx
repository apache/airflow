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
import type { ReactNode } from "react";

import { focusManager, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from "vitest";

import {
  useDagRunServiceGetDagRunsKey,
  useGridServiceGetGridRunsKey,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import type { TaskInstanceState } from "openapi/requests";

import { useAutoRefresh } from "src/utils";

import { useGridTiSummariesStream } from "./useGridTISummaries";

// Mock useAutoRefresh to avoid real timer scheduling
vi.mock("src/utils", async () => {
  const actual = await vi.importActual("src/utils");

  return {
    ...actual,
    useAutoRefresh: vi.fn(() => false),
  };
});

const createMockResponse = (chunks: Array<string>) => {
  const encoder = new TextEncoder();
  const stream = new ReadableStream({
    start(controller) {
      chunks.forEach((chunk) => {
        controller.enqueue(encoder.encode(chunk));
      });
      controller.close();
    },
  });

  return {
    body: stream,
    ok: true,
  } as unknown as Response;
};

const createWrapper =
  (queryClient: QueryClient) =>
  ({ children }: { readonly children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );

describe("useGridTiSummariesStream", () => {
  let mockFetch: Mock;

  beforeEach(() => {
    mockFetch = vi.fn().mockImplementation(() => Promise.resolve(createMockResponse([])));
    vi.stubGlobal("fetch", mockFetch);
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    vi.useRealTimers();
    focusManager.setFocused(undefined);
    (useAutoRefresh as Mock).mockReturnValue(false);
  });

  it("clears the stream error when retrying the same run after an empty run list", async () => {
    mockFetch.mockResolvedValueOnce({ body: null, ok: false }).mockResolvedValueOnce(createMockResponse([]));

    const { rerender, result } = renderHook(
      ({ runIds }) => useGridTiSummariesStream({ dagId: "dag_1", runIds }),
      {
        initialProps: { runIds: ["run_1"] },
        wrapper: createWrapper(new QueryClient()),
      },
    );

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(result.current.isError).toBe(true);
    expect(result.current.isLoading).toBe(false);

    rerender({ runIds: [] });

    expect(result.current.isError).toBe(false);
    expect(result.current.isLoading).toBe(false);

    rerender({ runIds: ["run_1"] });

    expect(result.current.isError).toBe(false);
    expect(result.current.isLoading).toBe(true);

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(result.current.isError).toBe(false);
    expect(result.current.isLoading).toBe(false);
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it("reports stream failures and recovers when the run list changes", async () => {
    mockFetch.mockResolvedValueOnce({ body: null, ok: false }).mockResolvedValueOnce(createMockResponse([]));

    const { rerender, result } = renderHook(
      ({ runId }) => useGridTiSummariesStream({ dagId: "dag_1", runIds: [runId] }),
      {
        initialProps: { runId: "run_1" },
        wrapper: createWrapper(new QueryClient()),
      },
    );

    expect(result.current.isLoading).toBe(true);

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(result.current.isError).toBe(true);
    expect(result.current.isLoading).toBe(false);

    rerender({ runId: "run_2" });

    expect(result.current.isError).toBe(false);
    expect(result.current.isLoading).toBe(true);

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(result.current.isError).toBe(false);
    expect(result.current.isLoading).toBe(false);
  });

  it("refetches aggregate summaries when the Gantt date window changes", async () => {
    const queryClient = new QueryClient();
    const wrapper = createWrapper(queryClient);
    const summary = {
      dag_id: "dag_1",
      run_id: "run_1",
      task_instances: [
        {
          child_states: { success: 1 },
          max_end_date: "2024-12-31T00:01:00Z",
          min_start_date: "2024-12-31T00:00:00Z",
          state: "success",
          task_display_name: "group",
          task_id: "group",
        },
      ],
    };

    mockFetch
      .mockResolvedValueOnce(createMockResponse([`${JSON.stringify(summary)}\n`]))
      .mockResolvedValueOnce(createMockResponse([`${JSON.stringify({ ...summary, task_instances: [] })}\n`]))
      .mockResolvedValueOnce(createMockResponse([`${JSON.stringify(summary)}\n`]));

    const { rerender, result } = renderHook<
      ReturnType<typeof useGridTiSummariesStream>,
      { endDateLte?: string; startDateGte?: string }
    >(
      ({ endDateLte, startDateGte }) =>
        useGridTiSummariesStream({
          dagId: "dag_1",
          endDateLte,
          runIds: ["run_1"],
          startDateGte,
        }),
      {
        initialProps: { endDateLte: "2024-12-31T23:59:00Z", startDateGte: "2024-12-31T00:00:00Z" },
        wrapper,
      },
    );

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    const firstUrl = new URL(mockFetch.mock.calls[0]?.[0] as string, "http://localhost");

    expect(firstUrl.searchParams.get("start_date_gte")).toBe("2024-12-31T00:00:00Z");
    expect(firstUrl.searchParams.get("end_date_lte")).toBe("2024-12-31T23:59:00Z");
    expect(result.current.summariesByRunId.get("run_1")).toEqual(summary);

    rerender({ startDateGte: "2025-01-01T00:00:00Z" });
    await act(async () => {
      await vi.runAllTimersAsync();
    });
    expect(mockFetch).toHaveBeenCalledTimes(2);
    const secondUrl = new URL(mockFetch.mock.calls[1]?.[0] as string, "http://localhost");

    expect(secondUrl.searchParams.get("start_date_gte")).toBe("2025-01-01T00:00:00Z");
    expect(result.current.summariesByRunId.get("run_1")?.task_instances).toEqual([]);

    rerender({});
    await act(async () => {
      await vi.runAllTimersAsync();
    });

    const thirdUrl = new URL(mockFetch.mock.calls[2]?.[0] as string, "http://localhost");

    expect(thirdUrl.searchParams.has("start_date_gte")).toBe(false);
    expect(thirdUrl.searchParams.has("end_date_lte")).toBe(false);
    expect(result.current.summariesByRunId.get("run_1")).toEqual(summary);
  });

  it("streams summaries correctly on mount", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    const chunk = `${JSON.stringify({ run_id: "run_1", state: "success", task_id: "task_1" })}\n`;

    mockFetch.mockResolvedValueOnce(createMockResponse([chunk]));

    const { result } = renderHook(() => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"] }), {
      wrapper,
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);
    expect(result.current.summariesByRunId.get("run_1")).toEqual({
      run_id: "run_1",
      state: "success",
      task_id: "task_1",
    });
  });

  it("buffers state updates and applies them once per chunk", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    const chunk = [
      JSON.stringify({ run_id: "run_1", state: "success" }),
      JSON.stringify({ run_id: "run_2", state: "failed" }),
      "",
    ].join("\n");

    mockFetch.mockResolvedValueOnce(createMockResponse([chunk]));

    const { result } = renderHook(
      () => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1", "run_2"] }),
      { wrapper },
    );

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(result.current.summariesByRunId.size).toBe(2);
    expect(result.current.summariesByRunId.get("run_1")).toEqual({ run_id: "run_1", state: "success" });
    expect(result.current.summariesByRunId.get("run_2")).toEqual({ run_id: "run_2", state: "failed" });
  });

  it("coalesces multiple cache invalidation events into a single refresh tick", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    // Prepopulate cache so invalidations have matching queries to act on
    queryClient.setQueryData([useTaskInstanceServiceGetTaskInstancesKey], {});
    queryClient.setQueryData([useGridServiceGetGridRunsKey], {});
    queryClient.setQueryData([useDagRunServiceGetDagRunsKey], {});

    mockFetch.mockImplementation(() => Promise.resolve(createMockResponse([])));

    renderHook(() => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"] }), { wrapper });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);
    mockFetch.mockClear();

    // Trigger multiple invalidations synchronously
    act(() => {
      void queryClient.invalidateQueries({ queryKey: [useTaskInstanceServiceGetTaskInstancesKey] });
      void queryClient.invalidateQueries({ queryKey: [useGridServiceGetGridRunsKey] });
      void queryClient.invalidateQueries({ queryKey: [useDagRunServiceGetDagRunsKey] });
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    // Should only trigger fetch ONCE despite 3 watched keys being invalidated
    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("aborts active stream when a new refresh is scheduled", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    // Prepopulate cache so invalidation has a matching query to act on
    queryClient.setQueryData([useTaskInstanceServiceGetTaskInstancesKey], {});

    let resolveReaderPromise: (value: ReadableStreamReadResult<Uint8Array>) => void;
    const readerPromise = new Promise<ReadableStreamReadResult<Uint8Array>>((resolve) => {
      resolveReaderPromise = resolve;
    });

    const mockReader = {
      cancel: vi.fn(() => Promise.resolve()),
      read: vi.fn(() => readerPromise),
    };

    const stream = {
      getReader: () => mockReader,
    };

    const mockResponse = {
      body: stream,
      ok: true,
    } as unknown as Response;

    mockFetch.mockResolvedValueOnce(mockResponse);

    const { result } = renderHook(() => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"] }), {
      wrapper,
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);

    // Trigger invalidation to force re-fetch
    mockFetch.mockImplementationOnce(() => Promise.resolve(createMockResponse([])));
    act(() => {
      void queryClient.invalidateQueries({ queryKey: [useTaskInstanceServiceGetTaskInstancesKey] });
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(mockReader.cancel).toHaveBeenCalled();
    expect(mockFetch).toHaveBeenCalledTimes(2);

    // Resolve the first stream reader's read with a chunk to verify it is ignored
    await act(async () => {
      const valueBytes = new TextEncoder().encode(
        `${JSON.stringify({ run_id: "run_1", state: "success" })}\n`,
      );

      resolveReaderPromise({
        done: false,
        value: valueBytes,
      });
      await vi.runAllTimersAsync();
    });

    // The state should NOT be updated with the aborted stream's value
    expect(result.current.summariesByRunId.get("run_1")).toBeUndefined();
  });

  it("re-streams one final time when runs finish before the next interval tick", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    vi.mocked(useAutoRefresh).mockReturnValue(3000);

    const runningChunk = `${JSON.stringify({ run_id: "run_1", state: "running", task_id: "task_1" })}\n`;
    const successChunk = `${JSON.stringify({ run_id: "run_1", state: "success", task_id: "task_1" })}\n`;

    mockFetch
      .mockResolvedValueOnce(createMockResponse([runningChunk]))
      .mockResolvedValueOnce(createMockResponse([successChunk]));

    const { rerender, result } = renderHook(
      ({ states }: { states: Array<TaskInstanceState> }) =>
        useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"], states }),
      { initialProps: { states: ["running"] as Array<TaskInstanceState> }, wrapper },
    );

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);
    expect(result.current.summariesByRunId.get("run_1")).toEqual({
      run_id: "run_1",
      state: "running",
      task_id: "task_1",
    });

    // The run reaches a terminal state before the 3s interval ever ticks
    rerender({ states: ["success"] as Array<TaskInstanceState> });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });

    expect(mockFetch).toHaveBeenCalledTimes(2);
    expect(result.current.summariesByRunId.get("run_1")).toEqual({
      run_id: "run_1",
      state: "success",
      task_id: "task_1",
    });

    // No interval remains armed once the runs are terminal
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });

    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it("does not re-stream when runs are already terminal on mount", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    vi.mocked(useAutoRefresh).mockReturnValue(3000);

    mockFetch.mockImplementation(() => Promise.resolve(createMockResponse([])));

    renderHook(
      () =>
        useGridTiSummariesStream({
          dagId: "dag_1",
          runIds: ["run_1"],
          states: ["success"] as Array<TaskInstanceState>,
        }),
      { wrapper },
    );

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("does not re-stream on an interval when auto-refresh is turned off", async () => {
    // `[api] auto_refresh_interval = 0` turns auto-refresh off, and useAutoRefresh then returns 0.
    (useAutoRefresh as Mock).mockReturnValue(0);

    const queryClient = new QueryClient();
    const wrapper = createWrapper(queryClient);

    renderHook(() => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"], states: ["running"] }), {
      wrapper,
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("does not re-stream on the interval while the tab is hidden, and resumes when visible", async () => {
    const interval = 30_000;

    (useAutoRefresh as Mock).mockReturnValue(interval);

    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          gcTime: Infinity,
          staleTime: Infinity,
        },
      },
    });
    const wrapper = createWrapper(queryClient);

    // A pending run arms the interval effect.
    renderHook(() => useGridTiSummariesStream({ dagId: "dag_1", runIds: ["run_1"], states: ["running"] }), {
      wrapper,
    });

    // Flush the mount stream without advancing far enough to fire the interval.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });
    expect(mockFetch).toHaveBeenCalledTimes(1);

    act(() => {
      focusManager.setFocused(false);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(interval);
    });
    expect(mockFetch).toHaveBeenCalledTimes(1);

    act(() => {
      focusManager.setFocused(true);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(interval);
    });
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });
});
