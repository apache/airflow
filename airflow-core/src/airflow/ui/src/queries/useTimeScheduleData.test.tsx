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
import type { PropsWithChildren } from "react";

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { useTimeScheduleData } from "./useTimeScheduleData";

const useAutoRefresh = vi.hoisted(() => vi.fn<() => number | false>(() => 100));

vi.mock("src/utils", () => ({ useAutoRefresh }));
const createResponse = (count: number) =>
  new Response(
    `${JSON.stringify({
      items: Array.from({ length: count }, (_, index) => ({ dag_run_id: String(index) })),
      type: "batch",
    })}\n{"type":"complete"}\n`,
  );

const renderTimeSchedule = () => {
  const queryClient = new QueryClient();
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );

  return { queryClient, ...renderHook(() => useTimeScheduleData("limit=200"), { wrapper }) };
};

afterEach(() => {
  useAutoRefresh.mockReset();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe("useTimeScheduleData", () => {
  it("reads split UTF-8 batches and a final line without a newline", async () => {
    const bytes = new TextEncoder().encode(
      `${JSON.stringify({ items: [{ dag_id: "한글" }], type: "batch" })}\n\n${JSON.stringify({ items: [{ dag_id: "last" }], type: "batch" })}\n{"type":"complete"}`,
    );
    const split = bytes.indexOf(0xed) + 1;
    const response = new Response(
      new ReadableStream({
        start(controller) {
          controller.enqueue(bytes.slice(0, split));
          controller.enqueue(bytes.slice(split));
          controller.close();
        },
      }),
    );

    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response));
    const { queryClient, result, unmount } = renderTimeSchedule();

    await waitFor(() => expect(result.current.runs.length).toBe(2));
    expect(result.current.runs.map((item) => item.dag_id)).toEqual(["한글", "last"]);
    await waitFor(() => expect(response.body?.locked).toBe(false));
    unmount();
    queryClient.clear();
  });

  it("cancels a blocked stream and releases its reader on unmount", async () => {
    const cancel = vi.fn();
    const response = new Response(new ReadableStream({ cancel }));

    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response));
    const { queryClient, unmount } = renderTimeSchedule();

    await waitFor(() => expect(response.body?.locked).toBe(true));
    unmount();
    await waitFor(() => expect(response.body?.locked).toBe(false));
    expect(cancel).toHaveBeenCalledOnce();
    queryClient.clear();
  });

  it.each([
    ["invalid\n", SyntaxError],
    ['{"type":"error"}', Error],
    ['{"type":"batch","items":[{}]}', Error],
  ] as const)("reports a failed stream %s and releases the reader", async (body, exception) => {
    const response = new Response(body);

    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response));
    const { queryClient, result, unmount } = renderTimeSchedule();

    await waitFor(() => expect(result.current.error).toBeInstanceOf(exception));
    expect(response.body?.locked).toBe(false);
    expect(result.current.runs).toEqual([]);
    unmount();
    queryClient.clear();
  });

  it("refreshes once when the last pending run finishes", async () => {
    const fetchStream = vi
      .fn()
      .mockResolvedValueOnce(createResponse(1))
      .mockResolvedValueOnce(createResponse(2));

    vi.stubGlobal("fetch", fetchStream);
    const { queryClient, rerender, result, unmount } = renderTimeSchedule();

    await waitFor(() => expect(result.current.runs).toHaveLength(1));
    expect(useAutoRefresh).toHaveBeenCalledWith({ checkPendingRuns: true });
    useAutoRefresh.mockReturnValue(false);
    rerender();
    await waitFor(() => expect(result.current.runs).toHaveLength(2));
    expect(fetchStream).toHaveBeenCalledTimes(2);
    unmount();
    queryClient.clear();
  });

  it("replaces the streamed snapshot on auto-refresh instead of appending duplicate bars", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { readable, writable } = new TransformStream<Uint8Array>();
    const writer = writable.getWriter();
    const encoder = new TextEncoder();
    const fetchStream = vi
      .fn()
      .mockResolvedValueOnce(createResponse(1))
      .mockResolvedValueOnce(new Response(readable));

    vi.stubGlobal("fetch", fetchStream);
    const { queryClient, result, unmount } = renderTimeSchedule();

    await waitFor(() => expect(result.current.runs.length).toBe(1));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
      expect(fetchStream).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(20_000);
      await writer.write(encoder.encode('{"type":"batch","items":[{},{}]}\n'));
    });
    expect(result.current.runs).toHaveLength(1);
    await act(async () => {
      await writer.write(encoder.encode('{"type":"complete"}\n'));
    });
    await waitFor(() => expect(result.current.runs.length).toBe(2));

    expect(fetchStream.mock.calls.length).toBeGreaterThan(1);
    unmount();
    queryClient.clear();
  });
});
