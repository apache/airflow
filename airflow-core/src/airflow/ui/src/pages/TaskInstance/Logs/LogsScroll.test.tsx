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
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { BrowserRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  UseTaskInstanceServiceGetLogKeyFn,
  UseTaskInstanceServiceGetMappedTaskInstanceKeyFn,
} from "openapi/queries";

import { TimezoneProvider } from "src/context/timezone";
import "src/i18n/config";
import { server } from "src/mocks/server";
import { BaseWrapper } from "src/utils/Wrapper";

import { Logs } from "./Logs";

const rowHeight = 20;
const height = 300;
const task = {
  dag_id: "dag",
  dag_run_id: "run",
  id: "ti",
  map_index: -1,
  state: "running",
  task_id: "task",
  try_number: 1,
};
const params = { dagId: "dag", dagRunId: "run", mapIndex: -1, taskId: "task" };
const logKey = UseTaskInstanceServiceGetLogKeyFn({ ...params, accept: "application/x-ndjson", tryNumber: 1 });
const line = (event: string, level = "info") => ({
  event,
  level,
  logger: "worker",
  timestamp: "2026-10-01T00:01:00Z",
});
const lines = Array.from({ length: 36 }, (_, index) => line(index === 31 ? "timeout" : `entry ${index + 1}`));

const renderLogs = (suffix: string, content = lines, visibleCount = content.length) => {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const taskPath = "/api/v2/dags/dag/dagRuns/run/taskInstances/task";

  server.use(
    http.get(`${taskPath}/-1`, () => HttpResponse.json(task)),
    http.get(`${taskPath}/-1/tries`, () => HttpResponse.json({ task_instances: [], total_entries: 0 })),
    http.get(`${taskPath}/logs/:attempt`, () => HttpResponse.json({ content })),
  );
  vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(height);
  vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockImplementation(function (this: HTMLElement) {
    return this.dataset.testid === "virtual-scroll-container" ? height : rowHeight;
  });
  const scrollHeight = vi
    .spyOn(HTMLElement.prototype, "scrollHeight", "get")
    .mockReturnValue(visibleCount * rowHeight);

  globalThis.history.replaceState(null, "", `/dag/run/task${suffix}`);
  render(
    <BaseWrapper>
      <QueryClientProvider client={client}>
        <TimezoneProvider>
          <BrowserRouter>
            <Routes>
              <Route element={<Logs />} path="/:dagId/:runId/:taskId" />
            </Routes>
          </BrowserRouter>
        </TimezoneProvider>
      </QueryClientProvider>
    </BaseWrapper>,
  );
  const container = screen.getByTestId("virtual-scroll-container");
  const scroll = (scrollTop: number) => fireEvent.scroll(container, { target: { scrollTop } });
  const expectLineVisible = (index: number) => {
    expect(container.scrollTop).toBeLessThanOrEqual(index * rowHeight);
    expect(container.scrollTop + height).toBeGreaterThanOrEqual((index + 1) * rowHeight);
  };
  const update = (entries: typeof lines, count = entries.length) => {
    scrollHeight.mockReturnValue(count * rowHeight);
    client.setQueryData(logKey, { content: entries });
  };

  return {
    client,
    container,
    expectLineVisible,
    input: screen.getByTestId("log-search-input"),
    scroll,
    scrollHeight,
    update,
  };
};

describe("Task log scrolling", () => {
  afterEach(() => {
    globalThis.history.replaceState(null, "", "/");
    vi.restoreAllMocks();
    localStorage.clear();
  });

  it.each(["?log_search=timeout", "#31", "?log_search=timeout#36"])(
    "keeps the reader's position on refresh for %s",
    async (url) => {
      const { container, expectLineVisible, scroll, update } = renderLogs(url);

      await waitFor(() => expectLineVisible(31));
      scroll(300);
      expect(container.querySelector('a[id="36"]')).toBeNull();
      update([...lines, line("new message")]);
      await screen.findByText(/new message/u);
      expect(container.querySelector('a[id="36"]')).not.toBeNull();
      expect(container.scrollTop).toBe(300);
    },
  );

  it.each(["?log_search=timeout", "#31"])("locates a late target once for %s", async (url) => {
    const { container, expectLineVisible, scroll, update } = renderLogs(url, lines.slice(0, 30));

    await screen.findByText(/entry 15$/u);
    scroll(200);
    update(lines);
    await waitFor(() => expectLineVisible(31));
    scroll(300);
    update([...lines, line("appended")]);
    await screen.findByText(/appended/u);
    expect(container.scrollTop).toBe(300);
  });

  it("keeps a match already in view after a line link, then respects manual scrolling", async () => {
    const entries = lines.slice(0, 23);
    const { container, input, scroll, update } = renderLogs("?try_number=1#6", entries);

    await screen.findByText(/entry 1$/u);
    fireEvent.change(input, { target: { value: "entry 1" } });
    fireEvent.blur(input);
    await waitFor(() => expect(globalThis.location.hash).toBe(""));
    expect(container.scrollTop).toBe(0);

    update([...entries, line("appended")]);
    await screen.findByText(/appended/u);
    expect(container.scrollTop).toBe(0);

    scroll(110);
    update([...entries, line("appended"), line("latest")]);
    await screen.findByText(/latest/u);
    expect(container.scrollTop).toBe(110);
  });

  it("follows the tail during a search and returns on a new query for the same row", async () => {
    const { container, expectLineVisible, input, scroll, update } = renderLogs("?log_search=timeout", [
      ...lines,
      ...lines.slice(0, 24),
    ]);

    await waitFor(() => expectLineVisible(31));
    scroll(900);
    update([...lines, ...lines.slice(0, 24), line("latest")]);
    await screen.findByText(/latest/u);
    expect(container.scrollTop).toBe(920);
    scroll(200);
    fireEvent.change(input, { target: { value: "time" } });
    expectLineVisible(31);
  });

  it("navigates after a live retry at the same URL and keeps the new reading position", async () => {
    const { client, container, expectLineVisible, scroll } = renderLogs("?log_search=timeout");

    await waitFor(() => expectLineVisible(31));
    scroll(200);
    const key = UseTaskInstanceServiceGetMappedTaskInstanceKeyFn(params);
    const retryKey = UseTaskInstanceServiceGetLogKeyFn({
      ...params,
      accept: "application/x-ndjson",
      tryNumber: 2,
    });

    client.setQueryData(retryKey, { content: lines });
    client.setQueryData(key, { ...task, try_number: 2 });
    await waitFor(() => expectLineVisible(31));
    scroll(300);
    client.setQueryData(retryKey, { content: [...lines, line("retry message")] });
    await screen.findByText(/retry message/u);
    expect(container.scrollTop).toBe(300);
  });

  it("does not repeat a pinned line link when the live task retries", async () => {
    const { client, container, expectLineVisible, scroll } = renderLogs("?try_number=1#31");

    await waitFor(() => expectLineVisible(31));
    scroll(180);
    client.setQueryData(UseTaskInstanceServiceGetMappedTaskInstanceKeyFn(params), {
      ...task,
      id: "successor",
      try_number: 2,
    });
    await screen.findByTestId("log-attempt-select-button-2");
    expect(container.scrollTop).toBe(180);
  });

  it.each(["log_level=info", "log_source=worker"])(
    "navigates when %s replaces a match at the same visible index",
    async (filter) => {
      const entries = lines.map((entry, index) =>
        index < 4 || index === 31 ? { ...entry, level: "error", logger: "scheduler" } : entry,
      );
      const { container, expectLineVisible, scroll, update } = renderLogs("?log_search=timeout", entries);

      await waitFor(() => expectLineVisible(31));
      scroll(300);
      update([...entries, line("second timeout")]);
      await screen.findByText(/second timeout/u);
      expect(container.scrollTop).toBe(300);
      globalThis.history.pushState(null, "", `?log_search=timeout&${filter}`);
      fireEvent.popState(globalThis.window);
      expectLineVisible(31);
      expect(container.querySelector('a[id="36"]')?.closest<HTMLElement>("[data-index]")?.dataset.index).toBe(
        "31",
      );
    },
  );

  it("keeps a matched group in view when expanded after a refresh", async () => {
    const entries = [...lines.slice(0, 31), line("::group::Report"), ...lines, line("::endgroup::")];
    const { container, expectLineVisible, scroll, scrollHeight, update } = renderLogs(
      "?log_search=Report",
      entries,
      32,
    );

    await waitFor(() => expectLineVisible(31));
    scroll(240);
    update([...entries, line("after group")], 33);
    await screen.findByText(/after group/u);
    expect(container.scrollTop).toBe(240);

    scroll(360);
    scrollHeight.mockReturnValue(69 * rowHeight);
    fireEvent.click(screen.getByTestId("group-header-31"));
    expectLineVisible(31);
    expectLineVisible(32);
  });
});
