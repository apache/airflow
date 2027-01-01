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
import { createElement, Fragment } from "react";

import "@testing-library/jest-dom/vitest";
import { render, renderHook, screen, waitFor } from "@testing-library/react";
import type { TFunction } from "i18next";
import { afterEach, describe, expect, it, vi } from "vitest";

import { TaskInstanceService } from "openapi/requests";
import type {
  StructuredLogMessage,
  TaskInstanceResponse,
  TaskInstancesLogResponse,
} from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { getLogLineText, parseLogs, useLogs } from "./useLogs";

const translate = ((key: string) => key) as unknown as TFunction;

const msg = (event: string) =>
  ({ event, level: "info", timestamp: "2026-01-01T00:00:00Z" }) as StructuredLogMessage;
const headers = (data: Array<StructuredLogMessage>) =>
  (parseLogs({ data, translate, tryNumber: 1 }).parsedLogs ?? [])
    .filter((entry) => entry.group?.type === "header")
    .map((entry) => entry.element);

describe("getLogLineText", () => {
  it("renders a structured line with timestamp and level, stripping ANSI codes", () => {
    const logMessage = {
      event: "\u001B[31mfailed\u001B[0m to run",
      level: "error",
      timestamp: "2026-01-01T00:00:00Z",
    } as StructuredLogMessage;

    expect(getLogLineText({ logMessage, showSource: false, showTimestamp: true, translate })).toBe(
      "[2026-01-01T00:00:00Z] ERROR - failed to run",
    );
  });

  it("omits the timestamp when showTimestamp is false", () => {
    const logMessage = {
      event: "task done",
      level: "info",
      timestamp: "2026-01-01T00:00:00Z",
    } as StructuredLogMessage;

    expect(getLogLineText({ logMessage, showSource: false, showTimestamp: false, translate })).toBe(
      "INFO - task done",
    );
  });

  it("omits the level when showLogLevel is false", () => {
    const logMessage = {
      event: "task done",
      level: "info",
      timestamp: "2026-01-01T00:00:00Z",
    } as StructuredLogMessage;

    expect(
      getLogLineText({ logMessage, showLogLevel: false, showSource: false, showTimestamp: true, translate }),
    ).toBe("[2026-01-01T00:00:00Z] task done");
  });

  it("strips ANSI codes from plain string lines", () => {
    expect(getLogLineText({ logMessage: "plain \u001B[32mok\u001B[0m line", translate })).toBe(
      "plain ok line",
    );
  });
});

describe("useLogs preview", () => {
  afterEach(() => vi.restoreAllMocks());

  it("keeps the preview when a malformed entry is outside the requested tail", () => {
    const malformed = {} as StructuredLogMessage;
    const result = parseLogs({ data: [malformed, msg("last")], limit: 1, translate, tryNumber: 1 });

    expect(result.warning).toBeUndefined();
    expect(result.parsedLogs?.[0]?.lineNumber).toBe(1);
    expect(result.parsedLogs?.[0]?.getPlainText?.()).toContain("last");
  });

  it("limits the fallback data when preview parsing fails", () => {
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const malformed = {} as StructuredLogMessage;
    const result = parseLogs({ data: [msg("older"), malformed], limit: 1, translate, tryNumber: 1 });

    expect(result.data).toEqual([malformed]);
    expect(result.warning).toBeDefined();
  });

  it.each(["application/json", "application/x-ndjson"] as const)(
    "limits %s previews while preserving full log line numbers",
    async (accept) => {
      const content = [msg("::group::setup"), msg("first"), msg("::endgroup::"), msg("second"), msg("last")];
      const response =
        accept === "application/json"
          ? { content, continuation_token: null }
          : (content.map((line) => JSON.stringify(line)).join("\n") as unknown as TaskInstancesLogResponse);

      vi.spyOn(TaskInstanceService, "getLog").mockResolvedValue(response);
      const taskInstance = {
        dag_id: "dag",
        dag_run_id: "run",
        map_index: -1,
        task_id: "task",
      } as TaskInstanceResponse;
      const { result } = renderHook(() => useLogs({ accept, dagId: "dag", limit: 2, taskInstance }), {
        wrapper: Wrapper,
      });

      await waitFor(() => expect(result.current.isSuccess).toBe(true));
      const { parsedLogs } = result.current.parsedData;

      expect(parsedLogs?.map((entry) => entry.lineNumber)).toEqual([1, 2]);
      expect(parsedLogs?.[0]?.getPlainText?.()).toContain("second");
      expect(parsedLogs?.[1]?.getPlainText?.()).toContain("last");
      render(createElement(Fragment, undefined, parsedLogs?.[1]?.element), { wrapper: Wrapper });
      expect(screen.getByRole("link", { name: "2" })).toHaveAttribute(
        "href",
        "/dags/dag/runs/run/tasks/task/logs?try_number=1#2",
      );
    },
  );
});

describe("parseLogs line links", () => {
  const line = { event: "hello", level: "info", timestamp: "2026-01-01T00:00:00Z" } as StructuredLogMessage;
  const baseTaskInstance = {
    dag_id: "dag",
    dag_run_id: "run",
    map_index: -1,
    task_id: "task",
  };

  it.each([
    [
      "omits region coordinates for a task instance outside any region",
      {},
      "/dags/dag/runs/run/tasks/task/logs?try_number=1#0",
    ],
    [
      "carries the region coordinates of a loop or mapped execution",
      { region_id: "11111111-1111-4111-8111-111111111111", region_index: 2 },
      "/dags/dag/runs/run/tasks/task/logs?try_number=1&region_id=11111111-1111-4111-8111-111111111111&region_index=2#0",
    ],
  ])("%s", (_name, region, href) => {
    const { parsedLogs } = parseLogs({
      data: [line],
      taskInstance: { ...baseTaskInstance, ...region } as TaskInstanceResponse,
      translate,
      tryNumber: 1,
    });

    render(createElement(Fragment, undefined, parsedLogs?.[0]?.element), { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "0" })).toHaveAttribute("href", href);
  });
});

describe("parseLogs log groups", () => {
  it.each([
    { logLevelFilters: ["info", "error"], sourceFilters: undefined },
    { logLevelFilters: undefined, sourceFilters: ["task"] },
  ])(
    "closes a group even if its end marker is filtered out ($logLevelFilters, $sourceFilters)",
    (filters) => {
      const line = (event: string) => ({ ...msg(event), logger: "task" });
      const { parsedLogs } = parseLogs({
        ...filters,
        data: [
          line("::group::Setup"),
          line("inside"),
          { ...msg("::endgroup::"), level: "debug", logger: "helper" },
          { ...line("outside"), level: "error" },
        ],
        translate,
        tryNumber: 1,
      });

      expect(parsedLogs).toHaveLength(3);
      expect(parsedLogs?.[1]?.group).toMatchObject({ id: 0, type: "line" });
      expect(parsedLogs?.[2]?.group).toBeUndefined();
      expect(parsedLogs?.[2]?.lineNumber).toBe(1);
    },
  );

  it("does not close a visible parent at the end of a filtered subgroup", () => {
    const { parsedLogs } = parseLogs({
      data: [
        msg("::group::Outer"),
        { ...msg("::group::Inner"), level: "debug" },
        msg("inside"),
        msg("::endgroup::"),
        msg("still inside"),
        msg("::endgroup::"),
        msg("outside"),
      ],
      logLevelFilters: ["info"],
      translate,
      tryNumber: 1,
    });

    expect(parsedLogs?.map((entry) => entry.group?.type)).toEqual(["header", "line", "line", undefined]);
  });

  it("drops a closed group with no entries", () => {
    expect(
      headers([
        msg("::group::Pre Execute"),
        msg("starting"),
        msg("::endgroup::"),
        msg("Done."),
        msg("::group::Post Execute"),
        msg("::endgroup::"),
      ]),
    ).toEqual(["Pre Execute"]);
  });

  it("keeps a closed group that has entries", () => {
    expect(headers([msg("::group::Post Execute"), msg("post hook ran"), msg("::endgroup::")])).toEqual([
      "Post Execute",
    ]);
  });

  it("drops a parent group that only contains empty groups", () => {
    expect(
      headers([msg("::group::Outer"), msg("::group::Inner"), msg("::endgroup::"), msg("::endgroup::")]),
    ).toEqual([]);
  });

  it("keeps an unclosed empty group so a running task still shows its current section", () => {
    expect(headers([msg("::group::Post Execute")])).toEqual(["Post Execute"]);
  });
});
