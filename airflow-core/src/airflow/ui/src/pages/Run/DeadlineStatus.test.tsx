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
import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";
import type { DeadlineAlertResponse, DeadlineResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { DeadlineStatus } from "./DeadlineStatus";

vi.mock("openapi/queries", async (importOriginal) => {
  const actual = await importOriginal<typeof OpenapiQueries>();

  return {
    ...actual,
    useDeadlinesServiceGetDagDeadlineAlerts: vi.fn(),
    useDeadlinesServiceGetDeadlines: vi.fn(),
  };
});

const { useDeadlinesServiceGetDagDeadlineAlerts, useDeadlinesServiceGetDeadlines } =
  await import("openapi/queries");

const taskAlert: DeadlineAlertResponse = {
  created_at: "2025-01-01T00:00:00Z",
  id: "alert-1",
  interval: 3600,
  is_task_alert: true,
  name: null,
  reference_type: "DagRunQueuedAtDeadline",
};

const taskDeadline: DeadlineResponse = {
  callback_id: "callback-1",
  callback_type: "triggerer",
  created_at: "2025-01-01T00:00:00Z",
  dag_id: "dag",
  dag_run_id: "run",
  deadline_time: "2025-01-01T01:00:00Z",
  id: "deadline-1",
  missed: true,
  task_id: "load",
  task_is_mapped: false,
};

const mockQueries = (deadlines: Array<DeadlineResponse>, alert: DeadlineAlertResponse = taskAlert) => {
  vi.mocked(useDeadlinesServiceGetDagDeadlineAlerts).mockReturnValue({
    data: { deadline_alerts: [alert], total_entries: 1 },
    isLoading: false,
  } as unknown as ReturnType<typeof useDeadlinesServiceGetDagDeadlineAlerts>);
  vi.mocked(useDeadlinesServiceGetDeadlines).mockReturnValue({
    data: { deadlines, total_entries: deadlines.length },
    isLoading: false,
  } as unknown as ReturnType<typeof useDeadlinesServiceGetDeadlines>);
};

describe("DeadlineStatus", () => {
  it("links a task deadline to its task instance", () => {
    mockQueries([taskDeadline]);

    render(<DeadlineStatus dagId="dag" dagRunId="run" endDate={null} />, { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "load" })).toHaveAttribute(
      "href",
      "/dags/dag/runs/run/tasks/load",
    );
  });

  it("shows when the task of a task deadline finished, not when the Dag run did", () => {
    mockQueries([{ ...taskDeadline, task_end_date: "2025-01-01T01:30:00Z" }]);

    render(<DeadlineStatus dagId="dag" dagRunId="run" endDate="2025-01-01T02:00:00Z" />, {
      wrapper: Wrapper,
    });

    expect(screen.getAllByTestId("time-display").map((time) => time.getAttribute("datetime"))).toEqual([
      "2025-01-01T01:00:00Z",
      "2025-01-01T01:30:00Z",
    ]);
  });

  it("shows a task deadline as finished late while the Dag run is still running", () => {
    mockQueries([{ ...taskDeadline, task_end_date: "2025-01-01T01:30:00Z" }]);

    render(<DeadlineStatus dagId="dag" dagRunId="run" endDate={null} />, { wrapper: Wrapper });

    expect(screen.getByText("deadlineStatus.finishedLate")).toBeInTheDocument();
    expect(screen.queryByText("deadlineStatus.stillRunning")).not.toBeInTheDocument();
  });

  it("counts a Dag whose only alerts are on tasks as having deadlines that were met", () => {
    mockQueries([]);

    render(<DeadlineStatus dagId="dag" dagRunId="run" endDate={null} />, { wrapper: Wrapper });

    expect(screen.getByText("deadlineStatus.met")).toBeInTheDocument();
  });

  it.each([
    { expected: /^common:task_other: deadlineAlerts/u, isTaskAlert: true },
    { expected: /^deadlineAlerts/u, isTaskAlert: false },
  ])(
    "marks only task alerts among the deadlines that were met ($isTaskAlert)",
    async ({ expected, isTaskAlert }) => {
      mockQueries([], { ...taskAlert, is_task_alert: isTaskAlert });
      vi.useFakeTimers();

      try {
        render(<DeadlineStatus dagId="dag" dagRunId="run" endDate={null} />, { wrapper: Wrapper });
        const trigger = screen.getByText("deadlineStatus.met");

        await act(async () => {
          fireEvent.focus(trigger);
          fireEvent.pointerEnter(trigger);
          await vi.advanceTimersByTimeAsync(500);
        });

        expect(screen.getByRole("tooltip")).toHaveTextContent(expected);
      } finally {
        vi.useRealTimers();
      }
    },
  );
});
