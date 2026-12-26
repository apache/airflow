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
import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";
import type { DAGRunResponse } from "openapi/requests/types.gen";

import { TimezoneContext } from "src/context/timezone";
import "src/i18n/config";
import { BaseWrapper } from "src/utils/Wrapper";

import { Details } from "./Details";

vi.mock("openapi/queries", async (importOriginal) => {
  const actual = await importOriginal<typeof OpenapiQueries>();

  return {
    ...actual,
    useDagRunServiceGetDagRun: vi.fn(),
    useDagRunServiceGetDagRunStats: vi.fn(() => ({ data: undefined })),
  };
});

vi.mock("src/queries/useConfig", () => ({
  useConfig: () => false,
}));

vi.mock("src/utils", async () => {
  const actual = await vi.importActual("src/utils");

  return { ...actual, useAutoRefresh: vi.fn(() => false) };
});

const { useDagRunServiceGetDagRun } = await import("openapi/queries");

const baseDagRun = {
  bundle_version: null,
  conf: {},
  dag_display_name: "test_dag",
  dag_id: "test_dag",
  dag_run_id: "scheduled__2026-12-18T11:00:00+00:00",
  dag_versions: [],
  data_interval_end: "2026-12-18T12:00:00Z",
  data_interval_start: "2026-12-18T11:00:00Z",
  duration: 300,
  end_date: "2026-12-18T11:05:00Z",
  last_scheduling_decision: "2026-12-18T11:00:01Z",
  logical_date: "2026-12-18T11:00:00Z",
  note: null,
  partition_date: "2026-12-18T00:00:00Z",
  queued_at: "2026-12-18T11:00:02Z",
  run_after: "2026-12-18T11:00:00Z",
  run_type: "scheduled",
  start_date: "2026-12-18T11:00:03Z",
  state: "success",
  triggered_by: "timetable",
  triggering_user_name: null,
} satisfies Partial<DAGRunResponse> as unknown as DAGRunResponse;

describe("Details", () => {
  beforeEach(() => {
    vi.mocked(useDagRunServiceGetDagRun).mockReturnValue({
      data: baseDagRun,
    } as ReturnType<typeof useDagRunServiceGetDagRun>);
  });

  it.each([
    {
      expected: [
        "2026-12-18 11:00:01 +00:00", // last_scheduling_decision
        "2026-12-18 11:00:02 +00:00", // queued_at
        "2026-12-18 11:00:03 +00:00", // start_date
        "2026-12-18 11:05:00 +00:00", // end_date
        "2026-12-18 11:00:00 +00:00", // data_interval_start
        "2026-12-18 12:00:00 +00:00", // data_interval_end
        "2026-12-18 00:00:00 +00:00", // partition_date
      ],
      expectedFirstTitle: undefined,
      tz: "UTC",
    },
    {
      expected: [
        "2026-12-18 12:00:01 +01:00", // last_scheduling_decision
        "2026-12-18 12:00:02 +01:00", // queued_at
        "2026-12-18 12:00:03 +01:00", // start_date
        "2026-12-18 12:05:00 +01:00", // end_date
        "2026-12-18 12:00:00 +01:00", // data_interval_start
        "2026-12-18 13:00:00 +01:00", // data_interval_end
        "2026-12-18 01:00:00 +01:00", // partition_date
      ],
      expectedFirstTitle: "2026-12-18 11:00:01 UTC",
      tz: "Europe/Amsterdam",
    },
    {
      expected: [
        "2026-12-18 16:30:01 +05:30", // last_scheduling_decision
        "2026-12-18 16:30:02 +05:30", // queued_at
        "2026-12-18 16:30:03 +05:30", // start_date
        "2026-12-18 16:35:00 +05:30", // end_date
        "2026-12-18 16:30:00 +05:30", // data_interval_start
        "2026-12-18 17:30:00 +05:30", // data_interval_end
        "2026-12-18 05:30:00 +05:30", // partition_date
      ],
      expectedFirstTitle: "2026-12-18 11:00:01 UTC",
      tz: "Asia/Kolkata",
    },
  ])(
    "shows inline numeric UTC offset on run details timestamps in $tz",
    ({ expected, expectedFirstTitle, tz }) => {
      render(
        <MemoryRouter initialEntries={["/dags/test_dag/runs/scheduled__2026-12-18T11:00:00+00:00/details"]}>
          <TimezoneContext.Provider value={{ selectedTimezone: tz, setSelectedTimezone: vi.fn() }}>
            <Routes>
              <Route element={<Details />} path="/dags/:dagId/runs/:runId/details" />
            </Routes>
          </TimezoneContext.Provider>
        </MemoryRouter>,
        { wrapper: BaseWrapper },
      );

      const times = screen.getAllByTestId("time-display");

      expect(times.map((element) => element.textContent)).toEqual(expected);
      expect(times[0]).toHaveAttribute("dateTime", "2026-12-18T11:00:01Z");
      if (expectedFirstTitle === undefined) {
        expect(times[0]).not.toHaveAttribute("title");
      } else {
        expect(times[0]).toHaveAttribute("title", expectedFirstTitle);
      }
    },
  );
});
