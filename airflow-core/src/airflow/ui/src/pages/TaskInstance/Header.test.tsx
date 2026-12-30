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
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { LoopSummaryResponse, TaskInstanceResponse } from "openapi/requests/types.gen";

import i18n from "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import commonLocale from "../../../public/i18n/locales/en/common.json";
import { Header, HistoryHeader } from "./Header";

// Action buttons and note preview pull in mutation/permission wiring that is
// unrelated to the team stat under test; stub them out so the test only
// depends on the stats rendered by Header itself.
vi.mock("src/components/Clear", () => ({
  ClearTaskInstanceButton: () => <button type="button">Clear task</button>,
}));
vi.mock("src/components/Clear/TaskInstance/ClearTaskInstanceDialog", () => ({ default: () => undefined }));
vi.mock("src/components/MarkAs", () => ({
  MarkTaskInstanceAsButton: () => <button type="button">Mark task</button>,
}));
vi.mock("src/components/NotePreview", () => ({
  NotePreview: () => <button type="button">Edit note</button>,
}));

const gridSelection = vi.hoisted(() => ({ hasSelection: false }));

vi.mock("src/context/gridSelection", () => ({
  useHasGridSelection: () => gridSelection.hasSelection,
}));

const mockConfig: Record<string, unknown> = { multi_team: false };
const mockLoopSummary: { data?: Partial<LoopSummaryResponse> } = {};

vi.mock("src/queries/useLoopSummary", () => ({
  useLoopSummary: () => ({ data: mockLoopSummary.data }),
}));

vi.mock("src/queries/useConfig", () => ({
  useConfig: (key: string) => mockConfig[key],
}));

const baseTaskInstance = {
  dag_id: "test_dag",
  dag_run_id: "run_1",
  dag_version: null,
  duration: null,
  end_date: null,
  map_index: -1,
  note: null,
  operator_name: "PythonOperator",
  rendered_map_index: null,
  start_date: null,
  state: "success",
  task_display_name: "test_task",
  task_id: "test_task",
  try_number: 1,
} satisfies Partial<TaskInstanceResponse> as unknown as TaskInstanceResponse;

describe("Header", () => {
  it("keeps historical notes visible without exposing mutations", () => {
    render(
      <HistoryHeader
        taskInstance={{
          ...baseTaskInstance,
          note: "Investigating this pass",
          region_id: "11111111-1111-1111-1111-111111111111",
          region_index: 2,
        }}
      />,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("Investigating this pass")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Clear task" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Mark task" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Edit note" })).not.toBeInTheDocument();
  });
  beforeEach(() => {
    mockConfig.multi_team = false;
  });

  it("shows the team stat when multi-team is enabled and a team is resolved", () => {
    mockConfig.multi_team = true;
    render(<Header taskInstance={{ ...baseTaskInstance, team_name: "team-a" }} />, { wrapper: Wrapper });

    expect(screen.getByText(i18n.t("common:dagDetails.team"))).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "team-a" })).toHaveAttribute("href", "/dags?teams=team-a");
  });

  it.each([
    { hasSelection: false, shown: true },
    { hasSelection: true, shown: false },
  ])(
    "shows the actions only without a grid selection (selection: $hasSelection)",
    ({ hasSelection, shown }) => {
      gridSelection.hasSelection = hasSelection;
      render(<Header taskInstance={baseTaskInstance} />, { wrapper: Wrapper });

      expect(screen.queryByRole("button", { name: "Clear task" }) !== null).toBe(shown);
      expect(screen.queryByRole("button", { name: "Mark task" }) !== null).toBe(shown);
      gridSelection.hasSelection = false;
    },
  );

  it("hides the team stat when multi-team is disabled", () => {
    render(<Header taskInstance={{ ...baseTaskInstance, team_name: "team-a" }} />, { wrapper: Wrapper });

    expect(screen.queryByText(i18n.t("common:dagDetails.team"))).not.toBeInTheDocument();
  });
});

const renderHeader = (overrides: Partial<TaskInstanceResponse>) =>
  render(<Header taskInstance={{ ...baseTaskInstance, ...overrides }} />, { wrapper: Wrapper });

describe("Header iteration progress", () => {
  const progress = { failed: 1, skipped: 2, succeeded: 1237, total: 30_000 };

  it("shows how many indexed tasks a running iterated task finished", () => {
    render(<Header iterationProgress={progress} taskInstance={{ ...baseTaskInstance, state: "running" }} />, {
      wrapper: Wrapper,
    });

    expect(screen.getByText(i18n.t("common:taskInstance.iterationProgress"))).toBeInTheDocument();
    expect(screen.getByText("1,240/30,000")).toBeInTheDocument();
  });

  it.each([
    { iterationProgress: null, state: "running" as const },
    { iterationProgress: progress, state: "success" as const },
  ])(
    "omits the stat without a progress or once the task stopped running ($state)",
    ({ iterationProgress, state }) => {
      render(<Header iterationProgress={iterationProgress} taskInstance={{ ...baseTaskInstance, state }} />, {
        wrapper: Wrapper,
      });

      expect(screen.queryByText(i18n.t("common:taskInstance.iterationProgress"))).not.toBeInTheDocument();
    },
  );
});

describe("Header loop decision", () => {
  beforeEach(() => {
    mockLoopSummary.data = {
      iterations: [
        { decision_reason: "error 0.25, needs < 1e-06", index: 0 },
        { index: 1 },
        { decision_reason: "error 6e-06, needs < 1e-06", index: 2 },
      ],
      iterations_ran: 3,
    };
  });

  it("shows the reason its own iteration's gate gave", () => {
    renderHeader({ loop_iteration: { iteration: 2, loop_id: "refine" } });

    expect(screen.getByText(i18n.t("common:taskInstance.loopDecision"))).toBeInTheDocument();
    expect(screen.getByText("error 6e-06, needs < 1e-06")).toBeInTheDocument();
    expect(screen.queryByText("error 0.25, needs < 1e-06")).not.toBeInTheDocument();
  });

  it("omits the stat for an iteration without a reason", () => {
    renderHeader({ loop_iteration: { iteration: 1, loop_id: "refine" } });

    expect(screen.queryByText(i18n.t("common:taskInstance.loopDecision"))).not.toBeInTheDocument();
  });
});

describe("Header state reason banner", () => {
  // Without the bundle i18n.t() echoes the key, so the titles below would assert nothing.
  beforeEach(() => {
    i18n.addResourceBundle("en", "common", commonLocale, true, true);
  });

  it("does not render when there is no reason", () => {
    renderHeader({ state: "failed", state_reason: null });

    expect(screen.queryByTestId("state-reason-stat")).not.toBeInTheDocument();
  });

  // Cleared only once the task next reaches RUNNING, so these states still carry a stale reason.
  it.each(["queued", "running", "success", null] as const)(
    "does not render for a %s task that still carries a reason",
    (state) => {
      renderHeader({ state, state_reason: "auth error, do not retry" });

      expect(screen.queryByTestId("state-reason-stat")).not.toBeInTheDocument();
    },
  );

  it.each([
    { failedTry: 3, maxTries: 2, state: "failed", titleKey: "failed", totalTries: 3, tryNumber: 3 },
    // Differing numbers are what make a swapped or off-by-one interpolation visible. An
    // up_for_retry row is already the next attempt, so the try that failed is the one before it.
    {
      failedTry: 2,
      maxTries: 3,
      state: "up_for_retry",
      titleKey: "upForRetry",
      totalTries: 4,
      tryNumber: 3,
    },
  ] as const)(
    "labels the stat for a $state task",
    ({ failedTry, maxTries, state, titleKey, totalTries, tryNumber }) => {
      renderHeader({ max_tries: maxTries, state, state_reason: "auth error", try_number: tryNumber });

      // The summary is the stat's label and the reason its value, so they are separate elements.
      expect(
        screen.getByText(
          i18n.t(`common:taskInstance.stateReasonSummary.${titleKey}`, {
            totalTries,
            tryNumber: failedTry,
          }),
        ),
      ).toBeInTheDocument();
      expect(screen.getByTestId("state-reason-stat")).toHaveTextContent("auth error");
    },
  );
});
