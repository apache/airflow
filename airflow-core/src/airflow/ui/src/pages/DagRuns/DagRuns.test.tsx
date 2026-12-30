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
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";

import { DagRunService } from "openapi/requests";

import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/dag_runs"]));

// Stand in for the Monaco-backed JSON viewer so the test can assert the collapse
// state without loading the editor.
vi.mock("src/components/RenderedJsonField", () => ({
  default: ({ collapsed }: { readonly collapsed?: boolean }) => (
    <div data-collapsed={collapsed} data-testid="rendered-json-field" />
  ),
}));

// The dag_runs mock handler (see src/mocks/handlers/dag_runs.ts) returns:
//   - run_before_filter (logical_date: 2024-12-31) — excluded when filtering Jan 2025
//   - run_in_range      (logical_date: 2025-01-15) — included when filtering Jan 2025
describe("DagRuns logical date filter", () => {
  it("shows all runs when no logical date filter is applied", async () => {
    render(<AppWrapper initialEntries={["/dag_runs"]} />);

    await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());
    expect(screen.getByText("run_before_filter")).toBeInTheDocument();
  });

  it("filters runs by logical_date_gte and logical_date_lte URL params", async () => {
    render(
      <AppWrapper
        initialEntries={[
          "/dag_runs?logical_date_gte=2025-01-01T00%3A00%3A00Z&logical_date_lte=2025-01-31T23%3A59%3A59Z",
        ]}
      />,
    );

    await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());
    expect(screen.queryByText("run_before_filter")).not.toBeInTheDocument();
  });
});

// dag_runs mock handler (see src/mocks/handlers/dag_runs.ts) tags "tagged_dag" with
// "example_tag" and "multi_tagged_dag" with "example_tag" and "other_tag"; "test_dag" has no tags.
describe("DagRuns tags filter", () => {
  it("filters runs by the tags query param", async () => {
    render(<AppWrapper initialEntries={["/dag_runs?tags=example_tag"]} />);

    await waitFor(() => expect(screen.getByText("run_tagged_dag")).toBeInTheDocument());
    expect(screen.getByText("run_multi_tagged_dag")).toBeInTheDocument();
    expect(screen.queryByText("run_in_range")).not.toBeInTheDocument();
    expect(screen.queryByText("run_before_filter")).not.toBeInTheDocument();
  });

  it("matches runs of Dags with any of the tags by default", async () => {
    render(<AppWrapper initialEntries={["/dag_runs?tags=example_tag&tags=other_tag"]} />);

    await waitFor(() => expect(screen.getByText("run_tagged_dag")).toBeInTheDocument());
    expect(screen.getByText("run_multi_tagged_dag")).toBeInTheDocument();
  });

  it("matches only runs of Dags with all of the tags when tags_match_mode is all", async () => {
    render(<AppWrapper initialEntries={["/dag_runs?tags=example_tag&tags=other_tag&tags_match_mode=all"]} />);

    await waitFor(() => expect(screen.getByText("run_multi_tagged_dag")).toBeInTheDocument());
    expect(screen.queryByText("run_tagged_dag")).not.toBeInTheDocument();
  });
});

describe("DagRuns logical date column", () => {
  afterEach(() => {
    globalThis.localStorage.clear();
  });

  it("hides the logical date column by default", async () => {
    render(<AppWrapper initialEntries={["/dag_runs"]} />);

    await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());
    expect(screen.queryByTestId("table-cell-logical_date")).not.toBeInTheDocument();
  });

  it("renders the logical date once the column is enabled", async () => {
    globalThis.localStorage.setItem(
      "dataTable:common:dagRun:columnVisibility",
      JSON.stringify({ logical_date: true }),
    );

    render(<AppWrapper initialEntries={["/dag_runs"]} />);

    await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());

    const cells = screen.getAllByTestId("table-cell-logical_date");

    expect(cells.length).toBeGreaterThan(0);
    expect(within(cells[0] as HTMLElement).getByTestId("time-display")).toBeInTheDocument();
  });
});

describe("DagRuns conf expand/collapse", () => {
  // Relies on the conf column being visible by default, which is what renders the JSON viewer.
  // useTableURLState persists sorting to localStorage, so clear it between cases.
  afterEach(() => {
    globalThis.localStorage.clear();
  });

  it("toggles conf JSON collapse state via the expand/collapse all buttons", async () => {
    render(<AppWrapper initialEntries={["/dag_runs"]} />);

    await waitFor(() => expect(screen.getByTestId("rendered-json-field")).toBeInTheDocument());

    expect(screen.getByTestId("rendered-json-field")).toHaveAttribute("data-collapsed", "true");

    fireEvent.click(screen.getByTestId("expand-all-button"));
    await waitFor(() =>
      expect(screen.getByTestId("rendered-json-field")).toHaveAttribute("data-collapsed", "false"),
    );

    fireEvent.click(screen.getByTestId("collapse-all-button"));
    await waitFor(() =>
      expect(screen.getByTestId("rendered-json-field")).toHaveAttribute("data-collapsed", "true"),
    );
  });

  it("hides the expand/collapse buttons when no runs match the filter", async () => {
    render(
      <AppWrapper
        initialEntries={[
          "/dag_runs?logical_date_gte=2030-01-01T00%3A00%3A00Z&logical_date_lte=2030-01-31T23%3A59%3A59Z",
        ]}
      />,
    );

    await waitFor(() => expect(screen.getByTestId("table-no-rows")).toBeInTheDocument());

    expect(screen.queryByTestId("expand-all-button")).toBeNull();
    expect(screen.queryByTestId("collapse-all-button")).toBeNull();
  });
});

describe("DagRuns conf sorting and password-param exclusion", () => {
  afterEach(() => {
    globalThis.localStorage.clear();
    vi.restoreAllMocks();
  });

  it("disables sorting on the conf column while keeping other columns sortable", async () => {
    render(<AppWrapper initialEntries={["/dag_runs"]} />);

    await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());

    const confHeader = screen.getByRole("columnheader", { name: "dagRun.conf" });

    expect(within(confHeader).queryByRole("button")).toBeNull();

    const runAfterHeader = screen.getByRole("columnheader", { name: /dagRun\.runAfter/u });

    expect(within(runAfterHeader).getByRole("button")).toBeInTheDocument();
  });

  it.each([false, true])(
    "ignores and clears a conf sort already saved in localStorage (desc=%s)",
    async (desc) => {
      const storageKey = "dag_runs-table-sort";

      globalThis.localStorage.setItem(storageKey, JSON.stringify([{ desc, id: "conf" }]));
      const getDagRunsSpy = vi.spyOn(DagRunService, "getDagRuns");

      render(<AppWrapper initialEntries={["/dag_runs"]} />);

      await waitFor(() => expect(screen.getByText("run_in_range")).toBeInTheDocument());

      expect(getDagRunsSpy).toHaveBeenCalled();
      expect(
        getDagRunsSpy.mock.calls.every(
          ([params]) => !params.orderBy?.some((item) => item === "conf" || item === "-conf"),
        ),
      ).toBe(true);
      expect(getDagRunsSpy.mock.lastCall?.[0]).toMatchObject({ orderBy: ["-run_after"] });
      await waitFor(() => expect(globalThis.localStorage.getItem(storageKey)).toEqual("[]"));
    },
  );

  it("ignores a conf sort from the URL while keeping other filters active", async () => {
    const getDagRunsSpy = vi.spyOn(DagRunService, "getDagRuns");

    render(<AppWrapper initialEntries={["/dag_runs?sort=-conf&tags=example_tag"]} />);

    await waitFor(() => expect(screen.getByText("run_tagged_dag")).toBeInTheDocument());

    expect(
      getDagRunsSpy.mock.calls.every(
        ([params]) => !params.orderBy?.some((item) => item === "conf" || item === "-conf"),
      ),
    ).toBe(true);
    expect(getDagRunsSpy.mock.lastCall?.[0]).toMatchObject({
      orderBy: ["-run_after"],
      tags: ["example_tag"],
    });
  });

  it("shows an info alert when conf filtering excludes Dags with password-format parameters", async () => {
    vi.spyOn(DagRunService, "getDagRuns").mockResolvedValue({
      conf_filter_excluded_dag_count: 2,
      dag_runs: [],
      next_cursor: null,
      previous_cursor: null,
      total_entries: 0,
      total_entries_limit: 50_000,
    });

    render(<AppWrapper initialEntries={["/dag_runs?conf_contains=secret"]} />);

    await waitFor(() => expect(screen.getByTestId("table-no-rows")).toBeInTheDocument());

    const alert = screen.getByTestId("conf-filter-excluded-alert");

    expect(alert).toBeInTheDocument();
    expect(alert).toHaveTextContent("dagRun.confFilterExcluded");
  });

  it("hides the excluded-Dags alert when conf filtering excludes zero Dags", async () => {
    vi.spyOn(DagRunService, "getDagRuns").mockResolvedValue({
      conf_filter_excluded_dag_count: 0,
      dag_runs: [],
      next_cursor: null,
      previous_cursor: null,
      total_entries: 0,
      total_entries_limit: 50_000,
    });

    render(<AppWrapper initialEntries={["/dag_runs?conf_contains=nomatch"]} />);

    await waitFor(() => expect(screen.getByTestId("table-no-rows")).toBeInTheDocument());

    expect(screen.queryByTestId("conf-filter-excluded-alert")).toBeNull();
  });
});
