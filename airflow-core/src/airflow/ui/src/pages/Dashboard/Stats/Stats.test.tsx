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

import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type * as Utils from "src/utils";
import { BaseWrapper } from "src/utils/Wrapper";

import { Stats } from "./Stats";

const mocks = vi.hoisted(() => ({
  useAutoRefresh: vi.fn<() => number | false>(() => false),
  useDashboardServiceDagStats: vi.fn(),
}));

const defaultDagStats = {
  active_dag_count: 1,
  failed_dag_count: 2,
  queued_dag_count: 3,
  running_dag_count: 4,
};

vi.mock("openapi/queries", () => ({
  useDashboardServiceDagStats: mocks.useDashboardServiceDagStats,
}));

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    i18n: { dir: () => "ltr" },
    t: (key: string) => key,
  }),
}));

vi.mock("src/components/NeedsReviewButton", () => ({ NeedsReviewButtonWithModal: () => null }));
vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<typeof Utils>()),
  formatNumber: String,
  useAutoRefresh: mocks.useAutoRefresh,
}));
vi.mock("./DagImportErrors", () => ({
  DagImportErrors: () => <div data-testid="dag-import-errors" />,
}));
vi.mock("./FailingTriggers", () => ({ FailingTriggers: () => null }));
vi.mock("./PluginImportErrors", () => ({ PluginImportErrors: () => null }));

// Dashboard renders under the /home route. Mount Stats as that route's element so relative links
// would resolve against /home (producing /home/dags -> 404) unless the links are absolute.
const wrapperAtHome = ({ children }: PropsWithChildren) => (
  <BaseWrapper>
    <MemoryRouter initialEntries={["/home"]}>
      <Routes>
        <Route element={children} path="home" />
      </Routes>
    </MemoryRouter>
  </BaseWrapper>
);

describe("Dashboard stats", () => {
  beforeEach(() => {
    mocks.useAutoRefresh.mockReset();
    mocks.useAutoRefresh.mockReturnValue(false);
    mocks.useDashboardServiceDagStats.mockReset();
    mocks.useDashboardServiceDagStats.mockReturnValue({
      data: defaultDagStats,
      error: null,
      isLoading: false,
    });
  });

  it.each([
    { href: "/dags?last_dag_run_state=failed", label: "stats.failedDags" },
    { href: "/dags?dag_run_state=queued", label: "stats.queuedDags" },
    { href: "/dags?dag_run_state=running", label: "stats.runningDags" },
    { href: "/dags?scheduling_state=active", label: "stats.activeDags" },
  ])("links $label to the absolute $href from the /home route", ({ href, label }) => {
    render(<Stats />, { wrapper: wrapperAtHome });

    expect(screen.getByText(label).closest("a")).toHaveAttribute("href", href);
  });

  it.each([
    { data: undefined, error: { status: 403 }, name: "an API error" },
    { data: undefined, error: { response: { status: 403 } }, name: "an Axios error" },
    { data: defaultDagStats, error: { status: 403 }, name: "a 403 error with stale data" },
  ])("hides Dag stats cards on 403 from $name while keeping sibling stats", ({ data, error }) => {
    mocks.useDashboardServiceDagStats.mockReturnValue({
      data,
      error,
      isLoading: false,
    });

    render(<Stats />, { wrapper: wrapperAtHome });

    expect(screen.queryByText("stats.failedDags")).not.toBeInTheDocument();
    expect(screen.queryByText("stats.queuedDags")).not.toBeInTheDocument();
    expect(screen.queryByText("stats.runningDags")).not.toBeInTheDocument();
    expect(screen.queryByText("stats.activeDags")).not.toBeInTheDocument();
    expect(screen.getByTestId("dag-import-errors")).toBeInTheDocument();
  });

  it("stops refetching dag_stats after a 403 error", () => {
    mocks.useAutoRefresh.mockReturnValue(3000);

    render(<Stats />, { wrapper: wrapperAtHome });

    const [, options] = mocks.useDashboardServiceDagStats.mock.lastCall as [
      unknown,
      { refetchInterval: (query: { state: { error: unknown } }) => number | false },
    ];

    expect(options.refetchInterval({ state: { error: { status: 403 } } })).toBe(false);
    expect(options.refetchInterval({ state: { error: { response: { status: 403 } } } })).toBe(false);
    expect(options.refetchInterval({ state: { error: { status: 500 } } })).toBe(3000);
    expect(options.refetchInterval({ state: { error: null } })).toBe(3000);
  });
});
