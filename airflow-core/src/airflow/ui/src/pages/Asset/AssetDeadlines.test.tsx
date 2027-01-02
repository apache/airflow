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
import { ChakraProvider, defaultSystem } from "@chakra-ui/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen } from "@testing-library/react";
import type * as ReactI18Next from "react-i18next";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AssetService } from "openapi/requests";

import { TimezoneProvider } from "src/context/timezone";

import { AssetDeadlines } from "./AssetDeadlines";

type TranslateOptions = {
  readonly count?: number;
  readonly interval?: string;
  readonly key?: string;
};

const TRANSLATE_KEY = "t";

const translateMock = (key: string, options?: TranslateOptions): string => {
  if (key === "assets:deadlines.deadline") {
    return "Deadline";
  }

  if (key === "assets:deadlines.andMoreDags") {
    return `and ${options?.count ?? ""} more`;
  }

  if (key === "assets:deadlines.variableInterval") {
    return `Variable ${options?.key ?? ""}`;
  }

  if (key === "assets:deadlines.intervalLabel") {
    return `Interval: ${options?.interval ?? ""}`;
  }

  if (key === "assets:deadlines.showAll") {
    return `Show all (${options?.count ?? ""})`;
  }

  return key;
};

vi.mock("react-i18next", async (importOriginal) => ({
  ...(await importOriginal<typeof ReactI18Next>()),
  useTranslation: () => ({
    i18n: { language: "en" },
    [TRANSLATE_KEY]: translateMock,
  }),
}));

const renderAssetDeadlines = () => {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
      },
    },
  });

  return render(
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={["/assets/1/deadlines"]}>
          <TimezoneProvider>
            <Routes>
              <Route element={<AssetDeadlines />} path="/assets/:assetId/deadlines" />
            </Routes>
          </TimezoneProvider>
        </MemoryRouter>
      </QueryClientProvider>
    </ChakraProvider>,
  );
};

afterEach(() => vi.restoreAllMocks());

describe("AssetDeadlines", () => {
  it("renders empty state when no deadlines exist", async () => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [],
      deadlines: [],
    });

    renderAssetDeadlines();

    expect(await screen.findByText("assets:deadlines.emptyState")).toBeInTheDocument();
  });

  it("does not render empty state when the query fails", async () => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockRejectedValue(new Error("request failed"));

    renderAssetDeadlines();

    expect(await screen.findByTestId("error-alert")).toHaveTextContent("request failed");
    expect(screen.queryByText("assets:deadlines.emptyState")).not.toBeInTheDocument();
  });

  it("renders producer contract and consumer deadlines with per-window badges, Deadline label, and VariableInterval formatting", async () => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: "0 9 * * *",
          dag_id: "orders_producer",
          id: "alert-1",
          interval: null,
          interval_variable_key: null,
          is_producer: true,
          name: "daily_contract",
        },
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: null,
          dag_id: "orders_consumer",
          id: "alert-2",
          interval: null,
          interval_variable_key: "consumer_sla_seconds",
          is_producer: false,
          name: null,
        },
      ],
      deadlines: [
        {
          created_at: "2026-11-11T00:00:00Z",
          deadline_alert_id: "alert-1",
          deadline_time: "2026-11-12T09:00:00Z",
          id: "dl-3",
          is_late: false,
          missed: true,
          partition_key: "2026-11-12",
          resolved_at: "2026-11-12T09:20:00Z",
        },
        {
          created_at: "2026-11-12T00:00:00Z",
          deadline_alert_id: "alert-2",
          deadline_time: "2026-11-13T09:00:00Z",
          id: "dl-2",
          is_late: true,
          missed: true,
          partition_key: "2026-11-13",
          resolved_at: null,
        },
        {
          created_at: "2026-11-13T00:00:00Z",
          deadline_alert_id: "alert-1",
          deadline_time: "2026-11-14T09:00:00Z",
          id: "dl-1",
          is_late: false,
          missed: false,
          partition_key: "2026-11-14",
          resolved_at: null,
        },
      ],
    });

    renderAssetDeadlines();

    const producerLinks = await screen.findAllByRole("link", { name: "orders_producer" });

    // 1 alert row + 2 window rows referencing alert-1
    expect(producerLinks).toHaveLength(3);
    for (const link of producerLinks) {
      expect(link).toHaveAttribute("href", "/dags/orders_producer");
      expect(link).toHaveAttribute("title", "orders_producer");
    }

    const consumerLinks = screen.getAllByRole("link", { name: "orders_consumer" });

    // 1 alert row + 1 window row referencing alert-2
    expect(consumerLinks).toHaveLength(2);
    for (const link of consumerLinks) {
      expect(link).toHaveAttribute("href", "/dags/orders_consumer");
      expect(link).toHaveAttribute("title", "orders_consumer");
    }

    expect(screen.getAllByText("assets:deadlines.contractBadge")).toHaveLength(3);
    expect(screen.getAllByText("assets:deadlines.consumerBadge")).toHaveLength(2);
    expect(screen.getByText("Interval: Variable consumer_sla_seconds")).toBeInTheDocument();
    expect(screen.getAllByText("Deadline:")).toHaveLength(3);
    expect(screen.queryByText(/nextEvaluation/u)).not.toBeInTheDocument();
    expect(screen.getByText("assets:deadlines.pending")).toBeInTheDocument();
    expect(screen.getByText("assets:deadlines.late")).toBeInTheDocument();
    expect(screen.getByText("assets:deadlines.resolved")).toBeInTheDocument();

    // Windows are ordered newest-first (dl-1: 2026-11-14, dl-2: 2026-11-13, dl-3: 2026-11-12)
    const deadlineTimes = screen
      .getAllByText("Deadline:")
      .map((label) => label.nextElementSibling?.querySelector("time")?.getAttribute("datetime"));

    expect(deadlineTimes).toEqual(["2026-11-14T09:00:00Z", "2026-11-13T09:00:00Z", "2026-11-12T09:00:00Z"]);
  });

  it("sets title and truncation styles on long dag_id links while keeping badges non-shrinking", async () => {
    const longDagId = "very_long_dag_identifier_for_truncation_testing_that_exceeds_width";

    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: null,
          dag_id: longDagId,
          id: "alert-long",
          interval: null,
          interval_variable_key: "sla_window",
          is_producer: true,
          name: null,
        },
      ],
      deadlines: [
        {
          created_at: "2026-11-13T00:00:00Z",
          deadline_alert_id: "alert-long",
          deadline_time: "2026-11-14T09:00:00Z",
          id: "dl-long",
          is_late: false,
          missed: false,
          partition_key: null,
          resolved_at: null,
        },
      ],
    });

    renderAssetDeadlines();

    const links = await screen.findAllByRole("link", { name: longDagId });

    expect(links).toHaveLength(2);
    for (const link of links) {
      expect(link).toHaveAttribute("title", longDagId);
      expect(link).toHaveStyle({ textOverflow: "ellipsis", whiteSpace: "nowrap" });
    }
    expect(screen.getByText("Interval: Variable sla_window")).toBeInTheDocument();
  });

  it("caps long rule names at maxW 50% with truncation styles so short dag_ids stay intact", async () => {
    const longRuleName = "a".repeat(95);

    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: "0 9 * * *",
          dag_id: "c_short",
          id: "alert-long-name",
          interval: null,
          interval_variable_key: null,
          is_producer: true,
          name: longRuleName,
        },
      ],
      deadlines: [],
    });

    renderAssetDeadlines();

    const ruleName = await screen.findByText(`(${longRuleName})`);

    expect(ruleName).toHaveAttribute("title", longRuleName);
    expect(ruleName).toHaveStyle({
      maxWidth: "50%",
      overflow: "hidden",
      textOverflow: "ellipsis",
      whiteSpace: "nowrap",
    });
  });

  it("sorts windows newest-first, caps initial rows at 25, and expands on Show all", async () => {
    const deadlines = Array.from({ length: 27 }, (_, index) => {
      const day = String(index + 1).padStart(2, "0");

      return {
        created_at: `2026-11-${day}T00:00:00Z`,
        deadline_alert_id: "alert-1",
        deadline_time: `2026-11-${day}T09:00:00Z`,
        id: `dl-${day}`,
        is_late: false,
        missed: false,
        partition_key: null,
        resolved_at: null,
      };
    });

    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-01T00:00:00Z",
          cron: "0 9 * * *",
          dag_id: "orders_producer",
          id: "alert-1",
          interval: null,
          interval_variable_key: null,
          is_producer: true,
          name: null,
        },
      ],
      deadlines,
    });

    renderAssetDeadlines();

    const initialTimes = (await screen.findAllByText("Deadline:")).map((label) =>
      label.nextElementSibling?.querySelector("time"),
    );

    expect(initialTimes).toHaveLength(25);
    expect(initialTimes[0]).toHaveAttribute("datetime", "2026-11-27T09:00:00Z");
    expect(initialTimes[24]).toHaveAttribute("datetime", "2026-11-03T09:00:00Z");

    const showAllButton = screen.getByRole("button", { name: "Show all (27)" });

    fireEvent.click(showAllButton);

    const expandedTimes = screen
      .getAllByText("Deadline:")
      .map((label) => label.nextElementSibling?.querySelector("time"));

    expect(expandedTimes).toHaveLength(27);
    expect(expandedTimes[26]).toHaveAttribute("datetime", "2026-11-01T09:00:00Z");
    expect(screen.getByRole("button", { name: "assets:deadlines.showLess" })).toBeInTheDocument();
  });

  it("formats numeric interval seconds via formatSeconds", async () => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: null,
          dag_id: "orders_producer",
          id: "alert-seconds",
          interval: 5400,
          interval_variable_key: null,
          is_producer: true,
          name: "hourly_contract",
        },
      ],
      deadlines: [],
    });

    renderAssetDeadlines();

    expect(await screen.findByText("Interval: 1h 30m")).toBeInTheDocument();
  });

  it("renders primary Dag link, remaining count with title, and Consumer badge for pooled deadline windows", async () => {
    const pooledDagIds = [
      "verify_many_consumer_03",
      ...Array.from(
        { length: 11 },
        (_, index) => `verify_many_consumer_${String(index + 4).padStart(2, "0")}`,
      ),
    ];

    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: "0 9 * * *",
          dag_id: "verify_many_consumer_01",
          id: "alert-pooled",
          interval: null,
          interval_variable_key: null,
          is_producer: false,
          name: "pooled_rule",
        },
      ],
      deadlines: [
        {
          created_at: "2026-11-13T00:00:00Z",
          dag_ids: pooledDagIds,
          deadline_alert_id: "alert-pooled",
          deadline_time: "2026-11-14T09:00:00Z",
          id: "dl-pooled",
          is_late: false,
          missed: false,
          partition_key: null,
          resolved_at: null,
        },
      ],
    });

    renderAssetDeadlines();

    const primaryLink = await screen.findByRole("link", { name: "verify_many_consumer_03" });

    expect(primaryLink).toHaveAttribute("href", "/dags/verify_many_consumer_03");
    expect(primaryLink).toHaveAttribute("title", "verify_many_consumer_03");

    const moreCount = screen.getByText("and 11 more");

    expect(moreCount).toHaveAttribute("title", pooledDagIds.slice(1).join(", "));
    expect(screen.getAllByText("assets:deadlines.consumerBadge")).toHaveLength(2);
  });

  it.each([
    { dagIds: ["single_consumer"], label: "single-element dag_ids" },
    { dagIds: undefined, label: "omitted dag_ids" },
  ])("renders single-Dag window without an 'and ... more' suffix for $label", async ({ dagIds }) => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [
        {
          created_at: "2026-11-13T00:00:00Z",
          cron: "0 9 * * *",
          dag_id: "single_consumer",
          id: "alert-single",
          interval: null,
          interval_variable_key: null,
          is_producer: false,
          name: null,
        },
      ],
      deadlines: [
        {
          created_at: "2026-11-13T00:00:00Z",
          ...(dagIds === undefined ? {} : { dag_ids: dagIds }),
          deadline_alert_id: "alert-single",
          deadline_time: "2026-11-14T09:00:00Z",
          id: "dl-single",
          is_late: false,
          missed: false,
          partition_key: null,
          resolved_at: null,
        },
      ],
    });

    renderAssetDeadlines();

    const links = await screen.findAllByRole("link", { name: "single_consumer" });

    expect(links).toHaveLength(2);
    expect(screen.queryByText(/and \d+ more/u)).not.toBeInTheDocument();
  });

  it("renders Dag link and Consumer badge from deadline fields when a retired alert is omitted from alerts", async () => {
    vi.spyOn(AssetService, "getAssetDeadlines").mockResolvedValue({
      alerts: [],
      deadlines: [
        {
          created_at: "2026-11-12T00:00:00Z",
          dag_ids: ["retired_consumer"],
          deadline_alert_id: "retired-alert-1",
          deadline_time: "2026-11-12T09:00:00Z",
          id: "dl-retired",
          is_late: false,
          is_producer: false,
          missed: true,
          partition_key: null,
          resolved_at: "2026-11-12T09:15:00Z",
        },
      ],
    });

    renderAssetDeadlines();

    const retiredLink = await screen.findByRole("link", { name: "retired_consumer" });

    expect(retiredLink).toHaveAttribute("href", "/dags/retired_consumer");
    expect(retiredLink).toHaveAttribute("title", "retired_consumer");
    expect(screen.getByText("assets:deadlines.consumerBadge")).toBeInTheDocument();
    expect(screen.getByText("assets:deadlines.resolved")).toBeInTheDocument();
  });
});
