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
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { getLatestRunInfoOptions } from "openapi/queries";
import type * as OpenapiQueries from "openapi/queries";

import { server } from "src/mocks/server";
import { useRefreshOnNewDagRuns } from "src/queries/useRefreshOnNewDagRuns";

import { Dag } from "./Dag";

vi.mock("openapi/queries", async (importOriginal) => {
  const actual = await importOriginal<typeof OpenapiQueries>();

  return {
    ...actual,
    useGetDagDetails: vi.fn(() => ({ data: undefined, error: null })),
  };
});
vi.mock("src/hooks/usePluginTabs", () => ({ usePluginTabs: vi.fn(() => []) }));
vi.mock("src/queries/useRefreshOnNewDagRuns", () => ({ useRefreshOnNewDagRuns: vi.fn() }));
vi.mock("src/layouts/Details/DetailsPanel", () => ({
  DetailsPanel: ({ children }: PropsWithChildren) => children,
}));
vi.mock("./Header", () => ({
  Header: ({ error }: { readonly error?: unknown }) =>
    error === null || error === undefined ? undefined : <div data-testid="header-error" />,
}));
vi.mock("src/utils", async () => {
  const actual = await vi.importActual("src/utils");

  return { ...actual, useAutoRefresh: vi.fn(() => false), useDocumentTitle: vi.fn() };
});

const renderDag = (client: QueryClient) =>
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={["/dags/my_dag"]}>
        <Routes>
          <Route element={<Dag />} path="/dags/:dagId" />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );

describe("Dag", () => {
  // The latest-run lookup is about a run, not the Dag, so its failure belongs on the card and the
  // Dag chip stays quiet.
  it("reports a failed latest-run lookup on the card", async () => {
    server.use(http.get("/ui/dags/my_dag/latest_run", () => new HttpResponse(null, { status: 500 })));

    renderDag(new QueryClient({ defaultOptions: { queries: { retry: false } } }));

    expect(await screen.findByTestId("header-error")).toBeInTheDocument();
  });

  it.each([
    { latestRun: null, pending: false },
    { latestRun: { run_id: "run_1", state: "running" }, pending: true },
  ])("sets pending to $pending for latest run $latestRun", async ({ latestRun, pending }) => {
    server.use(http.get("/ui/dags/my_dag/latest_run", () => HttpResponse.json(latestRun)));

    // Resolve the real generated query before mounting so we never assert on the loading state.
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } });

    await client.query(getLatestRunInfoOptions({ path: { dag_id: "my_dag" } }));
    renderDag(client);

    expect(useRefreshOnNewDagRuns).toHaveBeenLastCalledWith("my_dag", pending, false);
  });
});
