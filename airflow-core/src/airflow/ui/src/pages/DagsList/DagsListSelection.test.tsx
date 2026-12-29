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
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";

import { DAGS_LIST_DISPLAY_KEY } from "src/constants/localStorage";
import { failedDag, pausedDag, successDag } from "src/mocks/handlers/dags";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { createAppRouter } from "src/utils/createAppRouter";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

const update = vi.fn();

beforeAll(() => preloadAppRoutes(["/dags"]));
beforeEach(() => {
  server.use(
    http.patch("/api/v2/dags/bulk", async ({ request }) => {
      update(await request.json());

      return HttpResponse.json({ update: { errors: [], success: [] } });
    }),
  );
  localStorage.setItem(DAGS_LIST_DISPLAY_KEY, JSON.stringify("table"));
});
afterEach(() => {
  update.mockClear();
  localStorage.clear();
});

const getPageCheckbox = () =>
  within(screen.getByTestId("table-list")).getAllByRole("checkbox")[0] as HTMLElement;

const selectFirstPage = async (first: typeof successDag) => {
  const router = createAppRouter(["/dags"]);

  server.use(
    http.get("/ui/dags", ({ request }) => {
      const { searchParams } = new URL(request.url);

      return HttpResponse.json({
        dags: [searchParams.get("offset") === "1" ? failedDag : first],
        total_entries: 2,
      });
    }),
  );
  render(<AppWrapper router={router} />);
  await screen.findByText(first.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await screen.findByText("1 selected");

  return router;
};

it.each([
  { action: "bulk-pause-drain-dags", first: successDag, state: "paused" },
  { action: "bulk-unpause-dags", first: pausedDag, state: "active" },
])("sets Dags selected on both pages to $state", async ({ action, first, state }) => {
  const router = await selectFirstPage(first);

  await act(() => router.navigate("/dags?offset=1&limit=1"));
  await screen.findByText(failedDag.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await screen.findByText("2 selected");
  fireEvent.click(screen.getByTestId(action));
  fireEvent.click(await screen.findByTestId("confirmation-confirm-button"));
  const entities = [first, failedDag].map((dag) => ({ dag_id: dag.dag_id, scheduling_state: state }));

  await waitFor(() =>
    expect(update).toHaveBeenCalledWith({ actions: [expect.objectContaining({ entities })] }),
  );
});

it.each(["name_pattern=success", "tags=example", "has_import_errors=false"])(
  "clears the selection when the filters change to %s",
  async (filter) => {
    const router = await selectFirstPage(successDag);

    await act(() => router.navigate(`/dags?${filter}`));
    await waitFor(() => expect(screen.queryByText("1 selected")).not.toBeInTheDocument());
    expect(getPageCheckbox()).not.toBeChecked();
    await act(() => router.navigate(-1));
    expect(getPageCheckbox()).not.toBeChecked();
  },
);

it("does not keep rows selected while the new filter is loading", async () => {
  const router = await selectFirstPage(successDag);
  const gate = new EventTarget();
  const opened = new Promise((resolve) => {
    gate.addEventListener("open", resolve);
  });

  fireEvent.click(getPageCheckbox());
  server.use(
    http.get("/ui/dags", async () => {
      await opened;

      return HttpResponse.json({ dags: [failedDag], total_entries: 1 });
    }),
  );
  await act(() => router.navigate("/dags?name_pattern=failed"));
  fireEvent.click(getPageCheckbox());
  gate.dispatchEvent(new Event("open"));
  await screen.findByText(failedDag.dag_display_name);
  await waitFor(() => expect(screen.queryByText("1 selected")).not.toBeInTheDocument());
});

it("keeps the selection when the sort order changes", async () => {
  const router = await selectFirstPage(successDag);

  server.use(
    http.get("/ui/dags", () => HttpResponse.json({ dags: [successDag, failedDag], total_entries: 2 })),
  );
  await act(() => router.navigate("/dags?sort=-dag_display_name"));
  await screen.findByText(failedDag.dag_display_name);
  expect(screen.getByText("1 selected")).toBeInTheDocument();
});

it("closes the confirmation when going back changes the filters", async () => {
  const router = await selectFirstPage(successDag);

  await act(() => router.navigate("/dags?name_pattern=success"));
  await waitFor(() => expect(getPageCheckbox()).not.toBeChecked());
  fireEvent.click(getPageCheckbox());
  fireEvent.click(await screen.findByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("confirmation-confirm-button");
  await act(() => router.navigate(-1));
  await waitFor(() => expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument());
  expect(update).not.toHaveBeenCalled();
});
