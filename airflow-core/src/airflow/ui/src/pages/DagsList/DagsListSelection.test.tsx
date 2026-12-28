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
import { afterEach, beforeAll, expect, it, vi } from "vitest";

import { DAGS_LIST_DISPLAY_KEY } from "src/constants/localStorage";
import { brokenDag, failedDag, pausedDag, successDag } from "src/mocks/handlers/dags";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { createAppRouter } from "src/utils/createAppRouter";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/dags"]));
afterEach(() => localStorage.clear());

const getPageCheckbox = () =>
  within(screen.getByTestId("table-list")).getAllByRole("checkbox")[0] as HTMLInputElement;

const selectAcrossPages = async (
  first: typeof successDag,
  url: string,
  offPage: Array<typeof successDag>,
) => {
  const router = createAppRouter([first.has_import_errors ? "/dags?has_import_errors=true" : "/dags"]);
  const update = vi.fn();

  server.use(
    http.get("/ui/dags", ({ request }) => {
      const params = new URL(request.url).searchParams;
      const dagIds = params.getAll("dag_ids");
      const secondPage = params.has("dag_display_name_prefix_pattern") || params.get("offset") === "1";
      const page = first.has_import_errors ? [first, failedDag] : [secondPage ? failedDag : first];
      const candidates = dagIds.length > 0 ? offPage.filter((dag) => dagIds.includes(dag.dag_id)) : page;
      const dags = candidates.filter(
        (dag) =>
          (!dag.is_stale || params.get("exclude_stale") === "false") &&
          (!params.has("has_import_errors") ||
            String(dag.has_import_errors) === params.get("has_import_errors")),
      );

      return HttpResponse.json({ dags, total_entries: 2 });
    }),
    http.patch("/api/v2/dags/bulk", async ({ request }) => {
      update(await request.json());

      return HttpResponse.json({ update: { errors: [], success: [first.dag_id, failedDag.dag_id] } });
    }),
  );
  localStorage.setItem(DAGS_LIST_DISPLAY_KEY, JSON.stringify("table"));
  render(<AppWrapper router={router} />);
  await screen.findByText(first.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await act(() => router.navigate(url));
  await screen.findByText(failedDag.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await screen.findByText("2 selected");

  return { router, update };
};

it.each([
  { first: successDag, state: "paused", url: "/dags?name_pattern=failed" },
  { first: { ...brokenDag, is_stale: true }, state: "paused", url: "/dags" },
  { first: successDag, state: "draining", url: "/dags?offset=1&limit=1" },
  { first: pausedDag, state: "active", url: "/dags?offset=1&limit=1" },
])("includes $first.dag_id when setting both Dags to $state", async ({ first, state, url }) => {
  const { router, update } = await selectAcrossPages(first, url, [
    { ...first, has_unfinished_runs: state === "draining" },
  ]);
  const action = state === "active" ? "bulk-unpause-dags" : "bulk-pause-drain-dags";

  fireEvent.click(screen.getByTestId(action));
  const dialog = await screen.findByRole("dialog", { name: /2 dags?\?/iu });

  expect(dialog).toHaveTextContent(first.dag_id);
  expect(dialog).toHaveTextContent(failedDag.dag_id);
  if (state === "paused") {
    await act(() => router.navigate(-1));
    await within(screen.getByTestId("table-list")).findByText(first.dag_display_name);
    expect(dialog).toBeInTheDocument();
  }
  expect(update).not.toHaveBeenCalled();
  fireEvent.click(
    within(dialog).getByTestId(state === "draining" ? "drain-dag" : "confirmation-confirm-button"),
  );
  const entities = [first, failedDag].map((dag) => ({ dag_id: dag.dag_id, scheduling_state: state }));

  await waitFor(() =>
    expect(update).toHaveBeenCalledWith({ actions: [expect.objectContaining({ entities })] }),
  );
});

it("does not submit a partial selection when an off-page Dag cannot be loaded", async () => {
  const { update } = await selectAcrossPages(successDag, "/dags?name_pattern=failed", []);

  fireEvent.click(screen.getByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("error-alert");
  expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument();
  expect(update).not.toHaveBeenCalled();
});

it("requires a new confirmation even if the user reselects the same Dag", async () => {
  const { update } = await selectAcrossPages(successDag, "/dags?name_pattern=failed", [successDag]);
  const checkbox = getPageCheckbox();

  fireEvent.click(screen.getByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("confirmation-confirm-button");
  fireEvent.click(checkbox);
  await screen.findByText("1 selected");
  fireEvent.click(checkbox);
  await screen.findByText("2 selected");
  expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument();
  expect(update).not.toHaveBeenCalled();
});
