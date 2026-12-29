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

const createGate = () => {
  const gate = new EventTarget();

  return {
    open: () => gate.dispatchEvent(new Event("open")),
    opened: new Promise((resolve) => {
      gate.addEventListener("open", resolve);
    }),
  };
};

const secondPage = "offset=1&limit=1";

const renderDags = async (
  first: typeof successDag,
  {
    firstPage = [first],
    lookup = () => Promise.resolve(),
    offPage = firstPage,
    second = { ...failedDag, has_import_errors: first.has_import_errors },
    url = "/dags",
  }: {
    firstPage?: Array<typeof successDag>;
    lookup?: () => Promise<unknown>;
    offPage?: Array<typeof successDag>;
    second?: typeof successDag;
    url?: string;
  } = {},
) => {
  const router = createAppRouter([url]);
  const update = vi.fn();

  server.use(
    http.get("/ui/dags", async ({ request }) => {
      const params = new URL(request.url).searchParams;
      const dagIds = params.getAll("dag_ids");
      const page = params.get("offset") === "1" ? [second] : firstPage;

      if (dagIds.length > 0) {
        await lookup();
      }
      const candidates = dagIds.length > 0 ? offPage.filter((dag) => dagIds.includes(dag.dag_id)) : page;
      const dags = candidates.filter((dag) => !dag.is_stale || params.get("exclude_stale") === "false");

      return HttpResponse.json({ dags, total_entries: 2 });
    }),
    http.patch("/api/v2/dags/bulk", async ({ request }) => {
      update(await request.json());

      return HttpResponse.json({ update: { errors: [], success: [first.dag_id, second.dag_id] } });
    }),
  );
  localStorage.setItem(DAGS_LIST_DISPLAY_KEY, JSON.stringify("table"));
  render(<AppWrapper router={router} />);
  await screen.findByText(first.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await screen.findByText(`${firstPage.length} selected`);

  return { router, update };
};

const selectAcrossPages = async (...args: Parameters<typeof renderDags>) => {
  const { router, update } = await renderDags(...args);
  const { pathname, search } = router.state.location;

  await act(() => router.navigate(`${pathname}${search ? `${search}&` : "?"}${secondPage}`));
  await screen.findByText(failedDag.dag_display_name);
  fireEvent.click(getPageCheckbox());
  await screen.findByText(`${(args[1]?.firstPage?.length ?? 1) + 1} selected`);

  return { router, update };
};

it.each([
  { first: successDag, state: "paused", url: "/dags" },
  { first: { ...brokenDag, is_stale: true }, state: "paused", url: "/dags?has_import_errors=true" },
  { first: successDag, state: "draining", url: "/dags" },
  { first: pausedDag, state: "active", url: "/dags" },
])("includes $first.dag_id when setting both Dags to $state", async ({ first, state, url }) => {
  const { router, update } = await selectAcrossPages(first, {
    offPage: [{ ...first, has_unfinished_runs: state === "draining" }],
    url,
  });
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

it.each(["name_pattern=success", "tags=example", "has_import_errors=false"])(
  "clears the selection when the filters change to %s",
  async (filter) => {
    const { router } = await renderDags(successDag);

    await act(() => router.navigate(`/dags?${filter}`));
    await waitFor(() => expect(screen.queryByText("1 selected")).not.toBeInTheDocument());
    expect(getPageCheckbox()).not.toBeChecked();
    await act(() => router.navigate(-1));
    expect(getPageCheckbox()).not.toBeChecked();
  },
);

it("does not keep rows selected while the new filter is loading", async () => {
  const { router } = await renderDags(successDag);
  const response = createGate();

  server.use(
    http.get("/ui/dags", async () => {
      await response.opened;

      return HttpResponse.json({ dags: [failedDag], total_entries: 1 });
    }),
  );
  await act(() => router.navigate("/dags?name_pattern=failed"));
  fireEvent.click(getPageCheckbox());
  response.open();
  await screen.findByText(failedDag.dag_display_name);
  expect(screen.queryByText("1 selected")).not.toBeInTheDocument();
  fireEvent.click(getPageCheckbox());
  expect(await screen.findByText("1 selected")).toBeInTheDocument();
});

it("keeps the selection when the sort order changes", async () => {
  const { router } = await renderDags(successDag);

  server.use(
    http.get("/ui/dags", () => HttpResponse.json({ dags: [successDag, failedDag], total_entries: 2 })),
  );
  await act(() => router.navigate("/dags?sort=-dag_display_name"));
  await screen.findByText(failedDag.dag_display_name);
  expect(screen.getByText("1 selected")).toBeInTheDocument();
});

it("closes the confirmation when going back changes the filters", async () => {
  const { router, update } = await renderDags(successDag);

  await act(() => router.navigate("/dags?name_pattern=success"));
  await waitFor(() => expect(getPageCheckbox()).not.toBeChecked());
  fireEvent.click(getPageCheckbox());
  fireEvent.click(await screen.findByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("confirmation-confirm-button");
  await act(() => router.navigate(-1));
  await waitFor(() => expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument());
  expect(update).not.toHaveBeenCalled();
});

it("keeps a Dag paused elsewhere paused when draining after going back", async () => {
  const { router, update } = await selectAcrossPages(successDag, {
    offPage: [{ ...successDag, is_paused: true }],
    second: { ...failedDag, has_unfinished_runs: true },
  });

  fireEvent.click(screen.getByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("drain-dag");
  await act(() => router.navigate(-1));
  await within(screen.getByTestId("table-list")).findByText(successDag.dag_display_name);
  fireEvent.click(screen.getByTestId("drain-dag"));
  const entities = [
    { dag_id: successDag.dag_id, scheduling_state: "paused" },
    { dag_id: failedDag.dag_id, scheduling_state: "draining" },
  ];

  await waitFor(() =>
    expect(update).toHaveBeenCalledWith({ actions: [expect.objectContaining({ entities })] }),
  );
});

it("checks every off-page Dag when there are more than one request can hold", async () => {
  const firstPage = Array.from({ length: 21 }, (_, index) => ({
    ...successDag,
    dag_display_name: index === 0 ? successDag.dag_display_name : `dag_${index}`,
    dag_id: `dag_${index}`,
  }));
  const lookup = vi.fn(() => Promise.resolve());

  await selectAcrossPages(successDag, { firstPage, lookup });
  fireEvent.click(screen.getByTestId("bulk-pause-drain-dags"));
  expect(await screen.findByRole("dialog", { name: /22 dags?\?/iu })).toHaveTextContent("dag_20");
  expect(lookup).toHaveBeenCalledTimes(2);
});

it("does not open the confirmation for a selection that changed while loading", async () => {
  const response = createGate();
  const lookup = vi.fn(() => response.opened);

  await selectAcrossPages(successDag, { lookup });
  const checkbox = getPageCheckbox();
  const button = screen.getByTestId("bulk-pause-drain-dags");

  fireEvent.click(button);
  await waitFor(() => expect(lookup).toHaveBeenCalled());
  fireEvent.click(checkbox);
  await screen.findByText("1 selected");
  fireEvent.click(checkbox);
  await screen.findByText("2 selected");
  await act(async () => {
    response.open();
    await new Promise((resolve) => {
      setTimeout(resolve, 50);
    });
  });
  expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument();
});

it("does not submit a partial selection when an off-page Dag cannot be loaded", async () => {
  const { update } = await selectAcrossPages(successDag, { offPage: [] });

  fireEvent.click(screen.getByTestId("bulk-pause-drain-dags"));
  await screen.findByTestId("error-alert");
  expect(screen.queryByTestId("confirmation-confirm-button")).not.toBeInTheDocument();
  expect(update).not.toHaveBeenCalled();
});

it("requires a new confirmation even if the user reselects the same Dag", async () => {
  const { update } = await selectAcrossPages(successDag);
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
