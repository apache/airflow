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
import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { App } from "../src/App";
import type { Saved } from "../src/model";
import { fakeServer, viewer, weekdays } from "./helpers";
import { render } from "./render";

afterEach(() => vi.unstubAllGlobals());

const monthEnd: Saved = {
  ...weekdays,
  name: "month_end",
  rule: { type: "business", index: [1], from_end: true, months: [] },
  description_text: "the last business day",
};
const spare: Saved = { ...weekdays, name: "spare", description_text: "every Monday" };

async function openTab() {
  render(<App />);
  fireEvent.click(await screen.findByRole("tab", { name: "All timetables" }));
  return screen.findByRole("table", { name: "Saved timetables" });
}

const row = (table: HTMLElement, name: string) => within(table).getByText(name).closest("tr")!;

describe("All timetables tab", () => {
  it("lists every saved timetable with the Dags that use it, linked relative to Airflow's base path", async () => {
    fakeServer({
      schedules: [weekdays, monthEnd],
      usedBy: { weekdays: { dags: ["daily_load", "report"], hidden: 2 } },
    });
    const table = await openTab();
    const used = row(table, "weekdays");
    expect(within(used).getByRole("link", { name: "daily_load" })).toHaveAttribute("href", "dags/daily_load");
    expect(within(used).getByRole("link", { name: "report" })).toBeInTheDocument();
    expect(within(used).getByText("2 Dags you cannot see")).toBeInTheDocument();
    expect(within(row(table, "month_end")).getByText("no Dag")).toBeInTheDocument();
    expect(within(row(table, "month_end")).getByText("the last business day")).toBeInTheDocument();
  });

  it("deletes one timetable only after a confirmation that names the Dags it leaves without runs", async () => {
    const server = fakeServer({
      schedules: [weekdays, monthEnd],
      usedBy: { weekdays: { dags: ["daily_load"] } },
    });
    const table = await openTab();
    fireEvent.click(within(row(table, "weekdays")).getByRole("button", { name: "Delete weekdays" }));
    const dialog = screen.getByRole("alertdialog", { name: "Confirm delete" });
    expect(dialog).toHaveTextContent("weekdays is used by 1 Dag: daily_load. They will get no new runs.");
    expect(server.calls.some((c) => c.path === "schedules/delete")).toBe(false); // nothing deleted yet
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("alertdialog")).toBeNull();
    expect(server.calls.some((c) => c.path === "schedules/delete")).toBe(false);

    fireEvent.click(within(row(table, "weekdays")).getByRole("button", { name: "Delete weekdays" }));
    await act(async () =>
      fireEvent.click(
        within(screen.getByRole("alertdialog")).getByRole("button", { name: "Delete 1 timetable" }),
      ),
    );
    expect(server.calls.find((c) => c.path === "schedules/delete")?.body).toEqual({ names: ["weekdays"] });
    expect(await screen.findByText("Deleted weekdays.")).toBeInTheDocument();
    const after = screen.getByRole("table", { name: "Saved timetables" });
    expect(within(after).queryByText("weekdays")).toBeNull();
    expect(screen.getByRole("tab", { name: "Schedules (1)" })).toBeInTheDocument(); // the Schedules tab knows too
  });

  it("deletes several selected timetables in one request", async () => {
    const server = fakeServer({ schedules: [weekdays, monthEnd, spare] });
    const table = await openTab();
    const deleteSelected = screen.getByRole("button", { name: "Delete selected (0)" });
    expect(deleteSelected).toBeDisabled();
    fireEvent.click(within(table).getByRole("checkbox", { name: "Select spare" }));
    fireEvent.click(within(table).getByRole("checkbox", { name: "Select month_end" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete selected (2)" }));
    const dialog = screen.getByRole("alertdialog");
    expect(dialog).toHaveTextContent("Delete 2 timetables: month_end, spare?");
    expect(dialog).toHaveTextContent("No Dag uses them.");
    await act(async () =>
      fireEvent.click(within(dialog).getByRole("button", { name: "Delete 2 timetables" })),
    );
    expect(server.calls.filter((c) => c.path === "schedules/delete").map((c) => c.body)).toEqual([
      { names: ["month_end", "spare"] },
    ]);
    await waitFor(() => expect(screen.getByRole("tab", { name: "Schedules (1)" })).toBeInTheDocument());
  });

  it("selects all, and says why when a delete fails, deleting nothing", async () => {
    fakeServer({
      schedules: [weekdays, spare],
      fail: {
        "POST schedules/delete": { status: 403, detail: "You need permission to edit Airflow Variables." },
      },
    });
    const table = await openTab();
    fireEvent.click(within(table).getByRole("checkbox", { name: "Select all timetables" }));
    fireEvent.click(screen.getByRole("button", { name: "Delete selected (2)" }));
    await act(async () =>
      fireEvent.click(
        within(screen.getByRole("alertdialog")).getByRole("button", { name: "Delete 2 timetables" }),
      ),
    );
    expect(await screen.findByRole("alert")).toHaveTextContent("permission to edit Airflow Variables");
    expect(
      within(screen.getByRole("table", { name: "Saved timetables" })).getByText("weekdays"),
    ).toBeInTheDocument();
  });

  it("is read-only for a viewer, who can still open a timetable", async () => {
    fakeServer({ info: viewer, schedules: [weekdays] });
    const table = await openTab();
    expect(within(table).getByRole("button", { name: "Delete weekdays" })).toBeDisabled();
    expect(within(table).getByRole("checkbox", { name: "Select weekdays" })).toBeDisabled();
    fireEvent.click(within(table).getByRole("button", { name: "Edit weekdays" }));
    expect(screen.getByRole("tab", { name: "Schedules (1)" })).toHaveAttribute("aria-selected", "true");
    expect(screen.getByPlaceholderText("e.g. month_end_close")).toHaveValue("weekdays");
  });

  it("lists Dags naming a timetable that is not saved, and Dags using the timetables in code", async () => {
    fakeServer({
      schedules: [weekdays],
      missing: [{ name: "gone", dags: [{ dag_id: "orphan_dag", is_paused: true }], hidden_dags: 0 }],
      code: [
        {
          dag_id: "legacy",
          is_paused: false,
          timetable: "WeekDayTimetable",
          summary: "Weekdays [Mon] at [8:00]",
        },
      ],
    });
    await openTab();
    const missing = screen.getByRole("table", { name: "Missing timetables" });
    expect(within(missing).getByText("gone")).toBeInTheDocument();
    expect(within(missing).getByRole("link", { name: /orphan_dag/ })).toHaveTextContent("(paused)");
    const code = screen.getByRole("table", { name: "Timetables in code" });
    expect(within(code).getByText("WeekDayTimetable")).toBeInTheDocument();
    expect(within(code).queryByRole("button")).toBeNull(); // changed in the Dag file, not here
  });

  it("says when Airflow is too old to list the timetables in code", async () => {
    fakeServer({ schedules: [], codeListed: false });
    await openTab();
    expect(screen.getByText(/Listed on Airflow 3.2 and later/)).toBeInTheDocument();
    expect(screen.getByText("No saved timetables.")).toBeInTheDocument();
  });
});
