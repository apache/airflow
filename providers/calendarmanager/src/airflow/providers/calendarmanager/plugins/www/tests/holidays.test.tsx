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
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "../src/App";
import { THANKSGIVING, fakeServer, viewer } from "./helpers";
import { render } from "./render";

beforeEach(() => vi.useFakeTimers({ shouldAdvanceTime: true }));
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
const flush = () =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(400);
  });

async function openHolidays(count = 0) {
  render(<App />);
  fireEvent.click(await screen.findByRole("tab", { name: `Holidays (${count})` }));
  await flush();
}

describe("Holidays tab", () => {
  it("is blank until someone adds holidays, and says what that means", async () => {
    fakeServer();
    await openHolidays(0);
    expect(
      within(screen.getByRole("table", { name: "Holidays" })).getByText("No holidays."),
    ).toBeInTheDocument();
    expect(screen.getByText(/every Monday-Friday is a business day/)).toBeInTheDocument();
  });

  it("lists each holiday with whether it is fixed or calculated, how, and its next date", async () => {
    fakeServer({ holidays: [THANKSGIVING] });
    await openHolidays(1);
    const row = within(screen.getByRole("table", { name: "Holidays" }))
      .getByText("Thanksgiving")
      .closest("tr")!;
    expect(within(row).getByText("Calculated")).toBeInTheDocument();
    expect(within(row).getByText("Calculated: the 4th Thursday of November")).toBeInTheDocument();
    expect(within(row).getByText("2026-11-26")).toBeInTheDocument();
  });

  it("adds a holiday from the common definitions, which is not saved until Save", async () => {
    const server = fakeServer();
    await openHolidays(0);
    const select = screen.getByLabelText("Add a common holiday");
    expect(
      within(select).getByRole("option", { name: "Good Friday: 2 days before Easter Sunday" }),
    ).toBeInTheDocument();
    fireEvent.change(select, { target: { value: "1" } }); // Good Friday
    const row = within(screen.getByRole("table", { name: "Holidays" }))
      .getByText("Good Friday")
      .closest("tr")!;
    expect(within(row).getByText(/2 days before Easter Sunday/)).toBeInTheDocument(); // described before it is saved
    expect(server.calls.some((c) => c.method === "PUT")).toBe(false);
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Save holidays" })));
    await waitFor(() =>
      expect(server.calls.find((c) => c.method === "PUT" && c.path === "holidays")?.body).toEqual({
        holidays: [{ name: "Good Friday", rule: { type: "easter", offset: -2, calendar: "western" } }],
      }),
    );
    expect(await screen.findByText("Saved 1 holiday.")).toBeInTheDocument();
  });

  it("does not add the same common holiday twice", async () => {
    fakeServer();
    await openHolidays(0);
    const select = screen.getByLabelText("Add a common holiday");
    fireEvent.change(select, { target: { value: "0" } });
    expect(within(select).getByRole("option", { name: /Christmas Day/ })).toBeDisabled();
  });

  it("builds a calculated holiday in the form, shows how its day is found, and adds it", async () => {
    const server = fakeServer();
    await openHolidays(0);
    fireEvent.click(screen.getByRole("button", { name: "+ Add a holiday" }));
    const form = screen.getByRole("group", { name: "New holiday" });
    fireEvent.change(within(form).getByPlaceholderText("e.g. Founders' Day"), {
      target: { value: "Harvest Day" },
    });
    fireEvent.change(within(form).getByLabelText("How its day is found"), {
      target: { value: "nth_weekday" },
    });
    fireEvent.change(within(form).getByLabelText("Which"), { target: { value: "-1" } });
    fireEvent.change(within(form).getByLabelText("Weekday"), { target: { value: "4" } });
    fireEvent.change(within(form).getByLabelText("of"), { target: { value: "9" } });
    await flush();
    expect(within(form).getByText("How: nth_weekday")).toBeInTheDocument();
    expect(within(form).getByText("Next: Fri 2027-01-01")).toBeInTheDocument();
    const asked = server.calls.filter((c) => c.path === "holidays/describe").pop()!;
    expect(asked.body.holiday).toEqual({
      name: "Harvest Day",
      rule: { type: "nth_weekday", month: 9, weekday: 4, nth: -1 },
    });
    fireEvent.click(within(form).getByRole("button", { name: "Add to the list" }));
    const row = within(screen.getByRole("table", { name: "Holidays" }))
      .getByText("Harvest Day")
      .closest("tr")!;
    await flush();
    expect(within(row).getByText("How: nth_weekday")).toBeInTheDocument(); // described before it is saved
    expect(server.calls.some((c) => c.method === "PUT")).toBe(false);
  });

  it("builds fixed, Easter and one-time holidays with their options", async () => {
    const server = fakeServer();
    await openHolidays(0);
    const add = async (fill: (form: HTMLElement) => void) => {
      fireEvent.click(screen.getByRole("button", { name: "+ Add a holiday" }));
      const form = screen.getByRole("group", { name: "New holiday" });
      fill(form);
      await flush();
      fireEvent.click(within(form).getByRole("button", { name: "Add to the list" }));
    };
    await add((f) => {
      fireEvent.change(within(f).getByPlaceholderText("e.g. Founders' Day"), {
        target: { value: "Founders' Day" },
      });
      fireEvent.change(within(f).getByLabelText("Month"), { target: { value: "3" } });
      fireEvent.change(within(f).getByLabelText("Day"), { target: { value: "17" } });
      fireEvent.change(within(f).getByLabelText("On a weekend"), { target: { value: "nearest_weekday" } });
      fireEvent.change(within(f).getByLabelText("From year (optional)"), { target: { value: "2027" } });
    });
    await add((f) => {
      fireEvent.change(within(f).getByPlaceholderText("e.g. Founders' Day"), {
        target: { value: "Orthodox Easter Monday" },
      });
      fireEvent.change(within(f).getByLabelText("How its day is found"), { target: { value: "easter" } });
      fireEvent.change(within(f).getByLabelText("Days from Easter Sunday (negative = before)"), {
        target: { value: "1" },
      });
      fireEvent.change(within(f).getByLabelText("Easter"), { target: { value: "orthodox" } });
    });
    await add((f) => {
      fireEvent.change(within(f).getByPlaceholderText("e.g. Founders' Day"), {
        target: { value: "Office move" },
      });
      fireEvent.change(within(f).getByLabelText("How its day is found"), { target: { value: "date" } });
      fireEvent.change(within(f).getByLabelText("Date"), { target: { value: "2027-06-04" } });
    });
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Save holidays" })));
    await waitFor(() =>
      expect(server.calls.some((c) => c.method === "PUT" && c.path === "holidays")).toBe(true),
    );
    expect(server.calls.find((c) => c.method === "PUT" && c.path === "holidays")!.body.holidays).toEqual([
      {
        name: "Founders' Day",
        rule: { type: "fixed", month: 3, day: 17, observance: "nearest_weekday", from_year: 2027 },
      },
      { name: "Orthodox Easter Monday", rule: { type: "easter", offset: 1, calendar: "orthodox" } },
      { name: "Office move", rule: { type: "date", date: "2027-06-04" } },
    ]);
  });

  it("will not add a holiday the server says is wrong, and shows why", async () => {
    fakeServer();
    await openHolidays(0);
    fireEvent.click(screen.getByRole("button", { name: "+ Add a holiday" }));
    const form = screen.getByRole("group", { name: "New holiday" });
    fireEvent.change(within(form).getByPlaceholderText("e.g. Founders' Day"), { target: { value: "Bad" } });
    fireEvent.change(within(form).getByLabelText("Day"), { target: { value: "32" } });
    await flush();
    expect(within(form).getByRole("alert")).toHaveTextContent("January has no day 32.");
    expect(within(form).getByRole("button", { name: "Add to the list" })).toBeDisabled();
  });

  it("edits and removes holidays, and undoes unsaved changes", async () => {
    fakeServer({ holidays: [THANKSGIVING] });
    await openHolidays(1);
    fireEvent.click(screen.getByRole("button", { name: "Edit Thanksgiving" }));
    const form = screen.getByRole("group", { name: "Edit holiday" });
    expect(within(form).getByPlaceholderText("e.g. Founders' Day")).toHaveValue("Thanksgiving");
    fireEvent.change(within(form).getByPlaceholderText("e.g. Founders' Day"), {
      target: { value: "Thanksgiving (US)" },
    });
    await flush();
    fireEvent.click(within(form).getByRole("button", { name: "Update" }));
    expect(
      within(screen.getByRole("table", { name: "Holidays" })).getByText("Thanksgiving (US)"),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Remove Thanksgiving (US)" }));
    expect(
      within(screen.getByRole("table", { name: "Holidays" })).getByText("No holidays."),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Undo changes" }));
    expect(
      within(screen.getByRole("table", { name: "Holidays" })).getByText("Thanksgiving"),
    ).toBeInTheDocument();
  });

  it("clearing all and saving goes back to no holidays", async () => {
    const server = fakeServer({ holidays: [THANKSGIVING] });
    await openHolidays(1);
    fireEvent.click(screen.getByRole("button", { name: "Clear all" }));
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Save holidays" })));
    await waitFor(() => expect(server.calls.find((c) => c.method === "PUT")?.body).toEqual({ holidays: [] }));
    expect(
      await screen.findByText("No holidays: every Monday-Friday is a business day."),
    ).toBeInTheDocument();
  });

  it("is read-only for someone who may not edit", async () => {
    fakeServer({ info: viewer, holidays: [THANKSGIVING] });
    await openHolidays(1);
    expect(screen.getByRole("button", { name: "+ Add a holiday" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Remove Thanksgiving" })).toBeDisabled();
    expect(screen.getByLabelText("Add a common holiday")).toBeDisabled();
    expect(screen.getByRole("button", { name: "Save holidays" })).toBeDisabled();
  });
});

describe("lunar calendar and solar term holidays", () => {
  it("builds a lunar-calendar holiday with a calendar, month, day and offset", async () => {
    const server = fakeServer();
    await openHolidays(0);
    fireEvent.click(screen.getByRole("button", { name: "+ Add a holiday" }));
    const form = screen.getByRole("group", { name: "New holiday" });
    fireEvent.change(within(form).getByPlaceholderText("e.g. Founders' Day"), {
      target: { value: "Seollal (eve)" },
    });
    fireEvent.change(within(form).getByLabelText("How its day is found"), { target: { value: "lunar" } });
    fireEvent.change(within(form).getByLabelText("Calendar"), { target: { value: "korean" } });
    expect(
      within(within(form).getByLabelText("Lunar month")).getByRole("option", { name: "12th month" }),
    ).toBeInTheDocument();
    fireEvent.change(within(form).getByLabelText("Lunar day"), { target: { value: "1" } });
    fireEvent.change(within(form).getByLabelText("Days before (negative) or after"), {
      target: { value: "-1" },
    });
    await flush();
    const asked = server.calls.filter((c) => c.path === "holidays/describe").pop()!;
    expect(asked.body.holiday).toEqual({
      name: "Seollal (eve)",
      rule: { type: "lunar", calendar: "korean", month: 1, day: 1, offset: -1 },
    });
    fireEvent.click(within(form).getByRole("button", { name: "Add to the list" }));
    expect(
      within(screen.getByRole("table", { name: "Holidays" })).getByText("Seollal (eve)"),
    ).toBeInTheDocument();
  });

  it("builds a solar-term holiday counted in a chosen time zone", async () => {
    const server = fakeServer();
    await openHolidays(0);
    fireEvent.click(screen.getByRole("button", { name: "+ Add a holiday" }));
    const form = screen.getByRole("group", { name: "New holiday" });
    fireEvent.change(within(form).getByPlaceholderText("e.g. Founders' Day"), {
      target: { value: "Autumnal Equinox Day" },
    });
    fireEvent.change(within(form).getByLabelText("How its day is found"), {
      target: { value: "solar_term" },
    });
    const terms = within(within(form).getByLabelText("Solar term")).getAllByRole("option");
    expect(terms).toHaveLength(24);
    fireEvent.change(within(form).getByLabelText("Solar term"), { target: { value: "autumn_equinox" } });
    fireEvent.change(within(form).getByLabelText("Day counted in"), { target: { value: "japanese" } });
    await flush();
    const asked = server.calls.filter((c) => c.path === "holidays/describe").pop()!;
    expect(asked.body.holiday.rule).toEqual({
      type: "solar_term",
      term: "autumn_equinox",
      calendar: "japanese",
    });
  });
});
