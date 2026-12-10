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
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ScheduleEditor } from "../src/ScheduleEditor";
import { ZONES, editor, fakeServer, viewer, weekdays } from "./helpers";
import { render } from "./render";

const noop = () => {};
const setup = (props: Partial<React.ComponentProps<typeof ScheduleEditor>> = {}) =>
  render(
    <ScheduleEditor
      initial={null}
      info={editor}
      zones={ZONES}
      defaultTimezone="UTC"
      sharedHolidays={[]}
      schedules={[]}
      onSaved={noop}
      onDeleted={noop}
      {...props}
    />,
  );

beforeEach(() => vi.useFakeTimers({ shouldAdvanceTime: true }));
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

const flush = () =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(400);
  });

describe("ScheduleEditor", () => {
  it("builds a picked-days schedule from calendar clicks and saves exactly that", async () => {
    const server = fakeServer();
    const onSaved = vi.fn();
    setup({ onSaved });
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "close_books");
    const month = new Date();
    const first = `${month.getFullYear()}-${String(month.getMonth() + 1).padStart(2, "0")}`;
    fireEvent.click(screen.getByRole("gridcell", { name: `${first}-10` }));
    fireEvent.click(screen.getByRole("gridcell", { name: `${first}-12` }));
    await flush();
    expect(screen.getByText("2 picked.", { exact: false })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    await waitFor(() => expect(onSaved).toHaveBeenCalled());
    const put = server.calls.find((c) => c.method === "PUT")!;
    expect(put.path).toBe("schedules/close_books");
    expect(put.body).toEqual({
      name: "close_books",
      description: "",
      timezone: "UTC",
      observe_dst: true,
      times: ["08:00"],
      business_hours: null,
      skip_holidays: false,
      holidays: [],
      rule: { type: "dates", dates: [`${first}-10`, `${first}-12`] },
    });
  });

  it("does not offer to save until the draft is valid, and says why", async () => {
    fakeServer();
    setup();
    const save = screen.getByRole("button", { name: "Create schedule" });
    expect(save).toBeDisabled();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "9bad");
    expect(screen.getAllByText(/Name must start with a letter/).length).toBeGreaterThan(0);
    await userEvent.clear(screen.getByPlaceholderText("e.g. month_end_close"));
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "ok_name");
    expect(screen.getAllByText("Pick at least one day on the calendar.").length).toBeGreaterThan(0);
    expect(save).toBeDisabled();
  });

  it("switches to weekly and saves the chosen weekdays, every N weeks, time zone and times", async () => {
    const server = fakeServer();
    setup();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "fridays");
    fireEvent.click(screen.getByLabelText("Days of the week"));
    fireEvent.click(screen.getByRole("radio", { name: "Days of the week" }));
    const group = screen.getByRole("group", { name: "Days of the week" });
    fireEvent.click(group.querySelector("button:nth-child(1)")!); // Monday off (the default is Mon-Fri)
    fireEvent.change(screen.getByLabelText("Every N weeks"), { target: { value: "2" } });
    fireEvent.change(screen.getByLabelText("Time zone"), { target: { value: "America/Chicago" } });
    fireEvent.change(screen.getByLabelText("Time 1"), { target: { value: "17:30" } });
    fireEvent.click(screen.getByText("+ add a time"));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    await waitFor(() => expect(server.calls.some((c) => c.method === "PUT")).toBe(true));
    expect(server.calls.find((c) => c.method === "PUT")!.body).toMatchObject({
      timezone: "America/Chicago",
      observe_dst: true,
      times: ["17:30", "12:00"],
      rule: { type: "weekly", days: [1, 2, 3, 4], week_interval: 2, week_offset: 0 },
    });
  });

  it("saves monthly and business-day rules, counting from the end and limited to chosen months", async () => {
    const server = fakeServer();
    setup();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "month_end");
    fireEvent.click(screen.getByRole("radio", { name: "Business days of the month (Mon-Fri)" }));
    fireEvent.click(screen.getByLabelText("count from the end of the month (1 = last business day)"));
    fireEvent.click(
      within(screen.getByRole("group", { name: "Months" })).getByRole("button", { name: "Mar" }),
    );
    fireEvent.click(
      within(screen.getByRole("group", { name: "Months" })).getByRole("button", { name: "Jun" }),
    );
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    await waitFor(() => expect(server.calls.some((c) => c.method === "PUT")).toBe(true));
    expect(server.calls.find((c) => c.method === "PUT")!.body.rule).toEqual({
      type: "business",
      index: [1],
      from_end: true,
      months: [3, 6],
    });
  });

  it("shows the server's next runs and the code to paste into a Dag", async () => {
    fakeServer();
    setup({ initial: weekdays });
    await flush();
    expect(screen.getByText("previewed")).toBeInTheDocument();
    expect(screen.getByText("2026-12-01 08:00:00+01:00")).toBeInTheDocument();
    expect(screen.getByText(/NamedScheduleTimetable\("weekdays"\)/)).toBeInTheDocument();
  });

  it("asks the server to preview with the current draft and the visible weeks", async () => {
    const server = fakeServer();
    setup({ initial: weekdays });
    await flush();
    const preview = server.calls.find((c) => c.path === "preview")!;
    expect(preview.body.definition.rule.type).toBe("weekly");
    expect(preview.body.start).toMatch(/^\d{4}-\d\d-\d\d$/);
    expect(preview.body.end > preview.body.start).toBe(true);
  });

  it("shows a server error and keeps the draft", async () => {
    fakeServer({ fail: { "PUT schedules/weekdays": { status: 422, detail: "Time 8am must be HH:MM" } } });
    setup({ initial: weekdays });
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Time 8am must be HH:MM");
    expect(screen.getByRole("button", { name: "Save changes" })).toBeEnabled();
  });

  it("is read-only for someone who may not edit", async () => {
    fakeServer({ info: viewer });
    setup({ initial: weekdays, info: viewer });
    expect(screen.getByRole("button", { name: "Save changes" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Delete" })).toBeDisabled();
    expect(screen.getByLabelText("Time zone")).toBeDisabled();
    expect(screen.getByPlaceholderText("e.g. month_end_close")).toBeDisabled();
  });

  it("deletes only after confirmation", async () => {
    const server = fakeServer();
    const onDeleted = vi.fn();
    setup({ initial: weekdays, onDeleted });
    const confirm = vi.spyOn(window, "confirm");
    confirm.mockReturnValueOnce(false);
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    expect(server.calls.some((c) => c.method === "DELETE")).toBe(false);
    confirm.mockReturnValueOnce(true);
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(onDeleted).toHaveBeenCalledWith("weekdays"));
    expect(server.calls.find((c) => c.method === "DELETE")!.path).toBe("schedules/weekdays");
  });
});

describe("time zone and daylight saving time", () => {
  it("offers every zone from the server, grouped by region, with its offset and whether it has DST", async () => {
    fakeServer();
    setup();
    const select = screen.getByLabelText("Time zone") as HTMLSelectElement;
    expect(
      within(select).getByRole("option", { name: "America/Chicago (UTC-06:00, DST)" }),
    ).toBeInTheDocument();
    expect(within(select).getByRole("option", { name: "Asia/Kolkata (UTC+05:30)" })).toBeInTheDocument();
    expect([...select.querySelectorAll("optgroup")].map((g) => g.label)).toEqual([
      "UTC",
      "America",
      "Asia",
      "Europe",
    ]);
  });

  it("saves the zone and the choice not to observe DST, and says what that means", async () => {
    const server = fakeServer();
    setup();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "standard_time");
    fireEvent.change(screen.getByLabelText("Time zone"), { target: { value: "America/Chicago" } });
    const dst = screen.getByLabelText("Observe daylight saving time");
    expect(dst).toBeChecked();
    expect(screen.getByText(/UTC time moves by an hour/)).toBeInTheDocument();
    fireEvent.click(dst);
    expect(
      screen.getByText("Runs on standard time all year (UTC-06:00): the UTC time never moves."),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole("radio", { name: "Days of the week" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    await waitFor(() => expect(server.calls.some((c) => c.method === "PUT")).toBe(true));
    expect(server.calls.find((c) => c.method === "PUT")!.body).toMatchObject({
      timezone: "America/Chicago",
      observe_dst: false,
    });
  });

  it("disables the DST box for a zone that has no daylight saving time", async () => {
    fakeServer();
    setup();
    fireEvent.change(screen.getByLabelText("Time zone"), { target: { value: "Asia/Kolkata" } });
    expect(screen.getByLabelText("Observe daylight saving time")).toBeDisabled();
    expect(
      screen.getByText("Asia/Kolkata has no daylight saving time: runs at UTC+05:30 all year."),
    ).toBeInTheDocument();
  });

  it("opens a saved schedule with its zone and DST choice", async () => {
    fakeServer();
    setup({ initial: { ...weekdays, observe_dst: false } });
    expect(screen.getByLabelText("Time zone")).toHaveValue("Europe/Berlin");
    expect(screen.getByLabelText("Observe daylight saving time")).not.toBeChecked();
  });

  it("starts a new schedule in the zone it is given", () => {
    fakeServer();
    setup({ defaultTimezone: "Europe/Berlin" });
    expect(screen.getByLabelText("Time zone")).toHaveValue("Europe/Berlin");
  });

  const thanksgiving = {
    name: "Thanksgiving",
    rule: { type: "nth_weekday" as const, month: 11, weekday: 3, nth: 4 },
    kind: "Calculated",
    how: "4th Thursday of November",
  };

  it("a schedule saved with the old shared list starts as a copy of it, and marks its days", async () => {
    const server = fakeServer();
    setup({
      initial: { ...weekdays, skip_holidays: true, holidays: null },
      sharedHolidays: [thanksgiving],
    });
    await flush();
    const table = screen.getByRole("table", { name: "Holidays this schedule skips" });
    expect(within(table).getByText("Thanksgiving")).toBeInTheDocument();
    expect(server.calls.some((c) => c.path === "holidays/expand")).toBe(true);
  });

  it("saves the schedule's own list with the schedule", async () => {
    const server = fakeServer();
    setup({
      initial: { ...weekdays, skip_holidays: true, holidays: null },
      sharedHolidays: [thanksgiving],
    });
    await flush();
    await userEvent.click(screen.getByRole("button", { name: "Remove Thanksgiving" }));
    await userEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await flush();
    expect(server.calls.find((c) => c.method === "PUT" && c.path.startsWith("schedules"))!.body).toMatchObject({
      holidays: [],
    });
  });

  it("copies another schedule's holidays without duplicating what is already there", async () => {
    fakeServer();
    setup({
      initial: { ...weekdays, skip_holidays: true, holidays: [] },
      schedules: [{ ...weekdays, name: "eu", holidays: [{ name: "Thanksgiving", rule: thanksgiving.rule }] }],
    });
    await flush();
    const copy = screen.getByLabelText("Copy holidays from");
    await userEvent.selectOptions(copy, "eu");
    await userEvent.selectOptions(copy, "eu");
    const table = screen.getByRole("table", { name: "Holidays this schedule skips" });
    expect(within(table).getAllByText("Thanksgiving")).toHaveLength(1);
  });

  it("shows no holiday list while skip holidays is off", async () => {
    fakeServer();
    setup({ initial: { ...weekdays, holidays: [] } });
    await flush();
    expect(screen.queryByText("Holidays this schedule skips")).not.toBeInTheDocument();
  });
});

describe("business hours", () => {
  it("is off by default and shows the single times of day", () => {
    fakeServer();
    setup();
    expect(screen.getByLabelText("Run repeatedly during business hours")).not.toBeChecked();
    expect(screen.getByLabelText("Time 1")).toBeInTheDocument();
  });

  it("when ticked, runs every N minutes from start to end instead, shows the runs a day, and saves it", async () => {
    const server = fakeServer();
    setup();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "office_hours");
    fireEvent.click(screen.getByLabelText("Run repeatedly during business hours"));
    expect(screen.queryByLabelText("Time 1")).toBeNull();
    expect(screen.getByLabelText("Business hours from")).toHaveValue("09:00");
    expect(screen.getByLabelText("Business hours to")).toHaveValue("17:00");
    expect(screen.getByText("9 runs a day: 09:00, 10:00, 11:00, 12:00, ... 17:00")).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText("Business hours from"), { target: { value: "08:30" } });
    fireEvent.change(screen.getByLabelText("Business hours to"), { target: { value: "10:00" } });
    fireEvent.change(screen.getByLabelText("Every N minutes"), { target: { value: "30" } });
    expect(screen.getByText("4 runs a day: 08:30, 09:00, 09:30, 10:00")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("radio", { name: "Days of the week" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    await waitFor(() => expect(server.calls.some((c) => c.method === "PUT")).toBe(true));
    expect(server.calls.find((c) => c.method === "PUT")!.body).toMatchObject({
      business_hours: { start: "08:30", end: "10:00", every_minutes: 30 },
    });
  });

  it("refuses business hours that end before they start", async () => {
    fakeServer();
    setup();
    await userEvent.type(screen.getByPlaceholderText("e.g. month_end_close"), "backwards");
    fireEvent.click(screen.getByRole("radio", { name: "Days of the week" }));
    fireEvent.click(screen.getByLabelText("Run repeatedly during business hours"));
    fireEvent.change(screen.getByLabelText("Business hours to"), { target: { value: "08:00" } });
    expect(screen.getAllByText("Business hours must end after they start.").length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Create schedule" })).toBeDisabled();
  });

  it("opens a saved business-hours schedule with its hours, and unticking goes back to single times", () => {
    fakeServer();
    setup({
      initial: {
        ...weekdays,
        times: [],
        business_hours: { start: "07:00", end: "19:00", every_minutes: 120 },
      },
    });
    expect(screen.getByLabelText("Run repeatedly during business hours")).toBeChecked();
    expect(screen.getByLabelText("Every N minutes")).toHaveValue(120);
    expect(
      screen.getByText("7 runs a day: 07:00, 09:00, 11:00, 13:00, 15:00, 17:00, 19:00"),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText("Run repeatedly during business hours"));
    expect(screen.getByLabelText("Time 1")).toHaveValue("08:00");
  });
});
