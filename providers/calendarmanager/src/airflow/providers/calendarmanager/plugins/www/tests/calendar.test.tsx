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
import { fireEvent, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { Calendar } from "../src/Calendar";
import { render } from "./render";

const base = { month: { year: 2026, month: 12 }, onMonth: () => {} };

describe("Calendar", () => {
  it("shows the month and moves between months", () => {
    const onMonth = vi.fn();
    render(<Calendar {...base} onMonth={onMonth} />);
    expect(screen.getByText("December 2026")).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText("Next month"));
    expect(onMonth).toHaveBeenLastCalledWith({ year: 2027, month: 1 });
    fireEvent.click(screen.getByLabelText("Previous month"));
    expect(onMonth).toHaveBeenLastCalledWith({ year: 2026, month: 11 });
  });

  it("toggles a day when it is clickable and marks picked, running and holiday days", () => {
    const onToggle = vi.fn();
    render(
      <Calendar
        {...base}
        picked={new Set(["2026-12-03"])}
        runs={new Set(["2026-12-07"])}
        holidays={new Set(["2026-12-25"])}
        onToggle={onToggle}
      />,
    );
    fireEvent.click(screen.getByRole("gridcell", { name: "2026-12-10" }));
    expect(onToggle).toHaveBeenCalledWith("2026-12-10");
    expect(screen.getByRole("gridcell", { name: "2026-12-03, picked" })).toHaveAttribute(
      "aria-selected",
      "true",
    );
    expect(screen.getByRole("gridcell", { name: "2026-12-07, runs" })).toHaveAttribute("data-run");
    expect(screen.getByRole("gridcell", { name: "2026-12-25, holiday" })).toHaveAttribute("data-holiday");
  });

  it("names the holidays on a day for the tooltip and screen readers", () => {
    render(
      <Calendar
        {...base}
        holidays={new Set(["2026-12-25"])}
        holidayNames={new Map([["2026-12-25", ["Christmas Day"]]])}
      />,
    );
    const cell = screen.getByRole("gridcell", { name: "2026-12-25, holiday: Christmas Day" });
    expect(cell).toHaveAttribute("title", "Christmas Day");
  });

  it("is read-only without onToggle", () => {
    render(<Calendar {...base} runs={new Set(["2026-12-07"])} />);
    const cell = screen.getByRole("gridcell", { name: "2026-12-07, runs" });
    expect(cell).toHaveAttribute("aria-disabled", "true");
    expect(cell).toHaveAttribute("tabindex", "-1");
  });

  it("adds every Mon-Fri of the month and clears the month", () => {
    const onBulk = vi.fn();
    render(<Calendar {...base} picked={new Set()} onToggle={() => {}} onBulk={onBulk} />);
    fireEvent.click(screen.getByText("Add Mon-Fri of this month"));
    const [days, on] = onBulk.mock.calls[0];
    expect(on).toBe(true);
    expect(days).toHaveLength(23); // December 2026 has 23 weekdays
    expect(days[0]).toBe("2026-12-01");
    expect(days).not.toContain("2026-12-05"); // a Saturday
    fireEvent.click(screen.getByText("Clear this month"));
    expect(onBulk.mock.calls[1][0]).toHaveLength(31);
    expect(onBulk.mock.calls[1][1]).toBe(false);
  });
});
