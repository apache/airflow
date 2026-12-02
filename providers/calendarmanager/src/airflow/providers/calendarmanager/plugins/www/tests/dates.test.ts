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
import { describe, expect, it } from "vitest";

import {
  addMonths,
  daysInMonth,
  gridRange,
  isWeekday,
  iso,
  monthGrid,
  monthOf,
  setDays,
  toggleDay,
  weekday,
} from "../src/dates";

describe("calendar days", () => {
  it("knows the length of every kind of month, including leap Februaries", () => {
    expect(daysInMonth({ year: 2026, month: 2 })).toBe(28);
    expect(daysInMonth({ year: 2028, month: 2 })).toBe(29);
    expect(daysInMonth({ year: 2026, month: 11 })).toBe(30);
    expect(daysInMonth({ year: 2026, month: 12 })).toBe(31);
  });

  it("numbers weekdays from Monday = 0 like Python", () => {
    expect(weekday(2026, 11, 2)).toBe(0); // Monday
    expect(weekday(2026, 11, 1)).toBe(6); // the Sunday the clocks go back
    expect(weekday(2026, 3, 8)).toBe(6); // the Sunday they go forward
    expect(isWeekday("2026-11-06")).toBe(true);
    expect(isWeekday("2026-11-07")).toBe(false);
  });

  it("moves across year boundaries", () => {
    expect(addMonths({ year: 2026, month: 12 }, 1)).toEqual({ year: 2027, month: 1 });
    expect(addMonths({ year: 2026, month: 1 }, -1)).toEqual({ year: 2025, month: 12 });
    expect(addMonths({ year: 2026, month: 5 }, -17)).toEqual({ year: 2024, month: 12 });
    expect(monthOf("2027-03-09")).toEqual({ year: 2027, month: 3 });
  });

  it("builds Monday-first weeks padded with neighbouring days", () => {
    const grid = monthGrid({ year: 2026, month: 11 }); // 1 Nov is a Sunday
    expect(grid[0][0]).toEqual({ day: "2026-10-26", inMonth: false });
    expect(grid[0][6]).toEqual({ day: "2026-11-01", inMonth: true });
    expect(grid.every((week) => week.length === 7)).toBe(true);
    expect(grid.flat().filter((c) => c.inMonth)).toHaveLength(30);
    expect(gridRange({ year: 2026, month: 11 })).toEqual({ start: "2026-10-26", end: "2026-12-06" });
  });

  it("uses only as many weeks as needed", () => {
    expect(monthGrid({ year: 2027, month: 2 })).toHaveLength(4); // 1 Feb 2027 is a Monday and the month has 28 days
    expect(monthGrid({ year: 2026, month: 2 })).toHaveLength(5); // 1 Feb 2026 is a Sunday
    expect(monthGrid({ year: 2026, month: 8 })).toHaveLength(6); // 1 Aug 2026 is a Saturday, 31 days
  });

  it("toggles and bulk-edits sorted lists without duplicates", () => {
    expect(toggleDay(["2026-12-03"], "2026-12-01")).toEqual(["2026-12-01", "2026-12-03"]);
    expect(toggleDay(["2026-12-01", "2026-12-03"], "2026-12-01")).toEqual(["2026-12-03"]);
    expect(setDays(["2026-12-03"], ["2026-12-03", "2026-12-02"], true)).toEqual(["2026-12-02", "2026-12-03"]);
    expect(setDays(["2026-12-02", "2026-12-03"], ["2026-12-02"], false)).toEqual(["2026-12-03"]);
    expect(iso(2026, 3, 5)).toBe("2026-03-05");
  });
});
