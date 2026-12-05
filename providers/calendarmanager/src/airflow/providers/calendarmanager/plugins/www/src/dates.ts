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
// Calendar-day helpers. A day is the string "YYYY-MM-DD": no time zones, so a day never shifts at a clock change.

export type Month = { year: number; month: number }; // month is 1-12

export const pad = (n: number): string => String(n).padStart(2, "0");
export const iso = (year: number, month: number, day: number): string => `${year}-${pad(month)}-${pad(day)}`;

export function daysInMonth({ year, month }: Month): number {
  return new Date(Date.UTC(year, month, 0)).getUTCDate();
}

/** 0 = Monday ... 6 = Sunday, as in Python's date.weekday(). */
export function weekday(year: number, month: number, day: number): number {
  return (new Date(Date.UTC(year, month - 1, day)).getUTCDay() + 6) % 7;
}

export function addMonths({ year, month }: Month, delta: number): Month {
  const index = year * 12 + (month - 1) + delta;
  return { year: Math.floor(index / 12), month: (index % 12) + 1 };
}

export function monthOf(day: string): Month {
  return { year: Number(day.slice(0, 4)), month: Number(day.slice(5, 7)) };
}

export function today(): string {
  const now = new Date();
  return iso(now.getFullYear(), now.getMonth() + 1, now.getDate());
}

export type Cell = { day: string; inMonth: boolean };

/** The weeks to draw for a month, Monday first, padded with the neighbouring months' days. */
export function monthGrid(m: Month): Cell[][] {
  const lead = weekday(m.year, m.month, 1);
  const length = daysInMonth(m);
  const total = Math.ceil((lead + length) / 7) * 7;
  const cells: Cell[] = [];
  for (let i = 0; i < total; i++) {
    const date = new Date(Date.UTC(m.year, m.month - 1, 1 - lead + i));
    const y = date.getUTCFullYear();
    const mo = date.getUTCMonth() + 1;
    cells.push({ day: iso(y, mo, date.getUTCDate()), inMonth: y === m.year && mo === m.month });
  }
  const weeks: Cell[][] = [];
  for (let i = 0; i < cells.length; i += 7) weeks.push(cells.slice(i, i + 7));
  return weeks;
}

/** First and last day of the weeks that are drawn for a month. */
export function gridRange(m: Month): { start: string; end: string } {
  const weeks = monthGrid(m);
  return { start: weeks[0][0].day, end: weeks[weeks.length - 1][6].day };
}

export function monthDays(m: Month): string[] {
  return Array.from({ length: daysInMonth(m) }, (_, i) => iso(m.year, m.month, i + 1));
}

export function isWeekday(day: string): boolean {
  return weekday(Number(day.slice(0, 4)), Number(day.slice(5, 7)), Number(day.slice(8, 10))) < 5;
}

export const MONTH_NAMES = [
  "January",
  "February",
  "March",
  "April",
  "May",
  "June",
  "July",
  "August",
  "September",
  "October",
  "November",
  "December",
];
export const WEEKDAY_SHORT = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
export const WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];

/** Add or remove days from a sorted list of days. */
export function toggleDay(days: string[], day: string): string[] {
  return days.includes(day) ? days.filter((d) => d !== day) : [...days, day].sort();
}

/** Add (when `on`) or remove all of `changed` from a sorted list of days. */
export function setDays(days: string[], changed: string[], on: boolean): string[] {
  const set = new Set(days);
  for (const d of changed) {
    if (on) set.add(d);
    else set.delete(d);
  }
  return [...set].sort();
}
