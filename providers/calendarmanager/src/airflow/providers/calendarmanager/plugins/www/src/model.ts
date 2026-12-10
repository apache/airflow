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
import type { Month } from "./dates";

export type Rule =
  | { type: "dates"; dates: string[] }
  | { type: "weekly"; days: number[]; week_interval: number; week_offset: number }
  | { type: "monthly"; days: number[]; from_end: boolean; months: number[] }
  | { type: "business"; index: number[]; from_end: boolean; months: number[] };

export type BusinessHours = { start: string; end: string; every_minutes: number };

export type Draft = {
  name: string;
  description: string;
  timezone: string;
  observe_dst: boolean;
  times: string[];
  /** When set, the schedule runs every `every_minutes` from `start` to `end` instead of at `times`. */
  business_hours: BusinessHours | null;
  rule: Rule;
  skip_holidays: boolean;
  /** This schedule's own holidays; null: none of its own yet (the shared list applies). */
  holidays: Holiday[] | null;
};

export type Saved = Draft & { updated_at?: string; updated_by?: string; description_text?: string };
export type Info = {
  user: string;
  can_edit: boolean;
  storage: "database" | "files";
  stored_in: string;
  shared_storage: boolean;
};
export type DagUse = { dag_id: string; is_paused: boolean };
export type TimetableUse = Saved & { dags: DagUse[]; hidden_dags: number };
export type MissingUse = { name: string; dags: DagUse[]; hidden_dags: number };
export type CodeUse = DagUse & { timetable: string; summary: string };
export type Usage = {
  timetables: TimetableUse[];
  missing: MissingUse[];
  code: CodeUse[];
  code_listed: boolean;
  usage_error: string | null;
};
export type Preview = { run_days: string[]; next_runs: string[]; description_text: string };
export type Zone = { name: string; offset: string; observes_dst: boolean };

export type HolidayRule =
  | {
      type: "fixed";
      month: number;
      day: number;
      observance: Observance;
      from_year?: number;
      to_year?: number;
    }
  | { type: "nth_weekday"; month: number; weekday: number; nth: number; from_year?: number; to_year?: number }
  | { type: "easter"; offset: number; calendar: "western" | "orthodox"; from_year?: number; to_year?: number }
  | {
      type: "lunar";
      calendar: LunarCalendar;
      month: number;
      day: number;
      offset: number;
      from_year?: number;
      to_year?: number;
    }
  | { type: "hebrew"; month: number; day: number; offset: number; from_year?: number; to_year?: number }
  | { type: "solar_term"; term: string; calendar: SolarTermZone; from_year?: number; to_year?: number }
  | { type: "date"; date: string };
export type LunarCalendar = "chinese" | "korean" | "vietnamese";
export type SolarTermZone = LunarCalendar | "japanese";
export type Observance = "none" | "nearest_weekday" | "next_weekday" | "previous_weekday";
export type Holiday = { name: string; rule: HolidayRule };
export type DescribedHoliday = Holiday & { kind: string; how: string };
export type CatalogHoliday = DescribedHoliday & { region: string };
export type HolidayDay = { date: string; name: string };
export type HolidayExplained = DescribedHoliday & { next_dates: (HolidayDay & { weekday: string })[] };

export const NAME_PATTERN = /^[A-Za-z][A-Za-z0-9_.-]{0,63}$/;
export const TIME_PATTERN = /^([01]\d|2[0-3]):[0-5]\d$/;

/** The viewer's own zone when the server knows it, else UTC: a starting point, nothing more. */
export function defaultZone(zones: Zone[]): string {
  try {
    const own = Intl.DateTimeFormat().resolvedOptions().timeZone;
    if (zones.some((z) => z.name === own)) return own;
  } catch {
    /* no Intl time zone support */
  }
  return "UTC";
}

export const emptyDraft = (timezone = "UTC"): Draft => ({
  name: "",
  description: "",
  timezone,
  observe_dst: true,
  times: ["08:00"],
  business_hours: null,
  rule: { type: "dates", dates: [] },
  skip_holidays: false,
  holidays: [],
});

export const RULE_LABELS: Record<Rule["type"], string> = {
  dates: "Days picked on the calendar",
  weekly: "Days of the week",
  monthly: "Days of the month",
  business: "Business days of the month (Mon-Fri)",
};

export function ruleOfType(type: Rule["type"], current: Rule): Rule {
  if (type === current.type) return current;
  switch (type) {
    case "dates":
      return { type, dates: [] };
    case "weekly":
      return { type, days: [0, 1, 2, 3, 4], week_interval: 1, week_offset: 0 };
    case "monthly":
      return { type, days: [1], from_end: false, months: [] };
    case "business":
      return { type, index: [1], from_end: false, months: [] };
  }
}

/** What is wrong with a draft schedule, in words, or null. The server checks again; this only saves a round trip. */
export function problem(d: Draft, existing: boolean): string | null {
  if (!existing && !NAME_PATTERN.test(d.name))
    return "Name must start with a letter and use only letters, digits, underscore, dot or dash.";
  const bh = d.business_hours;
  if (bh) {
    if (!TIME_PATTERN.test(bh.start) || !TIME_PATTERN.test(bh.end))
      return "Business hours must be HH:MM, 24-hour.";
    if (bh.start >= bh.end) return "Business hours must end after they start.";
    if (!Number.isInteger(bh.every_minutes) || bh.every_minutes < 5 || bh.every_minutes > 720)
      return "Run every 5 to 720 minutes.";
  } else {
    if (d.times.length === 0) return "Add at least one time of day.";
    if (d.times.some((t) => !TIME_PATTERN.test(t))) return "Times must be HH:MM, 24-hour.";
  }
  const r = d.rule;
  if (r.type === "dates" && r.dates.length === 0) return "Pick at least one day on the calendar.";
  if (r.type === "weekly" && r.days.length === 0) return "Choose at least one day of the week.";
  if (r.type === "monthly" && r.days.length === 0) return "Choose at least one day of the month.";
  if (r.type === "business" && r.index.length === 0) return "Choose at least one business day number.";
  return null;
}

export const DEFAULT_BUSINESS_HOURS: BusinessHours = { start: "09:00", end: "17:00", every_minutes: 60 };

/** The times of day a business-hours schedule runs (the server calculates the same). */
export function businessHourTimes(bh: BusinessHours): string[] {
  const toMinutes = (t: string) => Number(t.slice(0, 2)) * 60 + Number(t.slice(3, 5));
  const out: string[] = [];
  for (let m = toMinutes(bh.start); m <= toMinutes(bh.end) && out.length <= 288; m += bh.every_minutes)
    out.push(`${String(Math.floor(m / 60)).padStart(2, "0")}:${String(m % 60).padStart(2, "0")}`);
  return out;
}

export const snippet = (name: string): string =>
  `import pendulum\nfrom airflow.sdk import DAG\n\nfrom airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable\n\nwith DAG(\n    dag_id="my_dag",\n    schedule=NamedScheduleTimetable("${name || "your_schedule_name"}"),\n    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),\n    catchup=False,\n):\n    ...`;

export const sameMonth = (a: Month, b: Month): boolean => a.year === b.year && a.month === b.month;

export const HOLIDAY_TYPES: Record<HolidayRule["type"], string> = {
  fixed: "Fixed date (the same day every year)",
  nth_weekday: "Calculated: the Nth weekday of a month",
  easter: "Calculated: relative to Easter",
  lunar: "Calculated: from the lunar calendar (Chinese, Korean, Vietnamese)",
  hebrew: "Calculated: from the Hebrew calendar (Rosh Hashanah, Passover)",
  solar_term: "Calculated: a solar term (Qingming, the equinoxes)",
  date: "One-time date",
};

/** The East Asian lunisolar calendars: the same rules, computed for different time zones (see lunisolar.py). */
export const LUNAR_CALENDARS: Record<LunarCalendar, string> = {
  chinese: "Chinese (China, Hong Kong, Taiwan, Singapore)",
  korean: "Korean",
  vietnamese: "Vietnamese",
};
/** The Hebrew months by number, Nisan first, as hebrew.py numbers them; a Hebrew year starts at Tishri (7). */
export const HEBREW_MONTHS: [number, string][] = [
  [7, "Tishri"],
  [8, "Marheshvan"],
  [9, "Kislev"],
  [10, "Tevet"],
  [11, "Shevat"],
  [12, "Adar (Adar I in a leap year)"],
  [13, "Adar II (leap years only)"],
  [1, "Nisan"],
  [2, "Iyar"],
  [3, "Sivan"],
  [4, "Tammuz"],
  [5, "Av"],
  [6, "Elul"],
];
export const SOLAR_TERM_ZONES: Record<SolarTermZone, string> = {
  chinese: "China time (UTC+8)",
  korean: "Korea time (UTC+9)",
  vietnamese: "Vietnam time (UTC+7)",
  japanese: "Japan time (UTC+9)",
};
/** The 24 solar terms, from the spring equinox (sun at 0 degrees) every 15 degrees; the same list as lunisolar.py. */
export const SOLAR_TERMS: [string, string][] = [
  ["spring_equinox", "Spring Equinox (Chunfen)"],
  ["qingming", "Qingming (Clear and Bright)"],
  ["grain_rain", "Grain Rain (Guyu)"],
  ["start_of_summer", "Start of Summer (Lixia)"],
  ["grain_buds", "Grain Buds (Xiaoman)"],
  ["grain_in_ear", "Grain in Ear (Mangzhong)"],
  ["summer_solstice", "Summer Solstice (Xiazhi)"],
  ["minor_heat", "Minor Heat (Xiaoshu)"],
  ["major_heat", "Major Heat (Dashu)"],
  ["start_of_autumn", "Start of Autumn (Liqiu)"],
  ["end_of_heat", "End of Heat (Chushu)"],
  ["white_dew", "White Dew (Bailu)"],
  ["autumn_equinox", "Autumn Equinox (Qiufen)"],
  ["cold_dew", "Cold Dew (Hanlu)"],
  ["frost_descent", "Frost's Descent (Shuangjiang)"],
  ["start_of_winter", "Start of Winter (Lidong)"],
  ["minor_snow", "Minor Snow (Xiaoxue)"],
  ["major_snow", "Major Snow (Daxue)"],
  ["winter_solstice", "Winter Solstice (Dongzhi)"],
  ["minor_cold", "Minor Cold (Xiaohan)"],
  ["major_cold", "Major Cold (Dahan)"],
  ["start_of_spring", "Start of Spring (Lichun)"],
  ["rain_water", "Rain Water (Yushui)"],
  ["awakening_of_insects", "Awakening of Insects (Jingzhe)"],
];

export const OBSERVANCE_LABELS: Record<Observance, string> = {
  none: "Stays on the day, even on a weekend",
  nearest_weekday: "Saturday moves to Friday, Sunday to Monday",
  next_weekday: "A weekend day moves to the following Monday",
  previous_weekday: "A weekend day moves to the preceding Friday",
};

export const holidayKey = (h: Holiday): string => JSON.stringify([h.name, h.rule]);
