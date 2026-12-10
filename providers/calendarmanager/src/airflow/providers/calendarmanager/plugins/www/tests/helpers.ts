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
import { vi } from "vitest";

import type {
  CatalogHoliday,
  CodeUse,
  DescribedHoliday,
  Holiday,
  Info,
  MissingUse,
  Preview,
  Saved,
  Zone,
} from "../src/model";

export const editor: Info = {
  user: "test_user",
  can_edit: true,
  storage: "database",
  stored_in: "the table 'calendarmanager_schedule' in the Airflow metadata database",
  shared_storage: true,
};
export const viewer: Info = { ...editor, user: "viewer", can_edit: false };

export const ZONES: Zone[] = [
  { name: "UTC", offset: "UTC+00:00", observes_dst: false },
  { name: "America/Chicago", offset: "UTC-06:00", observes_dst: true },
  { name: "Asia/Kolkata", offset: "UTC+05:30", observes_dst: false },
  { name: "Europe/Berlin", offset: "UTC+01:00", observes_dst: true },
];

export const weekdays: Saved = {
  name: "weekdays",
  description: "",
  timezone: "Europe/Berlin",
  observe_dst: true,
  times: ["08:00"],
  business_hours: null,
  rule: { type: "weekly", days: [0, 1, 2, 3, 4], week_interval: 1, week_offset: 0 },
  skip_holidays: false,
  holidays: [],
  description_text:
    "every Monday, Tuesday, Wednesday, Thursday, Friday at 08:00 Europe/Berlin (daylight saving time observed)",
};

export const THANKSGIVING: Holiday = {
  name: "Thanksgiving",
  rule: { type: "nth_weekday", month: 11, weekday: 3, nth: 4 },
};
const describe = (h: Holiday): DescribedHoliday => ({
  ...h,
  kind: h.rule.type === "fixed" ? "Fixed date" : h.rule.type === "date" ? "One-time" : "Calculated",
  how:
    h.rule.type === "nth_weekday" ? "Calculated: the 4th Thursday of November" : `described ${h.rule.type}`,
});
export const CATALOG: CatalogHoliday[] = [
  {
    region: "Common",
    name: "Christmas Day",
    rule: { type: "fixed", month: 12, day: 25, observance: "none" },
    kind: "Fixed date",
    how: "Fixed date: December 25 every year",
  },
  {
    region: "Common",
    name: "Good Friday",
    rule: { type: "easter", offset: -2, calendar: "western" },
    kind: "Calculated",
    how: "Calculated from Western Easter: 2 days before Easter Sunday",
  },
];

export type Call = { method: string; path: string; body?: any };

/** A fake server: canned answers that follow the real API, and a record of every request. */
export function fakeServer(
  options: {
    info?: Info;
    schedules?: Saved[];
    holidays?: Holiday[];
    fail?: Record<string, { status: number; detail: string }>;
    usedBy?: Record<string, { dags: string[]; hidden?: number }>;
    missing?: MissingUse[];
    code?: CodeUse[];
    codeListed?: boolean;
  } = {},
) {
  const calls: Call[] = [];
  const state = {
    schedules: [...(options.schedules ?? [])],
    holidays: (options.holidays ?? []).map(describe),
  };
  const reply = (status: number, body: unknown) =>
    ({ ok: status < 400, status, statusText: String(status), json: async () => body }) as Response;
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    const full = new URL(url);
    const path = full.pathname.replace(/.*timetable-designer\/api\//, "");
    const method = init?.method ?? "GET";
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    calls.push({ method, path, body });
    const failure = options.fail?.[`${method} ${path}`];
    if (failure) return reply(failure.status, { detail: failure.detail });
    if (path === "info") return reply(200, options.info ?? editor);
    if (path === "zones") return reply(200, { zones: ZONES });
    if (path === "schedules" && method === "GET") return reply(200, { schedules: state.schedules });
    if (path.startsWith("schedules/") && method === "PUT") {
      const saved = {
        ...body,
        description_text: "saved",
        updated_by: "test_user",
        updated_at: String(calls.length),
      } as Saved;
      state.schedules = [...state.schedules.filter((s) => s.name !== saved.name), saved];
      return reply(200, saved);
    }
    if (path === "schedules/delete" && method === "POST") {
      const names = body.names as string[];
      const missing = names.filter((n) => !state.schedules.some((s) => s.name === n));
      if (missing.length) return reply(404, { detail: `There is no saved schedule named '${missing[0]}'.` });
      state.schedules = state.schedules.filter((s) => !names.includes(s.name));
      return reply(200, { deleted: [...names].sort() });
    }
    if (path === "timetables") {
      const used = options.usedBy ?? {};
      return reply(200, {
        timetables: state.schedules.map((s) => ({
          ...s,
          dags: (used[s.name]?.dags ?? []).map((dag_id) => ({ dag_id, is_paused: false })),
          hidden_dags: used[s.name]?.hidden ?? 0,
        })),
        missing: options.missing ?? [],
        code: options.code ?? [],
        code_listed: options.codeListed ?? true,
        usage_error: null,
      });
    }
    if (path.startsWith("schedules/") && method === "DELETE") {
      state.schedules = state.schedules.filter((s) => s.name !== decodeURIComponent(path.slice(10)));
      return reply(200, { deleted: path.slice(10) });
    }
    if (path === "holidays" && method === "GET") return reply(200, { holidays: state.holidays });
    if (path === "holidays" && method === "PUT") {
      state.holidays = (body.holidays as Holiday[]).map(describe);
      return reply(200, { holidays: state.holidays });
    }
    if (path === "holidays/catalog") return reply(200, { catalog: CATALOG });
    if (path === "holidays/days") return reply(200, { days: [{ date: "2026-11-26", name: "Thanksgiving" }] });
    if (path === "holidays/expand") {
      const hasThanksgiving = (body.holidays as Holiday[]).some((h) => h.name === "Thanksgiving");
      return reply(200, { days: hasThanksgiving ? [{ date: "2026-11-26", name: "Thanksgiving" }] : [] });
    }
    if (path === "holidays/describe") {
      const h = body.holiday as Holiday;
      if (h.rule.type === "fixed" && (h.rule as { day: number }).day > 31)
        return reply(422, { detail: "January has no day 32." });
      return reply(200, {
        ...describe(h),
        how: `How: ${h.rule.type}`,
        next_dates: [{ date: "2027-01-01", name: h.name, weekday: "Friday" }],
      });
    }
    if (path === "preview") {
      const preview: Preview = {
        run_days: ["2026-12-01", "2026-12-02"],
        next_runs: ["2026-12-01T08:00:00+01:00"],
        description_text: "previewed",
      };
      return reply(200, preview);
    }
    return reply(404, { detail: `no route ${method} ${path}` });
  });
  vi.stubGlobal("fetch", fetchMock);
  return { calls, state, fetchMock };
}
