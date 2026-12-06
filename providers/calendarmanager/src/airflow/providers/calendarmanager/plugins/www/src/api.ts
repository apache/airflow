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
import type {
  CatalogHoliday,
  DescribedHoliday,
  Draft,
  Holiday,
  HolidayDay,
  HolidayExplained,
  Info,
  Preview,
  Saved,
  Usage,
  Zone,
} from "./model";

export class ApiError extends Error {
  constructor(
    message: string,
    public status: number,
  ) {
    super(message);
  }
}

/** The page may be served under a sub-path (Airflow's base_url), so addresses are relative to the document base. */
export function endpoint(path: string): string {
  return new URL(`timetable-designer/api/${path}`, document.baseURI).toString();
}

async function call<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(endpoint(path), {
    credentials: "same-origin",
    ...init,
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });
  if (!response.ok) {
    let detail = `${response.status} ${response.statusText}`;
    try {
      const body = await response.json();
      if (typeof body.detail === "string") detail = body.detail;
      else if (Array.isArray(body.detail))
        detail =
          body.detail
            .map((d: { msg?: string }) => d.msg)
            .filter(Boolean)
            .join("; ") || detail;
    } catch {
      /* not JSON: keep the status line */
    }
    throw new ApiError(detail, response.status);
  }
  return (await response.json()) as T;
}

const post = (body: unknown): RequestInit => ({ method: "POST", body: JSON.stringify(body) });

export const api = {
  info: () => call<Info>("info"),
  zones: async () => (await call<{ zones: Zone[] }>("zones")).zones,
  list: async () => (await call<{ schedules: Saved[] }>("schedules")).schedules,
  save: (draft: Draft) =>
    call<Saved>(`schedules/${encodeURIComponent(draft.name)}`, {
      method: "PUT",
      body: JSON.stringify(draft),
    }),
  remove: (name: string) =>
    call<{ deleted: string }>(`schedules/${encodeURIComponent(name)}`, { method: "DELETE" }),
  removeMany: (names: string[]) => call<{ deleted: string[] }>("schedules/delete", post({ names })),
  usage: () => call<Usage>("timetables"),
  preview: (definition: Draft, start: string, end: string, count = 8) =>
    call<Preview>("preview", post({ definition, start, end, count })),
  holidays: async () => (await call<{ holidays: DescribedHoliday[] }>("holidays")).holidays,
  saveHolidays: async (holidays: Holiday[]) =>
    (
      await call<{ holidays: DescribedHoliday[] }>("holidays", {
        method: "PUT",
        body: JSON.stringify({ holidays }),
      })
    ).holidays,
  catalog: async () => (await call<{ catalog: CatalogHoliday[] }>("holidays/catalog")).catalog,
  holidayDays: async (start: string, end: string) =>
    (await call<{ days: HolidayDay[] }>(`holidays/days?start=${start}&end=${end}`)).days,
  expandHolidays: async (holidays: Holiday[], start: string, end: string) =>
    (await call<{ days: HolidayDay[] }>("holidays/expand", post({ holidays, start, end }))).days,
  describeHoliday: (holiday: Holiday) => call<HolidayExplained>("holidays/describe", post({ holiday })),
};
