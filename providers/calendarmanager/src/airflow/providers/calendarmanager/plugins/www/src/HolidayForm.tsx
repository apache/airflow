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
import { useEffect, useState } from "react";

import { api } from "./api";
import { MONTH_NAMES, WEEKDAY_NAMES } from "./dates";
import {
  HOLIDAY_TYPES,
  LUNAR_CALENDARS,
  OBSERVANCE_LABELS,
  SOLAR_TERM_ZONES,
  SOLAR_TERMS,
  type Holiday,
  type HolidayExplained,
  type HolidayRule,
  type LunarCalendar,
  type Observance,
  type SolarTermZone,
} from "./model";

type Props = {
  initial: Holiday | null; // null: a new holiday
  onDone: (holiday: Holiday) => void;
  onCancel: () => void;
};

const DELAY_MS = 250;
const NTH_LABELS: [number, string][] = [
  [1, "1st"],
  [2, "2nd"],
  [3, "3rd"],
  [4, "4th"],
  [5, "5th"],
  [-1, "last"],
];
const ORDINAL = (n: number) =>
  `${n}${n % 100 >= 11 && n % 100 <= 13 ? "th" : (({ 1: "st", 2: "nd", 3: "rd" } as Record<number, string>)[n % 10] ?? "th")}`;
const LUNAR_MONTHS = Array.from({ length: 12 }, (_, i) => i + 1);

function ruleOfType(type: HolidayRule["type"], current: HolidayRule): HolidayRule {
  if (type === current.type) return current;
  const years =
    "from_year" in current || "to_year" in current
      ? {
          from_year: (current as { from_year?: number }).from_year,
          to_year: (current as { to_year?: number }).to_year,
        }
      : {};
  switch (type) {
    case "fixed":
      return { type, month: 1, day: 1, observance: "none", ...years };
    case "nth_weekday":
      return { type, month: 1, weekday: 0, nth: 1, ...years };
    case "easter":
      return { type, offset: 0, calendar: "western", ...years };
    case "lunar":
      return { type, calendar: "chinese", month: 1, day: 1, offset: 0, ...years };
    case "solar_term":
      return { type, term: "qingming", calendar: "chinese", ...years };
    case "date":
      return { type, date: new Date().toISOString().slice(0, 10) };
  }
}

const num = (value: string): number => Number.parseInt(value, 10);

/** Add or edit one holiday. Shows, while editing, how its day is found and its next dates (from the server). */
export function HolidayForm({ initial, onDone, onCancel }: Props) {
  const [name, setName] = useState(initial?.name ?? "");
  const [rule, setRule] = useState<HolidayRule>(
    initial?.rule ?? { type: "fixed", month: 1, day: 1, observance: "none" },
  );
  const [explained, setExplained] = useState<HolidayExplained | null>(null);
  const [error, setError] = useState<string | null>(null);

  const key = JSON.stringify([name, rule]);
  useEffect(() => {
    let current = true;
    const timer = setTimeout(() => {
      api
        .describeHoliday({ name: name.trim() || "Holiday", rule })
        .then((r) => current && (setExplained(r), setError(null)))
        .catch(
          (e: unknown) =>
            current && (setExplained(null), setError(e instanceof Error ? e.message : String(e))),
        );
    }, DELAY_MS);
    return () => {
      current = false;
      clearTimeout(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key]);

  const patch = (p: Partial<HolidayRule>) => setRule((r) => ({ ...r, ...p }) as HolidayRule);
  const years = rule.type !== "date";
  const valid = name.trim() !== "" && error === null && explained !== null;

  return (
    <fieldset className="asc-holiday-form" aria-label={initial ? "Edit holiday" : "New holiday"}>
      <legend>{initial ? "Edit holiday" : "New holiday"}</legend>
      <label>
        Name
        <input value={name} placeholder="e.g. Founders' Day" onChange={(e) => setName(e.target.value)} />
      </label>
      <label>
        How its day is found
        <select
          value={rule.type}
          onChange={(e) => setRule(ruleOfType(e.target.value as HolidayRule["type"], rule))}
        >
          {(Object.keys(HOLIDAY_TYPES) as HolidayRule["type"][]).map((t) => (
            <option key={t} value={t}>
              {HOLIDAY_TYPES[t]}
            </option>
          ))}
        </select>
      </label>

      {rule.type === "fixed" && (
        <div className="asc-row">
          <label>
            Month
            <select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {MONTH_NAMES.map((m, i) => (
                <option key={m} value={i + 1}>
                  {m}
                </option>
              ))}
            </select>
          </label>
          <label>
            Day
            <input
              type="number"
              min={1}
              max={31}
              value={rule.day}
              onChange={(e) => patch({ day: num(e.target.value) || 1 })}
            />
          </label>
          <label>
            On a weekend
            <select
              value={rule.observance}
              onChange={(e) => patch({ observance: e.target.value as Observance })}
            >
              {(Object.keys(OBSERVANCE_LABELS) as Observance[]).map((o) => (
                <option key={o} value={o}>
                  {OBSERVANCE_LABELS[o]}
                </option>
              ))}
            </select>
          </label>
        </div>
      )}
      {rule.type === "nth_weekday" && (
        <div className="asc-row">
          <label>
            Which
            <select value={rule.nth} onChange={(e) => patch({ nth: num(e.target.value) })}>
              {NTH_LABELS.map(([n, label]) => (
                <option key={n} value={n}>
                  {label}
                </option>
              ))}
            </select>
          </label>
          <label>
            Weekday
            <select value={rule.weekday} onChange={(e) => patch({ weekday: num(e.target.value) })}>
              {WEEKDAY_NAMES.map((w, i) => (
                <option key={w} value={i}>
                  {w}
                </option>
              ))}
            </select>
          </label>
          <label>
            of
            <select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {MONTH_NAMES.map((m, i) => (
                <option key={m} value={i + 1}>
                  {m}
                </option>
              ))}
            </select>
          </label>
        </div>
      )}
      {rule.type === "easter" && (
        <div className="asc-row">
          <label>
            Days from Easter Sunday (negative = before)
            <input
              type="number"
              min={-100}
              max={100}
              value={rule.offset}
              onChange={(e) => patch({ offset: num(e.target.value) || 0 })}
            />
          </label>
          <label>
            Easter
            <select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as "western" | "orthodox" })}
            >
              <option value="western">Western</option>
              <option value="orthodox">Orthodox</option>
            </select>
          </label>
        </div>
      )}
      {rule.type === "lunar" && (
        <div className="asc-row">
          <label>
            Calendar
            <select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as LunarCalendar })}
            >
              {(Object.keys(LUNAR_CALENDARS) as LunarCalendar[]).map((c) => (
                <option key={c} value={c}>
                  {LUNAR_CALENDARS[c]}
                </option>
              ))}
            </select>
          </label>
          <label>
            Lunar month
            <select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {LUNAR_MONTHS.map((m) => (
                <option key={m} value={m}>
                  {ORDINAL(m)} month
                </option>
              ))}
            </select>
          </label>
          <label>
            Lunar day
            <input
              type="number"
              min={1}
              max={30}
              value={rule.day}
              onChange={(e) => patch({ day: num(e.target.value) || 1 })}
            />
          </label>
          <label>
            Days before (negative) or after
            <input
              type="number"
              min={-30}
              max={30}
              value={rule.offset}
              onChange={(e) => patch({ offset: num(e.target.value) || 0 })}
            />
          </label>
        </div>
      )}
      {rule.type === "solar_term" && (
        <div className="asc-row">
          <label>
            Solar term
            <select value={rule.term} onChange={(e) => patch({ term: e.target.value })}>
              {SOLAR_TERMS.map(([key, label]) => (
                <option key={key} value={key}>
                  {label}
                </option>
              ))}
            </select>
          </label>
          <label>
            Day counted in
            <select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as SolarTermZone })}
            >
              {(Object.keys(SOLAR_TERM_ZONES) as SolarTermZone[]).map((z) => (
                <option key={z} value={z}>
                  {SOLAR_TERM_ZONES[z]}
                </option>
              ))}
            </select>
          </label>
        </div>
      )}
      {rule.type === "date" && (
        <label>
          Date
          <input type="date" value={rule.date} onChange={(e) => patch({ date: e.target.value })} />
        </label>
      )}
      {years && (
        <div className="asc-row">
          <label>
            From year (optional)
            <input
              type="number"
              min={1900}
              max={2200}
              value={"from_year" in rule ? (rule.from_year ?? "") : ""}
              onChange={(e) => patch({ from_year: e.target.value ? num(e.target.value) : undefined })}
            />
          </label>
          <label>
            To year (optional)
            <input
              type="number"
              min={1900}
              max={2200}
              value={"to_year" in rule ? (rule.to_year ?? "") : ""}
              onChange={(e) => patch({ to_year: e.target.value ? num(e.target.value) : undefined })}
            />
          </label>
        </div>
      )}

      <div className="asc-explain" aria-live="polite">
        {error ? (
          <p role="alert" className="asc-error">
            {error}
          </p>
        ) : explained ? (
          <>
            <p>
              <span className="asc-badge">{explained.kind}</span> {explained.how}
            </p>
            <p className="asc-hint">
              Next:{" "}
              {explained.next_dates.map((d) => `${d.weekday.slice(0, 3)} ${d.date}`).join(", ") ||
                "none in the next six years"}
            </p>
          </>
        ) : (
          <p className="asc-hint">Checking...</p>
        )}
      </div>
      <div className="asc-actions">
        <button
          type="button"
          className="asc-primary"
          disabled={!valid}
          onClick={() => onDone({ name: name.trim(), rule: clean(rule) })}
        >
          {initial ? "Update" : "Add to the list"}
        </button>
        <button type="button" onClick={onCancel}>
          Cancel
        </button>
      </div>
    </fieldset>
  );
}

/** Drop empty optional year limits, so a rule is stored exactly as the server would store it. */
function clean(rule: HolidayRule): HolidayRule {
  const out = { ...rule } as Record<string, unknown>;
  for (const k of ["from_year", "to_year"])
    if (out[k] === undefined || out[k] === null || Number.isNaN(out[k])) delete out[k];
  return out as HolidayRule;
}
