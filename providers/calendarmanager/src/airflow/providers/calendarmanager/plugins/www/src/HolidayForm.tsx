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
import { Badge, Box, Text } from "@chakra-ui/react";
import { useEffect, useState } from "react";

import { api } from "./api";
import { MONTH_NAMES, WEEKDAY_NAMES } from "./dates";
import {
  HEBREW_MONTHS,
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
import {
  Actions,
  ErrorText,
  Field,
  Fieldset,
  Hint,
  Legend,
  OutlineButton,
  PrimaryButton,
  Row,
  Select,
  TextInput,
} from "./ui";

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
    case "hebrew":
      return { type, month: 7, day: 1, offset: 0, ...years };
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
    <Fieldset aria-label={initial ? "Edit holiday" : "New holiday"}>
      <Legend>{initial ? "Edit holiday" : "New holiday"}</Legend>
      <Field>
        Name
        <TextInput value={name} placeholder="e.g. Founders' Day" onChange={(e) => setName(e.target.value)} />
      </Field>
      <Field>
        How its day is found
        <Select
          value={rule.type}
          onChange={(e) => setRule(ruleOfType(e.target.value as HolidayRule["type"], rule))}
        >
          {(Object.keys(HOLIDAY_TYPES) as HolidayRule["type"][]).map((t) => (
            <option key={t} value={t}>
              {HOLIDAY_TYPES[t]}
            </option>
          ))}
        </Select>
      </Field>

      {rule.type === "fixed" && (
        <Row>
          <Field>
            Month
            <Select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {MONTH_NAMES.map((m, i) => (
                <option key={m} value={i + 1}>
                  {m}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Day
            <TextInput
              type="number"
              min={1}
              max={31}
              value={rule.day}
              onChange={(e) => patch({ day: num(e.target.value) || 1 })}
            />
          </Field>
          <Field>
            On a weekend
            <Select
              value={rule.observance}
              onChange={(e) => patch({ observance: e.target.value as Observance })}
            >
              {(Object.keys(OBSERVANCE_LABELS) as Observance[]).map((o) => (
                <option key={o} value={o}>
                  {OBSERVANCE_LABELS[o]}
                </option>
              ))}
            </Select>
          </Field>
        </Row>
      )}
      {rule.type === "nth_weekday" && (
        <Row>
          <Field>
            Which
            <Select value={rule.nth} onChange={(e) => patch({ nth: num(e.target.value) })}>
              {NTH_LABELS.map(([n, label]) => (
                <option key={n} value={n}>
                  {label}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Weekday
            <Select value={rule.weekday} onChange={(e) => patch({ weekday: num(e.target.value) })}>
              {WEEKDAY_NAMES.map((w, i) => (
                <option key={w} value={i}>
                  {w}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            of
            <Select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {MONTH_NAMES.map((m, i) => (
                <option key={m} value={i + 1}>
                  {m}
                </option>
              ))}
            </Select>
          </Field>
        </Row>
      )}
      {rule.type === "easter" && (
        <Row>
          <Field>
            Days from Easter Sunday (negative = before)
            <TextInput
              type="number"
              min={-100}
              max={100}
              value={rule.offset}
              onChange={(e) => patch({ offset: num(e.target.value) || 0 })}
            />
          </Field>
          <Field>
            Easter
            <Select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as "western" | "orthodox" })}
            >
              <option value="western">Western</option>
              <option value="orthodox">Orthodox</option>
            </Select>
          </Field>
        </Row>
      )}
      {rule.type === "lunar" && (
        <Row>
          <Field>
            Calendar
            <Select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as LunarCalendar })}
            >
              {(Object.keys(LUNAR_CALENDARS) as LunarCalendar[]).map((c) => (
                <option key={c} value={c}>
                  {LUNAR_CALENDARS[c]}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Lunar month
            <Select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {LUNAR_MONTHS.map((m) => (
                <option key={m} value={m}>
                  {ORDINAL(m)} month
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Lunar day
            <TextInput
              type="number"
              min={1}
              max={30}
              value={rule.day}
              onChange={(e) => patch({ day: num(e.target.value) || 1 })}
            />
          </Field>
          <Field>
            Days before (negative) or after
            <TextInput
              type="number"
              min={-30}
              max={30}
              value={rule.offset}
              onChange={(e) => patch({ offset: num(e.target.value) || 0 })}
            />
          </Field>
        </Row>
      )}
      {rule.type === "hebrew" && (
        <Row>
          <Field>
            Hebrew month
            <Select value={rule.month} onChange={(e) => patch({ month: num(e.target.value) })}>
              {HEBREW_MONTHS.map(([m, label]) => (
                <option key={m} value={m}>
                  {label}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Hebrew day
            <TextInput
              type="number"
              min={1}
              max={30}
              value={rule.day}
              onChange={(e) => patch({ day: num(e.target.value) || 1 })}
            />
          </Field>
          <Field>
            Days before (negative) or after
            <TextInput
              type="number"
              min={-30}
              max={30}
              value={rule.offset}
              onChange={(e) => patch({ offset: num(e.target.value) || 0 })}
            />
          </Field>
        </Row>
      )}
      {rule.type === "solar_term" && (
        <Row>
          <Field>
            Solar term
            <Select value={rule.term} onChange={(e) => patch({ term: e.target.value })}>
              {SOLAR_TERMS.map(([key, label]) => (
                <option key={key} value={key}>
                  {label}
                </option>
              ))}
            </Select>
          </Field>
          <Field>
            Day counted in
            <Select
              value={rule.calendar}
              onChange={(e) => patch({ calendar: e.target.value as SolarTermZone })}
            >
              {(Object.keys(SOLAR_TERM_ZONES) as SolarTermZone[]).map((z) => (
                <option key={z} value={z}>
                  {SOLAR_TERM_ZONES[z]}
                </option>
              ))}
            </Select>
          </Field>
        </Row>
      )}
      {rule.type === "date" && (
        <Field>
          Date
          <TextInput type="date" value={rule.date} onChange={(e) => patch({ date: e.target.value })} />
        </Field>
      )}
      {years && (
        <Row>
          <Field>
            From year (optional)
            <TextInput
              type="number"
              min={1900}
              max={2200}
              value={"from_year" in rule ? (rule.from_year ?? "") : ""}
              onChange={(e) => patch({ from_year: e.target.value ? num(e.target.value) : undefined })}
            />
          </Field>
          <Field>
            To year (optional)
            <TextInput
              type="number"
              min={1900}
              max={2200}
              value={"to_year" in rule ? (rule.to_year ?? "") : ""}
              onChange={(e) => patch({ to_year: e.target.value ? num(e.target.value) : undefined })}
            />
          </Field>
        </Row>
      )}

      <Box mt={2} px={3} py={2} borderRadius="l3" bg="bg.muted" aria-live="polite">
        {error ? (
          <ErrorText role="alert">{error}</ErrorText>
        ) : explained ? (
          <>
            <Text>
              <Badge size="sm" variant="outline">
                {explained.kind}
              </Badge>{" "}
              {explained.how}
            </Text>
            <Hint>
              Next:{" "}
              {explained.next_dates.map((d) => `${d.weekday.slice(0, 3)} ${d.date}`).join(", ") ||
                "none in the next six years"}
            </Hint>
          </>
        ) : (
          <Hint>Checking...</Hint>
        )}
      </Box>
      <Actions>
        <PrimaryButton
          type="button"
          disabled={!valid}
          onClick={() => onDone({ name: name.trim(), rule: clean(rule) })}
        >
          {initial ? "Update" : "Add to the list"}
        </PrimaryButton>
        <OutlineButton type="button" onClick={onCancel}>
          Cancel
        </OutlineButton>
      </Actions>
    </Fieldset>
  );
}

/** Drop empty optional year limits, so a rule is stored exactly as the server would store it. */
function clean(rule: HolidayRule): HolidayRule {
  const out = { ...rule } as Record<string, unknown>;
  for (const k of ["from_year", "to_year"])
    if (out[k] === undefined || out[k] === null || Number.isNaN(out[k])) delete out[k];
  return out as HolidayRule;
}
