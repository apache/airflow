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
import { Box, Heading, Text } from "@chakra-ui/react";
import { useEffect, useMemo, useState } from "react";

import { Calendar } from "./Calendar";
import { HolidayList, stripHoliday } from "./HolidayList";
import { NumberChips } from "./NumberChips";
import { ZoneSelect } from "./ZoneSelect";
import { ApiError, api } from "./api";
import {
  MONTH_NAMES,
  WEEKDAY_NAMES,
  gridRange,
  monthOf,
  setDays,
  toggleDay,
  today,
  type Month,
} from "./dates";
import {
  DEFAULT_BUSINESS_HOURS,
  RULE_LABELS,
  businessHourTimes,
  emptyDraft,
  holidayKey,
  problem,
  ruleOfType,
  snippet,
  type BusinessHours,
  type DescribedHoliday,
  type Draft,
  type Holiday,
  type Info,
  type Preview,
  type Rule,
  type Saved,
  type Zone,
} from "./model";
import {
  Actions,
  Check,
  CodeBlock,
  DangerButton,
  ErrorText,
  Field,
  Fieldset,
  Hint,
  InlineField,
  Legend,
  LinkButton,
  OkText,
  OutlineButton,
  PrimaryButton,
  Row,
  Select,
  TextInput,
} from "./ui";

type Props = {
  initial: Saved | null; // null: a new schedule
  info: Info;
  zones: Zone[];
  defaultTimezone: string;
  /** The shared holiday list (a starting point, and what schedules with no list of their own still use). */
  sharedHolidays: DescribedHoliday[];
  /** The other saved schedules, whose holidays can be copied. */
  schedules: Saved[];
  onSaved: (saved: Saved) => void;
  onDeleted: (name: string) => void;
};

const PREVIEW_DELAY_MS = 300;

function toDraft(saved: Saved | null, defaultTimezone: string, shared: Holiday[]): Draft {
  if (!saved) return emptyDraft(defaultTimezone);
  const { name, description, timezone, observe_dst, times, business_hours, rule, skip_holidays, holidays } = saved;
  return {
    name,
    description,
    timezone,
    observe_dst,
    times: [...times],
    business_hours: business_hours ? { ...business_hours } : null,
    rule: JSON.parse(JSON.stringify(rule)),
    skip_holidays,
    // A schedule saved before holidays were per schedule used the shared list: it now starts as a copy of it.
    holidays: (holidays ?? (skip_holidays ? shared : [])).map(stripHoliday),
  };
}

export function ScheduleEditor({
  initial,
  info,
  zones,
  defaultTimezone,
  sharedHolidays,
  schedules,
  onSaved,
  onDeleted,
}: Props) {
  const existing = initial !== null;
  const [draft, setDraft] = useState<Draft>(() => toDraft(initial, defaultTimezone, sharedHolidays));
  const [month, setMonth] = useState<Month>(() => {
    const first =
      initial?.rule.type === "dates"
        ? (initial.rule.dates.find((d) => d >= today()) ?? initial.rule.dates[0])
        : undefined;
    return monthOf(first ?? today());
  });
  const [fetched, setFetched] = useState<{ key: string; preview: Preview } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [copied, setCopied] = useState(false);

  const readOnly = !info.can_edit;
  const issue = problem(draft, existing);
  const [holidayDays, setHolidayDays] = useState<{ date: string; name: string }[]>([]);
  const [editingHoliday, setEditingHoliday] = useState(false);
  // Mark the days this schedule skips on the visible weeks (calculated by the server from the holiday rules): its own
  // list, or the shared one while it has none of its own.
  const ownKey = JSON.stringify(draft.holidays);
  const noHolidays = !draft.skip_holidays || (draft.holidays ?? []).length === 0;
  useEffect(() => {
    if (noHolidays) return; // nothing to fetch; shownHolidays below is empty
    let current = true;
    const { start, end } = gridRange(month);
    api
      .expandHolidays(draft.holidays ?? [], start, end)
      .then((d) => current && setHolidayDays(d))
      .catch(() => current && setHolidayDays([]));
    return () => {
      current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [month, ownKey, noHolidays]);
  const shownHolidays = useMemo(() => (noHolidays ? [] : holidayDays), [noHolidays, holidayDays]);
  const holidaySet = useMemo(() => new Set(shownHolidays.map((d) => d.date)), [shownHolidays]);
  const holidayNames = useMemo(() => {
    const m = new Map<string, string[]>();
    for (const d of shownHolidays) m.set(d.date, [...(m.get(d.date) ?? []), d.name]);
    return m;
  }, [shownHolidays]);
  // Add holidays from another list, leaving out ones this schedule already has.
  const copyHolidays = (from: Holiday[]) => {
    const have = new Set((draft.holidays ?? []).map(holidayKey));
    const added = from.map(stripHoliday).filter((h) => !have.has(holidayKey(h)));
    change({ holidays: [...(draft.holidays ?? []), ...added] });
  };
  const rule = draft.rule;

  const change = (patch: Partial<Draft>) => {
    setDraft((d) => ({ ...d, ...patch }));
    setNotice(null);
  };
  const changeRule = (next: Rule) => change({ rule: next });

  // The run days and next runs, from the server, while the user edits (debounced; nothing is saved).
  const previewKey = JSON.stringify([draft, month]);
  const previewable = !problem({ ...draft, name: draft.name || "preview" }, true);
  // Never an answer for an earlier draft: a preview is shown only for the draft it was calculated from.
  const preview = previewable && fetched?.key === previewKey ? fetched.preview : null;
  useEffect(() => {
    if (!previewable) return;
    let current = true;
    const timer = setTimeout(() => {
      const { start, end } = gridRange(month);
      api
        .preview(draft, start, end)
        .then((p) => {
          if (!current) return;
          setFetched({ key: previewKey, preview: p });
          setError(null);
        })
        .catch((e: unknown) => {
          if (!current) return;
          setFetched(null);
          setError(e instanceof Error ? e.message : String(e));
        });
    }, PREVIEW_DELAY_MS);
    return () => {
      current = false;
      clearTimeout(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [previewKey]);

  const setTime = (i: number, value: string) =>
    change({ times: draft.times.map((t, j) => (j === i ? value : t)) });

  const save = async () => {
    setSaving(true);
    setError(null);
    try {
      const saved = await api.save(draft);
      setNotice(`Saved "${saved.name}". Dags that use it pick the change up at their next parse.`);
      onSaved(saved);
    } catch (e) {
      setError(e instanceof ApiError || e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const remove = async () => {
    if (!window.confirm(`Delete the schedule "${draft.name}"? Dags that use it will stop getting new runs.`))
      return;
    try {
      await api.remove(draft.name);
      onDeleted(draft.name);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(snippet(draft.name));
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch {
      /* clipboard not available: the code is on screen to select */
    }
  };

  const picked = rule.type === "dates" ? new Set(rule.dates) : undefined;
  const runs = new Set(preview?.run_days ?? []);

  return (
    <Box as="form" onSubmit={(e) => e.preventDefault()} aria-label="Schedule editor">
      <Row>
        <Field>
          Timetable name
          <TextInput
            value={draft.name}
            disabled={existing || readOnly}
            placeholder="e.g. month_end_close"
            onChange={(e) => change({ name: e.target.value.trim() })}
            aria-invalid={!existing && draft.name !== "" && !!issue?.startsWith("Name")}
          />
        </Field>
      </Row>
      <ZoneSelect
        zones={zones}
        value={draft.timezone}
        observeDst={draft.observe_dst}
        disabled={readOnly}
        onChange={(timezone, observe_dst) => change({ timezone, observe_dst })}
      />
      <Field>
        Description (optional)
        <TextInput
          value={draft.description}
          disabled={readOnly}
          onChange={(e) => change({ description: e.target.value })}
        />
      </Field>

      <Fieldset disabled={readOnly}>
        <Legend>Time of day</Legend>
        <InlineField>
          <Check
            type="checkbox"
            checked={draft.business_hours !== null}
            onChange={(e) =>
              change({
                business_hours: e.target.checked ? { ...DEFAULT_BUSINESS_HOURS } : null,
                times: draft.times.length ? draft.times : ["08:00"],
              })
            }
          />
          Run repeatedly during business hours
        </InlineField>
        {draft.business_hours ? (
          <BusinessHoursFields
            value={draft.business_hours}
            onChange={(business_hours) => change({ business_hours })}
          />
        ) : (
          <>
            {draft.times.map((t, i) => (
              <Box as="span" display="inline-flex" gap={1} mr={2.5} key={i}>
                <TextInput
                  type="time"
                  aria-label={`Time ${i + 1}`}
                  value={t}
                  onChange={(e) => setTime(i, e.target.value)}
                />
                {draft.times.length > 1 && (
                  <OutlineButton
                    type="button"
                    aria-label={`Remove time ${i + 1}`}
                    onClick={() => change({ times: draft.times.filter((_, j) => j !== i) })}
                  >
                    ×
                  </OutlineButton>
                )}
              </Box>
            ))}
            <LinkButton type="button" onClick={() => change({ times: [...draft.times, "12:00"] })}>
              + add a time
            </LinkButton>
          </>
        )}
      </Fieldset>

      <Fieldset disabled={readOnly}>
        <Legend>Which days</Legend>
        <Box display="flex" flexWrap="wrap" mb={2}>
          {(Object.keys(RULE_LABELS) as Rule["type"][]).map((type) => (
            <InlineField key={type}>
              <Check
                type="radio"
                name="rule"
                checked={rule.type === type}
                onChange={() => changeRule(ruleOfType(type, rule))}
              />
              {RULE_LABELS[type]}
            </InlineField>
          ))}
        </Box>

        {rule.type === "dates" && <Hint>Click days on the calendar below. {rule.dates.length} picked.</Hint>}
        {rule.type === "weekly" && (
          <>
            <NumberChips
              label="Days of the week"
              from={0}
              to={6}
              selected={rule.days}
              format={(n) => WEEKDAY_NAMES[n].slice(0, 3)}
              onChange={(days) => changeRule({ ...rule, days })}
            />
            <InlineField>
              every
              <TextInput
                type="number"
                min={1}
                max={52}
                aria-label="Every N weeks"
                value={rule.week_interval}
                onChange={(e) =>
                  changeRule({
                    ...rule,
                    week_interval: Math.max(1, Math.min(52, Number(e.target.value) || 1)),
                  })
                }
              />
              week(s)
            </InlineField>
          </>
        )}
        {rule.type === "monthly" && (
          <>
            <NumberChips
              label="Days of the month"
              from={1}
              to={31}
              selected={rule.days}
              onChange={(days) => changeRule({ ...rule, days })}
            />
            <InlineField>
              <Check
                type="checkbox"
                checked={rule.from_end}
                onChange={(e) => changeRule({ ...rule, from_end: e.target.checked })}
              />
              count from the end of the month (1 = last day)
            </InlineField>
          </>
        )}
        {rule.type === "business" && (
          <>
            <NumberChips
              label="Business day numbers"
              from={1}
              to={23}
              selected={rule.index}
              onChange={(index) => changeRule({ ...rule, index })}
            />
            <InlineField>
              <Check
                type="checkbox"
                checked={rule.from_end}
                onChange={(e) => changeRule({ ...rule, from_end: e.target.checked })}
              />
              count from the end of the month (1 = last business day)
            </InlineField>
          </>
        )}
        {(rule.type === "monthly" || rule.type === "business") && (
          <details>
            <summary>Only in some months{rule.months.length ? ` (${rule.months.length})` : " (all)"}</summary>
            <NumberChips
              label="Months"
              from={1}
              to={12}
              selected={rule.months}
              format={(n) => MONTH_NAMES[n - 1].slice(0, 3)}
              onChange={(months) => changeRule({ ...rule, months })}
            />
          </details>
        )}
      </Fieldset>

      <InlineField>
        <Check
          type="checkbox"
          checked={draft.skip_holidays}
          disabled={readOnly}
          onChange={(e) => change({ skip_holidays: e.target.checked })}
        />
        Skip holidays
      </InlineField>

      {draft.skip_holidays && (
        <Fieldset>
          <Legend>Holidays this schedule skips</Legend>
          <Hint>
            Holidays here can be any days to leave out, not only public holidays: company shutdowns, freezes,
            blackout or audit days. Add a one-time date for a single day. Each schedule has its own list, and
            with none listed every day the schedule would run still runs.
          </Hint>
          <HolidayList
            label="Holidays this schedule skips"
            list={draft.holidays ?? []}
            onChange={(next) => change({ holidays: next })}
            readOnly={readOnly}
            known={sharedHolidays}
            onEditingChange={setEditingHoliday}
          />
          {!readOnly && schedules.some((x) => x.name !== draft.name) && (
            <InlineField>
              Copy holidays from
              <Select
                aria-label="Copy holidays from"
                value=""
                onChange={(e) => {
                  const other = schedules.find((x) => x.name === e.target.value);
                  if (other) copyHolidays(other.holidays ?? sharedHolidays);
                }}
              >
                <option value="">choose...</option>
                {schedules
                  .filter((x) => x.name !== draft.name)
                  .map((x) => (
                    <option key={x.name} value={x.name}>
                      {x.name} ({(x.holidays ?? sharedHolidays).length})
                    </option>
                  ))}
              </Select>
            </InlineField>
          )}
        </Fieldset>
      )}

      <Calendar
        month={month}
        onMonth={setMonth}
        picked={picked}
        runs={rule.type === "dates" ? undefined : runs}
        holidays={holidaySet}
        holidayNames={holidayNames}
        onToggle={
          !readOnly && rule.type === "dates"
            ? (day) => changeRule({ type: "dates", dates: toggleDay(rule.dates, day) })
            : undefined
        }
        onBulk={
          !readOnly && rule.type === "dates"
            ? (days, on) => changeRule({ type: "dates", dates: setDays(rule.dates, days, on) })
            : undefined
        }
      />

      <Box as="section" aria-label="Next runs">
        <Heading as="h4" size="sm" mt={3.5} mb={1}>
          Next runs
        </Heading>
        {preview ? (
          <>
            <Text>{preview.description_text}</Text>
            <Box as="ol" ps={5} listStyleType="decimal">
              {preview.next_runs.map((r) => (
                <li key={r}>{r.replace("T", " ")}</li>
              ))}
            </Box>
            {preview.next_runs.length === 0 && <Hint>No further runs.</Hint>}
          </>
        ) : (
          <Hint>{issue ? issue : "Calculating..."}</Hint>
        )}
      </Box>

      <Box as="section" aria-label="Code">
        <Heading as="h4" size="sm" mt={3.5} mb={1}>
          Use it in a Dag
        </Heading>
        <CodeBlock>{snippet(draft.name)}</CodeBlock>
        <LinkButton type="button" onClick={copy}>
          {copied ? "Copied" : "Copy"}
        </LinkButton>
      </Box>

      {error && <ErrorText role="alert">{error}</ErrorText>}
      {notice && <OkText role="status">{notice}</OkText>}

      <Actions>
        <PrimaryButton type="button" disabled={readOnly || saving || issue !== null || editingHoliday} onClick={save}>
          {saving ? "Saving..." : existing ? "Save changes" : "Create schedule"}
        </PrimaryButton>
        {existing && (
          <DangerButton type="button" disabled={readOnly} onClick={remove}>
            Delete
          </DangerButton>
        )}
        {issue && !readOnly && <Hint as="span">{issue}</Hint>}
      </Actions>
    </Box>
  );
}

function BusinessHoursFields({
  value,
  onChange,
}: {
  value: BusinessHours;
  onChange: (next: BusinessHours) => void;
}) {
  const times = businessHourTimes(value);
  const valid = value.start < value.end && value.every_minutes >= 5;
  return (
    <Box>
      <Row>
        <Field>
          From
          <TextInput
            type="time"
            aria-label="Business hours from"
            value={value.start}
            onChange={(e) => onChange({ ...value, start: e.target.value })}
          />
        </Field>
        <Field>
          To
          <TextInput
            type="time"
            aria-label="Business hours to"
            value={value.end}
            onChange={(e) => onChange({ ...value, end: e.target.value })}
          />
        </Field>
        <Field>
          Every (minutes)
          <TextInput
            type="number"
            min={5}
            max={720}
            step={5}
            aria-label="Every N minutes"
            value={value.every_minutes}
            onChange={(e) => onChange({ ...value, every_minutes: Number.parseInt(e.target.value, 10) || 0 })}
          />
        </Field>
      </Row>
      {valid && (
        <Hint>
          {times.length} run{times.length === 1 ? "" : "s"} a day:{" "}
          {times.length > 8
            ? `${times.slice(0, 4).join(", ")}, ... ${times[times.length - 1]}`
            : times.join(", ")}
        </Hint>
      )}
    </Box>
  );
}
