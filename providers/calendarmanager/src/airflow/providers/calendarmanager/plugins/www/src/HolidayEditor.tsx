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
import { Badge, Box, Table } from "@chakra-ui/react";
import { useEffect, useMemo, useState } from "react";

import { Calendar } from "./Calendar";
import { HolidayForm } from "./HolidayForm";
import { api } from "./api";
import { gridRange, monthOf, today, type Month } from "./dates";
import {
  holidayKey,
  type CatalogHoliday,
  type DescribedHoliday,
  type Holiday,
  type HolidayDay,
  type Info,
} from "./model";
import { Actions, ErrorText, Hint, InlineField, OkText, OutlineButton, PrimaryButton, Select } from "./ui";

type Props = { info: Info; saved: DescribedHoliday[]; onSaved: (holidays: DescribedHoliday[]) => void };

const strip = (h: Holiday): Holiday => ({ name: h.name, rule: h.rule });

/**
 * The holiday list: each holiday says whether it is a fixed date or calculated, and how. The list is blank until someone
 * adds holidays; then schedules that skip holidays skip these days. Nothing is saved until "Save holidays".
 */
export function HolidayEditor({ info, saved, onSaved }: Props) {
  const [list, setList] = useState<Holiday[]>(saved.map(strip));
  const [editing, setEditing] = useState<number | "new" | null>(null);
  const [catalog, setCatalog] = useState<CatalogHoliday[]>([]);
  const [month, setMonth] = useState<Month>(() => monthOf(today()));
  const [days, setDays] = useState<HolidayDay[]>([]);
  const [upcoming, setUpcoming] = useState<HolidayDay[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const readOnly = !info.can_edit;
  const dirty = JSON.stringify(list) !== JSON.stringify(saved.map(strip));
  const [fetched, setFetched] = useState<Map<string, DescribedHoliday>>(() => new Map());
  // How each holiday's day is found: from the saved list and the catalog, or asked of the server for new ones.
  const described = useMemo(() => {
    const known = new Map<string, DescribedHoliday>(fetched);
    for (const h of [...catalog, ...saved]) known.set(holidayKey(strip(h)), h);
    return known;
  }, [saved, catalog, fetched]);

  useEffect(() => {
    api
      .catalog()
      .then(setCatalog)
      .catch(() => setCatalog([]));
  }, []);

  const missingKey = JSON.stringify(list.filter((h) => !described.has(holidayKey(h))));
  useEffect(() => {
    const missing: Holiday[] = JSON.parse(missingKey);
    let current = true;
    for (const h of missing) {
      api
        .describeHoliday(h)
        .then(
          (d) =>
            current && setFetched((m) => new Map(m).set(holidayKey(h), { ...h, kind: d.kind, how: d.how })),
        )
        .catch(() => undefined);
    }
    return () => {
      current = false;
    };
  }, [missingKey]);

  // The calendar and the "next date" column show the list being edited, calculated by the server.
  const listKey = JSON.stringify([list, month]);
  useEffect(() => {
    let current = true;
    const { start, end } = gridRange(month);
    const from = today();
    const until = `${Number(from.slice(0, 4)) + 2}${from.slice(4)}`;
    Promise.all([api.expandHolidays(list, start, end), api.expandHolidays(list, from, until)])
      .then(([inMonth, ahead]) => current && (setDays(inMonth), setUpcoming(ahead)))
      .catch(() => current && (setDays([]), setUpcoming([])));
    return () => {
      current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [listKey]);

  const edit = (next: Holiday[]) => {
    setList(next);
    setNotice(null);
  };

  const save = async () => {
    setSaving(true);
    setError(null);
    try {
      const result = await api.saveHolidays(list);
      onSaved(result);
      setList(result.map(strip));
      const n = result.length;
      setNotice(
        n
          ? `Saved ${n} holiday${n === 1 ? "" : "s"}.`
          : "No holidays: every Monday-Friday is a business day.",
      );
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const nextDate = (h: Holiday) => upcoming.find((d) => d.name === h.name)?.date;
  const regions = [...new Set(catalog.map((c) => c.region))];
  const inList = new Set(list.map(holidayKey));
  const names = new Map<string, string[]>();
  for (const d of days) names.set(d.date, [...(names.get(d.date) ?? []), d.name]);

  return (
    <Box>
      <Hint>
        Holidays are blank until you add them; with none, every Monday-Friday is a business day. Schedules
        that skip holidays skip these days. Each holiday is a rule, so it never runs out.
      </Hint>

      <Table.Root size="sm" my={2} aria-label="Holidays">
        <Table.Header>
          <Table.Row>
            <Table.ColumnHeader>Holiday</Table.ColumnHeader>
            <Table.ColumnHeader>Type</Table.ColumnHeader>
            <Table.ColumnHeader>How its day is found</Table.ColumnHeader>
            <Table.ColumnHeader>Next</Table.ColumnHeader>
            <Table.ColumnHeader />
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {list.length === 0 && (
            <Table.Row>
              <Table.Cell color="fg.muted" colSpan={5}>
                No holidays.
              </Table.Cell>
            </Table.Row>
          )}
          {list.map((h, i) => {
            const d = described.get(holidayKey(h));
            return (
              <Table.Row key={`${i}-${holidayKey(h)}`}>
                <Table.Cell>{h.name}</Table.Cell>
                <Table.Cell>
                  <Badge size="sm" variant="outline">
                    {d?.kind ??
                      (h.rule.type === "fixed"
                        ? "Fixed date"
                        : h.rule.type === "date"
                          ? "One-time"
                          : "Calculated")}
                  </Badge>
                </Table.Cell>
                <Table.Cell>{d?.how ?? <Hint as="span">...</Hint>}</Table.Cell>
                <Table.Cell>{nextDate(h) ?? "-"}</Table.Cell>
                <Table.Cell whiteSpace="nowrap">
                  <OutlineButton
                    type="button"
                    disabled={readOnly}
                    aria-label={`Edit ${h.name}`}
                    onClick={() => setEditing(i)}
                  >
                    Edit
                  </OutlineButton>
                  <OutlineButton
                    type="button"
                    disabled={readOnly}
                    aria-label={`Remove ${h.name}`}
                    onClick={() => edit(list.filter((_, j) => j !== i))}
                  >
                    Remove
                  </OutlineButton>
                </Table.Cell>
              </Table.Row>
            );
          })}
        </Table.Body>
      </Table.Root>

      {editing !== null ? (
        <HolidayForm
          key={String(editing)}
          initial={editing === "new" ? null : list[editing]}
          onCancel={() => setEditing(null)}
          onDone={(h) => {
            edit(editing === "new" ? [...list, h] : list.map((x, j) => (j === editing ? h : x)));
            setEditing(null);
          }}
        />
      ) : (
        <Actions>
          <OutlineButton type="button" disabled={readOnly} onClick={() => setEditing("new")}>
            + Add a holiday
          </OutlineButton>
          {catalog.length > 0 && (
            <InlineField>
              or add a common one:
              <Select
                aria-label="Add a common holiday"
                disabled={readOnly}
                value=""
                onChange={(e) => {
                  const picked = catalog[Number(e.target.value)];
                  if (picked && !inList.has(holidayKey(strip(picked)))) edit([...list, strip(picked)]);
                }}
              >
                <option value="">choose...</option>
                {regions.map((r) => (
                  <optgroup key={r} label={r}>
                    {catalog.map((c, i) =>
                      c.region === r ? (
                        <option key={i} value={i} disabled={inList.has(holidayKey(strip(c)))}>
                          {c.name}: {c.how.replace(/^(Fixed date|Calculated[^:]*): /, "")}
                        </option>
                      ) : null,
                    )}
                  </optgroup>
                ))}
              </Select>
            </InlineField>
          )}
        </Actions>
      )}

      <Calendar
        month={month}
        onMonth={setMonth}
        holidays={new Set(days.map((d) => d.date))}
        holidayNames={names}
      />

      {error && <ErrorText role="alert">{error}</ErrorText>}
      {notice && <OkText role="status">{notice}</OkText>}
      <Actions>
        <PrimaryButton
          type="button"
          disabled={readOnly || saving || !dirty || editing !== null}
          onClick={save}
        >
          {saving ? "Saving..." : "Save holidays"}
        </PrimaryButton>
        <OutlineButton type="button" disabled={readOnly || list.length === 0} onClick={() => edit([])}>
          Clear all
        </OutlineButton>
        <OutlineButton type="button" disabled={!dirty} onClick={() => edit(saved.map(strip))}>
          Undo changes
        </OutlineButton>
      </Actions>
    </Box>
  );
}
