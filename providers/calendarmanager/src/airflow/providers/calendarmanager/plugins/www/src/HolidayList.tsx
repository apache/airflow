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

import { HolidayForm } from "./HolidayForm";
import { api } from "./api";
import { today } from "./dates";
import { holidayKey, type CatalogHoliday, type DescribedHoliday, type Holiday, type HolidayDay } from "./model";
import { Actions, Hint, InlineField, OutlineButton, Select } from "./ui";

type Props = {
  list: Holiday[];
  onChange: (next: Holiday[]) => void;
  readOnly: boolean;
  /** Holidays whose description is already known (saved ones); others are described by the server. */
  known?: DescribedHoliday[];
  /** Tells the parent whether a holiday is being added or edited (so it can hold its Save button). */
  onEditingChange?: (editing: boolean) => void;
  label?: string;
};

export const stripHoliday = (h: Holiday): Holiday => ({ name: h.name, rule: h.rule });

/** A list of holidays you can add to, edit and remove from. Used for the shared list and for one schedule's own list. */
export function HolidayList({ list, onChange, readOnly, known = [], onEditingChange, label = "Holidays" }: Props) {
  const [editing, setEditing] = useState<number | "new" | null>(null);
  const [catalog, setCatalog] = useState<CatalogHoliday[]>([]);
  const [upcoming, setUpcoming] = useState<HolidayDay[]>([]);
  const [fetched, setFetched] = useState<Map<string, DescribedHoliday>>(() => new Map());

  const startEditing = (e: number | "new" | null) => {
    setEditing(e);
    onEditingChange?.(e !== null);
  };

  // How each holiday's day is found: from the known list and the catalog, or asked of the server for new ones.
  const described = useMemo(() => {
    const map = new Map<string, DescribedHoliday>(fetched);
    for (const h of [...catalog, ...known]) map.set(holidayKey(stripHoliday(h)), h);
    return map;
  }, [known, catalog, fetched]);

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

  // The "next date" column, calculated by the server for the list as edited.
  const listKey = JSON.stringify(list);
  useEffect(() => {
    let current = true;
    const from = today();
    const until = `${Number(from.slice(0, 4)) + 2}${from.slice(4)}`;
    api
      .expandHolidays(list, from, until)
      .then((ahead) => current && setUpcoming(ahead))
      .catch(() => current && setUpcoming([]));
    return () => {
      current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [listKey]);

  const nextDate = (h: Holiday) => upcoming.find((d) => d.name === h.name)?.date;
  const regions = [...new Set(catalog.map((c) => c.region))];
  const inList = new Set(list.map(holidayKey));

  return (
    <Box>
      <Table.Root size="sm" my={2} aria-label={label}>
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
                    onClick={() => startEditing(i)}
                  >
                    Edit
                  </OutlineButton>
                  <OutlineButton
                    type="button"
                    disabled={readOnly}
                    aria-label={`Remove ${h.name}`}
                    onClick={() => onChange(list.filter((_, j) => j !== i))}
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
          onCancel={() => startEditing(null)}
          onDone={(h) => {
            onChange(editing === "new" ? [...list, h] : list.map((x, j) => (j === editing ? h : x)));
            startEditing(null);
          }}
        />
      ) : (
        <Actions>
          <OutlineButton type="button" disabled={readOnly} onClick={() => startEditing("new")}>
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
                  if (picked && !inList.has(holidayKey(stripHoliday(picked)))) onChange([...list, stripHoliday(picked)]);
                }}
              >
                <option value="">choose...</option>
                {regions.map((r) => (
                  <optgroup key={r} label={r}>
                    {catalog.map((c, i) =>
                      c.region === r ? (
                        <option key={i} value={i} disabled={inList.has(holidayKey(stripHoliday(c)))}>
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
    </Box>
  );
}
