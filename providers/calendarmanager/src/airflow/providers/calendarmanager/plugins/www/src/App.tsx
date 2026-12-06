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
import { Box, Grid, Heading, Tabs, chakra } from "@chakra-ui/react";
import { useEffect, useState } from "react";

import { HolidayEditor } from "./HolidayEditor";
import { ScheduleEditor } from "./ScheduleEditor";
import { TimetablesTab } from "./TimetablesTab";
import { api } from "./api";
import { defaultZone, type DescribedHoliday, type Info, type Saved, type Zone } from "./model";
import { ErrorText, Hint, Note, OutlineButton, Page, PrimaryButton } from "./ui";

type Tab = "schedules" | "holidays" | "timetables";
const NEW = "__new__";

/** A saved schedule in the list: a card that is also a button. */
const ScheduleCard = chakra("button", {
  base: {
    width: "100%",
    textAlign: "left",
    display: "flex",
    flexDirection: "column",
    gap: 0.5,
    px: 3,
    py: 2,
    cursor: "pointer",
    bg: "bg.subtle",
    borderWidth: "1px",
    borderColor: "border",
    borderRadius: "l3",
    _hover: { bg: "bg.muted" },
    _focusVisible: { outline: "2px solid", outlineColor: "brand.focusRing" },
    "&[aria-current=true]": {
      borderColor: "brand.solid",
      bg: "brand.subtle",
      boxShadow: "inset 3px 0 0 var(--chakra-colors-brand-solid)",
    },
  },
});

export function App() {
  const [info, setInfo] = useState<Info | null>(null);
  const [schedules, setSchedules] = useState<Saved[]>([]);
  const [holidays, setHolidays] = useState<DescribedHoliday[]>([]);
  const [zones, setZones] = useState<Zone[]>([]);
  const [tab, setTab] = useState<Tab>("schedules");
  const [selected, setSelected] = useState<string | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [attempt, setAttempt] = useState(0); // "Try again" loads everything once more

  useEffect(() => {
    let current = true; // an answer that arrives after this effect was replaced is ignored
    Promise.all([api.info(), api.list(), api.holidays(), api.zones()])
      .then(([i, s, h, z]) => {
        if (!current) return;
        setInfo(i);
        setSchedules(s);
        setHolidays(h);
        setZones(z);
        setLoadError(null);
      })
      .catch((e: unknown) => current && setLoadError(e instanceof Error ? e.message : String(e)));
    return () => {
      current = false;
    };
  }, [attempt]);

  if (loadError) {
    return (
      <Page>
        <ErrorText role="alert">Could not load the schedules: {loadError}</ErrorText>
        <OutlineButton type="button" onClick={() => setAttempt((n) => n + 1)}>
          Try again
        </OutlineButton>
      </Page>
    );
  }
  if (!info)
    return (
      <Page>
        <Hint>Loading...</Hint>
      </Page>
    );

  const current = selected && selected !== NEW ? (schedules.find((s) => s.name === selected) ?? null) : null;

  return (
    <Page>
      <Heading as="h2" size="xl" mb={1}>
        Timetable designer
      </Heading>
      <Hint>
        Name a schedule, pick its days and times, and use the name in a Dag. Signed in as {info.user}
        {info.can_edit ? "." : ", read-only: editing needs permission to edit Airflow Variables."}
      </Hint>
      {!info.shared_storage && (
        <Note role="note">
          Schedules are saved in {info.stored_in}. The scheduler and Dag processor must read the same
          directory: set [calendarmanager] data_dir to a volume that all Airflow components mount, or store
          them in the Airflow database (leave [calendarmanager] store unset).
        </Note>
      )}
      <Tabs.Root
        value={tab}
        onValueChange={(e) => setTab(e.value as Tab)}
        variant="line"
        colorPalette="brand"
        my={3}
      >
        <Tabs.List>
          {(["schedules", "holidays", "timetables"] as Tab[]).map((t) => (
            <Tabs.Trigger key={t} value={t}>
              {t === "schedules"
                ? `Schedules (${schedules.length})`
                : t === "holidays"
                  ? `Holidays (${holidays.length})`
                  : "All timetables"}
            </Tabs.Trigger>
          ))}
        </Tabs.List>
      </Tabs.Root>

      {tab === "schedules" ? (
        <Grid templateColumns={{ base: "1fr", md: "260px 1fr" }} gap={5} alignItems="start">
          <Box as="nav" aria-label="Saved schedules">
            <PrimaryButton type="button" disabled={!info.can_edit} onClick={() => setSelected(NEW)}>
              + New schedule
            </PrimaryButton>
            {schedules.length === 0 && <Hint>No schedules yet.</Hint>}
            <Box
              as="ul"
              listStyleType="none"
              m={0}
              mt={2}
              p={0}
              display="flex"
              flexDirection="column"
              gap={1.5}
            >
              {schedules.map((s) => (
                <li key={s.name}>
                  <ScheduleCard
                    type="button"
                    aria-current={selected === s.name}
                    onClick={() => setSelected(s.name)}
                  >
                    <strong>{s.name}</strong>
                    <Box as="small" color="fg.muted">
                      {s.description_text}
                    </Box>
                  </ScheduleCard>
                </li>
              ))}
            </Box>
          </Box>
          <Box>
            {selected === null ? (
              <Hint>Choose a schedule, or create a new one.</Hint>
            ) : (
              <ScheduleEditor
                key={selected}
                initial={current}
                info={info}
                zones={zones}
                defaultTimezone={defaultZone(zones)}
                holidayCount={holidays.length}
                onSaved={(saved) => {
                  setSchedules((all) =>
                    [...all.filter((s) => s.name !== saved.name), saved].sort((a, b) =>
                      a.name.localeCompare(b.name),
                    ),
                  );
                  setSelected(saved.name);
                }}
                onDeleted={(name) => {
                  setSchedules((all) => all.filter((s) => s.name !== name));
                  setSelected(null);
                }}
              />
            )}
          </Box>
        </Grid>
      ) : tab === "holidays" ? (
        <HolidayEditor info={info} saved={holidays} onSaved={setHolidays} />
      ) : (
        <TimetablesTab
          info={info}
          onEdit={(name) => {
            setSelected(name);
            setTab("schedules");
          }}
          onDeleted={(names) => {
            setSchedules((all) => all.filter((s) => !names.includes(s.name)));
            setSelected((current) => (current && names.includes(current) ? null : current));
          }}
        />
      )}
    </Page>
  );
}
