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

import { HolidayEditor } from "./HolidayEditor";
import { ScheduleEditor } from "./ScheduleEditor";
import { TimetablesTab } from "./TimetablesTab";
import { api } from "./api";
import { defaultZone, type DescribedHoliday, type Info, type Saved, type Zone } from "./model";
import "./styles.css";

type Tab = "schedules" | "holidays" | "timetables";
const NEW = "__new__";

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
      <div className="asc-app">
        <p role="alert" className="asc-error">
          Could not load the schedules: {loadError}
        </p>
        <button type="button" onClick={() => setAttempt((n) => n + 1)}>
          Try again
        </button>
      </div>
    );
  }
  if (!info)
    return (
      <div className="asc-app">
        <p>Loading...</p>
      </div>
    );

  const current = selected && selected !== NEW ? (schedules.find((s) => s.name === selected) ?? null) : null;

  return (
    <div className="asc-app">
      <h2>Timetable designer</h2>
      <p className="asc-hint">
        Name a schedule, pick its days and times, and use the name in a Dag. Signed in as {info.user}
        {info.can_edit ? "." : ", read-only: editing needs permission to edit Airflow Variables."}
      </p>
      {!info.shared_storage && (
        <p role="note" className="asc-warn">
          Schedules are saved in {info.stored_in}. The scheduler and Dag processor must read the same
          directory: set [calendarmanager] data_dir to a volume that all Airflow components mount, or store
          them in the Airflow database (leave [calendarmanager] store unset).
        </p>
      )}
      <div className="asc-tabs" role="tablist">
        {(["schedules", "holidays", "timetables"] as Tab[]).map((t) => (
          <button
            key={t}
            role="tab"
            type="button"
            aria-selected={tab === t}
            className={tab === t ? "asc-on" : ""}
            onClick={() => setTab(t)}
          >
            {t === "schedules"
              ? `Schedules (${schedules.length})`
              : t === "holidays"
                ? `Holidays (${holidays.length})`
                : "All timetables"}
          </button>
        ))}
      </div>

      {tab === "schedules" ? (
        <div className="asc-split">
          <nav className="asc-list" aria-label="Saved schedules">
            <button
              type="button"
              className="asc-primary"
              disabled={!info.can_edit}
              onClick={() => setSelected(NEW)}
            >
              + New schedule
            </button>
            {schedules.length === 0 && <p className="asc-hint">No schedules yet.</p>}
            <ul>
              {schedules.map((s) => (
                <li key={s.name}>
                  <button
                    type="button"
                    className={selected === s.name ? "asc-item asc-on" : "asc-item"}
                    onClick={() => setSelected(s.name)}
                  >
                    <strong>{s.name}</strong>
                    <small>{s.description_text}</small>
                  </button>
                </li>
              ))}
            </ul>
          </nav>
          <div className="asc-main">
            {selected === null ? (
              <p className="asc-hint">Choose a schedule, or create a new one.</p>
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
          </div>
        </div>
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
    </div>
  );
}
