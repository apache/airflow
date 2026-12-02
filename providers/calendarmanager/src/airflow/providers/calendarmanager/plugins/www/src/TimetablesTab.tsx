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
import type { DagUse, Info, Usage } from "./model";

type Props = { info: Info; onEdit: (name: string) => void; onDeleted: (names: string[]) => void };

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

/** A Dag's page in the Airflow UI, relative to Airflow's <base href> so it works under any base path. */
function DagLinks({ dags, hidden }: { dags: DagUse[]; hidden: number }) {
  if (dags.length === 0 && hidden === 0) return <span className="asc-hint">no Dag</span>;
  return (
    <span className="asc-dags">
      {dags.map((d) => (
        <a
          key={d.dag_id}
          href={`dags/${encodeURIComponent(d.dag_id)}`}
          title={d.is_paused ? "paused" : "active"}
        >
          {d.dag_id}
          {d.is_paused && <small> (paused)</small>}
        </a>
      ))}
      {hidden > 0 && <span className="asc-hint">{plural(hidden, "Dag")} you cannot see</span>}
    </span>
  );
}

/**
 * Every saved timetable, the Dags that use it, and deleting them (one or several at once, after a confirmation that
 * names the Dags affected). Also lists Dags that name a timetable that is not saved, and Dags using the timetables
 * defined in code (which are changed in the Dag file, not here).
 */
export function TimetablesTab({ info, onEdit, onDeleted }: Props) {
  const [usage, setUsage] = useState<Usage | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [picked, setPicked] = useState<Set<string>>(new Set());
  const [confirming, setConfirming] = useState<string[] | null>(null);
  const [busy, setBusy] = useState(false);
  const [version, setVersion] = useState(0); // bumped to load the list again (Refresh, after a delete)
  const readOnly = !info.can_edit;
  const reload = () => setVersion((n) => n + 1);

  useEffect(() => {
    let current = true; // an answer that arrives after this effect was replaced is ignored
    api
      .usage()
      .then((u) => {
        if (!current) return;
        setUsage(u);
        setError(null);
      })
      .catch((e: unknown) => current && setError(e instanceof Error ? e.message : String(e)));
    return () => {
      current = false;
    };
  }, [version]);

  if (!usage)
    return error ? (
      <p role="alert" className="asc-error">
        {error}
      </p>
    ) : (
      <p>Loading...</p>
    );

  const all = usage.timetables.map((t) => t.name);
  const toggle = (name: string) =>
    setPicked((s) => {
      const next = new Set(s);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });

  const remove = async (names: string[]) => {
    setBusy(true);
    setError(null);
    try {
      const { deleted } = await api.removeMany(names);
      setNotice(`Deleted ${deleted.join(", ")}.`);
      setPicked(new Set());
      setConfirming(null);
      onDeleted(deleted);
      reload();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const inUse = (confirming ?? [])
    .map((n) => usage.timetables.find((t) => t.name === n)!)
    .filter((t) => t && t.dags.length + t.hidden_dags > 0);

  return (
    <div className="asc-timetables">
      <p className="asc-hint">
        Every timetable saved on this page and the Dags that use it. Deleting one leaves its Dags loading,
        with no new runs until a timetable with the same name is saved again.
      </p>
      {usage.usage_error && (
        <p role="note" className="asc-warn">
          {usage.usage_error}
        </p>
      )}

      <div className="asc-actions">
        <button
          type="button"
          className="asc-danger"
          disabled={readOnly || picked.size === 0 || busy}
          onClick={() => {
            setNotice(null);
            setConfirming([...picked].sort());
          }}
        >
          Delete selected ({picked.size})
        </button>
        <button type="button" onClick={reload} disabled={busy}>
          Refresh
        </button>
      </div>

      {confirming && (
        <div role="alertdialog" aria-label="Confirm delete" className="asc-warn">
          <p>
            <strong>
              Delete {plural(confirming.length, "timetable")}: {confirming.join(", ")}?
            </strong>{" "}
            This cannot be undone.
          </p>
          {inUse.length > 0 ? (
            <ul>
              {inUse.map((t) => (
                <li key={t.name}>
                  {t.name} is used by {plural(t.dags.length + t.hidden_dags, "Dag")}
                  {t.dags.length > 0 && `: ${t.dags.map((d) => d.dag_id).join(", ")}`}. They will get no new
                  runs.
                </li>
              ))}
            </ul>
          ) : (
            <p>No Dag uses {confirming.length === 1 ? "it" : "them"}.</p>
          )}
          <div className="asc-actions">
            <button
              type="button"
              className="asc-danger"
              disabled={busy}
              onClick={() => void remove(confirming)}
            >
              {busy ? "Deleting..." : `Delete ${plural(confirming.length, "timetable")}`}
            </button>
            <button type="button" disabled={busy} onClick={() => setConfirming(null)}>
              Cancel
            </button>
          </div>
        </div>
      )}
      {error && (
        <p role="alert" className="asc-error">
          {error}
        </p>
      )}
      {notice && (
        <p role="status" className="asc-ok">
          {notice}
        </p>
      )}

      <table className="asc-table" aria-label="Saved timetables">
        <thead>
          <tr>
            <th>
              <input
                type="checkbox"
                aria-label="Select all timetables"
                disabled={readOnly || all.length === 0}
                checked={all.length > 0 && picked.size === all.length}
                onChange={(e) => setPicked(e.target.checked ? new Set(all) : new Set())}
              />
            </th>
            <th>Timetable</th>
            <th>Runs</th>
            <th>Used by</th>
            <th>Updated</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {usage.timetables.length === 0 && (
            <tr>
              <td colSpan={6} className="asc-hint">
                No saved timetables.
              </td>
            </tr>
          )}
          {usage.timetables.map((t) => (
            <tr key={t.name}>
              <td>
                <input
                  type="checkbox"
                  aria-label={`Select ${t.name}`}
                  disabled={readOnly}
                  checked={picked.has(t.name)}
                  onChange={() => toggle(t.name)}
                />
              </td>
              <td>
                <strong>{t.name}</strong>
                {t.description && (
                  <div>
                    <small>{t.description}</small>
                  </div>
                )}
              </td>
              <td>
                <small>{t.description_text}</small>
              </td>
              <td>
                <DagLinks dags={t.dags} hidden={t.hidden_dags} />
              </td>
              <td>
                <small>
                  {t.updated_at ? `${t.updated_at.slice(0, 16).replace("T", " ")} UTC` : "-"}
                  {t.updated_by && (
                    <>
                      <br />
                      {t.updated_by}
                    </>
                  )}
                </small>
              </td>
              <td className="asc-row-actions">
                <button type="button" aria-label={`Edit ${t.name}`} onClick={() => onEdit(t.name)}>
                  Edit
                </button>
                <button
                  type="button"
                  className="asc-danger"
                  aria-label={`Delete ${t.name}`}
                  disabled={readOnly || busy}
                  onClick={() => {
                    setNotice(null);
                    setConfirming([t.name]);
                  }}
                >
                  Delete
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>

      {usage.missing.length > 0 && (
        <>
          <h3>Dags naming a timetable that is not saved</h3>
          <p className="asc-hint">
            These Dags load but get no runs. Save a timetable with that name, or change the Dag.
          </p>
          <table className="asc-table" aria-label="Missing timetables">
            <thead>
              <tr>
                <th>Timetable</th>
                <th>Named by</th>
              </tr>
            </thead>
            <tbody>
              {usage.missing.map((m) => (
                <tr key={m.name}>
                  <td>{m.name}</td>
                  <td>
                    <DagLinks dags={m.dags} hidden={m.hidden_dags} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}

      <h3>Timetables defined in Dag code</h3>
      {!usage.code_listed ? (
        <p className="asc-hint">Listed on Airflow 3.2 and later, which records each Dag's timetable class.</p>
      ) : usage.code.length === 0 ? (
        <p className="asc-hint">No Dag uses WeekDayTimetable, ValidDayTimetable or BusinessDayTimetable.</p>
      ) : (
        <>
          <p className="asc-hint">Set in the Dag file, so changed there, not here.</p>
          <table className="asc-table" aria-label="Timetables in code">
            <thead>
              <tr>
                <th>Dag</th>
                <th>Timetable</th>
                <th>Runs</th>
              </tr>
            </thead>
            <tbody>
              {usage.code.map((d) => (
                <tr key={d.dag_id}>
                  <td>
                    <DagLinks dags={[d]} hidden={0} />
                  </td>
                  <td>{d.timetable}</td>
                  <td>
                    <small>{d.summary}</small>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  );
}
