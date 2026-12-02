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
import { Box, Heading, Link, Table, Text } from "@chakra-ui/react";
import { useEffect, useState } from "react";

import { api } from "./api";
import type { DagUse, Info, Usage } from "./model";
import { Actions, Check, DangerButton, ErrorText, Hint, Note, OkText, OutlineButton } from "./ui";

type Props = { info: Info; onEdit: (name: string) => void; onDeleted: (names: string[]) => void };

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

/** A Dag's page in the Airflow UI, relative to Airflow's <base href> so it works under any base path. */
function DagLinks({ dags, hidden }: { dags: DagUse[]; hidden: number }) {
  if (dags.length === 0 && hidden === 0) return <Hint as="span">no Dag</Hint>;
  return (
    <Box as="span" display="inline-flex" flexWrap="wrap" gap="4px 10px">
      {dags.map((d) => (
        <Link
          color="fg.info"
          fontWeight="medium"
          key={d.dag_id}
          href={`dags/${encodeURIComponent(d.dag_id)}`}
          title={d.is_paused ? "paused" : "active"}
        >
          {d.dag_id}
          {d.is_paused && <small> (paused)</small>}
        </Link>
      ))}
      {hidden > 0 && <Hint as="span">{plural(hidden, "Dag")} you cannot see</Hint>}
    </Box>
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

  if (!usage) return error ? <ErrorText role="alert">{error}</ErrorText> : <Text>Loading...</Text>;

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
    <Box>
      <Hint>
        Every timetable saved on this page and the Dags that use it. Deleting one leaves its Dags loading,
        with no new runs until a timetable with the same name is saved again.
      </Hint>
      {usage.usage_error && <Note role="note">{usage.usage_error}</Note>}

      <Actions>
        <DangerButton
          type="button"
          disabled={readOnly || picked.size === 0 || busy}
          onClick={() => {
            setNotice(null);
            setConfirming([...picked].sort());
          }}
        >
          Delete selected ({picked.size})
        </DangerButton>
        <OutlineButton type="button" onClick={reload} disabled={busy}>
          Refresh
        </OutlineButton>
      </Actions>

      {confirming && (
        <Note as="div" role="alertdialog" aria-label="Confirm delete">
          <Text>
            <strong>
              Delete {plural(confirming.length, "timetable")}: {confirming.join(", ")}?
            </strong>{" "}
            This cannot be undone.
          </Text>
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
            <Text>No Dag uses {confirming.length === 1 ? "it" : "them"}.</Text>
          )}
          <Actions>
            <DangerButton type="button" disabled={busy} onClick={() => void remove(confirming)}>
              {busy ? "Deleting..." : `Delete ${plural(confirming.length, "timetable")}`}
            </DangerButton>
            <OutlineButton type="button" disabled={busy} onClick={() => setConfirming(null)}>
              Cancel
            </OutlineButton>
          </Actions>
        </Note>
      )}
      {error && <ErrorText role="alert">{error}</ErrorText>}
      {notice && <OkText role="status">{notice}</OkText>}

      <Table.Root size="sm" my={2} aria-label="Saved timetables">
        <Table.Header>
          <Table.Row>
            <Table.ColumnHeader>
              <Check
                type="checkbox"
                aria-label="Select all timetables"
                disabled={readOnly || all.length === 0}
                checked={all.length > 0 && picked.size === all.length}
                onChange={(e) => setPicked(e.target.checked ? new Set(all) : new Set())}
              />
            </Table.ColumnHeader>
            <Table.ColumnHeader>Timetable</Table.ColumnHeader>
            <Table.ColumnHeader>Runs</Table.ColumnHeader>
            <Table.ColumnHeader>Used by</Table.ColumnHeader>
            <Table.ColumnHeader>Updated</Table.ColumnHeader>
            <Table.ColumnHeader />
          </Table.Row>
        </Table.Header>
        <Table.Body>
          {usage.timetables.length === 0 && (
            <Table.Row>
              <Table.Cell color="fg.muted" colSpan={6}>
                No saved timetables.
              </Table.Cell>
            </Table.Row>
          )}
          {usage.timetables.map((t) => (
            <Table.Row key={t.name}>
              <Table.Cell>
                <Check
                  type="checkbox"
                  aria-label={`Select ${t.name}`}
                  disabled={readOnly}
                  checked={picked.has(t.name)}
                  onChange={() => toggle(t.name)}
                />
              </Table.Cell>
              <Table.Cell>
                <strong>{t.name}</strong>
                {t.description && (
                  <div>
                    <small>{t.description}</small>
                  </div>
                )}
              </Table.Cell>
              <Table.Cell>
                <small>{t.description_text}</small>
              </Table.Cell>
              <Table.Cell>
                <DagLinks dags={t.dags} hidden={t.hidden_dags} />
              </Table.Cell>
              <Table.Cell>
                <small>
                  {t.updated_at ? `${t.updated_at.slice(0, 16).replace("T", " ")} UTC` : "-"}
                  {t.updated_by && (
                    <>
                      <br />
                      {t.updated_by}
                    </>
                  )}
                </small>
              </Table.Cell>
              <Table.Cell whiteSpace="nowrap">
                <OutlineButton type="button" aria-label={`Edit ${t.name}`} onClick={() => onEdit(t.name)}>
                  Edit
                </OutlineButton>
                <DangerButton
                  type="button"
                  aria-label={`Delete ${t.name}`}
                  disabled={readOnly || busy}
                  onClick={() => {
                    setNotice(null);
                    setConfirming([t.name]);
                  }}
                >
                  Delete
                </DangerButton>
              </Table.Cell>
            </Table.Row>
          ))}
        </Table.Body>
      </Table.Root>

      {usage.missing.length > 0 && (
        <>
          <Heading as="h3" size="md" mt={4.5} mb={1}>
            Dags naming a timetable that is not saved
          </Heading>
          <Hint>These Dags load but get no runs. Save a timetable with that name, or change the Dag.</Hint>
          <Table.Root size="sm" my={2} aria-label="Missing timetables">
            <Table.Header>
              <Table.Row>
                <Table.ColumnHeader>Timetable</Table.ColumnHeader>
                <Table.ColumnHeader>Named by</Table.ColumnHeader>
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {usage.missing.map((m) => (
                <Table.Row key={m.name}>
                  <Table.Cell>{m.name}</Table.Cell>
                  <Table.Cell>
                    <DagLinks dags={m.dags} hidden={m.hidden_dags} />
                  </Table.Cell>
                </Table.Row>
              ))}
            </Table.Body>
          </Table.Root>
        </>
      )}

      <Heading as="h3" size="md" mt={4.5} mb={1}>
        Timetables defined in Dag code
      </Heading>
      {!usage.code_listed ? (
        <Hint>Listed on Airflow 3.2 and later, which records each Dag's timetable class.</Hint>
      ) : usage.code.length === 0 ? (
        <Hint>No Dag uses WeekDayTimetable, ValidDayTimetable or BusinessDayTimetable.</Hint>
      ) : (
        <>
          <Hint>Set in the Dag file, so changed there, not here.</Hint>
          <Table.Root size="sm" my={2} aria-label="Timetables in code">
            <Table.Header>
              <Table.Row>
                <Table.ColumnHeader>Dag</Table.ColumnHeader>
                <Table.ColumnHeader>Timetable</Table.ColumnHeader>
                <Table.ColumnHeader>Runs</Table.ColumnHeader>
              </Table.Row>
            </Table.Header>
            <Table.Body>
              {usage.code.map((d) => (
                <Table.Row key={d.dag_id}>
                  <Table.Cell>
                    <DagLinks dags={[d]} hidden={0} />
                  </Table.Cell>
                  <Table.Cell>{d.timetable}</Table.Cell>
                  <Table.Cell>
                    <small>{d.summary}</small>
                  </Table.Cell>
                </Table.Row>
              ))}
            </Table.Body>
          </Table.Root>
        </>
      )}
    </Box>
  );
}
