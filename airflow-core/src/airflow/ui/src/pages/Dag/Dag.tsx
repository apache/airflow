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
import { useEffect, useRef, useState } from "react";

import { useTranslation } from "react-i18next";
import { FiBarChart, FiCode, FiCalendar, FiGitCommit } from "react-icons/fi";
import { LuChartColumn } from "react-icons/lu";
import { MdDetails, MdOutlineEventNote } from "react-icons/md";
import { RiArrowGoBackFill } from "react-icons/ri";
import { useParams } from "react-router-dom";

import { useGetDagDetails, useGetLatestRunInfo } from "openapi/queries";

import { DetailsPanel } from "src/layouts/Details/DetailsPanel";

import { TaskIcon } from "src/assets/TaskIcon";
import { usePluginTabs } from "src/hooks/usePluginTabs";
import { useRefreshOnNewDagRuns } from "src/queries/useRefreshOnNewDagRuns";
import { isStatePending, useAutoRefresh, useDocumentTitle, useStickyError } from "src/utils";

import { Header } from "./Header";

export const Dag = () => {
  const { t: translate } = useTranslation(["dag", "hitl"]);
  const { dagId = "" } = useParams();

  // Get external views with dag destination
  const externalTabs = usePluginTabs("dag");

  const tabs = [
    { icon: <LuChartColumn />, label: translate("tabs.overview"), value: "" },
    { icon: <FiBarChart />, label: translate("tabs.runs"), value: "runs" },
    { icon: <TaskIcon />, label: translate("tabs.tasks"), value: "tasks" },
    { icon: <FiCalendar />, label: translate("tabs.calendar"), value: "calendar" },
    { icon: <RiArrowGoBackFill />, label: translate("tabs.backfills"), value: "backfills" },
    { icon: <MdOutlineEventNote />, label: translate("tabs.auditLog"), value: "events" },
    { icon: <FiCode />, label: translate("tabs.code"), value: "code" },
    { icon: <FiGitCommit />, label: translate("tabs.versions"), value: "versions" },
    { icon: <MdDetails />, label: translate("tabs.details"), value: "details" },
    ...externalTabs,
  ];

  const refetchInterval = useAutoRefresh({ dagId });
  const [hasPendingRuns, setHasPendingRuns] = useState<boolean | undefined>(false);
  const previousLatestRunIdRef = useRef<string>("");

  useEffect(() => {
    previousLatestRunIdRef.current = "";
  }, [dagId]);

  const { data: dag } = useGetDagDetails({ path: { dag_id: dagId } }, undefined, {
    refetchInterval: (query) =>
      // Auto-refresh when there are active runs or pending runs
      query.state.data?.scheduling_state === "draining" ||
      (hasPendingRuns ?? (query.state.data && (query.state.data.active_runs_count ?? 0) > 0))
        ? refetchInterval
        : false,
  });

  useDocumentTitle(dag?.dag_display_name ?? dagId);

  // Ensures continuous refresh to detect new runs when there's no
  // pending state and new runs are initiated from other page
  useRefreshOnNewDagRuns(
    dagId,
    hasPendingRuns,
    dag?.is_paused === true || dag?.scheduling_state === "draining",
  );

  const { data: latestRun, error: runsError } = useGetLatestRunInfo({ path: { dag_id: dagId } }, undefined, {
    enabled: Boolean(dagId),
    refetchInterval: ({ state: { data } }) => {
      // The generated client turns a successful null response for a never-run Dag into {}.
      if (data?.run_id === undefined) {
        previousLatestRunIdRef.current = "";
        if (data !== undefined && hasPendingRuns) {
          setHasPendingRuns(false);
        }

        // A failed lookup has no data. Keep polling while the idle observer is paused.
        return data === undefined && hasPendingRuns ? refetchInterval : false;
      }

      const { run_id: runId, state } = data;
      const runIdChanged = previousLatestRunIdRef.current !== "" && previousLatestRunIdRef.current !== runId;

      if (runIdChanged || isStatePending(state)) {
        setHasPendingRuns(true);
      }

      previousLatestRunIdRef.current = runId;

      return hasPendingRuns ? refetchInterval : false;
    },
  });

  // Read through useStickyError: the latest-run info polls, and a refetch of a lookup that never
  // succeeded clears its error, so the raw error would flip the card's alert on every poll.
  const shownRunsError = useStickyError(runsError, latestRun !== undefined, dagId);

  const displayTabs = tabs.filter((tab) => {
    if (dag?.timetable_summary === null && tab.value === "backfills") {
      return false;
    }

    return true;
  });

  return (
    <DetailsPanel tabs={displayTabs}>
      {/* The latest-run lookup is about a run, so its failure belongs on the card beside the run it
        describes. The Dag's own failure is the chip's, which DagDetailsRoute feeds. */}
      <Header dag={dag} error={shownRunsError} latestRunInfo={latestRun ?? undefined} />
    </DetailsPanel>
  );
};
