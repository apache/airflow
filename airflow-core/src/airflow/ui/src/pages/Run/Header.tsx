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
import { Box, HStack, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiBarChart } from "react-icons/fi";
import { useNavigate } from "react-router-dom";

import { useDeadlinesServiceGetDeadlines } from "openapi/queries";
import type { DAGRunResponse } from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import DeleteRunButton from "src/pages/DagRuns/DeleteRunButton";

import { ClearRunButton } from "src/components/Clear";
import { DagVersion } from "src/components/DagVersion";
import { HeaderCard } from "src/components/HeaderCard";
import type { SkeletonStat } from "src/components/HeaderCardSkeleton";
import { LimitedItemsList } from "src/components/LimitedItemsList";
import { MarkRunAsButton } from "src/components/MarkAs";
import { NeedsReviewButtonWithModal } from "src/components/NeedsReviewButton";
import { NotePreview } from "src/components/NotePreview";
import { PluginActions } from "src/components/PluginActions";
import RenderedJsonField from "src/components/RenderedJsonField";
import { RunTypeIcon } from "src/components/RunTypeIcon";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { SearchParamsKeys } from "src/constants/searchParams";
import { useHasGridSelection } from "src/context/gridSelection";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useShowTeam } from "src/hooks/useShowTeam";
import { useDagRunNote } from "src/queries/useDagRunNote";
import { hasDagRunConfig, useDurationFormat } from "src/utils";

import { DeadlineStatus } from "./DeadlineStatus";

/**
 * Widths for the loading card, mirroring the stats below.
 *
 * Several of those are conditional, so this is the common set rather than an exact count; keep it
 * in step when one is added or removed, since nothing enforces it.
 */
export const RUN_STAT_SKELETON: ReadonlyArray<SkeletonStat> = [
  { labelWidth: 72, valueWidth: 130 },
  { labelWidth: 56, valueWidth: 60 },
  { labelWidth: 48, valueWidth: 130 },
  { labelWidth: 44, valueWidth: 130 },
  { labelWidth: 56, valueWidth: 56 },
  { labelWidth: 80, valueWidth: 40 },
];

/**
 * The card when the run itself could not be loaded.
 *
 * Nothing about the run is in hand, so the identity comes from the URL — the same fallback
 * `pages/Dag/Header.tsx` uses for a Dag that has not loaded.
 */
export const HeaderError = ({ error, runId }: { readonly error?: unknown; readonly runId: string }) => (
  <HeaderCard error={error} icon={<FiBarChart />} stats={[]} title={runId} type="dagRun" />
);

export const Header = ({ dagRun, error }: { readonly dagRun: DAGRunResponse; readonly error?: unknown }) => {
  // The grid's bulk actions replace these while task instances are selected there.
  const hasGridSelection = useHasGridSelection();
  const { t: translate } = useTranslation();
  const { formatElapsed } = useDurationFormat();
  const pluginActions = usePluginActions("dag_run");
  const { isPending, note, onOpen, onSave, setNote } = useDagRunNote(dagRun);
  const showTeam = useShowTeam(dagRun.team_name);
  const navigate = useNavigate();

  const dagId = dagRun.dag_id;
  const dagRunId = dagRun.dag_run_id;

  const deadlineQuery = {
    dagId,
    dagRunId,
    includeAlerts: true,
    limit: 10,
    orderBy: ["deadline_time"],
  };
  // Reprocessing can change the run type without changing the run ID.
  const { data: deadlineData } = useDeadlinesServiceGetDeadlines(deadlineQuery, [
    deadlineQuery,
    dagRun.run_type,
  ]);
  const hasDeadlineAlerts =
    deadlineData !== undefined &&
    (deadlineData.total_entries > 0 ||
      (deadlineData.deadline_alerts ?? []).some((alert) => alert.is_applicable));

  return (
    <Box display="flex" flexDirection="column" gap={2}>
      <HeaderCard
        actions={
          <>
            <NeedsReviewButtonWithModal dagId={dagId} runId={dagRunId} variant="chip" />
            {hasGridSelection ? undefined : (
              <>
                <ClearRunButton bg="bg" dagRun={dagRun} isHotkeyEnabled variant="outline" />
                <MarkRunAsButton bg="bg" dagRun={dagRun} isHotkeyEnabled variant="outline" />
                <DeleteRunButton bg="bg" dagRun={dagRun} variant="outline" />
              </>
            )}
            <PluginActions
              {...pluginActions}
              buttonProps={{ bg: "bg", variant: "outline" }}
              entity={{ dagRun, destination: "dag_run" }}
            />
          </>
        }
        error={error}
        errorClosable
        icon={<FiBarChart />}
        state={dagRun.state}
        stats={[
          ...(dagRun.logical_date === null
            ? []
            : [
                {
                  label: translate("logicalDate"),
                  value: <Time datetime={dagRun.logical_date} />,
                },
              ]),
          ...(dagRun.partition_key === null
            ? []
            : [
                {
                  label: translate("dagRun.partitionKey"),
                  value: dagRun.partition_key,
                },
              ]),
          {
            label: translate("dagRun.runType"),
            value: (
              <HStack>
                <RunTypeIcon runType={dagRun.run_type} />
                <Text>{translate(`runTypes.${dagRun.run_type}`)}</Text>
              </HStack>
            ),
          },
          { label: translate("startDate"), value: <Time datetime={dagRun.start_date} /> },
          { label: translate("endDate"), value: <Time datetime={dagRun.end_date} /> },
          { label: translate("duration"), value: formatElapsed(dagRun.start_date, dagRun.end_date) },
          ...(dagRun.triggering_user_name === null
            ? []
            : [
                {
                  label: translate("dagRun.triggeringUser"),
                  value: (
                    <RouterLink
                      to={`/dag_runs?${SearchParamsKeys.TRIGGERING_USER_NAME_PATTERN}=${encodeURIComponent(dagRun.triggering_user_name)}`}
                    >
                      <Text>{dagRun.triggering_user_name}</Text>
                    </RouterLink>
                  ),
                },
              ]),
          ...(showTeam
            ? [
                {
                  label: translate("dagDetails.team"),
                  value: <TeamName teamName={dagRun.team_name} />,
                },
              ]
            : []),
          {
            label: translate("dagRun.dagVersions"),
            value: (
              <LimitedItemsList
                items={dagRun.dag_versions.map((version) => (
                  <DagVersion key={version.id} version={version} />
                ))}
                maxItems={4}
              />
            ),
          },
          ...(hasDagRunConfig(dagRun.conf)
            ? [
                {
                  label: translate("dagRun.conf"),
                  value: (
                    <RenderedJsonField
                      collapsed
                      content={dagRun.conf}
                      onExpand={() => void navigate("details")}
                    />
                  ),
                },
              ]
            : []),
          ...(hasDeadlineAlerts
            ? [
                {
                  label: translate("dag:deadlineStatus.label"),
                  value: (
                    <DeadlineStatus
                      dagId={dagId}
                      dagRunId={dagRunId}
                      deadlineData={deadlineData}
                      endDate={dagRun.end_date}
                    />
                  ),
                },
              ]
            : []),
        ]}
        title={dagRun.dag_run_id}
        type="dagRun"
      />
      <NotePreview
        header={translate("note.dagRun")}
        isPending={isPending}
        note={note}
        onOpen={onOpen}
        onSave={onSave}
        setNote={setNote}
      />
    </Box>
  );
};
