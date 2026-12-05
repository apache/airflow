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
import { HStack, Link, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiBookOpen } from "react-icons/fi";
import { useParams } from "react-router-dom";

import type { DAGDetailsResponse, DagRunState } from "openapi/requests/types.gen";

import { RouterLink, Tooltip } from "src/system-components";

import { BackfillInProgressBadge } from "src/components/BackfillInProgressBadge";
import { DeleteDagButton } from "src/components/DagActions/DeleteDagButton";
import { FavoriteDagButton } from "src/components/DagActions/FavoriteDagButton";
import { ParseDagButton } from "src/components/DagActions/ParseDagButton";
import DagRunInfo from "src/components/DagRunInfo";
import { DagVersion } from "src/components/DagVersion";
import DisplayMarkdownButton from "src/components/DisplayMarkdownButton";
import { DrainingBadge } from "src/components/DrainingBadge";
import { HeaderCard } from "src/components/HeaderCard";
import { NeedsReviewButtonWithModal } from "src/components/NeedsReviewButton";
import { PluginActions } from "src/components/PluginActions";
import { TeamName } from "src/components/TeamName";

import { DagIcon } from "src/assets/DagIcon";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useShowTeam } from "src/hooks/useShowTeam";
import { formatNumber } from "src/utils";

import { DagOwners } from "../DagsList/DagOwners";
import { DagTags } from "../DagsList/DagTags";
import { Schedule } from "../DagsList/Schedule";
import { DeadlineAlertsBadge } from "./DeadlineAlertsBadge";

type LatestRunInfo = {
  dag_id: string;
  end_date: string | null;
  logical_date: string | null;
  run_after: string;
  run_id: string;
  start_date: string | null;
  state: DagRunState;
};

export const Header = ({
  dag,
  error,
  latestRunInfo,
}: {
  readonly dag?: DAGDetailsResponse;
  readonly error?: unknown;
  readonly latestRunInfo?: LatestRunInfo;
}) => {
  const { i18n, t: translate } = useTranslation(["common", "dag"]);
  // We would still like to show the dagId even if the dag object hasn't loaded yet
  const { dagId } = useParams();
  const showTeam = useShowTeam(dag?.team_name);
  const pluginActions = usePluginActions("dag");
  const isStale = dag?.is_stale;
  const dagVersion = dag?.latest_dag_version;
  const bundleVersion = dagVersion?.bundle_version;
  const isSha =
    typeof bundleVersion === "string" &&
    (bundleVersion.length === 40 || bundleVersion.length === 64) &&
    !/[^\da-f]/iu.test(bundleVersion);
  const displayedBundleVersion = isSha ? bundleVersion.slice(0, 7) : bundleVersion;

  const nextRunStat = isStale
    ? []
    : [
        {
          label: translate("dagDetails.nextRun"),
          value: dag?.is_paused ? undefined : dag?.scheduling_state === "draining" ? (
            <DrainingBadge dagId={dag.dag_id} />
          ) : Boolean(dag?.next_dagrun_run_after) ? (
            <DagRunInfo
              logicalDate={dag?.next_dagrun_logical_date}
              runAfter={dag?.next_dagrun_run_after as string}
            />
          ) : undefined,
        },
      ];

  const stats = [
    {
      label: translate("dagDetails.schedule"),
      value:
        dag === undefined ? undefined : (
          <Schedule
            assetExpression={dag.asset_expression}
            dagId={dag.dag_id}
            timetableDescription={dag.timetable_description}
            timetablePartitioned={dag.timetable_partitioned}
            timetableSummary={dag.timetable_summary}
          />
        ),
    },
    {
      label: translate("dagDetails.latestRun"),
      value:
        Boolean(latestRunInfo) && latestRunInfo !== undefined ? (
          <RouterLink to={`/dags/${latestRunInfo.dag_id}/runs/${latestRunInfo.run_id}`}>
            <DagRunInfo
              endDate={latestRunInfo.end_date}
              logicalDate={latestRunInfo.logical_date}
              runAfter={latestRunInfo.run_after}
              startDate={latestRunInfo.start_date}
              state={latestRunInfo.state}
            />
          </RouterLink>
        ) : undefined,
    },
    ...nextRunStat,
    {
      label: translate("dagDetails.activeRuns"),
      value:
        dag?.max_active_runs === undefined
          ? undefined
          : dag.max_active_runs === null
            ? formatNumber(dag.active_runs_count ?? 0, i18n.language)
            : `${formatNumber(dag.active_runs_count ?? 0, i18n.language)} of ${formatNumber(dag.max_active_runs, i18n.language)}`,
    },
    {
      label: translate("dagDetails.owner"),
      value: <DagOwners ownerLinks={dag?.owner_links ?? undefined} owners={dag?.owners} />,
    },
    ...(showTeam
      ? [
          {
            label: translate("dagDetails.team"),
            value: <TeamName teamName={dag?.team_name} />,
          },
        ]
      : []),
    {
      label: translate("dagDetails.tags"),
      value: <DagTags tags={dag?.tags ?? []} />,
    },
    {
      label: translate("dagDetails.latestDagVersion"),
      value: (
        <HStack alignItems="baseline" gap={2}>
          <DagVersion version={dagVersion} />
          {dagVersion !== undefined &&
          dagVersion !== null &&
          bundleVersion !== null &&
          bundleVersion !== undefined ? (
            <Tooltip content={bundleVersion} disabled={!isSha} portalled>
              {dagVersion.bundle_url === null ? (
                <Text
                  as="span"
                  fontFamily="mono"
                  maxW="20ch"
                  overflowWrap="anywhere"
                  tabIndex={isSha ? 0 : undefined}
                >
                  {displayedBundleVersion}
                </Text>
              ) : (
                <Link
                  color="fg.info"
                  display="inline"
                  fontFamily="mono"
                  href={dagVersion.bundle_url}
                  maxW="20ch"
                  overflowWrap="anywhere"
                  rel="noopener noreferrer"
                  target="_blank"
                >
                  {displayedBundleVersion}
                </Link>
              )}
            </Tooltip>
          ) : undefined}
        </HStack>
      ),
    },
  ];

  return (
    <HeaderCard
      actions={
        dag === undefined ? undefined : (
          <>
            <DeadlineAlertsBadge dagId={dag.dag_id} />
            <NeedsReviewButtonWithModal dagId={dag.dag_id} variant="chip" />
            {dag.doc_md === null ? undefined : (
              <DisplayMarkdownButton
                bg="bg"
                header={translate("dagDetails.documentation")}
                icon={<FiBookOpen />}
                mdContent={dag.doc_md}
                text={translate("dag:header.buttons.dagDocs")}
                variant="outline"
              />
            )}
            <FavoriteDagButton bg="bg" dagId={dag.dag_id} isFavorite={dag.is_favorite} variant="outline" />
            {/* Deliberately shown while stale: a Dag that failed to parse or vanished from
                its file is exactly when reparsing is worth offering. */}
            <ParseDagButton bg="bg" dagId={dag.dag_id} fileToken={dag.file_token} variant="outline" />
            <DeleteDagButton
              bg="bg"
              dagDisplayName={dag.dag_display_name}
              dagId={dag.dag_id}
              variant="outline"
            />
            <PluginActions
              {...pluginActions}
              buttonProps={{ bg: "bg", variant: "outline" }}
              entity={{ dag, dagDetails: dag, destination: "dag" }}
            />
          </>
        )
      }
      error={error}
      errorClosable
      icon={<DagIcon />}
      stats={stats}
      statusBadge={<BackfillInProgressBadge dagId={dagId ?? ""} />}
      title={dag?.dag_display_name ?? dagId}
      type="dag"
    />
  );
};
