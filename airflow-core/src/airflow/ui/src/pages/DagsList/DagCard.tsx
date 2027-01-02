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
import { Badge, Box, Flex, Grid, GridItem, HStack, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiBox } from "react-icons/fi";

import type { DAGWithLatestDagRunsResponse } from "openapi/requests/types.gen";

import { RouterLink, Tooltip } from "src/system-components";

import DagRunInfo from "src/components/DagRunInfo";
import { DrainingBadge } from "src/components/DrainingBadge";
import { Stat } from "src/components/Stat";
import { TeamName } from "src/components/TeamName";

import { useNearViewport } from "src/hooks/useNearViewport";
import { useConfig } from "src/queries/useConfig";
import type { RecentTasks } from "src/queries/useRecentTaskStateCounts";

import { DagCardActions } from "./DagCardActions";
import { DagRunStateCounts } from "./DagRunStateCounts";
import { DagTags } from "./DagTags";
import { useRevealedDagCards } from "./DagsListCountsContext";
import { RecentRuns } from "./RecentRuns";
import { RecentTaskStateCounts } from "./RecentTaskStateCounts";
import { Schedule } from "./Schedule";
import { RECENT_RUNS_WIDTH } from "./recentRunsLayout";

type Props = {
  readonly dag: DAGWithLatestDagRunsResponse;
  readonly recentTasks: RecentTasks;
  readonly runStateCounts: Record<string, number> | undefined;
  readonly runStateCountsLoading: boolean;
  readonly stateCountLimit: number | undefined;
};

export const DagCard = ({
  dag,
  recentTasks,
  runStateCounts,
  runStateCountsLoading,
  stateCountLimit,
}: Props) => {
  const { t: translate } = useTranslation(["common", "dag"]);
  const [latestRun] = dag.latest_dag_runs;
  const multiTeamEnabled = Boolean(useConfig("multi_team"));
  const infoColumns = multiTeamEnabled ? 4 : 3;
  const revealedKeys = useRevealedDagCards();
  const { isNearViewport, ref, showContent } = useNearViewport<HTMLDivElement>({
    revealedKeys,
    revealKey: dag.dag_id,
  });

  return (
    <Box
      borderColor="border.emphasized"
      borderRadius="lg"
      borderWidth={1}
      data-testid="dag-card"
      minHeight="140px"
      onFocusCapture={showContent}
      overflow="hidden"
      ref={ref}
    >
      <Flex
        alignItems="center"
        bg="bg.muted"
        flexWrap="wrap"
        gap={2}
        justifyContent="space-between"
        px={3}
        py={1}
      >
        <HStack flexWrap="wrap" minW={0}>
          <Tooltip content={dag.description} disabled={!dag.description}>
            <RouterLink
              color="fg.info"
              data-testid="dag-id"
              fontWeight="bold"
              overflowWrap="anywhere"
              to={`/dags/${dag.dag_id}`}
            >
              {dag.dag_display_name}
            </RouterLink>
          </Tooltip>
          {dag.bundle_name ? (
            <Badge colorPalette="gray" data-testid="dag-bundle" size="sm" variant="subtle">
              <FiBox />
              {dag.bundle_name}
            </Badge>
          ) : undefined}
          <DagTags tags={dag.tags} />
        </HStack>
        <HStack data-testid="dag-card-actions" flexShrink={0} gap={1} minHeight="32px">
          {isNearViewport ? <DagCardActions dag={dag} /> : undefined}
        </HStack>
      </Flex>
      <Grid
        gap={1}
        px={3}
        py={2}
        templateColumns={`repeat(${infoColumns}, 1fr) auto`}
        templateRows="1fr auto"
      >
        <GridItem gridColumn={1} gridRow={1}>
          <Stat data-testid="schedule" label={translate("dagDetails.schedule")}>
            {isNearViewport ? (
              <Schedule
                assetExpression={dag.asset_expression}
                dagId={dag.dag_id}
                timetableDescription={dag.timetable_description}
                timetablePartitioned={dag.timetable_partitioned}
                timetableSummary={dag.timetable_summary}
              />
            ) : (
              <Text fontSize="sm">{dag.timetable_summary}</Text>
            )}
          </Stat>
        </GridItem>
        <GridItem gridColumn={2} gridRow={1}>
          <Stat data-testid="latest-run" label={translate("dagDetails.latestRun")}>
            {latestRun ? (
              <RouterLink to={`/dags/${latestRun.dag_id}/runs/${latestRun.run_id}`}>
                <DagRunInfo
                  endDate={latestRun.end_date}
                  logicalDate={latestRun.logical_date}
                  runAfter={latestRun.run_after}
                  startDate={latestRun.start_date}
                  state={latestRun.state}
                />
              </RouterLink>
            ) : undefined}
          </Stat>
        </GridItem>
        <GridItem gridColumn={3} gridRow={1}>
          <Stat data-testid="next-run" label={translate("dagDetails.nextRun")}>
            {dag.is_paused ? undefined : dag.scheduling_state === "draining" ? (
              <DrainingBadge dagId={dag.dag_id} />
            ) : dag.next_dagrun_run_after ? (
              <DagRunInfo logicalDate={dag.next_dagrun_logical_date} runAfter={dag.next_dagrun_run_after} />
            ) : undefined}
          </Stat>
        </GridItem>
        {multiTeamEnabled ? (
          <GridItem gridColumn={4} gridRow={1}>
            <Stat label={translate("dagDetails.team")}>
              <TeamName teamName={dag.team_name} />
            </Stat>
          </GridItem>
        ) : undefined}
        <GridItem
          alignItems="flex-end"
          display="flex"
          gridColumn={infoColumns + 1}
          gridRow="1 / 3"
          justifyContent="flex-end"
        >
          <Box minHeight="65px" width={RECENT_RUNS_WIDTH}>
            {isNearViewport ? <RecentRuns latestRuns={dag.latest_dag_runs} /> : undefined}
          </Box>
        </GridItem>
        <GridItem alignSelf="start" gridColumn="1 / 3" gridRow={2}>
          <Box minHeight="22px">
            {isNearViewport ? (
              <DagRunStateCounts
                counts={runStateCounts}
                dagId={dag.dag_id}
                isLoading={runStateCountsLoading}
                stateCountLimit={stateCountLimit}
              />
            ) : undefined}
          </Box>
        </GridItem>
        {recentTasks.show ? (
          <GridItem alignSelf="start" gridColumn={`3 / ${infoColumns + 1}`} gridRow={2}>
            <Box minHeight="22px">
              {isNearViewport ? (
                <RecentTaskStateCounts
                  dagId={dag.dag_id}
                  entry={recentTasks.entriesByDag[dag.dag_id]}
                  isLoading={recentTasks.isLoading}
                />
              ) : undefined}
            </Box>
          </GridItem>
        ) : undefined}
      </Grid>
    </Box>
  );
};
