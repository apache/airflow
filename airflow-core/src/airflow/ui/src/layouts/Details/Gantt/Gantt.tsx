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
import { useRef, useState } from "react";
import type { RefObject } from "react";

import { Box, Flex } from "@chakra-ui/react";
import { useParams, useSearchParams } from "react-router-dom";

import { useGanttServiceGetGanttData } from "openapi/queries";
import type { DagRunState, DagRunType } from "openapi/requests/types.gen";

import {
  GANTT_AXIS_HEIGHT_PX,
  GANTT_ROW_OFFSET_PX,
  GANTT_TOP_PADDING_PX,
} from "src/layouts/Details/Grid/constants";
import { useMappedRows } from "src/layouts/Details/Grid/useMappedRows";
import { flattenNodes } from "src/layouts/Details/Grid/utils";

import { TASK_STREAM_SEARCH_PARAMS } from "src/constants/persistentSearchParams";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useGroups } from "src/context/groups";
import { useTimezone } from "src/context/timezone";
import { NavigationModes, useNavigation } from "src/hooks/navigation";
import { useGridRuns } from "src/queries/useGridRuns";
import { useGridStructure } from "src/queries/useGridStructure";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries";
import { isStatePending, useAutoRefresh } from "src/utils";

import { CompareRuns } from "./CompareRuns";
import { GanttTimeline } from "./GanttTimeline";
import { canCompare, comparisonSpans, hasFailure, type RunComparison } from "./comparison";
import {
  buildGanttRowSegments,
  computeGanttTimeRangeMs,
  transformGanttData,
  transformMappedGanttData,
} from "./utils";

const GANTT_STANDALONE_VIRTUALIZER_PADDING_START_PX = GANTT_TOP_PADDING_PX + GANTT_AXIS_HEIGHT_PX;

type Props = {
  readonly comparison?: RunComparison | undefined;
  readonly dagRunState?: DagRunState | undefined;
  readonly limit: number;
  readonly offset?: number;
  readonly runAfterGte?: string | undefined;
  readonly runAfterLte?: string | undefined;
  readonly runIdPattern?: string | undefined;
  readonly runType?: DagRunType | undefined;
  readonly sharedScrollContainerRef?: RefObject<HTMLDivElement | null>;
  readonly triggeringUser?: string | undefined;
};

export const Gantt = ({
  comparison,
  dagRunState,
  limit,
  offset,
  runAfterGte,
  runAfterLte,
  runIdPattern,
  runType,
  sharedScrollContainerRef,
  triggeringUser,
}: Props) => {
  const standaloneScrollRef = useRef<HTMLDivElement | null>(null);
  const usesSharedScroll = sharedScrollContainerRef !== undefined;

  const scrollContainerRef = usesSharedScroll ? sharedScrollContainerRef : standaloneScrollRef;

  const { dagId = "", runId = "" } = useParams();
  const [searchParams] = useSearchParams();
  const { openGroupIds, toggleGroupId } = useGroups();
  const { selectedTimezone } = useTimezone();

  const filterRoot = searchParams.get(TASK_STREAM_SEARCH_PARAMS.root) ?? undefined;
  const includeUpstream = searchParams.get(TASK_STREAM_SEARCH_PARAMS.upstream) === "true";
  const includeDownstream = searchParams.get(TASK_STREAM_SEARCH_PARAMS.downstream) === "true";
  const depthParam = searchParams.get(TASK_STREAM_SEARCH_PARAMS.depth);
  const depth = depthParam !== null && depthParam !== "" ? parseInt(depthParam, 10) : undefined;

  // Task-level time window, written by the Start/End Date pills in GridFilters.
  const startDateGte = searchParams.get(SearchParamsKeys.START_DATE_GTE) ?? undefined;
  const startDateLte = searchParams.get(SearchParamsKeys.START_DATE_LTE) ?? undefined;
  const endDateGte = searchParams.get(SearchParamsKeys.END_DATE_GTE) ?? undefined;
  const endDateLte = searchParams.get(SearchParamsKeys.END_DATE_LTE) ?? undefined;

  // Match the Grid's query and discard its pagination lookahead row so the combined view polls once.
  const { data: dataGridRuns, isLoading: runsLoading } = useGridRuns({
    dagRunState,
    limit: limit + 1,
    offset,
    runAfterGte,
    runAfterLte,
    runIdPattern,
    runType,
    triggeringUser,
  });
  const gridRuns = dataGridRuns?.slice(0, limit);
  const { data: dagStructure, isLoading: structureLoading } = useGridStructure({
    dagRunState,
    depth,
    includeDownstream,
    includeUpstream,
    limit,
    root: filterRoot,
    runIdPattern,
    runType,
    triggeringUser,
  });
  const selectedRun = gridRuns?.find((run) => run.run_id === runId);
  const [aligned, setAligned] = useState(true);
  const candidates = gridRuns?.filter((run) => canCompare(run, runId)) ?? [];
  const reference = candidates.find((run) => run.run_id === comparison?.runId);
  const requested = selectedRun ? [selectedRun, ...(reference ? [reference] : [])] : [];
  const refetchInterval = useAutoRefresh({ dagId });

  const { summariesByRunId } = useGridTiSummariesStream({
    dagId,
    endDateGte,
    endDateLte,
    runIds: requested.map((run) => run.run_id),
    startDateGte,
    startDateLte,
    states: requested.map((run) => run.state),
  });
  const gridTiSummaries = summariesByRunId.get(runId);
  const summariesLoading = Boolean(runId && selectedRun && !summariesByRunId.has(runId));

  const { flatNodes } = flattenNodes(dagStructure, openGroupIds);
  const { rows } = useMappedRows({
    dagId,
    flatNodes,
    runs: runId ? [{ run_id: runId, state: selectedRun?.state }] : [],
  });

  // Expanded mapped tasks come with every try of the map indexes listed, like an unmapped task.
  const mappedRows = rows.filter((row) => row.mapParent !== undefined);
  const mappedTaskIds = [...new Set(mappedRows.map((row) => row.mapParent ?? ""))];
  const listedMapIndexes = mappedRows.map((row) => row.mapIndex ?? 0);

  const { data: ganttData, isLoading: ganttLoading } = useGanttServiceGetGanttData(
    {
      dagId,
      endDateGte,
      endDateLte,
      ...(mappedTaskIds.length > 0
        ? {
            mapIndexGte: Math.min(...listedMapIndexes),
            mapIndexLte: Math.max(...listedMapIndexes),
            mappedTaskIds,
          }
        : {}),
      runId,
      startDateGte,
      startDateLte,
    },
    undefined,
    {
      enabled: Boolean(dagId) && Boolean(runId) && Boolean(selectedRun),
      placeholderData: (previous) => previous,
      refetchInterval: (query) =>
        query.state.data?.task_instances.some((taskInstance) => isStatePending(taskInstance.state))
          ? refetchInterval
          : false,
    },
  );

  const { setMode } = useNavigation({
    onToggleGroup: toggleGroupId,
    runs: gridRuns ?? [],
    tasks: flatNodes,
  });

  const isLoading = runsLoading || structureLoading || summariesLoading || ganttLoading;

  const allTries = (ganttData?.task_instances ?? []).filter((instance) => instance.map_index === -1);
  const mappedTries = (ganttData?.task_instances ?? []).filter((instance) => instance.map_index !== -1);
  const gridSummaries = gridTiSummaries?.task_instances ?? [];

  const ganttDataItems =
    isLoading || runId === "" ? [] : transformGanttData({ allTries, flatNodes, gridSummaries });

  const mappedDataItems = isLoading ? [] : transformMappedGanttData({ mappedRows, mappedTries });
  const allDataItems = [...ganttDataItems, ...mappedDataItems];
  const rowSegments = buildGanttRowSegments(rows, allDataItems);

  const referenceSummaries = reference ? summariesByRunId.get(reference.run_id) : undefined;
  const spans =
    !isLoading && referenceSummaries && reference?.start_date && selectedRun?.start_date
      ? comparisonSpans({
          nodes: rows,
          reference: referenceSummaries.task_instances,
          runOffset: aligned
            ? undefined
            : Date.parse(selectedRun.start_date) - Date.parse(reference.start_date),
          selected: gridSummaries,
        })
      : undefined;
  const { maxMs, minMs } = computeGanttTimeRangeMs({
    ganttItems: spans ? [...allDataItems, ...spans.values()] : allDataItems,
    selectedRun,
    selectedTimezone,
  });

  const virtualizerScrollPaddingStart = usesSharedScroll
    ? GANTT_ROW_OFFSET_PX
    : GANTT_STANDALONE_VIRTUALIZER_PADDING_START_PX;

  if (runId === "" || (!isLoading && !selectedRun)) {
    return undefined;
  }

  const timeline =
    Boolean(selectedRun) && dagId ? (
      <GanttTimeline
        comparisonSpans={spans}
        dagId={dagId}
        flatNodes={rows}
        gridSummaries={gridSummaries}
        header={
          comparison && candidates.length > 0 ? (
            <CompareRuns
              aligned={aligned}
              comparison={{ ...comparison, runId: reference?.run_id }}
              empty={spans?.size === 0}
              failed={
                reference?.state === "failed" || Boolean(referenceSummaries?.task_instances.some(hasFailure))
              }
              onAlign={setAligned}
              runs={candidates}
            />
          ) : undefined
        }
        maxMs={maxMs}
        minMs={minMs}
        onSegmentClick={() => setMode(NavigationModes.TI)}
        rowSegments={rowSegments}
        runId={runId}
        scrollContainerRef={scrollContainerRef}
        virtualizerScrollPaddingStart={virtualizerScrollPaddingStart}
      />
    ) : undefined;

  if (usesSharedScroll) {
    return (
      <Flex flex={1} flexDirection="column" maxW="100%" minW={0} overflow="clip" pt={0}>
        {timeline}
      </Flex>
    );
  }

  return (
    <Flex flex={1} flexDirection="column" maxW="100%" minH={0} minW={0} overflow="hidden">
      <Box flex={1} minH={0} minW={0} overflowX="hidden" overflowY="auto" ref={standaloneScrollRef}>
        {timeline}
      </Box>
    </Flex>
  );
};
