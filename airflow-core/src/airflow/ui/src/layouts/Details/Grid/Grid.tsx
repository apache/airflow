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
import type { MouseEvent, RefObject } from "react";
import { useCallback, useMemo, useRef } from "react";

import { Box, Flex } from "@chakra-ui/react";
import { useVirtualizer } from "@tanstack/react-virtual";
import dayjs from "dayjs";
import dayjsDuration from "dayjs/plugin/duration";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";

import type { DagRunState, DagRunType, GridRunsResponse } from "openapi/requests";

import { TASK_STREAM_SEARCH_PARAMS } from "src/constants/persistentSearchParams";
import type { VersionIndicatorOptions } from "src/constants/showVersionIndicatorOptions";
import type { GridCell } from "src/context/gridSelection";
import { useGroups } from "src/context/groups";
import { NavigationModes, useNavigation } from "src/hooks/navigation";
import { useGridRuns } from "src/queries/useGridRuns.ts";
import { useGridStructure } from "src/queries/useGridStructure.ts";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";

import { canCompare, type RunComparison } from "../Gantt/comparison";
import { Bar } from "./Bar";
import { DurationAxis } from "./DurationAxis";
import { DurationTick } from "./DurationTick";
import { NewerRunsButtons, OlderRunsButton } from "./GridPaginationButtons";
import { GridSelectionActionBar } from "./GridSelectionActionBar";
import { TaskInstancesColumn } from "./TaskInstancesColumn";
import { TaskNames } from "./TaskNames";
import {
  GANTT_ROW_OFFSET_PX,
  GRID_HEADER_HEIGHT_PX,
  GRID_HEADER_PADDING_PX,
  PINNED_RUN_BUTTONS_WIDTH_PX,
  ROW_HEIGHT,
  SCROLLBAR_SPACER_WIDTH_PX,
  TASK_NAME_COLUMN_MIN_WIDTH_PX,
} from "./constants";
import { useGridPagination } from "./useGridPagination";
import { useGridRunsWithVersionFlags } from "./useGridRunsWithVersionFlags";
import { useGridScrollRestore } from "./useGridScrollRestore";
import { buildSelectableGroups, getCoveredCellKeys, useGridSelection } from "./useGridSelection";
import { useMappedRows } from "./useMappedRows";
import { estimateTaskNameColumnWidthPx, findUnexpandedMappedTaskIds, flattenNodes } from "./utils";

dayjs.extend(dayjsDuration);

type Props = {
  readonly comparison?: RunComparison | undefined;
  readonly dagRunState?: DagRunState | undefined;
  readonly limit: number;
  readonly offset: number;
  readonly onJumpToLatest: () => void;
  readonly runAfterGte?: string;
  readonly runAfterLte?: string;
  readonly runIdPattern?: string | undefined;
  readonly runType?: DagRunType | undefined;
  readonly setOffset: (value: number) => void;
  readonly sharedScrollContainerRef?: RefObject<HTMLDivElement | null>;
  readonly showGantt?: boolean;
  readonly showVersionIndicatorMode?: VersionIndicatorOptions;
  readonly triggeringUser?: string | undefined;
};

const GRID_INNER_SCROLL_PADDING_START_PX = GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX;
// Reserves right-edge space for the scrollbar, and widens to fit the newer/reset pager buttons when shown.
const ScrollbarSpacer = ({ width }: { readonly width: string }) => (
  <Box aria-hidden flexShrink={0} minWidth={width} width={width} />
);

export const Grid = ({
  comparison,
  dagRunState,
  limit,
  offset,
  onJumpToLatest,
  runAfterGte,
  runAfterLte,
  runIdPattern,
  runType,
  setOffset,
  sharedScrollContainerRef,
  showGantt,
  showVersionIndicatorMode,
  triggeringUser,
}: Props) => {
  const gridRef = useRef<HTMLDivElement>(null);
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const taskNameColumnRef = useRef<HTMLDivElement>(null);
  const { i18n } = useTranslation();

  const usesSharedScroll = Boolean(sharedScrollContainerRef && showGantt);

  const { openGroupIds, toggleGroupId } = useGroups();
  const { dagId = "", groupId: selectedGroupId, runId: selectedRunId, taskId: selectedTaskId } = useParams();
  const [searchParams] = useSearchParams();

  const filterRoot = searchParams.get(TASK_STREAM_SEARCH_PARAMS.root) ?? undefined;
  const includeUpstream = searchParams.get(TASK_STREAM_SEARCH_PARAMS.upstream) === "true";
  const includeDownstream = searchParams.get(TASK_STREAM_SEARCH_PARAMS.downstream) === "true";
  const depthParam = searchParams.get(TASK_STREAM_SEARCH_PARAMS.depth);
  const depth = depthParam !== null && depthParam !== "" ? parseInt(depthParam, 10) : undefined;

  // Over fetch gridRuns and then truncate to limit, in order to check pagination
  const { data: dataGridRuns, isLoading } = useGridRuns({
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

  const { handleNewerRuns, handleOlderRuns, hasNewerRuns, hasOlderRuns, latestNotVisible } =
    useGridPagination({ gridRuns: dataGridRuns, limit, offset, setOffset });

  // The scrollbar and the pager buttons both cover the run columns at this edge. The spacer keeps
  // the newest run clear of them once the Grid is scrolled to the end; the reveal below keeps every
  // other run clear of them too, off the same width.
  const reservedEndWidth =
    hasNewerRuns || latestNotVisible ? PINNED_RUN_BUTTONS_WIDTH_PX : SCROLLBAR_SPACER_WIDTH_PX;
  const scrollbarSpacerWidth = `${reservedEndWidth}px`;

  const runIds = gridRuns?.map((dagRun: GridRunsResponse) => dagRun.run_id) ?? [];

  const { summariesByRunId } = useGridTiSummariesStream({
    dagId,
    runIds,
    states: gridRuns?.map((dagRun: GridRunsResponse) => dagRun.state),
  });

  const unexpandedMappedTaskIds = useMemo(
    () => findUnexpandedMappedTaskIds(summariesByRunId.values()),
    [summariesByRunId],
  );

  const { data: dagStructure } = useGridStructure({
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

  // calculate dag run bar heights relative to max
  const max = Math.max.apply(
    undefined,
    gridRuns === undefined
      ? []
      : gridRuns
          .map((dagRun: GridRunsResponse) => dagRun.duration)
          .filter((duration: number | null): duration is number => duration !== null),
  );

  // calculate version change flags
  const runsWithVersionFlags = useGridRunsWithVersionFlags({
    gridRuns,
    showVersionIndicatorMode,
  });

  // React Compiler skips optimizing this whole component: `useVirtualizer` (@tanstack/react-virtual) is
  // on the compiler's known-incompatible list — its return value exposes functions that can't be
  // memoized safely — so it declines to memoize anything in Grid. Without the manual memoization here
  // and on the click handlers below, `flatNodes` and the handlers get fresh references every render, so
  // each TI-summaries stream line re-renders every column instead of only the run whose summary changed.
  const { flatNodes } = useMemo(() => flattenNodes(dagStructure, openGroupIds), [dagStructure, openGroupIds]);
  const selectableGroups = useMemo(() => buildSelectableGroups(dagStructure), [dagStructure]);

  const { cells: mappedCells, rows } = useMappedRows({ dagId, flatNodes, runs: gridRuns ?? [] });

  const taskNameColumnWidthPx = showGantt ? estimateTaskNameColumnWidthPx(rows) : undefined;

  const taskNameColumnStyles =
    showGantt && taskNameColumnWidthPx !== undefined
      ? {
          flexGrow: 0,
          flexShrink: 0,
          maxW: `${taskNameColumnWidthPx}px`,
          minW: `${taskNameColumnWidthPx}px`,
          width: `${taskNameColumnWidthPx}px`,
        }
      : {
          flexGrow: 1,
          flexShrink: 0,
          minW: `${TASK_NAME_COLUMN_MIN_WIDTH_PX}px`,
        };

  const { setMode } = useNavigation({
    onToggleGroup: toggleGroupId,
    runs: gridRuns ?? [],
    tasks: flatNodes,
  });

  const { clearSelection, deselectCells, handleSelectionClick, selection } = useGridSelection({
    flatNodes,
    runIds: gridRuns?.map((dagRun: GridRunsResponse) => dagRun.run_id) ?? [],
    summariesByRunId,
  });

  const selectedCellKeys = useMemo(
    () => getCoveredCellKeys(selection, selectableGroups),
    [selection, selectableGroups],
  );

  const handleRowClick = useCallback(() => setMode(NavigationModes.TASK), [setMode]);
  const handleCellClick = useCallback(
    (event: MouseEvent<HTMLAnchorElement>, cell: GridCell) => {
      if (handleSelectionClick(event, cell)) {
        event.preventDefault();

        return;
      }
      setMode(NavigationModes.TI);
    },
    [handleSelectionClick, setMode],
  );
  const handleColumnClick = useCallback(() => setMode(NavigationModes.RUN), [setMode]);

  const headerPad = usesSharedScroll ? GANTT_ROW_OFFSET_PX : GRID_INNER_SCROLL_PADDING_START_PX;

  const rowVirtualizer = useVirtualizer({
    count: rows.length,
    estimateSize: () => ROW_HEIGHT,
    // @tanstack/react-virtual: pass element resolver inline; hook tracks scroll container via its own subscriptions.
    getScrollElement: () =>
      usesSharedScroll ? (sharedScrollContainerRef?.current ?? null) : scrollContainerRef.current,
    overscan: 5,
    scrollPaddingStart: headerPad,
  });

  useGridScrollRestore({
    dagId,
    flatNodes: rows,
    headerPad,
    isRtl: i18n.dir() === "rtl",
    reservedEndWidth,
    rowVirtualizer,
    runIds,
    selectedGroupId,
    selectedRunId,
    selectedTaskId,
    sharesScroller: usesSharedScroll,
    taskNameColumnRef,
  });

  const virtualItems = rowVirtualizer.getVirtualItems();

  const gridHeaderAndBody = (
    <>
      {/* Grid header. minWidth stretches the header past the scrollport so its bg covers every run
        column during horizontal scroll; the padding sits on the children so the sticky task name
        column's bg spans the full header height and hides bars scrolled behind it. */}
      <Flex
        bg="bg"
        borderTopRadius="md"
        display="flex"
        minWidth={usesSharedScroll ? undefined : "max-content"}
        position="sticky"
        top={0}
        zIndex={2}
      >
        <Box
          bg="bg"
          borderTopRadius="md"
          insetStart={0}
          position="sticky"
          pt={`${GRID_HEADER_PADDING_PX}px`}
          zIndex={1}
          {...taskNameColumnStyles}
        >
          <Flex flexDirection="column-reverse" height={`${GRID_HEADER_HEIGHT_PX}px`} position="relative">
            {Boolean(gridRuns?.length) && (
              <>
                <DurationTick bottom={`${GRID_HEADER_HEIGHT_PX - 8}px`} duration={max} />
                <DurationTick bottom={`${GRID_HEADER_HEIGHT_PX / 2 - 4}px`} duration={max / 2} />
              </>
            )}
          </Flex>
        </Box>
        {/* Duration bars */}
        <Flex flexDirection="row-reverse" flexShrink={0} pt={`${GRID_HEADER_PADDING_PX}px`}>
          <Flex flexShrink={0} position="relative">
            <DurationAxis top={`${GRID_HEADER_HEIGHT_PX}px`} />
            <DurationAxis top={`${GRID_HEADER_HEIGHT_PX / 2}px`} />
            <DurationAxis top="4px" />
            {/* Isolated so version indicators stay beneath the sticky task name column when scrolled
              behind it. Pagination buttons sit outside on purpose: the older-runs button overlaps that column. */}
            <OlderRunsButton
              hasOlderRuns={hasOlderRuns}
              isLoading={isLoading}
              onOlderRuns={handleOlderRuns}
              taskNameColumnWidthPx={taskNameColumnWidthPx ?? TASK_NAME_COLUMN_MIN_WIDTH_PX}
            />
            <Flex flexDirection="row-reverse" style={{ isolation: "isolate" }}>
              {!showGantt && <ScrollbarSpacer width={scrollbarSpacerWidth} />}
              {runsWithVersionFlags?.map((dagRun) => (
                <Bar
                  isComparison={comparison?.runId === dagRun.run_id}
                  key={dagRun.run_id}
                  max={max}
                  onClick={handleColumnClick}
                  onCompare={
                    selectedRunId && comparison && canCompare(dagRun, selectedRunId)
                      ? () => comparison.onChange(dagRun.run_id)
                      : undefined
                  }
                  run={dagRun}
                  showVersionIndicatorMode={showVersionIndicatorMode}
                />
              ))}
            </Flex>
            <NewerRunsButtons
              hasNewerRuns={hasNewerRuns}
              isLoading={isLoading}
              latestNotVisible={latestNotVisible}
              onJumpToLatest={onJumpToLatest}
              onNewerRuns={handleNewerRuns}
            />
          </Flex>
        </Flex>
      </Flex>

      {/* Grid body. minWidth matches the header: without it the body is only as wide as the
        scrollport, so the sticky task name column runs out of containing block partway through a
        horizontal scroll and slides out of view, leaving the rows unlabelled. */}
      <Flex
        bg="bg"
        height={`${rowVirtualizer.getTotalSize()}px`}
        minWidth={usesSharedScroll ? undefined : "max-content"}
        position="relative"
      >
        {/* bg is what the run columns scroll behind: the rows themselves only paint a background
          when selected, so without it the cells show through the pinned column. */}
        <Box
          bg="bg"
          insetStart={0}
          position="sticky"
          ref={taskNameColumnRef}
          zIndex={1}
          {...taskNameColumnStyles}
        >
          <TaskNames
            defaultRunId={gridRuns?.[0]?.run_id}
            nodes={rows}
            onRowClick={handleRowClick}
            tiSummaries={selectedRunId === undefined ? undefined : summariesByRunId.get(selectedRunId)}
            unexpandedMappedTaskIds={unexpandedMappedTaskIds}
            virtualItems={virtualItems}
          />
        </Box>
        <Flex flexDirection="row-reverse" flexShrink={0} style={{ isolation: "isolate" }}>
          {!showGantt && <ScrollbarSpacer width={scrollbarSpacerWidth} />}
          {gridRuns?.map((dagRun: GridRunsResponse) => (
            <TaskInstancesColumn
              isComparison={comparison?.runId === dagRun.run_id}
              key={dagRun.run_id}
              mappedCells={mappedCells}
              nodes={rows}
              onCellClick={handleCellClick}
              run={dagRun}
              selectedCellKeys={selectedCellKeys}
              showVersionIndicatorMode={showVersionIndicatorMode}
              tiSummaries={summariesByRunId.get(dagRun.run_id)}
              virtualItems={virtualItems}
            />
          ))}
        </Flex>
      </Flex>
    </>
  );

  return (
    <Flex
      bg="bg"
      flexDirection="column"
      flexGrow={showGantt ? 0 : 1}
      flexShrink={showGantt ? 0 : undefined}
      h={showGantt ? undefined : "100%"}
      justifyContent="flex-start"
      position="relative"
      ref={gridRef}
      tabIndex={0}
      w={showGantt ? "fit-content" : "full"}
    >
      {usesSharedScroll ? (
        gridHeaderAndBody
      ) : (
        <Box flex={1} minH={0} overflow="auto" position="relative" ref={scrollContainerRef}>
          {gridHeaderAndBody}
        </Box>
      )}
      <GridSelectionActionBar
        clearSelection={clearSelection}
        dagId={dagId}
        deselectCells={deselectCells}
        selectableGroups={selectableGroups}
        selection={selection}
      />
    </Flex>
  );
};
