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
import type { RefObject } from "react";
import { Fragment, useLayoutEffect, useRef, useState } from "react";

import { Badge, Box, Flex, Text } from "@chakra-ui/react";
import { useVirtualizer } from "@tanstack/react-virtual";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { Link, useLocation, useParams, useSearchParams } from "react-router-dom";

import type { LightGridTaskInstanceSummary } from "openapi/requests/types.gen";

import {
  GANTT_AXIS_HEIGHT_PX,
  GANTT_TOP_PADDING_PX,
  ROW_HEIGHT,
  SELECTED_TASK_OUTLINE_COLOR,
  TASK_BAR_HEIGHT_PX,
} from "src/layouts/Details/Grid/constants";
import { isTaskRowSelected, type GridTask } from "src/layouts/Details/Grid/utils";

import { StateIcon } from "src/components/StateIcon";
import TaskInstanceTooltip from "src/components/TaskInstanceTooltip";

import { SearchParamsKeys } from "src/constants/searchParams";
import { useColorMode } from "src/context/colorMode";
import { useGroupMembers } from "src/queries/useIsLoopGroup";
import { useDurationFormat } from "src/utils";

import { GanttHeader, type GanttDeadline } from "./GanttHeader";
import {
  type GanttDataItem,
  GANTT_TIME_AXIS_TICK_COUNT,
  buildGanttTimeAxisTicks,
  buildMaxTryByKey,
  getGanttSegmentTo,
  gridSummariesToTaskIdMap,
  isSelectedGanttTry,
} from "./utils";

/** Size of the state icon rendered inside each Gantt bar (px). The minimum bar width is derived
 *  from this value so the icon is never clipped when a task has a very short duration. */
const GANTT_STATE_ICON_SIZE_PX = 10;
const MIN_BAR_WIDTH_PX = GANTT_STATE_ICON_SIZE_PX;

/** Scheduled and queued bars narrower than this are not rendered — they would be invisible anyway
 *  and their presence would suppress the rounded left edge of the adjacent execution bar. */
const MIN_SEGMENT_RENDER_PX = 5;

/** Minimum horizontal gap (px) between time-axis labels before one is dropped. */
// Sized for the widest CLDR narrow label, not the old "HH:MM:SS": German runs ~14 chars
// ("1 Std., 2 Min."), roughly 84px at font-size xs, so 80px let ticks collide in wider locales.
const MIN_TICK_SPACING_PX = 110;

/** Short mark above the axis bottom border, aligned with each timestamp. */
const GANTT_AXIS_TICK_HEIGHT_PX = 6;

type Props = {
  readonly dagId: string;
  readonly deadline?: GanttDeadline | undefined;
  readonly flatNodes: Array<GridTask>;
  readonly gridSummaries: Array<LightGridTaskInstanceSummary>;
  readonly maxMs: number;
  readonly minMs: number;
  readonly onSegmentClick?: () => void;
  readonly rowSegments: Array<Array<GanttDataItem>>;
  readonly runId: string;
  readonly scrollContainerRef: RefObject<HTMLDivElement | null>;
  /** scrollPaddingStart for @tanstack/react-virtual (116 standalone, 180 with shared outer padding). */
  readonly virtualizerScrollPaddingStart: number;
};

const toTooltipSummary = (
  segment: GanttDataItem,
  node: GridTask,
  gridSummary: LightGridTaskInstanceSummary | undefined,
) => {
  if (gridSummary !== undefined && (node.isGroup ?? node.is_mapped)) {
    return gridSummary;
  }

  return {
    child_states: null,
    loop_iteration: segment.loopIteration,
    max_end_date: segment.end_when ?? dayjs(segment.x[1]).toISOString(),
    min_start_date: segment.start_when ?? dayjs(segment.x[0]).toISOString(),
    state: segment.state ?? null,
    task_display_name: segment.y,
    task_id: segment.taskId,
    try_number: segment.tryNumber,
    ...(segment.tryNumber === undefined
      ? {}
      : {
          queued_when: segment.queued_when,
          scheduled_when: segment.scheduled_when,
        }),
  };
};

export const GanttTimeline = ({
  dagId,
  deadline,
  flatNodes,
  gridSummaries,
  maxMs: rangeEnd,
  minMs,
  onSegmentClick,
  rowSegments,
  runId,
  scrollContainerRef,
  virtualizerScrollPaddingStart,
}: Props) => {
  const { locale, renderDuration } = useDurationFormat();
  const { t: translate } = useTranslation("components");
  // Keep distant deadlines in the header without compressing short runs.
  const showTarget =
    deadline && rangeEnd > minMs && deadline.time >= minMs && deadline.time <= rangeEnd + (rangeEnd - minMs);
  const maxMs = showTarget ? Math.max(rangeEnd, deadline.time + (rangeEnd - minMs) * 0.04) : rangeEnd;
  const targetColor = deadline?.missed ? "error.fg" : "info.fg";
  const targetLeft = showTarget ? `${((deadline.time - minMs) / (maxMs - minMs)) * 100}%` : undefined;

  const location = useLocation();
  const { groupId: selectedGroupId, mapIndex: selectedMapIndex, taskId: selectedTaskId } = useParams();
  const [searchParams] = useSearchParams();
  const { colorMode = "light" } = useColorMode();
  // Read from the structure rather than the id: a group declared with prefix_group_id=False
  // does not name its children after itself.
  const groupMembers = useGroupMembers(selectedGroupId);
  // The pass the page is pinned to, named either as a filter or as a region coordinate. Bars
  // from that pass are outlined the way the grid outlines the instance you are looking at.
  // Only an explicitly chosen pass highlights. A region index cannot stand in for one: on a
  // mapped expansion it is the map slot, so reading it here rings bars of an unrelated pass.
  const pinnedPass = searchParams.get(SearchParamsKeys.ITERATION);
  const pinnedOutline = SELECTED_TASK_OUTLINE_COLOR[colorMode];
  const [chartWidth, setChartWidth] = useState(0);
  const labelWidth = chartWidth >= 360 ? 108 : 0;
  const bodyWidthPx = chartWidth - labelWidth;
  const bodyRef = useRef<HTMLDivElement | null>(null);

  useLayoutEffect(() => {
    const element = bodyRef.current;

    if (element === null) {
      return undefined;
    }

    const resizeObserver = new ResizeObserver((entries) => {
      const nextWidth = element.offsetWidth || entries[0]?.contentRect.width;

      if (nextWidth !== undefined) {
        setChartWidth(nextWidth);
      }
    });

    resizeObserver.observe(element);

    return () => {
      resizeObserver.disconnect();
    };
  }, []);

  const summaryByTaskId = gridSummariesToTaskIdMap(gridSummaries);
  const maxTryByKey = buildMaxTryByKey(rowSegments.flat());
  const spanMs = Math.max(1, maxMs - minMs);

  // Allow MIN_TICK_SPACING_PX per tick so labels never overlap.
  const tickCount =
    bodyWidthPx > 0 ? Math.max(2, Math.floor(bodyWidthPx / MIN_TICK_SPACING_PX)) : GANTT_TIME_AXIS_TICK_COUNT;
  // Rounding can put the penultimate tick within the final timestamp's label.
  const timeTicks = buildGanttTimeAxisTicks(minMs, maxMs, { locale, tickCount }).filter(
    ({ labelAlign, leftPct }) =>
      !bodyWidthPx ||
      labelAlign !== "center" ||
      ((100 - leftPct) * bodyWidthPx) / 100 >= MIN_TICK_SPACING_PX * 0.75,
  );

  const rowVirtualizer = useVirtualizer({
    count: flatNodes.length,
    estimateSize: () => ROW_HEIGHT,
    // @tanstack/react-virtual: scroll container ref; the hook subscribes to this element's scroll/resize.
    getScrollElement: () => scrollContainerRef.current,
    overscan: 5,
    scrollPaddingStart: virtualizerScrollPaddingStart,
  });

  const virtualItems = rowVirtualizer.getVirtualItems();

  // Hoist out of the per-segment render loop — location.pathname and location.search are
  // constant within a single render, so parsing them once avoids O(segments) string parsing.
  const { pathname, search } = location;
  const baseSearchParams = new URLSearchParams(search);

  const segmentLayout = (segment: GanttDataItem) => {
    const leftPct = ((segment.x[0] - minMs) / spanMs) * 100;
    const widthPct = ((segment.x[1] - segment.x[0]) / spanMs) * 100;
    const widthPx = (widthPct / 100) * bodyWidthPx;
    const minBoost = widthPx < MIN_BAR_WIDTH_PX && bodyWidthPx > 0 ? MIN_BAR_WIDTH_PX - widthPx : 0;
    const widthPctAdjusted = bodyWidthPx > 0 ? ((widthPx + minBoost) / bodyWidthPx) * 100 : widthPct;

    return {
      leftPct,
      widthPct: Math.min(widthPctAdjusted, 100 - leftPct),
      widthPx,
    };
  };

  return (
    <Box
      maxW="100%"
      minW={0}
      overflow="clip"
      pe={`${labelWidth}px`}
      position="relative"
      ref={bodyRef}
      style={{ isolation: "isolate" }}
      w="100%"
      zIndex={0}
    >
      <Flex
        bg="bg"
        flexDirection="column"
        flexShrink={0}
        h={`${GANTT_TOP_PADDING_PX + GANTT_AXIS_HEIGHT_PX}px`}
        position="sticky"
        px={0}
        top={0}
        zIndex={3}
      >
        <GanttHeader deadline={deadline} labelWidth={labelWidth} minMs={minMs} />
        <Box
          borderBottomWidth={1}
          borderColor="border"
          flexShrink={0}
          h={`${GANTT_AXIS_HEIGHT_PX}px`}
          position="relative"
          w="100%"
        >
          {targetLeft ? (
            <Box
              aria-hidden
              bg={targetColor}
              borderRadius="full"
              bottom="-4px"
              boxSize="7px"
              left={targetLeft}
              position="absolute"
              transform="translateX(-50%)"
            />
          ) : undefined}
          {timeTicks.map(({ label, labelAlign, leftPct }) => (
            <Fragment key={`gantt-time-tick-${leftPct}`}>
              <Box
                aria-hidden
                borderColor="border"
                borderLeftWidth={1}
                bottom={0}
                h={`${GANTT_AXIS_TICK_HEIGHT_PX}px`}
                left={`calc(${leftPct}% - 0.25px)`}
                position="absolute"
              />
              <Text
                bottom={`${GANTT_AXIS_TICK_HEIGHT_PX + 2}px`}
                color="fg.muted"
                fontSize="xs"
                left={`${leftPct}%`}
                lineHeight={1}
                position="absolute"
                textAlign={labelAlign}
                transform={
                  labelAlign === "left"
                    ? "translateX(0)"
                    : labelAlign === "right"
                      ? "translateX(-100%)"
                      : "translateX(-50%)"
                }
                whiteSpace="nowrap"
              >
                {label}
              </Text>
            </Fragment>
          ))}
        </Box>
      </Flex>

      <Box maxW="100%" minW={0} overflow="visible" position="relative" w="100%" zIndex={0}>
        <Box h={`${rowVirtualizer.getTotalSize()}px`} maxW="100%" position="relative" w="100%">
          <Box
            aria-hidden
            h="100%"
            left={0}
            pointerEvents="none"
            position="absolute"
            top={0}
            w="100%"
            zIndex={0}
          >
            {timeTicks.map(({ leftPct }) => (
              <Box
                borderColor="border"
                borderLeftWidth={1}
                h="100%"
                key={`gantt-body-grid-${leftPct}`}
                left={`calc(${leftPct}% - 0.25px)`}
                position="absolute"
                top={0}
                w={0}
              />
            ))}
          </Box>
          {targetLeft ? (
            <Box
              aria-hidden
              borderColor={targetColor}
              borderLeftWidth="2px"
              borderStyle="dashed"
              h="100%"
              left={targetLeft}
              pointerEvents="none"
              position="absolute"
              top={0}
              zIndex={2}
            />
          ) : undefined}
          {virtualItems.map((vItem) => {
            const node = flatNodes[vItem.index];

            if (node === undefined) {
              return undefined;
            }

            const allSegments = rowSegments[vItem.index] ?? [];
            // Hide scheduled/queued bars that are too narrow to see. Re-derive adjacency
            // from the filtered list so the adjacent execution bar keeps rounded corners.
            const segments =
              bodyWidthPx > 0
                ? allSegments.filter(
                    (segment) =>
                      (segment.state !== "scheduled" && segment.state !== "queued") ||
                      segmentLayout(segment).widthPx >= MIN_SEGMENT_RENDER_PX,
                  )
                : allSegments;
            // One label per row. Earlier attempts and loop passes keep their own tooltips.
            const actual = segments.reduce<GanttDataItem | undefined>(
              (latest, segment) =>
                segment.state !== "queued" &&
                segment.state !== "scheduled" &&
                segment.state !== "upstream_failed" &&
                (!latest || segment.x[1] > latest.x[1])
                  ? segment
                  : latest,
              undefined,
            );
            const taskId = node.id;
            const isSelected = isTaskRowSelected(node, {
              groupId: selectedGroupId,
              mapIndex: selectedMapIndex,
              taskId: selectedTaskId,
            });
            // What a pinned pass covers follows what is being looked at: one task instance is a
            // single row, while a task group is every task it holds, so the whole pass lights up.
            // Group ids are dotted paths, so a member is named for the group enclosing it.
            const inPinnedScope =
              selectedTaskId === undefined ? groupMembers.has(taskId) : taskId === selectedTaskId;
            const gridSummary = summaryByTaskId.get(taskId);

            return (
              <Box
                borderBottomWidth={1}
                borderColor={node.isGroup ? "border.emphasized" : "border"}
                h={`${ROW_HEIGHT}px`}
                key={taskId}
                left={0}
                maxW="100%"
                position="absolute"
                top={0}
                transform={`translateY(${vItem.start}px)`}
                w="100%"
                zIndex={1}
              >
                <Box
                  bg={isSelected ? "brand.emphasized" : undefined}
                  data-selected={isSelected}
                  data-task-id={taskId}
                  h="100%"
                  maxW="100%"
                  overflow="hidden"
                  position="relative"
                  px="3px"
                  transition="background-color 0.2s"
                  w="100%"
                >
                  {segments.map((segment, segIndex) => {
                    const { leftPct, widthPct } = segmentLayout(segment);
                    const linkTo = getGanttSegmentTo({
                      dagId,
                      item: segment,
                      maxTryByKey,
                      pathname,
                      runId,
                      searchParams: baseSearchParams,
                    });
                    const { state, tryNumber, x } = segment;
                    const tooltipInstance = toTooltipSummary(segment, node, gridSummary);
                    const barRadius = "sm";

                    // Task groups don't have a try number
                    const touchesNext =
                      tryNumber !== undefined &&
                      segments[segIndex + 1]?.taskInstanceId === segment.taskInstanceId &&
                      segments[segIndex + 1]?.tryNumber === tryNumber;
                    const touchesPrev =
                      tryNumber !== undefined &&
                      segments[segIndex - 1]?.taskInstanceId === segment.taskInstanceId &&
                      segments[segIndex - 1]?.tryNumber === tryNumber;

                    // A map index row marks the try the page shows, which a loop pass does for its own.
                    const isSelectedMapTry =
                      node.mapParent !== undefined &&
                      isSelected &&
                      isSelectedGanttTry({
                        item: segment,
                        maxTryByKey,
                        selectedTryNumber: baseSearchParams.get(SearchParamsKeys.TRY_NUMBER),
                      });
                    const isOutlined =
                      isSelectedMapTry ||
                      (inPinnedScope &&
                        pinnedPass !== null &&
                        pinnedPass !== "" &&
                        segment.loopIteration !== null &&
                        segment.loopIteration !== undefined &&
                        String(segment.loopIteration.iteration) === pinnedPass);

                    return (
                      <TaskInstanceTooltip
                        key={`${segment.taskInstanceId ?? taskId}-${tryNumber ?? -1}-${state ?? "none"}-${x[0]}`}
                        openDelay={500}
                        positioning={{
                          offset: { crossAxis: 0, mainAxis: 5 },
                          placement: "bottom",
                        }}
                        taskInstance={tooltipInstance}
                      >
                        <Box
                          as="span"
                          display="block"
                          h={`${TASK_BAR_HEIGHT_PX}px`}
                          left={`${leftPct}%`}
                          maxW={`${100 - leftPct}%`}
                          minW={`${MIN_BAR_WIDTH_PX}px`}
                          position="absolute"
                          top={`${(ROW_HEIGHT - TASK_BAR_HEIGHT_PX) / 2}px`}
                          w={`${widthPct}%`}
                          zIndex={segIndex + 1}
                        >
                          <Link
                            onClick={() => onSegmentClick?.()}
                            replace
                            style={{ display: "block", height: "100%", width: "100%" }}
                            to={linkTo ?? ""}
                          >
                            <Badge
                              alignItems="center"
                              borderBottomColor={isOutlined ? pinnedOutline : undefined}
                              borderBottomLeftRadius={touchesPrev ? 0 : barRadius}
                              borderBottomRightRadius={touchesNext ? 0 : barRadius}
                              borderBottomStyle={isOutlined ? "solid" : undefined}
                              borderBottomWidth={isOutlined ? "2px" : undefined}
                              borderLeftColor={isOutlined ? pinnedOutline : undefined}
                              borderLeftStyle={isOutlined && !touchesPrev ? "solid" : undefined}
                              borderLeftWidth={isOutlined && !touchesPrev ? "2px" : undefined}
                              borderRightColor={isOutlined ? pinnedOutline : undefined}
                              borderRightStyle={isOutlined && !touchesNext ? "solid" : undefined}
                              borderRightWidth={isOutlined && !touchesNext ? "2px" : undefined}
                              borderTopColor={isOutlined ? pinnedOutline : undefined}
                              borderTopLeftRadius={touchesPrev ? 0 : barRadius}
                              borderTopRightRadius={touchesNext ? 0 : barRadius}
                              borderTopStyle={isOutlined ? "solid" : undefined}
                              borderTopWidth={isOutlined ? "2px" : undefined}
                              colorPalette={state ?? "none"}
                              data-pinned-pass={isOutlined || undefined}
                              display="flex"
                              h="100%"
                              justifyContent="center"
                              minH={0}
                              p={0}
                              // Aggregate task-group and mapped task bars are the envelope of their
                              // children's runtime, not a real running task. Overlay a diagonal stripe
                              // so they read as an aggregate at a glance and don't get mistaken for a
                              // single long-running task.
                              style={
                                node.isGroup === true || node.is_mapped === true
                                  ? {
                                      backgroundImage:
                                        "repeating-linear-gradient(45deg, rgba(255,255,255,0.4) 0px, rgba(255,255,255,0.4) 3px, transparent 3px, transparent 6px)",
                                    }
                                  : undefined
                              }
                              variant="solid"
                              w="100%"
                            >
                              {touchesNext ? undefined : (
                                <StateIcon size={GANTT_STATE_ICON_SIZE_PX} state={state} />
                              )}
                            </Badge>
                          </Link>
                        </Box>
                      </TaskInstanceTooltip>
                    );
                  })}
                </Box>
                {labelWidth ? (
                  <Flex
                    align="center"
                    fontSize="xs"
                    fontVariantNumeric="tabular-nums"
                    h="100%"
                    justify="end"
                    left="100%"
                    position="absolute"
                    top={0}
                    w={`${labelWidth - 8}px`}
                  >
                    {actual ? (
                      renderDuration((actual.x[1] - actual.x[0]) / 1000)
                    ) : gridSummary?.state === null ? (
                      <Badge bg="none.subtle" color="none.fg" size="xs">
                        {translate("durationChart.notStarted")}
                      </Badge>
                    ) : undefined}
                  </Flex>
                ) : undefined}
              </Box>
            );
          })}
        </Box>
      </Box>
    </Box>
  );
};
