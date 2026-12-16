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
import dayjs from "dayjs";
import type { To } from "react-router-dom";

import type { GridRunsResponse, LightGridTaskInstanceSummary, TaskInstanceState } from "openapi/requests";
import type { GanttTaskInstance } from "openapi/requests/types.gen";

import type { GridTask } from "src/layouts/Details/Grid/utils";

import { SearchParamsKeys } from "src/constants/searchParams";
import { isStatePending } from "src/utils";
import { getDurationTickStep, renderDuration } from "src/utils/datetimeUtils";
import { stripExecutionParams } from "src/utils/executionParams";
import { buildTaskInstanceUrl } from "src/utils/links";

export type GanttDataItem = {
  /** Effective task end (end_date, or "now" while running) — consistent across all segments of the same try. */
  end_when?: string | null;
  isGroup?: boolean | null;
  isMapped?: boolean | null;
  loopIteration?: GanttTaskInstance["loop_iteration"];
  mapIndex?: number;
  medianMs?: number;
  /** Source try times for tooltips (matches TaskInstance `*_when` fields). */
  queued_when?: string | null;
  regionId?: string;
  regionIndex?: number;
  /** The row to draw in when it is not the task's own: a map index row under an expanded mapped task. */
  rowId?: string;
  scheduled_when?: string | null;
  /** Actual task execution start_date — consistent across all segments of the same try. */
  start_when?: string | null;
  state?: TaskInstanceState | null;
  taskId: string;
  taskInstanceId?: string;
  tryNumber?: number;
  /** [startMs, endMs] as Unix millisecond timestamps — pre-parsed to avoid repeated `new Date()` in render loops. */
  x: [number, number];
  y: string;
};

type GanttSegmentLinkParams = {
  dagId: string;
  item: GanttDataItem;
  /** Precomputed map from `getGanttTryKey` → max try number; build once with `buildMaxTryByKey`. */
  maxTryByKey: Map<string, number>;
  /** `location.pathname` — hoisted out of the segment loop so it is read once per render. */
  pathname: string;
  runId: string;
  /**
   * Pre-parsed copy of `location.search` — pass `new URLSearchParams(location.search)` built
   * once per render. `getGanttSegmentTo` clones it internally before mutating, so the caller's
   * instance is never modified.
   */
  searchParams: URLSearchParams;
};

type TransformGanttDataParams = {
  allTries: Array<GanttTaskInstance>;
  flatNodes: Array<GridTask>;
  gridSummaries: Array<LightGridTaskInstanceSummary>;
};

export const gridSummariesToTaskIdMap = (
  summaries: Array<LightGridTaskInstanceSummary>,
): Map<string, LightGridTaskInstanceSummary> => {
  const byId = new Map<string, LightGridTaskInstanceSummary>();

  for (const summary of summaries) {
    byId.set(summary.task_id, summary);
  }

  return byId;
};

export const transformGanttData = ({
  allTries,
  flatNodes,
  gridSummaries,
}: TransformGanttDataParams): Array<GanttDataItem> => {
  // Pre-index both lookups as Maps to keep the overall transform O(n+m).
  const triesByTask = new Map<string, Array<GanttTaskInstance>>();

  for (const taskInstance of allTries) {
    const existing = triesByTask.get(taskInstance.task_id) ?? [];

    existing.push(taskInstance);
    triesByTask.set(taskInstance.task_id, existing);
  }

  const summaryByTaskId = gridSummariesToTaskIdMap(gridSummaries);

  return flatNodes
    .flatMap((node): Array<GanttDataItem> | undefined => {
      const gridSummary = summaryByTaskId.get(node.id);

      // Groups and mapped tasks show a single aggregate bar sourced from grid summaries.
      if ((node.isGroup ?? node.is_mapped) && gridSummary) {
        if (gridSummary.min_start_date === null || gridSummary.max_end_date === null) {
          return undefined;
        }

        return [
          {
            isGroup: node.isGroup,
            isMapped: node.is_mapped,
            state: gridSummary.state,
            taskId: gridSummary.task_id,
            x: [dayjs(gridSummary.min_start_date).valueOf(), dayjs(gridSummary.max_end_date).valueOf()],
            y: gridSummary.task_id,
          },
        ];
      }

      if (!node.isGroup) {
        const tries = triesByTask.get(node.id);

        if (tries && tries.length > 0) {
          const sortedTries = [...tries].sort(
            (leftTry, rightTry) => leftTry.try_number - rightTry.try_number,
          );

          return sortedTries.flatMap((tryRow: GanttTaskInstance): Array<GanttDataItem> => {
            const items: Array<GanttDataItem> = [];
            const hasTaskRunning = isStatePending(tryRow.state);
            const startDate: string | null = tryRow.start_date;
            const endDate: string | null = tryRow.end_date;
            const queuedDttm = tryRow.queued_dttm;
            const scheduledDttm = tryRow.scheduled_dttm;
            const startMs = startDate === null ? undefined : dayjs(startDate).valueOf();
            const queuedMs = queuedDttm === null ? undefined : dayjs(queuedDttm).valueOf();
            const scheduledMs = scheduledDttm === null ? undefined : dayjs(scheduledDttm).valueOf();

            const effectiveEndDate =
              endDate ?? (hasTaskRunning && startDate !== null ? new Date().toISOString() : null);

            const tryMetadata = {
              loopIteration: tryRow.loop_iteration,
              mapIndex: tryRow.map_index,
              regionId: tryRow.region_id,
              regionIndex: tryRow.region_index,
              taskInstanceId: tryRow.id,
              ...(scheduledMs === undefined ? {} : { scheduled_when: scheduledDttm }),
              ...(queuedMs === undefined ? {} : { queued_when: queuedDttm }),
              ...(startDate === null ? {} : { start_when: startDate }),
              ...(effectiveEndDate === null ? {} : { end_when: effectiveEndDate }),
            };

            let endMs: number;

            if (hasTaskRunning) {
              endMs = Date.now();
            } else if (endDate === null) {
              endMs = startMs ?? Date.now();
            } else {
              endMs = dayjs(endDate).valueOf();
            }

            if (scheduledMs !== undefined) {
              const scheduledEndMs =
                queuedMs ?? startMs ?? (hasTaskRunning || tryRow.state === "scheduled" ? Date.now() : endMs);

              if (scheduledEndMs > scheduledMs) {
                items.push({
                  isGroup: false,
                  isMapped: tryRow.is_mapped,
                  state: "scheduled",
                  taskId: tryRow.task_id,
                  tryNumber: tryRow.try_number,
                  ...tryMetadata,
                  x: [scheduledMs, scheduledEndMs],
                  y: tryRow.task_display_name,
                });
              }
            }

            if (queuedMs !== undefined) {
              const queueEndMs = startMs ?? (hasTaskRunning ? Date.now() : endMs);

              if (queueEndMs > queuedMs) {
                items.push({
                  isGroup: false,
                  isMapped: tryRow.is_mapped,
                  state: "queued",
                  taskId: tryRow.task_id,
                  tryNumber: tryRow.try_number,
                  ...tryMetadata,
                  x: [queuedMs, queueEndMs],
                  y: tryRow.task_display_name,
                });
              }
            }

            // Execution segment: start_date → end
            if (startMs !== undefined) {
              const execEndMs = Math.max(startMs, endMs);

              items.push({
                isGroup: false,
                isMapped: tryRow.is_mapped,
                state: tryRow.state,
                taskId: tryRow.task_id,
                tryNumber: tryRow.try_number,
                ...tryMetadata,
                x: [startMs, execEndMs],
                y: tryRow.task_display_name,
              });
            }

            return items;
          });
        }
      }

      return undefined;
    })
    .filter((item): item is GanttDataItem => item !== undefined);
};

/** Every try of each map index row, drawn the way an unmapped task's are, in the row of its map index. */
export const transformMappedGanttData = ({
  mappedRows,
  mappedTries,
}: {
  mappedRows: Array<GridTask>;
  mappedTries: Array<GanttTaskInstance>;
}): Array<GanttDataItem> =>
  mappedRows.flatMap((row) =>
    transformGanttData({
      allTries: mappedTries.filter(
        (instance) => instance.task_id === row.mapParent && instance.map_index === row.mapIndex,
      ),
      flatNodes: [{ ...row, id: row.mapParent ?? row.id, is_mapped: false }],
      gridSummaries: [],
    }).map((item) => ({ ...item, isMapped: true, rowId: row.id })),
  );

/** One entry per flat node: segments to draw in that row (tries or aggregate). */
export const buildGanttRowSegments = (
  flatNodes: Array<GridTask>,
  items: Array<GanttDataItem>,
): Array<Array<GanttDataItem>> => {
  const byTaskId = new Map<string, Array<GanttDataItem>>();

  for (const item of items) {
    const rowId = item.rowId ?? item.taskId;
    const list = byTaskId.get(rowId) ?? [];

    list.push(item);
    byTaskId.set(rowId, list);
  }

  return flatNodes.map((node) => byTaskId.get(node.id) ?? []);
};

export const computeGanttTimeRangeMs = ({
  estimates,
  ganttItems,
  selectedRun,
  selectedTimezone,
}: {
  estimates?: ReadonlyMap<string, { end: number; start: number }>;
  ganttItems: Array<GanttDataItem>;
  selectedRun?: GridRunsResponse;
  selectedTimezone: string;
}): { maxMs: number; minMs: number } => {
  const isActivePending = selectedRun !== undefined && isStatePending(selectedRun.state);
  // Compute the effective end timestamp directly in milliseconds to avoid the
  // string-format → new Date() round-trip which is browser-inconsistent.
  const effectiveEndMs = isActivePending
    ? dayjs().tz(selectedTimezone).valueOf()
    : selectedRun?.end_date !== null && selectedRun?.end_date !== undefined
      ? dayjs(selectedRun.end_date).valueOf()
      : Date.now();

  if (ganttItems.length === 0 && (estimates?.size ?? 0) === 0) {
    const minMs =
      selectedRun?.start_date !== null && selectedRun?.start_date !== undefined
        ? dayjs(selectedRun.start_date).valueOf()
        : Date.now();

    return { maxMs: effectiveEndMs, minMs };
  }

  let minTime = Infinity;
  let maxTime = -Infinity;

  for (const item of ganttItems) {
    if (item.x[0] < minTime) {
      [minTime] = item.x;
    }
    maxTime = Math.max(maxTime, item.x[1], item.x[0] + (item.medianMs ?? 0));
  }

  estimates?.forEach(({ end, start }) => {
    minTime = Math.min(minTime, start);
    maxTime = Math.max(maxTime, end);
  });
  const totalDuration = maxTime - minTime;

  return {
    maxMs: maxTime + totalDuration * 0.05,
    minMs: minTime - totalDuration * 0.02,
  };
};

const getGanttTryKey = ({ mapIndex, regionId, regionIndex, taskId }: GanttDataItem) =>
  `${taskId}:${regionId ?? ""}:${regionIndex ?? -1}:${mapIndex ?? -1}`;

/**
 * Precompute the maximum try number for each task and region in O(n).
 * Pass the result to `getGanttSegmentTo` to avoid an O(n) scan per segment.
 */
export const buildMaxTryByKey = (ganttItems: Array<GanttDataItem>): Map<string, number> => {
  const map = new Map<string, number>();

  for (const item of ganttItems) {
    const key = getGanttTryKey(item);

    map.set(key, Math.max(map.get(key) ?? 0, item.tryNumber ?? 1));
  }

  return map;
};

/**
 * Whether a bar is the try the page shows: the one the URL names, else the newest. Pair it with
 * the selected row; an unnamed try reads as the newest, as `getGanttSegmentTo` leaves it unnamed.
 */
export const isSelectedGanttTry = ({
  item,
  maxTryByKey,
  selectedTryNumber,
}: {
  item: GanttDataItem;
  maxTryByKey: Map<string, number>;
  selectedTryNumber: string | null;
}) =>
  item.tryNumber !== undefined &&
  item.tryNumber ===
    (selectedTryNumber === null ? maxTryByKey.get(getGanttTryKey(item)) : Number(selectedTryNumber));

export const getGanttSegmentTo = ({
  dagId,
  item,
  maxTryByKey,
  pathname,
  runId,
  searchParams: baseSearchParams,
}: GanttSegmentLinkParams): To | undefined => {
  if (!runId) {
    return undefined;
  }

  const { isGroup, isMapped, taskId, tryNumber } = item;

  const segmentPathname = buildTaskInstanceUrl({
    currentPathname: pathname,
    dagId,
    isGroup: Boolean(isGroup),
    isMapped: Boolean(isMapped),
    mapIndex: item.mapIndex === undefined ? undefined : String(item.mapIndex),
    runId,
    taskId,
  });

  const searchParams = stripExecutionParams(baseSearchParams);

  if (item.regionId !== undefined && item.regionIndex !== undefined) {
    searchParams.set(SearchParamsKeys.REGION_ID, item.regionId);
    searchParams.set(SearchParamsKeys.REGION_INDEX, item.regionIndex.toString());
  }

  // The coordinate addresses the row; the loop and pass are what the breadcrumb and the filter
  // read, so a bar carries both and clicking one lands on the pass it was drawn for.
  if (item.loopIteration !== null && item.loopIteration !== undefined) {
    searchParams.set(SearchParamsKeys.LOOP_ID, item.loopIteration.loop_id);
    searchParams.set(SearchParamsKeys.ITERATION, item.loopIteration.iteration.toString());
  } else {
    searchParams.delete(SearchParamsKeys.LOOP_ID);
    searchParams.delete(SearchParamsKeys.ITERATION);
  }

  if (tryNumber !== undefined && tryNumber < (maxTryByKey.get(getGanttTryKey(item)) ?? 1)) {
    searchParams.set(SearchParamsKeys.TRY_NUMBER, tryNumber.toString());
  }

  return {
    pathname: segmentPathname,
    search: searchParams.toString(),
  };
};

/** Default number of time labels along the Gantt axis (endpoints included). */
export const GANTT_TIME_AXIS_TICK_COUNT = 8;

export type GanttAxisTickLabelAlign = "center" | "left" | "right";

export type GanttAxisTick = {
  label: string;
  labelAlign: GanttAxisTickLabelAlign;
  leftPct: number;
};

/** Elapsed time from the chart origin (`minMs`), formatted like grid duration labels (no wall-clock). */
const formatElapsedMsForGanttAxis = (elapsedMs: number, locale?: string): string => {
  const seconds = Math.max(0, elapsedMs / 1000);

  return renderDuration(seconds, locale) ?? "0s";
};

export const buildGanttTimeAxisTicks = (
  minMs: number,
  maxMs: number,
  { locale, tickCount = GANTT_TIME_AXIS_TICK_COUNT }: { locale?: string; tickCount?: number } = {},
): Array<GanttAxisTick> => {
  const spanMs = Math.max(1, maxMs - minMs);
  const denominator = Math.max(1, tickCount - 1);
  const lastIndex = tickCount - 1;
  const ticks: Array<GanttAxisTick> = [];
  // Snap to the units people count in, the way the Chart.js duration axes do. Evenly dividing the
  // raw span reads fine at truncated whole seconds but not at this precision: a 7s span became
  // "0s | 1.17s | 2.33s | 3.5s". The last tick keeps the true span so the axis still ends at it.
  const stepMs = getDurationTickStep(spanMs / 1000, denominator) * 1000;

  for (let tickIndex = 0; tickIndex < tickCount; tickIndex += 1) {
    // A snapped step overshoots a short span, so stop at the first tick that reaches it rather than
    // clamping the remaining ones onto the span: identical ticks stack gridlines and labels on top
    // of each other at the right edge.
    const isLastTick = tickIndex === lastIndex || (tickIndex > 0 && tickIndex * stepMs >= spanMs);
    const elapsedMs = tickCount > 1 && isLastTick ? spanMs : tickIndex * stepMs;
    const labelAlign: GanttAxisTickLabelAlign =
      tickCount === 1 || tickIndex === 0 ? "left" : isLastTick ? "right" : "center";

    ticks.push({
      label: formatElapsedMsForGanttAxis(elapsedMs, locale),
      labelAlign,
      leftPct: (elapsedMs / spanMs) * 100,
    });

    if (isLastTick) {
      break;
    }
  }

  return ticks;
};
