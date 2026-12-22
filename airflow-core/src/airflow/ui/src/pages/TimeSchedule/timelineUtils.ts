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
import timezone from "dayjs/plugin/timezone";
import utc from "dayjs/plugin/utc";

import type { TimeScheduleItem } from "openapi/requests/types.gen";

import { renderDuration } from "src/utils/datetimeUtils";

import {
  DAY_DURATION_MS,
  DAY_MINUTES,
  DAY_ROW_MIN_HEIGHT_PX,
  DAY_LANE_HEIGHT_PX,
  DAY_ROW_PADDING_PX,
} from "./constants";
import type {
  AggregationMode,
  DayRowLayout,
  RowSortMode,
  TimelineItem,
  TimelineRow,
  TimeMarker,
  TimeScale,
  ViewMode,
  WeekItemLayout,
} from "./types";

dayjs.extend(utc);
dayjs.extend(timezone);

const getLocalStartTimeSortValue = (startDate: string | null, selectedTimezone: string) => {
  if (startDate === null) {
    return 0;
  }

  const localStart = dayjs(startDate).tz(selectedTimezone);

  return (
    localStart.hour() * 60 * 60 * 1000 +
    localStart.minute() * 60 * 1000 +
    localStart.second() * 1000 +
    localStart.millisecond()
  );
};

type BuildTimelineRowsParams = {
  readonly items: Array<TimelineItem>;
  readonly rowSortMode: RowSortMode;
  readonly selectedTimezone: string;
};

export const buildTimelineRows = ({
  items,
  rowSortMode,
  selectedTimezone,
}: BuildTimelineRowsParams): Array<TimelineRow> => {
  const rowsByDagId = new Map<string, Array<TimelineItem>>();

  items.forEach((item) => {
    const rowItems = rowsByDagId.get(item.dag_id);

    if (rowItems) {
      rowItems.push(item);
    } else {
      rowsByDagId.set(item.dag_id, [item]);
    }
  });

  return Array.from(rowsByDagId, ([dagId, rowItems]) => ({
    dag_display_name: rowItems[0]?.dag_display_name ?? dagId,
    dag_id: dagId,
    items: rowItems.sort(
      (left, right) =>
        getLocalStartTimeSortValue(left.start_date, selectedTimezone) -
        getLocalStartTimeSortValue(right.start_date, selectedTimezone),
    ),
  })).sort((left, right) => {
    if (rowSortMode === "dagIdAscending") {
      return left.dag_id.localeCompare(right.dag_id);
    }
    if (rowSortMode === "dagIdDescending") {
      return right.dag_id.localeCompare(left.dag_id);
    }
    const difference =
      getLocalStartTimeSortValue(left.items[0]?.start_date ?? null, selectedTimezone) -
      getLocalStartTimeSortValue(right.items[0]?.start_date ?? null, selectedTimezone);

    return difference || left.dag_id.localeCompare(right.dag_id);
  });
};

export const getPosition = (value: dayjs.Dayjs, dayStart: dayjs.Dayjs) =>
  Math.max(0, Math.min(100, (value.diff(dayStart) / DAY_DURATION_MS) * 100));

const STATE_ICON_AND_SPACING_WIDTH_PX = 18;
const DURATION_CHARACTER_WIDTH_PX = 10;

export const getTimelineDurationSeconds = (durationMs: number) =>
  durationMs >= 60_000 ? Math.floor(durationMs / 60_000) * 60 : durationMs / 1000;

export const getTimelineBarMinimumWidth = (durationMs: number, locale?: string) =>
  STATE_ICON_AND_SPACING_WIDTH_PX +
  (durationMs > 0 ? (renderDuration(getTimelineDurationSeconds(durationMs), locale)?.length ?? 0) : 0) *
    DURATION_CHARACTER_WIDTH_PX;

export const getVisualDurationWidth = (durationMs: number, locale?: string) =>
  `max(${getTimelineBarMinimumWidth(durationMs, locale)}px, ${(durationMs / DAY_DURATION_MS) * 100}%)`;

export const getTimelineBarLeft = (startPosition: number, width: number | string) =>
  `min(${startPosition}%, calc(100% - ${typeof width === "number" ? `${width}px` : width}))`;

type BuildDayRowLayoutsParams = {
  readonly locale?: string;
  readonly rows: Array<TimelineRow>;
  readonly selectedTimezone: string;
  readonly timelineWidth: number;
};

export const buildDayRowLayouts = ({
  locale,
  rows,
  selectedTimezone,
  timelineWidth,
}: BuildDayRowLayoutsParams): Array<DayRowLayout> =>
  rows.map((row) => {
    const laneEnds: Array<number> = [];
    const items = [...row.items]
      .sort(
        (left, right) =>
          getLocalStartTimeSortValue(left.start_date, selectedTimezone) -
          getLocalStartTimeSortValue(right.start_date, selectedTimezone),
      )
      .map((item) => {
        const start = dayjs(item.start_date).tz(selectedTimezone);
        const startX = (getPosition(start, start.startOf("day")) / 100) * timelineWidth;
        const width = Math.max(
          getTimelineBarMinimumWidth(item.duration_ms, locale),
          (item.duration_ms / DAY_DURATION_MS) * timelineWidth,
        );
        let lane = laneEnds.findIndex((laneEnd) => laneEnd <= startX);

        if (lane === -1) {
          lane = laneEnds.length;
          laneEnds.push(startX + width);
        } else {
          laneEnds[lane] = startX + width;
        }

        return { item, lane };
      });
    const height = Math.max(DAY_ROW_MIN_HEIGHT_PX, laneEnds.length * DAY_LANE_HEIGHT_PX + DAY_ROW_PADDING_PX);

    return { height, items, row };
  });

type BuildWeekItemLayoutsParams = {
  readonly contentHeight: number;
  readonly items: Array<TimelineItem>;
  readonly selectedTimezone: string;
};

export const buildWeekItemLayouts = ({
  contentHeight,
  items,
  selectedTimezone,
}: BuildWeekItemLayoutsParams): Array<WeekItemLayout> => {
  const positionedItems = items
    .map((item) => {
      const start = dayjs(item.start_date).tz(selectedTimezone);
      const height = Math.min(
        contentHeight,
        Math.max(20, (item.duration_ms / DAY_DURATION_MS) * contentHeight),
      );

      return { height, item, startY: (getPosition(start, start.startOf("day")) / 100) * contentHeight };
    })
    .sort((left, right) => left.startY - right.startY || right.height - left.height);
  const layouts: Array<WeekItemLayout> = [];

  for (let clusterStart = 0; clusterStart < positionedItems.length;) {
    const firstItem = positionedItems[clusterStart];

    if (firstItem === undefined) {
      break;
    }
    let clusterEnd = firstItem.startY + firstItem.height;
    let clusterEndIndex = clusterStart + 1;

    while (clusterEndIndex < positionedItems.length) {
      const item = positionedItems[clusterEndIndex];

      if (item === undefined || item.startY >= clusterEnd) {
        break;
      }

      clusterEnd = Math.max(clusterEnd, item.startY + item.height);
      clusterEndIndex += 1;
    }
    const columnEnds: Array<number> = [];
    const clusterLayouts = positionedItems.slice(clusterStart, clusterEndIndex).map((positionedItem) => {
      let column = columnEnds.findIndex((columnEnd) => columnEnd <= positionedItem.startY);

      if (column === -1) {
        column = columnEnds.length;
        columnEnds.push(positionedItem.startY + positionedItem.height);
      } else {
        columnEnds[column] = positionedItem.startY + positionedItem.height;
      }

      return {
        column,
        height: positionedItem.height,
        item: positionedItem.item,
        top: Math.min(positionedItem.startY, contentHeight - positionedItem.height),
      };
    });

    layouts.push(...clusterLayouts.map((layout) => ({ ...layout, columnCount: columnEnds.length })));
    clusterStart = clusterEndIndex;
  }

  return layouts;
};

export const buildTimeMarkers = (timeScale: TimeScale): Array<TimeMarker> =>
  Array.from({ length: Math.floor(DAY_MINUTES / timeScale) + 1 }, (_, index) => {
    const minute = index * timeScale;

    return {
      label: `${String(Math.floor(minute / 60)).padStart(2, "0")}:${String(minute % 60).padStart(2, "0")}`,
      minute,
      position: (minute / DAY_MINUTES) * 100,
    };
  });

export const buildHourMarkers = () =>
  Array.from({ length: 25 }, (_, index) => ({
    minute: index * 60,
    position: (index * 60 * 100) / DAY_MINUTES,
  }));

type AggregationOptions = {
  readonly aggregationMode: AggregationMode;
  readonly selectedTimezone: string;
  readonly timeScale: TimeScale;
  readonly viewMode: ViewMode;
};

const calculateAverage = (values: Array<number>) =>
  values.reduce((sum, value) => sum + value, 0) / values.length;

export const aggregateTimeScheduleItems = (
  runs: ReadonlyArray<TimeScheduleItem>,
  { aggregationMode, selectedTimezone, timeScale, viewMode }: AggregationOptions,
): Array<TimelineItem> => {
  const groups = new Map<string, [TimeScheduleItem, ...Array<TimeScheduleItem>]>();

  for (const run of runs) {
    const start = dayjs(run.start_date).tz(selectedTimezone);
    const bucket = Math.floor((start.hour() * 60 + start.minute()) / timeScale);
    const weekday = viewMode === "week" ? start.day() : "";
    const key = `${run.dag_id}:${run.state}:${weekday}:${bucket}`;
    const group = groups.get(key);

    if (group) {
      group.push(run);
    } else {
      groups.set(key, [run]);
    }
  }

  return Array.from(groups.values(), (group) => {
    const [first] = group;
    const runIds = group.map((run) => run.dag_run_id);

    if (group.length === 1 || aggregationMode === "min") {
      const shortest = group.reduce((best, run) => (run.duration_ms < best.duration_ms ? run : best));

      return { ...shortest, runIds };
    }

    // Align dates at local midnight, retaining elapsed time for runs crossing midnight.
    const starts: Array<number> = [];
    const ends: Array<number> = [];

    for (const run of group) {
      const localStart = dayjs(run.start_date).tz(selectedTimezone);
      const dayStart = localStart.startOf("day");

      starts.push(localStart.diff(dayStart));
      ends.push(dayjs(run.end_date ?? run.start_date).diff(dayStart));
    }

    const midnight = dayjs(first.start_date).tz(selectedTimezone).startOf("day");
    // The full span can start and end on different runs.
    const start = aggregationMode === "max" ? Math.min(...starts) : calculateAverage(starts);
    const end = aggregationMode === "max" ? Math.max(...ends) : calculateAverage(ends);

    return {
      ...first,
      duration_ms: end - start,
      end_date: midnight.add(end, "millisecond").toISOString(),
      runIds,
      start_date: midnight.add(start, "millisecond").toISOString(),
    };
  });
};
