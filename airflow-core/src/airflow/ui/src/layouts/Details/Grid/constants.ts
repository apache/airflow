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

// Grid layout constants - shared between Grid and Gantt for alignment
export const ROW_HEIGHT = 20;
/** Map indexes listed per page when a mapped task is expanded. */
export const MAPPED_PAGE_SIZE = 10;
/** Height of a task bar / badge within a row — matches the unmapped GridTI badge height. */
export const TASK_BAR_HEIGHT_PX = 14;
export const GRID_HEADER_PADDING_PX = 16; // pt={4} = 4 * 4 = 16px
/** Narrowest the task name column gets; it also pins the older-runs button when the Grid scrolls. */
export const TASK_NAME_COLUMN_MIN_WIDTH_PX = 200;
/** Longer names truncate, so a long label cannot push the Gantt out of view. */
export const TASK_NAME_COLUMN_MAX_WIDTH_PX = 360;
/**
 * Strip kept clear at the Grid's inline end, where whatever sits there covers the run columns: the
 * vertical scrollbar, which overlay scrollbars leave inside clientWidth instead of outside it
 * (#69447), and the details panel's collapse button. The spacer holds it open at the end of the
 * content and the run reveal keeps out of it, so both read it from here.
 */
export const SCROLLBAR_SPACER_WIDTH_PX = 16;
/** Widened to this while the pinned newer/reset buttons are shown, which cover more of that edge. */
export const PINNED_RUN_BUTTONS_WIDTH_PX = 32;
export const GRID_HEADER_HEIGHT_PX = 100; // height="100px" for duration bars

// Gantt chart's x-axis height (time labels at top of chart)
export const GANTT_AXIS_HEIGHT_PX = 36;

// Padding at top of Gantt scroll content so task rows share scrollTop with Grid
// (grid scroll begins with sticky header; Gantt begins with the time axis).
export const GANTT_TOP_PADDING_PX = GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX - GANTT_AXIS_HEIGHT_PX;

/** Offset from scroll top to the first task row — used to align Grid and Gantt virtualizers. */
export const GANTT_ROW_OFFSET_PX = GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX;

// Version indicator constants
export const BAR_HEIGHT = GRID_HEADER_HEIGHT_PX; // Duration bar height matches grid header
export const BUNDLE_VERSION_INDICATOR_TOP = 93; // Position from top for bundle version icon
export const BUNDLE_VERSION_INDICATOR_LEFT = -2; // Position from left for bundle version icon
export const BUNDLE_VERSION_ICON_SIZE = 15; // Size of the git commit icon
export const DAG_VERSION_INDICATOR_HEIGHT = 104; // Height of the vertical line indicator
export const VERSION_INDICATOR_Z_INDEX = 1; // Z-index for version indicators
export const SELECTED_TASK_OUTLINE_COLOR = {
  dark: "brand.contrast",
  light: "brand.solid",
} as const;

// Render a gradient to indicate a saved note on a Dag run or task instance
export const NOTE_GRADIENT =
  "linear-gradient(45deg, var(--chakra-colors-color-palette-solid) calc(100% - 8px), var(--chakra-colors-color-palette-emphasized) calc(100% - 8px))";
