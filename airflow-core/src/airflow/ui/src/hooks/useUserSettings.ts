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
import { useLocalStorage } from "usehooks-ts";

import type { Direction } from "src/components/Graph/DirectionDropdown";

import {
  CLEAR_KEEP_TASK_STATE_KEY,
  CLEAR_PREVENT_RUNNING_TASK_KEY,
  CLEAR_RUN_DEFAULT_OPTIONS_KEY,
  CLEAR_TASK_INSTANCE_DEFAULT_OPTIONS_KEY,
  DAGS_LIST_DISPLAY_KEY,
  DAGS_LIST_SHOW_RECENT_TASKS_KEY,
  DEFAULT_GRAPH_DIRECTION_KEY,
  DEFAULT_MATCH_ANYWHERE_KEY,
  DEFAULT_TASK_GROUPS_EXPANDED_KEY,
  DEFAULT_LANDING_PAGE_KEY,
  DEFAULT_TASK_INSTANCE_TAB_KEY,
  MARK_TASK_INSTANCE_DEFAULT_OPTIONS_KEY,
  SHOW_ALL_DEPENDENCIES_KEY,
} from "src/constants/localStorage";
import type { DefaultTaskInstanceTab } from "src/constants/tab";
import { useConfig } from "src/queries/useConfig";

/** Page shown at the app root. */
export type LandingPageOption = "dags" | "dashboard";

/** Layout of the Dags list. */
export type DagsListDisplay = "card" | "table";

/**
 * User-configurable defaults surfaced in the Settings page and consumed as
 * fallbacks by the individual features. Everything is persisted in this
 * browser's localStorage only — there is no server-side user profile.
 */

/** Fallback graph layout direction used when a graph has no per-graph choice. */
export const useDefaultGraphDirection = () =>
  useLocalStorage<Direction>(DEFAULT_GRAPH_DIRECTION_KEY, "RIGHT");

/** Whether Dag graphs without a choice of their own show the Dag's asset and Dag dependencies. */
export const useDefaultShowAllDependencies = () => useLocalStorage<boolean>(SHOW_ALL_DEPENDENCIES_KEY, false);

export const useDefaultTaskGroupsExpanded = () =>
  useLocalStorage<boolean>(DEFAULT_TASK_GROUPS_EXPANDED_KEY, false);

/**
 * Fallback for the per-searchbar "match anywhere" (substring) toggle: the value a searchbar uses
 * when neither the URL nor its own localStorage entry says otherwise. The user's stored choice wins;
 * when they never saved one, the admin's server-side default ([api] default_match_anywhere) is used.
 */
export const useDefaultMatchAnywhere = () =>
  useLocalStorage<boolean>(DEFAULT_MATCH_ANYWHERE_KEY, Boolean(useConfig("default_match_anywhere")));

/** Default selection for the Dag-run Clear dialog toggle (existing / only-failed / queue-new). */
export const useClearRunDefaultOptions = () =>
  useLocalStorage<Array<string>>(CLEAR_RUN_DEFAULT_OPTIONS_KEY, ["existingTasks"]);

/** Default selection for the task-instance Clear dialog toggle (past / future / … / only-failed). */
export const useClearTaskInstanceDefaultOptions = () =>
  useLocalStorage<Array<string>>(CLEAR_TASK_INSTANCE_DEFAULT_OPTIONS_KEY, ["downstream"]);

/** Default state of the "prevent running tasks" checkbox when clearing task instances. */
export const useClearPreventRunningTaskDefault = () =>
  useLocalStorage<boolean>(CLEAR_PREVENT_RUNNING_TASK_KEY, true);

/** Default state of the "keep task state" checkbox when clearing task instances. */
export const useClearKeepTaskStateDefault = () => useLocalStorage<boolean>(CLEAR_KEEP_TASK_STATE_KEY, false);

/** Default selection for the "Mark as" task-instance dialog toggle (past / future / … ). */
export const useMarkTaskInstanceDefaultOptions = () =>
  useLocalStorage<Array<string>>(MARK_TASK_INSTANCE_DEFAULT_OPTIONS_KEY, []);

/** Tab shown first when a task instance is opened without an explicit tab in the URL. */
export const useDefaultTaskInstanceTab = () =>
  useLocalStorage<DefaultTaskInstanceTab>(DEFAULT_TASK_INSTANCE_TAB_KEY, "logs");

/** Page the app root ("/") lands on: the dashboard or the Dags list. */
export const useDefaultLandingPage = () =>
  useLocalStorage<LandingPageOption>(DEFAULT_LANDING_PAGE_KEY, "dashboard");

/** Whether the Dags list shows recent tasks; off also skips fetching them. */
export const useShowDagsListRecentTasks = () =>
  useLocalStorage<boolean>(DAGS_LIST_SHOW_RECENT_TASKS_KEY, true);

/**
 * Card or table layout of the Dags list. The user's stored choice wins; when they never saved one,
 * the admin's server-side default ([api] default_dags_list_display) is used.
 */
export const useDagsListDisplay = () =>
  useLocalStorage<DagsListDisplay>(
    DAGS_LIST_DISPLAY_KEY,
    useConfig("default_dags_list_display") === "table" ? "table" : "card",
  );
