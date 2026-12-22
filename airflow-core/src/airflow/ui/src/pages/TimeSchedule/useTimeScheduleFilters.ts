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
import { useSearchParams } from "react-router-dom";

import { SearchParamsKeys } from "src/constants/searchParams";
import { useConfig } from "src/queries/useConfig";
import { useFiltersHandler, type FilterableSearchParamsKeys } from "src/utils";

import { DAG_RUN_LIMITS } from "./types";

export const useTimeScheduleFilters = () => {
  const [searchParams, setSearchParams] = useSearchParams();
  const requestedLimit = Number(searchParams.get(SearchParamsKeys.LIMIT));
  const dagRunLimit = DAG_RUN_LIMITS.find((limit) => limit === requestedLimit) ?? DAG_RUN_LIMITS[0];
  const aggregation = searchParams.get("aggregation");
  const setOption = (key: string, value: number | string) => {
    const params = new URLSearchParams(searchParams);

    params.set(key, String(value));
    setSearchParams(params, { replace: true });
  };
  const multiTeamEnabled = Boolean(useConfig("multi_team"));
  const searchParamKeys: Array<FilterableSearchParamsKeys> = [
    SearchParamsKeys.DAG_ID_PATTERN,
    SearchParamsKeys.STATE,
    SearchParamsKeys.RUN_TYPE,
    SearchParamsKeys.RUN_AFTER_RANGE,
    SearchParamsKeys.START_DATE_RANGE,
    SearchParamsKeys.DURATION_GTE,
    SearchParamsKeys.DURATION_LTE,
    SearchParamsKeys.TAGS,
    SearchParamsKeys.TIMETABLE_TYPE,
    SearchParamsKeys.PAUSED,
  ];

  if (multiTeamEnabled) {
    searchParamKeys.push(SearchParamsKeys.TEAMS);
  }
  const { filterConfigs, handleFiltersChange, initialValues } = useFiltersHandler(searchParamKeys);

  const query = new URLSearchParams();
  const forwardedKeys = [
    SearchParamsKeys.DAG_ID_PATTERN,
    SearchParamsKeys.STATE,
    SearchParamsKeys.RUN_TYPE,
    SearchParamsKeys.RUN_AFTER_GTE,
    SearchParamsKeys.RUN_AFTER_LTE,
    SearchParamsKeys.START_DATE_GTE,
    SearchParamsKeys.START_DATE_LTE,
    SearchParamsKeys.DURATION_GTE,
    SearchParamsKeys.DURATION_LTE,
    SearchParamsKeys.TAGS,
    SearchParamsKeys.TAGS_MATCH_MODE,
    SearchParamsKeys.TIMETABLE_TYPE,
    SearchParamsKeys.PAUSED,
    ...(multiTeamEnabled ? [SearchParamsKeys.TEAMS] : []),
  ];

  for (const key of forwardedKeys) {
    for (const value of searchParams.getAll(key)) {
      if (value !== "") {
        query.append(key, value);
      }
    }
  }
  query.set(SearchParamsKeys.LIMIT, String(dagRunLimit));

  return {
    aggregationMode: aggregation === "min" || aggregation === "max" ? aggregation : "mean",
    controls: {
      filterConfigs,
      initialValues,
      onFiltersChange: handleFiltersChange,
    },
    dagRunLimit,
    setOption,
    streamQuery: query.toString(),
    timeScale: Number(searchParams.get("time_scale")),
    viewMode: searchParams.get("view") === "week" ? "week" : "day",
  } as const;
};
