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
import { SearchParamsKeys } from "src/constants/searchParams";
import { isPrefixSearch, useAdvancedSearchArg } from "src/hooks/useAdvancedSearch";

const {
  DAG_ID_PATTERN: DAG_ID_PATTERN_PARAM,
  NAME_PATTERN: NAME_PATTERN_PARAM,
  OPERATOR_NAME_PATTERN: OPERATOR_NAME_PATTERN_PARAM,
  POOL_NAME_PATTERN: POOL_NAME_PATTERN_PARAM,
  QUEUE_NAME_PATTERN: QUEUE_NAME_PATTERN_PARAM,
  RENDERED_MAP_INDEX: RENDERED_MAP_INDEX_PARAM,
  RUN_ID_PATTERN: RUN_ID_PATTERN_PARAM,
} = SearchParamsKeys;

export const useTaskInstanceSearchArgs = ({
  runId,
  searchParams,
}: {
  readonly runId: string | undefined;
  readonly searchParams: URLSearchParams;
}) => {
  const dagIdPatternArg = useAdvancedSearchArg({
    patternApiKey: "dag_id_pattern",
    prefixApiKey: "dag_id_prefix_pattern",
    storageKey: DAG_ID_PATTERN_PARAM,
    value: searchParams.get(DAG_ID_PATTERN_PARAM),
  });
  const runIdPatternArg = useAdvancedSearchArg({
    patternApiKey: "run_id_pattern",
    prefixApiKey: "run_id_prefix_pattern",
    storageKey: RUN_ID_PATTERN_PARAM,
    // TaskInstancesFilter only offers a run id filter when no run is in the route. Applying one anyway
    // lets a pattern carried over from the grid empty this table with no filter chip there to clear it.
    value: runId === undefined ? searchParams.get(RUN_ID_PATTERN_PARAM) : null,
  });
  const taskDisplayNameArg = useAdvancedSearchArg({
    patternApiKey: "task_display_name_pattern",
    prefixApiKey: "task_display_name_prefix_pattern",
    storageKey: NAME_PATTERN_PARAM,
    value: searchParams.get(NAME_PATTERN_PARAM),
  });
  const operatorNameArg = useAdvancedSearchArg({
    patternApiKey: "operator_name_pattern",
    prefixApiKey: "operator_name_prefix_pattern",
    storageKey: OPERATOR_NAME_PATTERN_PARAM,
    value: searchParams.get(OPERATOR_NAME_PATTERN_PARAM),
  });
  const poolNameArg = useAdvancedSearchArg({
    patternApiKey: "pool_name_pattern",
    prefixApiKey: "pool_name_prefix_pattern",
    storageKey: POOL_NAME_PATTERN_PARAM,
    value: searchParams.get(POOL_NAME_PATTERN_PARAM),
  });
  const queueNameArg = useAdvancedSearchArg({
    patternApiKey: "queue_name_pattern",
    prefixApiKey: "queue_name_prefix_pattern",
    storageKey: QUEUE_NAME_PATTERN_PARAM,
    value: searchParams.get(QUEUE_NAME_PATTERN_PARAM),
  });
  const renderedMapIndexArg = useAdvancedSearchArg({
    patternApiKey: "rendered_map_index_pattern",
    prefixApiKey: "rendered_map_index_prefix_pattern",
    storageKey: RENDERED_MAP_INDEX_PARAM,
    value: searchParams.get(RENDERED_MAP_INDEX_PARAM),
  });

  const args = [
    dagIdPatternArg,
    runIdPatternArg,
    taskDisplayNameArg,
    operatorNameArg,
    poolNameArg,
    queueNameArg,
    renderedMapIndexArg,
  ];

  return {
    prefixSearch: args.some(isPrefixSearch),
    searchArgs: {
      ...dagIdPatternArg,
      ...operatorNameArg,
      ...poolNameArg,
      ...queueNameArg,
      ...renderedMapIndexArg,
      ...runIdPatternArg,
      ...taskDisplayNameArg,
    },
  };
};
