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
import { Flex } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";

import { useTaskInstanceServiceGetTaskInstances } from "openapi/queries";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { RouterLink, ActionBar } from "src/system-components";

import { ClearTaskInstanceButton } from "src/components/Clear";
import { DagVersion } from "src/components/DagVersion";
import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import {
  SelectionHeaderCheckbox,
  SelectionProvider,
  SelectionRowCheckbox,
  useRowSelection,
  type GetColumnsParams,
} from "src/components/DataTable/useRowSelection";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { DurationCell } from "src/components/DurationCell";
import { ErrorAlert } from "src/components/ErrorAlert";
import { MarkTaskInstanceAsButton } from "src/components/MarkAs";
import { PluginActions } from "src/components/PluginActions";
import { PluginActionsProvider } from "src/components/PluginActions/PluginActionsContext";
import { StateBadge } from "src/components/StateBadge";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";
import { TruncatedText } from "src/components/TruncatedText";

import {
  mergePersistentSearchParams,
  usePersistentSearchParamKeys,
} from "src/constants/persistentSearchParams";
import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { isPrefixSearch, useAdvancedSearchArg } from "src/hooks/useAdvancedSearch";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useConfig } from "src/queries/useConfig";
import { useLoopGroupIds } from "src/queries/useIsLoopGroup";
import { formatNumber, useAutoRefresh, isStatePending, useDocumentTitle } from "src/utils";
import { shouldListReportError } from "src/utils/errorHandling";
import { getTaskInstanceLink } from "src/utils/links";

import BulkClearTaskInstancesButton from "./BulkClearTaskInstancesButton";
import BulkDeleteTaskInstancesButton from "./BulkDeleteTaskInstancesButton";
import BulkMarkTaskInstancesAsButton from "./BulkMarkTaskInstancesAsButton";
import DeleteTaskInstanceButton from "./DeleteTaskInstanceButton";
import TaskInstanceNoteButton from "./TaskInstanceNoteButton";
import { TaskInstancesFilter } from "./TaskInstancesFilter";

type TaskInstanceRow = { row: { original: TaskInstanceResponse } };

// Matches the identifier the bulk task-instance endpoint echoes back in its
// ``success`` / ``errors`` lists, so the bulk response can deselect rows directly.
const getRowKey = (ti: TaskInstanceResponse) =>
  ti.region_id === undefined ? `${ti.dag_id}.${ti.dag_run_id}.${ti.task_id}[${ti.map_index}]` : ti.id;

const {
  DAG_ID_PATTERN: DAG_ID_PATTERN_PARAM,
  DAG_VERSION: DAG_VERSION_PARAM,
  DURATION_GTE: DURATION_GTE_PARAM,
  DURATION_LTE: DURATION_LTE_PARAM,
  END_DATE: END_DATE_PARAM,
  LOGICAL_DATE_GTE: LOGICAL_DATE_GTE_PARAM,
  LOGICAL_DATE_LTE: LOGICAL_DATE_LTE_PARAM,
  MAP_INDEX: MAP_INDEX_PARAM,
  NAME_PATTERN: NAME_PATTERN_PARAM,
  OPERATOR_NAME_PATTERN: OPERATOR_NAME_PATTERN_PARAM,
  POOL_NAME_PATTERN: POOL_NAME_PATTERN_PARAM,
  QUEUE_NAME_PATTERN: QUEUE_NAME_PATTERN_PARAM,
  RENDERED_MAP_INDEX: RENDERED_MAP_INDEX_PARAM,
  RUN_AFTER_GTE: RUN_AFTER_GTE_PARAM,
  RUN_AFTER_LTE: RUN_AFTER_LTE_PARAM,
  RUN_ID_PATTERN: RUN_ID_PATTERN_PARAM,
  START_DATE: START_DATE_PARAM,
  TASK_STATE: STATE_PARAM,
  TEAMS: TEAMS_PARAM,
  TRY_NUMBER: TRY_NUMBER_PARAM,
}: SearchParamsKeysType = SearchParamsKeys;

type ColumnProps = {
  readonly dagId?: string;
  readonly getLink: (ti: TaskInstanceResponse) => string;
  readonly hasLoopIteration: boolean;
  readonly runId?: string;
  readonly taskId?: string;
  readonly translate: TFunction;
};

const taskInstanceColumns = ({
  dagId,
  getLink,
  hasLoopIteration,
  multiTeam,
  runId,
  taskId,
  translate,
}: ColumnProps & GetColumnsParams): Array<ColumnDef<DataTableFeatures, TaskInstanceResponse>> => [
  {
    accessorKey: "select",
    cell: ({ row }) => <SelectionRowCheckbox rowKey={getRowKey(row.original)} />,
    enableHiding: false,
    enableSorting: false,
    header: () => <SelectionHeaderCheckbox />,
    meta: {
      skeletonWidth: 10,
    },
  },
  ...(Boolean(dagId)
    ? []
    : [
        {
          accessorKey: "dag_display_name",
          cell: ({ row: { original } }: TaskInstanceRow) => (
            <RouterLink to={`/dags/${original.dag_id}`}>
              <TruncatedText text={original.dag_display_name} />
            </RouterLink>
          ),
          enableSorting: false,
          header: translate("dagId"),
        },
      ]),
  ...(Boolean(runId)
    ? []
    : [
        {
          accessorKey: "run_after",
          cell: ({ row: { original } }: TaskInstanceRow) =>
            Boolean(taskId) ? (
              <RouterLink fontWeight="bold" to={getLink(original)}>
                <Time datetime={original.run_after} />
              </RouterLink>
            ) : (
              <Time datetime={original.run_after} />
            ),
          header: translate("dagRun_one"),
        },
        {
          accessorKey: "dag_run_id",
          cell: ({ row: { original } }: TaskInstanceRow) => (
            <RouterLink to={`/dags/${original.dag_id}/runs/${original.dag_run_id}`}>
              <TruncatedText text={original.dag_run_id} />
            </RouterLink>
          ),
          enableSorting: false,
          header: translate("dagRunId"),
        },
      ]),
  ...(Boolean(taskId)
    ? []
    : [
        {
          accessorKey: "task_display_name",
          cell: ({ row: { original } }: TaskInstanceRow) => (
            <RouterLink fontWeight="bold" to={getLink(original)}>
              <TruncatedText text={original.task_display_name} />
            </RouterLink>
          ),
          enableSorting: false,
          header: translate("taskId"),
        },
      ]),
  {
    accessorKey: "rendered_map_index",
    // Map index remains visible before a mapped task instance starts.
    cell: ({ row: { original } }) =>
      original.map_index >= 0 ? (
        <RouterLink fontWeight="bold" to={getLink(original)}>
          {original.rendered_map_index ?? original.map_index}
        </RouterLink>
      ) : (
        original.rendered_map_index
      ),
    header: translate("mapIndex"),
  },
  ...(hasLoopIteration
    ? [
        {
          accessorKey: "loop_iteration.loop_id",
          cell: ({ row: { original } }: TaskInstanceRow) => original.loop_iteration?.loop_id,
          // The endpoint has no sort for the loop a row belongs to, only for the pass within it.
          enableSorting: false,
          header: translate("common:filters.loop"),
          id: "loop",
        },
        {
          accessorKey: "loop_iteration",
          cell: ({ row: { original } }: TaskInstanceRow) => original.loop_iteration?.iteration,
          // The endpoint has no sort for the pass: a row's own region index is its map slot
          // once a mapped task runs inside a loop, and the enclosing pass is an ancestry walk
          // rather than a column.
          enableSorting: false,
          header: translate("taskInstance.iteration"),
        },
      ]
    : []),
  {
    accessorKey: "state",
    cell: ({
      row: {
        original: { state },
      },
    }) => (
      <StateBadge state={state}>
        {state ? translate(`common:states.${state}`) : translate("common:states.no_status")}
      </StateBadge>
    ),
    header: () => translate("state"),
  },
  ...(multiTeam
    ? [
        {
          accessorKey: "team_name",
          cell: ({ row: { original } }: TaskInstanceRow) => <TeamName teamName={original.team_name} />,
          enableSorting: false,
          header: translate("dagDetails.team"),
        },
      ]
    : []),
  {
    accessorKey: "start_date",
    cell: ({ row: { original } }) =>
      Boolean(taskId) && Boolean(runId) ? (
        <RouterLink fontWeight="bold" to={getLink(original)}>
          <Time datetime={original.start_date} />
        </RouterLink>
      ) : (
        <Time datetime={original.start_date} />
      ),
    header: translate("startDate"),
  },
  {
    accessorKey: "end_date",
    cell: ({ row: { original } }) => <Time datetime={original.end_date} />,
    header: translate("endDate"),
  },
  {
    accessorKey: "try_number",
    enableSorting: false,
    header: translate("tryNumber"),
  },
  {
    accessorKey: "pool",
    enableSorting: false,
    header: translate("taskInstance.pool"),
  },
  {
    accessorKey: "queue",
    enableSorting: false,
    header: translate("taskInstance.queue"),
  },
  {
    accessorKey: "executor",
    enableSorting: false,
    header: translate("taskInstance.executor"),
  },
  {
    accessorKey: "hostname",
    enableSorting: false,
    header: translate("taskInstance.hostname"),
  },
  {
    accessorKey: "operator_name",
    enableSorting: false,
    header: translate("task.operator"),
  },
  {
    accessorKey: "duration",
    cell: ({ row: { original } }) => <DurationCell duration={original.duration} />,
    header: translate("duration"),
  },
  {
    accessorKey: "dag_version",
    cell: ({ row: { original } }) => <DagVersion version={original.dag_version} />,
    enableSorting: false,
    header: translate("taskInstance.dagVersion"),
  },
  {
    accessorKey: "actions",
    cell: ({ row }) => (
      <Flex justifyContent="end">
        <TaskInstanceNoteButton taskInstance={row.original} />
        <ClearTaskInstanceButton taskInstance={row.original} />
        <MarkTaskInstanceAsButton taskInstance={row.original} />
        <DeleteTaskInstanceButton taskInstance={row.original} />
        <PluginActions entity={{ destination: "task_instance", taskInstance: row.original }} />
      </Flex>
    ),
    enableHiding: false,
    enableSorting: false,
    header: "",
    meta: {
      skeletonWidth: 10,
    },
  },
];

export const TaskInstances = () => {
  const { i18n, t: translate } = useTranslation();
  const { dagId, groupId, runId, taskId } = useParams();
  const loopsHere = useLoopGroupIds(groupId ?? taskId);
  // The Dag, run and task headers report a missing level; the mapped and group levels have no
  // header that does, so a 404 there is the list's to state.
  const isScopedToDagLevel =
    dagId !== undefined && groupId === undefined && !(runId !== undefined && taskId !== undefined);

  // Only the standalone list page owns the tab title; nested tabs inherit their parent page's title.
  useDocumentTitle(dagId === undefined ? translate("common:taskInstance_other") : undefined);

  const [searchParams] = useSearchParams();
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  const { setTableURLState, tableURLState } = useTableURLState({
    columnVisibility: {
      dag_run_id: false,
      dag_version: false,
      end_date: false,
      executor: false,
      hostname: false,
      pool: false,
      queue: false,
    },
  });
  const { cursor, pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["-id"];

  const filteredState = searchParams.getAll(STATE_PARAM);
  const filteredDagVersion = searchParams.get(DAG_VERSION_PARAM);
  const durationGte = searchParams.get(DURATION_GTE_PARAM);
  const durationLte = searchParams.get(DURATION_LTE_PARAM);
  const logicalDateGte = searchParams.get(LOGICAL_DATE_GTE_PARAM);
  const logicalDateLte = searchParams.get(LOGICAL_DATE_LTE_PARAM);
  const runAfterGte = searchParams.get(RUN_AFTER_GTE_PARAM);
  const runAfterLte = searchParams.get(RUN_AFTER_LTE_PARAM);
  const tryNumberFilter = searchParams.get(TRY_NUMBER_PARAM);
  const mapIndexFilter = searchParams.get(MAP_INDEX_PARAM);
  const loopFilter = searchParams.get(SearchParamsKeys.LOOP_ID);
  // The filter now survives navigation, so a loop carried in from elsewhere is ignored unless
  // this page is actually inside it. A loop lives in one run, and the endpoint rejects the
  // filter without one, so the cross-run Task page drops it rather than asking for a 400.
  const loopInScope = loopFilter !== null && runId !== undefined && loopsHere.includes(loopFilter);
  const iterationFilter = searchParams.get(SearchParamsKeys.ITERATION);
  const parsedIteration = iterationFilter === null ? Number.NaN : Number.parseInt(iterationFilter, 10);
  const startDate = searchParams.get(START_DATE_PARAM);
  const endDate = searchParams.get(END_DATE_PARAM);
  const poolNamePattern = searchParams.get(POOL_NAME_PATTERN_PARAM);
  const queueNamePattern = searchParams.get(QUEUE_NAME_PATTERN_PARAM);
  const operatorNamePattern = searchParams.get(OPERATOR_NAME_PATTERN_PARAM);
  const renderedMapIndexFilter = searchParams.get(RENDERED_MAP_INDEX_PARAM);
  const filteredDagIdPattern = searchParams.get(DAG_ID_PATTERN_PARAM);
  // TaskInstancesFilter only offers a run id filter when no run is in the route. Applying one anyway
  // lets a pattern carried over from the grid empty this table with no filter chip there to clear it.
  const filteredRunId = runId === undefined ? searchParams.get(RUN_ID_PATTERN_PARAM) : null;
  const hasFilteredState = filteredState.length > 0;
  const taskDisplayNamePattern = searchParams.get(NAME_PATTERN_PARAM);
  const teams = searchParams.getAll(TEAMS_PARAM);

  const refetchInterval = useAutoRefresh({});

  const dagIdPatternArg = useAdvancedSearchArg({
    patternApiKey: "dagIdPattern",
    prefixApiKey: "dagIdPrefixPattern",
    storageKey: DAG_ID_PATTERN_PARAM,
    value: filteredDagIdPattern,
  });
  const runIdPatternArg = useAdvancedSearchArg({
    patternApiKey: "runIdPattern",
    prefixApiKey: "runIdPrefixPattern",
    storageKey: RUN_ID_PATTERN_PARAM,
    value: filteredRunId,
  });
  const taskDisplayNameArg = useAdvancedSearchArg({
    patternApiKey: "taskDisplayNamePattern",
    prefixApiKey: "taskDisplayNamePrefixPattern",
    storageKey: NAME_PATTERN_PARAM,
    value: taskDisplayNamePattern,
  });
  const operatorNameArg = useAdvancedSearchArg({
    patternApiKey: "operatorNamePattern",
    prefixApiKey: "operatorNamePrefixPattern",
    storageKey: OPERATOR_NAME_PATTERN_PARAM,
    value: operatorNamePattern,
  });
  const poolNameArg = useAdvancedSearchArg({
    patternApiKey: "poolNamePattern",
    prefixApiKey: "poolNamePrefixPattern",
    storageKey: POOL_NAME_PATTERN_PARAM,
    value: poolNamePattern,
  });
  const queueNameArg = useAdvancedSearchArg({
    patternApiKey: "queueNamePattern",
    prefixApiKey: "queueNamePrefixPattern",
    storageKey: QUEUE_NAME_PATTERN_PARAM,
    value: queueNamePattern,
  });
  const renderedMapIndexArg = useAdvancedSearchArg({
    patternApiKey: "renderedMapIndexPattern",
    prefixApiKey: "renderedMapIndexPrefixPattern",
    storageKey: RENDERED_MAP_INDEX_PARAM,
    value: renderedMapIndexFilter,
  });

  const { data, error, isLoading } = useTaskInstanceServiceGetTaskInstances(
    {
      cursor: cursor ?? "",
      dagId: dagId ?? "~",
      ...dagIdPatternArg,
      dagRunId: runId ?? "~",
      durationGte: durationGte !== null && durationGte !== "" ? Number(durationGte) : undefined,
      durationLte: durationLte !== null && durationLte !== "" ? Number(durationLte) : undefined,
      endDateLte: endDate ?? undefined,
      // The loop is named by the author; the server turns that into the regions behind it.
      // A pass number is meaningless without the loop that counts it, and the endpoint rejects
      // the pair outright, so a stale iteration left in the URL is dropped rather than sent.
      iteration: loopInScope && Number.isInteger(parsedIteration) ? parsedIteration : undefined,
      limit: pagination.pageSize,
      logicalDateGte: logicalDateGte ?? undefined,
      logicalDateLte: logicalDateLte ?? undefined,
      loopId: loopInScope ? loopFilter : undefined,
      mapIndex: mapIndexFilter !== null && mapIndexFilter !== "" ? [Number(mapIndexFilter)] : undefined,
      runAfterGte: runAfterGte ?? undefined,
      runAfterLte: runAfterLte ?? undefined,
      ...operatorNameArg,
      orderBy,
      ...poolNameArg,
      ...queueNameArg,
      ...renderedMapIndexArg,
      ...runIdPatternArg,
      startDateGte: startDate ?? undefined,
      state: hasFilteredState ? filteredState : undefined,
      ...taskDisplayNameArg,
      taskGroupId: groupId ?? undefined,
      taskId: Boolean(groupId) ? undefined : taskId,
      teams: teams.length > 0 ? teams : undefined,
      tryNumber: tryNumberFilter !== null && tryNumberFilter !== "" ? [Number(tryNumberFilter)] : undefined,
      versionNumber:
        filteredDagVersion !== null && filteredDagVersion !== "" ? [Number(filteredDagVersion)] : undefined,
    },
    undefined,
    {
      placeholderData: (prev) => prev,
      refetchInterval: (query) =>
        query.state.data?.task_instances.some((ti) => isStatePending(ti.state)) ? refetchInterval : false,
    },
  );

  const nextCursor = data?.next_cursor ?? undefined;
  const previousCursor = data?.previous_cursor ?? undefined;

  const {
    allRowsSelected,
    clearSelections,
    deselectKeys,
    handleRowSelect,
    handleSelectAll,
    selectedItems: selectedTaskInstances,
    selectedRows,
  } = useRowSelection({
    data: data?.task_instances,
    getKey: getRowKey,
  });

  const pluginActions = usePluginActions("task_instance");

  const persistentKeys = usePersistentSearchParamKeys();
  // Inside a Dag the grid and the log panel stay on screen, so a row link keeps their filters
  // the way a tab link does.
  const getLink = (ti: TaskInstanceResponse) => {
    const link = getTaskInstanceLink(ti);

    if (dagId === undefined) {
      return link;
    }
    const [pathname = "", linkSearch] = link.split("?");
    const query = mergePersistentSearchParams(searchParams.toString(), linkSearch, persistentKeys);

    return query === "" ? pathname : `${pathname}?${query}`;
  };

  const columns = taskInstanceColumns({
    dagId,
    getLink,
    hasLoopIteration: (data?.task_instances ?? []).some(
      (ti) => ti.loop_iteration !== null && ti.loop_iteration !== undefined,
    ),
    multiTeam: multiTeamEnabled,
    runId,
    taskId: Boolean(groupId) ? undefined : taskId,
    translate,
  });

  return (
    <SelectionProvider
      allRowsSelected={allRowsSelected}
      onRowSelect={handleRowSelect}
      onSelectAll={handleSelectAll}
      selectedRows={selectedRows}
    >
      <PluginActionsProvider value={pluginActions}>
        <DataTable
          columns={columns}
          data={data?.task_instances ?? []}
          errorMessage={
            shouldListReportError(error, isScopedToDagLevel) ? <ErrorAlert error={error} /> : undefined
          }
          filterActions={<TaskInstancesFilter />}
          initialState={tableURLState}
          isLoading={isLoading}
          modelName="common:taskInstance"
          nextCursor={nextCursor}
          onStateChange={setTableURLState}
          prefixSearch={
            [dagIdPatternArg, runIdPatternArg, taskDisplayNameArg, operatorNameArg].some(isPrefixSearch) ||
            [poolNameArg, queueNameArg, renderedMapIndexArg].some(isPrefixSearch)
          }
          previousCursor={previousCursor}
          total={data?.total_entries ?? 0}
          totalEntriesLimit={data?.total_entries_limit ?? undefined}
        />
      </PluginActionsProvider>
      <ActionBar.Root closeOnInteractOutside={false} open={Boolean(selectedRows.size)}>
        <ActionBar.Content>
          <ActionBar.SelectionTrigger>
            {formatNumber(selectedRows.size, i18n.language)} {translate("selected")}
          </ActionBar.SelectionTrigger>
          <ActionBar.Separator />
          <BulkClearTaskInstancesButton
            clearSelections={clearSelections}
            selectedTaskInstances={selectedTaskInstances}
          />
          <BulkMarkTaskInstancesAsButton
            deselectKeys={deselectKeys}
            selectedTaskInstances={selectedTaskInstances}
          />
          <BulkDeleteTaskInstancesButton
            deselectKeys={deselectKeys}
            selectedTaskInstances={selectedTaskInstances}
          />
          <ActionBar.CloseTrigger onClick={clearSelections} />
        </ActionBar.Content>
      </ActionBar.Root>
    </SelectionProvider>
  );
};
