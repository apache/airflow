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
import { Flex, HStack, Text, useDisclosure } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";

import { useDagRunServiceGetDagRuns } from "openapi/queries";
import type { DAGRunResponse } from "openapi/requests/types.gen";

import { ActionBar, Alert, RouterLink } from "src/system-components";

import { ClearRunButton } from "src/components/Clear";
import { DagVersion } from "src/components/DagVersion";
import { DataTable } from "src/components/DataTable";
import {
  SelectionHeaderCheckbox,
  SelectionProvider,
  SelectionRowCheckbox,
} from "src/components/DataTable/RowSelection";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useRowSelection, type GetColumnsParams } from "src/components/DataTable/useRowSelection";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { DurationCell } from "src/components/DurationCell";
import { ErrorAlert } from "src/components/ErrorAlert";
import { ExpandCollapseButtons } from "src/components/ExpandCollapseButtons";
import { LimitedItemsList } from "src/components/LimitedItemsList";
import { MarkRunAsButton } from "src/components/MarkAs";
import { PluginActions } from "src/components/PluginActions";
import { PluginActionsProvider } from "src/components/PluginActions/PluginActionsProvider";
import RenderedJsonField from "src/components/RenderedJsonField";
import { RunTypeIcon } from "src/components/RunTypeIcon";
import { StateBadge } from "src/components/StateBadge";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";
import { TruncatedText } from "src/components/TruncatedText";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { isPrefixSearch, useAdvancedSearchArg } from "src/hooks/useAdvancedSearch";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useConfig } from "src/queries/useConfig";
import { formatNumber, useAutoRefresh, hasDagRunConfig, isStatePending, useDocumentTitle } from "src/utils";

import BulkClearDagRunsButton from "./BulkClearDagRunsButton";
import BulkDeleteDagRunsButton from "./BulkDeleteDagRunsButton";
import BulkMarkDagRunsAsButton from "./BulkMarkDagRunsAsButton";
import { DagRunsFilters } from "./DagRunsFilters";
import DeleteRunButton from "./DeleteRunButton";
import RunNoteButton from "./RunNoteButton";

// Matches the identifier the bulk Dag Run endpoint echoes back in its ``success`` /
// ``errors`` lists, so the bulk response can deselect rows directly.
const getRowKey = (dagRun: DAGRunResponse) => `${dagRun.dag_id}.${dagRun.dag_run_id}`;

// Cursor pagination rejects order_by=conf, so drop any stale conf sort saved in localStorage or URL.
const DISALLOWED_SORT_IDS = ["conf"] as const;

type DagRunRow = { row: { original: DAGRunResponse } };
const {
  BUNDLE_VERSION: BUNDLE_VERSION_PARAM,
  CONF_CONTAINS: CONF_CONTAINS_PARAM,
  CONSUMING_ASSET_PATTERN: CONSUMING_ASSET_PATTERN_PARAM,
  DAG_ID_PATTERN: DAG_ID_PATTERN_PARAM,
  DAG_VERSION: DAG_VERSION_PARAM,
  DURATION_GTE: DURATION_GTE_PARAM,
  DURATION_LTE: DURATION_LTE_PARAM,
  END_DATE_GTE: END_DATE_GTE_PARAM,
  END_DATE_LTE: END_DATE_LTE_PARAM,
  LOGICAL_DATE_GTE: LOGICAL_DATE_GTE_PARAM,
  LOGICAL_DATE_LTE: LOGICAL_DATE_LTE_PARAM,
  PARTITION_KEY_PATTERN: PARTITION_KEY_PATTERN_PARAM,
  RUN_AFTER_GTE: RUN_AFTER_GTE_PARAM,
  RUN_AFTER_LTE: RUN_AFTER_LTE_PARAM,
  RUN_ID_PATTERN: RUN_ID_PATTERN_PARAM,
  RUN_TYPE: RUN_TYPE_PARAM,
  START_DATE_GTE: START_DATE_GTE_PARAM,
  START_DATE_LTE: START_DATE_LTE_PARAM,
  STATE: STATE_PARAM,
  TAGS: TAGS_PARAM,
  TAGS_MATCH_MODE: TAGS_MATCH_MODE_PARAM,
  TEAMS: TEAMS_PARAM,
  TRIGGERING_USER_NAME_PATTERN: TRIGGERING_USER_NAME_PATTERN_PARAM,
}: SearchParamsKeysType = SearchParamsKeys;

type ColumnProps = {
  readonly dagId?: string;
  readonly open: boolean;
  readonly translate: TFunction;
} & GetColumnsParams;

const runColumns = ({
  dagId,
  multiTeam,
  open,
  translate,
}: ColumnProps): Array<ColumnDef<DataTableFeatures, DAGRunResponse>> => [
  {
    accessorKey: "select",
    cell: ({ row }) => <SelectionRowCheckbox colorPalette="brand" rowKey={getRowKey(row.original)} />,
    enableHiding: false,
    enableSorting: false,
    header: () => <SelectionHeaderCheckbox colorPalette="brand" />,
    meta: {
      skeletonWidth: 10,
    },
  },
  ...(dagId
    ? []
    : [
        {
          accessorKey: "dag_display_name",
          cell: ({ row: { original } }: DagRunRow) => (
            <RouterLink to={`/dags/${original.dag_id}`}>
              <TruncatedText text={original.dag_display_name} />
            </RouterLink>
          ),
          enableSorting: false,
          header: translate("dagId"),
        },
      ]),
  {
    accessorKey: "dag_run_id",
    cell: ({ row: { original } }: DagRunRow) => (
      <RouterLink fontWeight="bold" to={`/dags/${original.dag_id}/runs/${original.dag_run_id}`}>
        <TruncatedText text={original.dag_run_id} />
      </RouterLink>
    ),
    header: translate("dagRunId"),
  },
  {
    accessorKey: "run_after",
    cell: ({ row: { original } }: DagRunRow) => (
      <RouterLink fontWeight="bold" to={`/dags/${original.dag_id}/runs/${original.dag_run_id}`}>
        <Time datetime={original.run_after} />
      </RouterLink>
    ),
    header: translate("dagRun.runAfter"),
  },
  {
    accessorKey: "logical_date",
    cell: ({ row: { original } }) => <Time datetime={original.logical_date} />,
    header: translate("logicalDate"),
  },
  {
    accessorKey: "state",
    cell: ({
      row: {
        original: { state },
      },
    }) => <StateBadge state={state}>{translate(`common:states.${state}`)}</StateBadge>,
    header: () => translate("state"),
  },
  {
    accessorKey: "run_type",
    cell: ({ row: { original } }) => (
      <HStack>
        <RunTypeIcon runType={original.run_type} />
        <Text>{translate(`common:runTypes.${original.run_type}`)}</Text>
      </HStack>
    ),
    enableSorting: false,
    header: translate("dagRun.runType"),
  },
  ...(multiTeam
    ? [
        {
          accessorKey: "team_name",
          cell: ({ row: { original } }: DagRunRow) => <TeamName teamName={original.team_name} />,
          enableSorting: false,
          header: translate("dagDetails.team"),
        },
      ]
    : []),
  {
    accessorKey: "triggering_user_name",
    cell: ({ row: { original } }) => <Text>{original.triggering_user_name ?? ""}</Text>,
    enableSorting: false,
    header: translate("dagRun.triggeringUser"),
  },
  {
    accessorKey: "start_date",
    cell: ({ row: { original } }) => <Time datetime={original.start_date} />,
    header: translate("startDate"),
  },
  {
    accessorKey: "end_date",
    cell: ({ row: { original } }) => <Time datetime={original.end_date} />,
    header: translate("endDate"),
  },
  {
    accessorKey: "duration",
    cell: ({ row: { original } }) => <DurationCell duration={original.duration} />,
    header: translate("duration"),
  },
  {
    accessorKey: "dag_versions",
    cell: ({ row: { original } }) => (
      <LimitedItemsList
        items={original.dag_versions.map((version) => (
          <DagVersion key={version.id} version={version} />
        ))}
        maxItems={4}
      />
    ),
    enableSorting: false,
    header: translate("dagRun.dagVersions"),
  },
  {
    accessorKey: "partition_key",
    cell: ({ row: { original } }) => <Text>{original.partition_key ?? ""}</Text>,
    enableSorting: false,
    header: translate("dagRun.partitionKey"),
  },
  {
    accessorKey: "conf",
    cell: ({ row: { original } }) =>
      hasDagRunConfig(original.conf) ? (
        <RenderedJsonField collapsed={!open} content={original.conf} />
      ) : undefined,
    enableSorting: false,
    header: translate("dagRun.conf"),
  },
  {
    accessorKey: "actions",
    cell: ({ row }) => (
      <Flex justifyContent="end">
        <RunNoteButton dagRun={row.original} />
        <ClearRunButton dagRun={row.original} />
        <MarkRunAsButton dagRun={row.original} />
        <DeleteRunButton dagRun={row.original} />
        <PluginActions entity={{ dagRun: row.original, destination: "dag_run" }} />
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

export const DagRuns = () => {
  const { i18n, t: translate } = useTranslation();
  const { dagId } = useParams();

  // Only the standalone list page owns the tab title; the Dag-scoped tab inherits the Dag page's title.
  useDocumentTitle(dagId === undefined ? translate("common:dagRun_other") : undefined);

  const [searchParams] = useSearchParams();
  const { onClose, onOpen, open } = useDisclosure();
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  const { setTableURLState, tableURLState } = useTableURLState(
    {
      columnVisibility: {
        dag_version: false,
        end_date: false,
        logical_date: false,
        partition_key: false,
      },
    },
    { disallowedSortIds: DISALLOWED_SORT_IDS },
  );
  const { cursor, pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["-run_after"];

  const { pageSize } = pagination;
  const filteredState = searchParams.get(STATE_PARAM);
  const filteredType = searchParams.get(RUN_TYPE_PARAM);
  const filteredRunIdPattern = searchParams.get(RUN_ID_PATTERN_PARAM);
  const filteredTriggeringUserNamePattern = searchParams.get(TRIGGERING_USER_NAME_PATTERN_PARAM);
  const filteredDagIdPattern = searchParams.get(DAG_ID_PATTERN_PARAM);
  const filteredDagVersion = searchParams.get(DAG_VERSION_PARAM);
  const filteredConsumingAsset = searchParams.get(CONSUMING_ASSET_PATTERN_PARAM);
  const bundleVersion = searchParams.get(BUNDLE_VERSION_PARAM);
  const startDateGte = searchParams.get(START_DATE_GTE_PARAM);
  const startDateLte = searchParams.get(START_DATE_LTE_PARAM);
  const endDateGte = searchParams.get(END_DATE_GTE_PARAM);
  const endDateLte = searchParams.get(END_DATE_LTE_PARAM);
  const logicalDateGte = searchParams.get(LOGICAL_DATE_GTE_PARAM);
  const logicalDateLte = searchParams.get(LOGICAL_DATE_LTE_PARAM);
  const runAfterGte = searchParams.get(RUN_AFTER_GTE_PARAM);
  const runAfterLte = searchParams.get(RUN_AFTER_LTE_PARAM);
  const durationGte = searchParams.get(DURATION_GTE_PARAM);
  const durationLte = searchParams.get(DURATION_LTE_PARAM);
  const confContains = searchParams.get(CONF_CONTAINS_PARAM);
  const partitionKeyPattern = searchParams.get(PARTITION_KEY_PATTERN_PARAM);
  const tags = searchParams.getAll(TAGS_PARAM);
  const tagsMatchMode = searchParams.get(TAGS_MATCH_MODE_PARAM) === "all" ? "all" : "any";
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
    value: filteredRunIdPattern,
  });
  const triggeringUserArg = useAdvancedSearchArg({
    patternApiKey: "triggeringUserNamePattern",
    prefixApiKey: "triggeringUserNamePrefixPattern",
    storageKey: TRIGGERING_USER_NAME_PATTERN_PARAM,
    value: filteredTriggeringUserNamePattern,
  });
  const partitionKeyArg = useAdvancedSearchArg({
    patternApiKey: "partitionKeyPattern",
    prefixApiKey: "partitionKeyPrefixPattern",
    storageKey: PARTITION_KEY_PATTERN_PARAM,
    value: partitionKeyPattern,
  });

  const { data, error, isLoading } = useDagRunServiceGetDagRuns(
    {
      bundleVersion: bundleVersion ?? undefined,
      confContains: confContains !== null && confContains !== "" ? confContains : undefined,
      consumingAssetPattern: filteredConsumingAsset ?? undefined,
      cursor: cursor ?? "",
      dagId: dagId ?? "~",
      ...dagIdPatternArg,
      dagVersion:
        filteredDagVersion !== null && filteredDagVersion !== "" ? [Number(filteredDagVersion)] : undefined,
      durationGte: durationGte !== null && durationGte !== "" ? Number(durationGte) : undefined,
      durationLte: durationLte !== null && durationLte !== "" ? Number(durationLte) : undefined,
      endDateGte: endDateGte ?? undefined,
      endDateLte: endDateLte ?? undefined,
      limit: pageSize,
      logicalDateGte: logicalDateGte ?? undefined,
      logicalDateLte: logicalDateLte ?? undefined,
      orderBy,
      ...partitionKeyArg,
      runAfterGte: runAfterGte ?? undefined,
      runAfterLte: runAfterLte ?? undefined,
      ...runIdPatternArg,
      runType: filteredType === null ? undefined : [filteredType],
      startDateGte: startDateGte ?? undefined,
      startDateLte: startDateLte ?? undefined,
      state: filteredState === null ? undefined : [filteredState],
      tags: tags.length > 0 ? tags : undefined,
      tagsMatchMode: tags.length > 0 ? tagsMatchMode : undefined,
      teams: teams.length > 0 ? teams : undefined,
      ...triggeringUserArg,
    },
    undefined,
    {
      placeholderData: (prev) => prev,
      refetchInterval: (query) =>
        query.state.data?.dag_runs.some((run) => isStatePending(run.state)) ? refetchInterval : false,
    },
  );

  const dagRuns = data?.dag_runs ?? [];
  const nextCursor = data?.next_cursor ?? undefined;
  const previousCursor = data?.previous_cursor ?? undefined;
  const excludedDagCount =
    confContains !== null && confContains !== "" && !error ? (data?.conf_filter_excluded_dag_count ?? 0) : 0;

  const { allRowsSelected, clearSelections, deselectKeys, handleRowSelect, handleSelectAll, selectedRows } =
    useRowSelection({
      data: data?.dag_runs,
      getKey: getRowKey,
    });

  const pluginActions = usePluginActions("dag_run");

  const selectedDagRuns = dagRuns.filter((dagRun) => selectedRows.has(getRowKey(dagRun)));

  const columns = runColumns({
    dagId,
    multiTeam: multiTeamEnabled,
    open,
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
          data={dagRuns}
          errorMessage={
            <>
              <ErrorAlert error={error} />
              {excludedDagCount > 0 ? (
                <Alert
                  data-testid="conf-filter-excluded-alert"
                  mb={2}
                  status="info"
                  title={translate("dagRun.confFilterExcluded", { count: excludedDagCount })}
                />
              ) : undefined}
            </>
          }
          filterActions={<DagRunsFilters dagId={dagId} />}
          initialState={tableURLState}
          isLoading={isLoading}
          modelName="common:dagRun"
          nextCursor={nextCursor}
          onStateChange={setTableURLState}
          prefixSearch={[dagIdPatternArg, runIdPatternArg, triggeringUserArg, partitionKeyArg].some(
            isPrefixSearch,
          )}
          presentationActions={
            dagRuns.length > 0 ? (
              <ExpandCollapseButtons
                collapseLabel={translate("common:collapseAllExtra")}
                expandLabel={translate("common:expandAllExtra")}
                isExpanded={open}
                onCollapse={onClose}
                onExpand={onOpen}
              />
            ) : undefined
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
          <BulkClearDagRunsButton deselectKeys={deselectKeys} selectedDagRuns={selectedDagRuns} />
          <BulkMarkDagRunsAsButton deselectKeys={deselectKeys} selectedDagRuns={selectedDagRuns} />
          <BulkDeleteDagRunsButton deselectKeys={deselectKeys} selectedDagRuns={selectedDagRuns} />
          <ActionBar.CloseTrigger onClick={clearSelections} />
        </ActionBar.Content>
      </ActionBar.Root>
    </SelectionProvider>
  );
};
