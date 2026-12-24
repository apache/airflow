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
import type { ReactNode } from "react";
import { useState } from "react";

import { HStack, VStack } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { LuPanelRightOpen } from "react-icons/lu";
import { useParams, useSearchParams } from "react-router-dom";

import { useGetHitlDetails } from "openapi/queries";
import type { HitlDetail } from "openapi/requests/types.gen";

import { IconButton, RouterLink } from "src/system-components";

import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { HITLReviewDrawer } from "src/components/HITLReview/HITLReviewDrawer.tsx";
import { StateBadge } from "src/components/StateBadge";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";
import { TruncatedText } from "src/components/TruncatedText";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { isPrefixSearch, useAdvancedSearchArg } from "src/hooks/useAdvancedSearch";
import { useConfig } from "src/queries/useConfig";
import { useAutoRefresh, useDocumentTitle } from "src/utils";
import { getHITLState, HITL_PENDING_STATES, isHITLPending } from "src/utils/hitl";
import { getTaskInstanceLink } from "src/utils/links";

import { HITLFilters } from "./HITLFilters";

type HITLRow = { row: { original: HitlDetail } };

const {
  BODY_SEARCH,
  CREATED_AT_GTE,
  CREATED_AT_LTE,
  DAG_DISPLAY_NAME_PATTERN,
  MAP_INDEX,
  OFFSET: OFFSET_PARAM,
  RESPONDED_BY_USER_NAME,
  RESPONSE_RECEIVED: RESPONSE_RECEIVED_PARAM,
  SUBJECT_SEARCH,
  TASK_ID_PATTERN,
  TEAMS,
}: SearchParamsKeysType = SearchParamsKeys;

const HITLReviewDrawerButton = ({
  detail,
  onOpen,
}: {
  readonly detail: HitlDetail;
  readonly onOpen: (detail: HitlDetail) => void;
}) => {
  const { t: translate } = useTranslation("hitl");

  return (
    <IconButton label={translate("review.openReviewDrawer")} onClick={() => onOpen(detail)}>
      <LuPanelRightOpen />
    </IconButton>
  );
};

const useHITLReviewDrawer = () => {
  const [selectedDetail, setSelectedDetail] = useState<HitlDetail | undefined>(undefined);

  const openHITLReviewDrawer = (detail: HitlDetail) => {
    setSelectedDetail(detail);
  };

  const closeHITLReviewDrawer = () => {
    setSelectedDetail(undefined);
  };

  return {
    closeHITLReviewDrawer,
    isHITLReviewDrawerOpen: selectedDetail !== undefined,
    openHITLReviewDrawer,
    selectedDetail,
  };
};

const taskInstanceColumns = ({
  dagId,
  multiTeam,
  renderHITLReviewDrawerButton,
  runId,
  taskId,
  translate,
}: {
  dagId?: string;
  multiTeam: boolean;
  renderHITLReviewDrawerButton?: (detail: HitlDetail) => ReactNode;
  runId?: string;
  taskId?: string;
  translate: TFunction;
}): Array<ColumnDef<DataTableFeatures, HitlDetail>> => [
  {
    accessorKey: "task_instance_state",
    cell: ({ row: { original } }: HITLRow) => (
      <HStack justifyContent="space-between">
        <StateBadge state={original.task_instance.state}>{getHITLState(translate, original)}</StateBadge>
        {renderHITLReviewDrawerButton?.(original)}
      </HStack>
    ),
    header: translate("requiredActionState"),
  },
  {
    accessorKey: "subject",
    cell: ({ row: { original } }: HITLRow) => (
      <RouterLink
        fontWeight="bold"
        onClick={(event) => event.stopPropagation()}
        to={getTaskInstanceLink(original.task_instance, "required_actions")}
      >
        <TruncatedText text={original.subject} />
      </RouterLink>
    ),
    header: translate("subject"),
  },
  ...(dagId
    ? []
    : [
        {
          accessorKey: "task_instance.dag_id",
          cell: ({ row: { original } }: HITLRow) => (
            <RouterLink
              onClick={(event) => event.stopPropagation()}
              to={`/dags/${original.task_instance.dag_id}`}
            >
              <TruncatedText text={original.task_instance.dag_display_name} />
            </RouterLink>
          ),
          enableSorting: false,
          header: translate("common:dagId"),
        },
        ...(multiTeam
          ? [
              {
                accessorKey: "team_name",
                cell: ({ row: { original } }: HITLRow) => (
                  <TeamName teamName={original.task_instance.team_name} />
                ),
                enableSorting: false,
                header: translate("common:dagDetails.team"),
              },
            ]
          : []),
      ]),
  ...(runId
    ? []
    : [
        {
          accessorKey: "run_id",
          cell: ({ row: { original } }: HITLRow) => (
            <RouterLink
              onClick={(event) => event.stopPropagation()}
              to={`/dags/${original.task_instance.dag_id}/runs/${original.task_instance.dag_run_id}`}
            >
              <TruncatedText text={original.task_instance.dag_run_id} />
            </RouterLink>
          ),
          header: translate("common:dagRunId"),
        },
      ]),
  ...(runId
    ? []
    : [
        {
          accessorKey: "run_after",
          cell: ({ row: { original } }: HITLRow) => <Time datetime={original.task_instance.run_after} />,
          header: translate("common:dagRun.runAfter"),
        },
      ]),
  ...(taskId
    ? []
    : [
        {
          accessorKey: "task_display_name",
          cell: ({ row: { original } }: HITLRow) => (
            <RouterLink
              fontWeight="bold"
              onClick={(event) => event.stopPropagation()}
              to={getTaskInstanceLink(original.task_instance, "required_actions")}
            >
              <TruncatedText text={original.task_instance.task_display_name} />
            </RouterLink>
          ),
          header: translate("common:taskId"),
        },
      ]),
  {
    accessorKey: "rendered_map_index",
    cell: ({ row: { original } }) => <TruncatedText text={original.task_instance.rendered_map_index ?? ""} />,
    header: translate("common:mapIndex"),
  },
  {
    accessorKey: "task_instance_operator",
    cell: ({ row: { original } }) => <TruncatedText text={original.task_instance.operator ?? ""} />,
    header: translate("common:task.operator"),
  },
  {
    accessorKey: "created_at",
    cell: ({ row: { original } }) => <Time datetime={original.created_at} />,
    header: translate("response.created"),
  },
  {
    accessorKey: "responded_by_user_name",
    cell: ({ row: { original } }) => <TruncatedText text={original.responded_by_user?.name ?? ""} />,
    header: translate("response.responded_by_user_name"),
  },
  {
    accessorKey: "responded_at",
    cell: ({ row: { original } }) => <Time datetime={original.responded_at} />,
    header: translate("response.received"),
  },
];

export const HITLTaskInstances = ({
  enableHITLReviewDrawer = false,
}: {
  readonly enableHITLReviewDrawer?: boolean;
}) => {
  const { t: translate } = useTranslation("hitl");
  const { dagId, runId, taskId } = useParams();
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  // Only the standalone required-actions page owns the tab title; nested tabs inherit their parent's.
  useDocumentTitle(enableHITLReviewDrawer ? translate("common:browse.requiredActions") : undefined);

  const { closeHITLReviewDrawer, isHITLReviewDrawerOpen, openHITLReviewDrawer, selectedDetail } =
    useHITLReviewDrawer();
  const [searchParams, setSearchParams] = useSearchParams();
  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const responseReceived = searchParams.get(RESPONSE_RECEIVED_PARAM);

  const baseRefetchInterval = useAutoRefresh({});

  const bodySearch = searchParams.get(BODY_SEARCH) ?? undefined;
  const createdAtGte = searchParams.get(CREATED_AT_GTE) ?? undefined;
  const createdAtLte = searchParams.get(CREATED_AT_LTE) ?? undefined;
  const dagIdPattern = searchParams.get(DAG_DISPLAY_NAME_PATTERN) ?? undefined;
  const taskIdPattern = searchParams.get(TASK_ID_PATTERN) ?? undefined;
  const mapIndexParam = searchParams.get(MAP_INDEX);
  const filterResponseReceived = searchParams.get(RESPONSE_RECEIVED_PARAM) ?? undefined;
  const respondedByUserName = searchParams.get(RESPONDED_BY_USER_NAME) ?? undefined;
  const subjectSearch = searchParams.get(SUBJECT_SEARCH) ?? undefined;
  const teams = searchParams.getAll(TEAMS);

  // Use the filter value if available, otherwise fall back to the old responseReceived param
  const effectiveResponseReceived = filterResponseReceived ?? responseReceived;

  const dagIdArg = useAdvancedSearchArg({
    patternApiKey: "dag_id_pattern",
    prefixApiKey: "dag_id_prefix_pattern",
    storageKey: DAG_DISPLAY_NAME_PATTERN,
    value: dagIdPattern,
  });
  const taskIdArg = useAdvancedSearchArg({
    patternApiKey: "task_id_pattern",
    prefixApiKey: "task_id_prefix_pattern",
    storageKey: TASK_ID_PATTERN,
    value: taskIdPattern,
  });

  const { data, error, isLoading } = useGetHitlDetails(
    {
      path: {
        dag_id: dagId ?? "~",
        dag_run_id: runId ?? "~",
      },
      query: {
        body_search: bodySearch,
        created_at_gte: createdAtGte,
        created_at_lte: createdAtLte,
        ...dagIdArg,
        limit: pagination.pageSize,
        map_index: mapIndexParam === null ? undefined : parseInt(mapIndexParam, 10),
        offset: pagination.pageIndex * pagination.pageSize,
        order_by: sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : [],
        responded_by_user_name: respondedByUserName === undefined ? undefined : [respondedByUserName],
        response_received:
          Boolean(effectiveResponseReceived) && effectiveResponseReceived !== "all"
            ? effectiveResponseReceived === "true"
            : undefined,
        state: effectiveResponseReceived === "false" ? HITL_PENDING_STATES : undefined,
        subject_search: subjectSearch,
        task_id: taskId,
        ...taskIdArg,
        teams: teams.length > 0 ? teams : undefined,
      },
    },
    undefined,
    {
      // Only continue auto-refetching when filtering for unreceived responses
      // and at least one TaskInstance is still pending (parked) without a response.
      refetchInterval: (query) => {
        const hasPendingWithoutResponse = Boolean(
          query.state.data?.hitl_details.some(
            (detail: HitlDetail) => detail.responded_at === null && isHITLPending(detail.task_instance.state),
          ),
        );

        return hasPendingWithoutResponse && baseRefetchInterval;
      },
    },
  );

  const handleResponseChange = () => {
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    searchParams.delete(OFFSET_PARAM);
    setSearchParams(searchParams);
  };

  const columns = taskInstanceColumns({
    dagId,
    multiTeam: multiTeamEnabled,
    renderHITLReviewDrawerButton: enableHITLReviewDrawer
      ? (detail) => <HITLReviewDrawerButton detail={detail} onOpen={openHITLReviewDrawer} />
      : undefined,
    runId,
    taskId,
    translate,
  });

  return (
    <VStack align="start">
      <DataTable
        columns={columns}
        data={data?.hitl_details ?? []}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={<HITLFilters onResponseChange={handleResponseChange} />}
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="hitl:requiredAction"
        onStateChange={setTableURLState}
        prefixSearch={[dagIdArg, taskIdArg].some(isPrefixSearch)}
        total={data?.total_entries}
      />
      {enableHITLReviewDrawer ? (
        <HITLReviewDrawer
          detail={selectedDetail}
          onClose={closeHITLReviewDrawer}
          open={isHITLReviewDrawerOpen}
        />
      ) : null}
    </VStack>
  );
};
