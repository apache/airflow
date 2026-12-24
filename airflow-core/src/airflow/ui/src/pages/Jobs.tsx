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
import { Box, HStack } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useGetJobs } from "openapi/queries";
import type { JobResponse, TaskInstanceState } from "openapi/requests/types.gen";

import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { FilterBar } from "src/components/FilterBar";
import { StateBadge } from "src/components/StateBadge";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { SearchParamsKeys } from "src/constants/searchParams";
import { useConfig } from "src/queries/useConfig";
import { useDocumentTitle, useFiltersHandler, type FilterableSearchParamsKeys } from "src/utils";

const createColumns = (
  translate: TFunction,
  multiTeam: boolean,
): Array<ColumnDef<DataTableFeatures, JobResponse>> => [
  {
    accessorKey: "id",
    header: translate("jobs.columns.id"),
  },
  {
    accessorKey: "job_type",
    header: translate("jobs.columns.jobType"),
  },
  ...(multiTeam
    ? ([
        {
          accessorKey: "team_names",
          cell: ({ row: { original } }) => (
            <HStack gap={2} wrap="wrap">
              {original.team_names?.map((teamName) => (
                <TeamName key={teamName} teamName={teamName} />
              ))}
            </HStack>
          ),
          enableSorting: false,
          header: translate("common:dagDetails.team"),
        },
      ] as Array<ColumnDef<DataTableFeatures, JobResponse>>)
    : []),
  {
    accessorKey: "state",
    cell: ({
      row: {
        original: { state },
      },
    }) =>
      // Job states (running, success, failed, restarting) are a subset of TaskInstanceState
      state === null ? undefined : (
        <StateBadge state={state as TaskInstanceState}>{translate(`common:states.${state}`)}</StateBadge>
      ),
    header: translate("common:state"),
  },
  {
    accessorKey: "hostname",
    header: translate("jobs.columns.hostname"),
  },
  {
    accessorKey: "start_date",
    cell: ({ row: { original } }) => <Time datetime={original.start_date} />,
    header: translate("common:startDate"),
  },
  {
    accessorKey: "end_date",
    cell: ({ row: { original } }) => <Time datetime={original.end_date} />,
    header: translate("common:endDate"),
  },
  {
    accessorKey: "latest_heartbeat",
    cell: ({ row: { original } }) => <Time datetime={original.latest_heartbeat} />,
    header: translate("jobs.columns.latestHeartbeat"),
  },
  {
    accessorKey: "executor_class",
    header: translate("jobs.columns.executorClass"),
  },
  {
    accessorKey: "unixname",
    header: translate("jobs.columns.unixname"),
  },
];

const jobsFilterKeys: Array<FilterableSearchParamsKeys> = [
  SearchParamsKeys.JOB_STATE,
  SearchParamsKeys.JOB_TYPE,
  SearchParamsKeys.HOSTNAME,
  SearchParamsKeys.EXECUTOR_CLASS,
  SearchParamsKeys.START_DATE_RANGE,
  SearchParamsKeys.END_DATE_RANGE,
];

export const Jobs = () => {
  const { t: translate } = useTranslation(["admin", "common"]);
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  useDocumentTitle(translate("common:browse.jobs"));

  const { setTableURLState, tableURLState } = useTableURLState();
  const [searchParams] = useSearchParams();

  const { filterConfigs, handleFiltersChange, initialValues } = useFiltersHandler(
    multiTeamEnabled ? [...jobsFilterKeys, SearchParamsKeys.TEAMS] : jobsFilterKeys,
  );

  const columns = createColumns(translate, multiTeamEnabled);

  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : undefined;

  const filteredJobState = searchParams.get(SearchParamsKeys.JOB_STATE);
  const filteredJobType = searchParams.get(SearchParamsKeys.JOB_TYPE);
  const filteredHostname = searchParams.get(SearchParamsKeys.HOSTNAME);
  const filteredExecutorClass = searchParams.get(SearchParamsKeys.EXECUTOR_CLASS);
  const filteredStartDateGte = searchParams.get(SearchParamsKeys.START_DATE_GTE);
  const filteredStartDateLte = searchParams.get(SearchParamsKeys.START_DATE_LTE);
  const filteredEndDateGte = searchParams.get(SearchParamsKeys.END_DATE_GTE);
  const filteredEndDateLte = searchParams.get(SearchParamsKeys.END_DATE_LTE);
  const teams = searchParams.getAll(SearchParamsKeys.TEAMS);

  const { data, error, isLoading } = useGetJobs({
    query: {
      end_date_gte: filteredEndDateGte ?? undefined,
      end_date_lte: filteredEndDateLte ?? undefined,
      executor_class: filteredExecutorClass ?? undefined,
      hostname: filteredHostname ?? undefined,
      job_state: filteredJobState ?? undefined,
      job_type: filteredJobType ?? undefined,
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
      order_by: orderBy,
      start_date_gte: filteredStartDateGte ?? undefined,
      start_date_lte: filteredStartDateLte ?? undefined,
      teams: teams.length > 0 ? teams : undefined,
    },
  });

  return (
    <Box p={2}>
      <DataTable
        columns={columns}
        data={data?.jobs ?? []}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={
          <FilterBar
            configs={filterConfigs}
            initialValues={initialValues}
            onFiltersChange={handleFiltersChange}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="admin:jobs.job"
        onStateChange={setTableURLState}
        total={data?.total_entries}
      />
    </Box>
  );
};
