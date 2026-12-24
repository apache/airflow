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
import { lazy, useState, Suspense } from "react";

import { Box, HStack, Skeleton, VStack } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { useParams } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import { useGetAssetEvents, useGetDagRuns, useGetPlugins, useGetTaskInstances } from "openapi/queries";

import { ReactPlugin } from "src/pages/ReactPlugin";

import { AssetEvents } from "src/components/Assets/AssetEvents";
import { DurationChart } from "src/components/DurationChart";
import { SlowestTaskInstancesChart } from "src/components/SlowestTaskInstancesChart";
import TimeRangeSelector from "src/components/TimeRangeSelector";
import { TrendCountButton } from "src/components/TrendCountButton";

import { dagRunsLimitKey } from "src/constants/localStorage";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useScopedPluginViews } from "src/hooks/useScopedPluginViews";
import { useGridRuns } from "src/queries/useGridRuns.ts";
import { isStatePending, useAutoRefresh } from "src/utils";

import { DagDeadlines } from "./DagDeadlines";

const FailedLogs = lazy(() => import("./FailedLogs"));

const defaultHour = "24";

export const Overview = () => {
  const { t: translate } = useTranslation("dag");
  const { dagId } = useParams();

  const now = dayjs();
  const [startDate, setStartDate] = useState(now.subtract(Number(defaultHour), "hour").toISOString());
  const [endDate, setEndDate] = useState(now.toISOString());
  const [assetSortBy, setAssetSortBy] = useState("-timestamp");

  const { data: failedTasks, isLoading } = useGetTaskInstances({
    path: { dag_id: dagId ?? "", dag_run_id: "~" },
    query: { order_by: ["-run_after"], run_after_gte: startDate, run_after_lte: endDate, state: ["failed"] },
  });

  const failedTaskCount = failedTasks?.total_entries ?? 0;

  const { data: slowestTaskInstancesData, isLoading: isLoadingSlowestTaskInstances } = useGetTaskInstances(
    {
      path: { dag_id: dagId ?? "", dag_run_id: "~" },
      query: {
        limit: 10,
        order_by: ["-duration"],
        run_after_gte: startDate,
        run_after_lte: endDate,
        state: ["success", "failed"],
      },
    },
    undefined,
    { enabled: Boolean(dagId) },
  );

  const [limit] = useLocalStorage<number>(dagRunsLimitKey(dagId ?? ""), 10);

  const { data: failedRuns, isLoading: isLoadingFailedRuns } = useGetDagRuns({
    path: { dag_id: dagId ?? "" },
    query: { limit, run_after_gte: startDate, run_after_lte: endDate, state: ["failed"] },
  });
  const { data: gridRuns, isLoading: isLoadingRuns } = useGridRuns({ limit });
  const refetchInterval = useAutoRefresh({ dagId });
  const isAutoRefreshing =
    Boolean(refetchInterval) && (gridRuns ?? []).some((run) => isStatePending(run.state));
  const { data: assetEventsData, isLoading: isLoadingAssetEvents } = useGetAssetEvents({
    query: {
      limit,
      order_by: [assetSortBy],
      source_dag_id: dagId,
      timestamp_gte: startDate,
      timestamp_lte: endDate,
    },
  });
  const { data: pluginData } = useGetPlugins();
  const reactApps = pluginData?.plugins.flatMap((plugin) => plugin.react_apps) ?? [];
  const dagOverviewReactPlugins = useScopedPluginViews(reactApps, "dag_overview");

  return (
    <VStack alignItems="stretch" gap={4} m={4}>
      <Box my={2} order={1}>
        <TimeRangeSelector
          defaultValue={defaultHour}
          endDate={endDate}
          setEndDate={setEndDate}
          setStartDate={setStartDate}
          startDate={startDate}
        />
      </Box>
      <HStack flexWrap="wrap" order={2}>
        <TrendCountButton
          colorPalette={failedTaskCount === 0 ? "green" : "failed"}
          count={failedTaskCount}
          endDate={endDate}
          events={(failedTasks?.task_instances ?? []).map((taskInstance) => ({
            timestamp: taskInstance.start_date ?? taskInstance.logical_date,
          }))}
          isLoading={isLoading}
          label={translate("overview.buttons.failedTask", { count: failedTaskCount })}
          route={{
            pathname: "tasks",
            search: `${SearchParamsKeys.STATE}=failed`,
          }}
          startDate={startDate}
        />
        <TrendCountButton
          colorPalette={(failedRuns?.total_entries ?? 0) === 0 ? "green" : "failed"}
          count={failedRuns?.total_entries ?? 0}
          endDate={endDate}
          events={(failedRuns?.dag_runs ?? []).map((dagRun) => ({
            timestamp: dagRun.run_after,
          }))}
          isLoading={isLoadingFailedRuns}
          label={translate("overview.buttons.failedRun", { count: failedRuns?.total_entries ?? 0 })}
          route={{
            pathname: "runs",
            search: `${SearchParamsKeys.STATE}=failed`,
          }}
          startDate={startDate}
        />
      </HStack>
      <HStack alignItems="flex-start" flexWrap="wrap" order={3}>
        <Box
          borderRadius="sm"
          borderStyle="solid"
          borderWidth={1}
          flex="1 1 520px"
          maxWidth="900px"
          minWidth="320px"
          p={2}
        >
          {isLoadingRuns ? (
            <Skeleton height="310px" w="full" />
          ) : (
            <DurationChart
              // oxlint-disable-next-line unicorn/prefer-spread -- a spread would drop the optional chain
              entries={gridRuns?.slice().reverse()}
              isAutoRefreshing={isAutoRefreshing}
              kind="Dag Run"
            />
          )}
        </Box>
        <Box
          borderRadius="sm"
          borderStyle="solid"
          borderWidth={1}
          flex="1 1 520px"
          maxWidth="900px"
          minWidth="320px"
          p={2}
        >
          {isLoadingSlowestTaskInstances ? (
            <Skeleton height="380px" w="full" />
          ) : (
            <SlowestTaskInstancesChart taskInstances={slowestTaskInstancesData?.task_instances ?? []} />
          )}
        </Box>
        {assetEventsData && assetEventsData.total_entries > 0 ? (
          <AssetEvents
            data={assetEventsData}
            isLoading={isLoadingAssetEvents}
            ml={0}
            setOrderBy={setAssetSortBy}
            titleKey="dag:overview.charts.assetEvent"
          />
        ) : undefined}
      </HStack>
      {dagId === undefined ? undefined : (
        <Box css={{ "&:empty": { display: "none" } }} order={4}>
          <DagDeadlines dagId={dagId} />
        </Box>
      )}
      <Box css={{ "&:empty": { display: "none" } }} order={5}>
        <Suspense fallback={<Skeleton height="100px" width="full" />}>
          <FailedLogs failedTasks={failedTasks} />
        </Suspense>
      </Box>
      {dagOverviewReactPlugins.map((plugin) => (
        <ReactPlugin key={plugin.name} reactApp={plugin} />
      ))}
    </VStack>
  );
};
