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
import { useState } from "react";

import { Box, HStack, Skeleton, VStack } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";

import { useGetPlugins, useGetTaskInstances } from "openapi/queries";

import { ReactPlugin } from "src/pages/ReactPlugin";

import { DurationChart } from "src/components/DurationChart";
import { NeedsReviewButton } from "src/components/NeedsReviewButton";
import TimeRangeSelector from "src/components/TimeRangeSelector";
import { TrendCountButton } from "src/components/TrendCountButton";

import { SearchParamsKeys } from "src/constants/searchParams";
import { useScopedPluginViews } from "src/hooks/useScopedPluginViews";
import { useLoopGroupNode } from "src/queries/useIsLoopGroup";
import { isStatePending, useAutoRefresh } from "src/utils";

import { LoopHistoryChart } from "./LoopHistoryChart";

const defaultHour = "24";

export const Overview = () => {
  const { dagId = "", groupId, taskId } = useParams();
  const { t: translate } = useTranslation("dag");

  const [searchParams] = useSearchParams();
  const limit = Number(searchParams.get(SearchParamsKeys.LIMIT) ?? "10");

  const now = dayjs();
  const [startDate, setStartDate] = useState(now.subtract(Number(defaultHour), "hour").toISOString());
  const [endDate, setEndDate] = useState(now.toISOString());

  const refetchInterval = useAutoRefresh({});

  const { data: failedTaskInstancesData, isLoading: isFailedTaskInstancesLoading } = useGetTaskInstances({
    path: { dag_id: dagId, dag_run_id: "~" },
    query: {
      limit: 14,
      run_after_gte: startDate,
      run_after_lte: endDate,
      state: ["failed"],
      task_group_id: groupId ?? undefined,
      task_id: groupId ? undefined : taskId,
    },
  });

  const failedTaskCount = failedTaskInstancesData?.total_entries ?? 0;

  const { data: tiData, isLoading: isLoadingTaskInstances } = useGetTaskInstances(
    {
      path: { dag_id: dagId, dag_run_id: "~" },
      query: {
        limit,
        order_by: ["-run_after"],
        task_group_id: groupId ?? undefined,
        task_id: groupId ? undefined : taskId,
      },
    },
    undefined,
    {
      refetchInterval: (query) =>
        query.state.data?.task_instances.some((taskInstance) => isStatePending(taskInstance.state))
          ? refetchInterval
          : false,
    },
  );
  const groupNode = useLoopGroupNode(groupId ?? "");
  const loopNode = groupNode?.is_loop === true ? groupNode : undefined;

  const { data: pluginData } = useGetPlugins();
  const reactApps = pluginData?.plugins.flatMap((plugin) => plugin.react_apps) ?? [];
  const taskOverviewReactPlugins = useScopedPluginViews(reactApps, "task_overview");

  return (
    <VStack alignItems="stretch" gap={4} m={4}>
      <Box css={{ "&:empty": { display: "none" } }} order={1}>
        <NeedsReviewButton taskId={taskId} />
      </Box>
      <Box my={2} order={2}>
        <TimeRangeSelector
          defaultValue={defaultHour}
          endDate={endDate}
          setEndDate={setEndDate}
          setStartDate={setStartDate}
          startDate={startDate}
        />
      </Box>
      <HStack flexWrap="wrap" order={3}>
        <TrendCountButton
          colorPalette={failedTaskCount === 0 ? "green" : "red"}
          count={failedTaskCount}
          endDate={endDate}
          events={(failedTaskInstancesData?.task_instances ?? []).map((taskInstance) => ({
            timestamp: taskInstance.start_date ?? taskInstance.logical_date,
          }))}
          isLoading={isFailedTaskInstancesLoading}
          label={translate("overview.buttons.failedTaskInstance", {
            count: failedTaskCount,
          })}
          route={{
            pathname: "task_instances",
            search: `${SearchParamsKeys.TASK_STATE}=failed`,
          }}
          startDate={startDate}
        />
      </HStack>
      <HStack alignItems="flex-start" flexWrap="wrap" gap={5} my={5} order={4}>
        {loopNode === undefined ? undefined : <LoopHistoryChart groupId={loopNode.id} />}
        <Box
          borderRadius="sm"
          borderStyle="solid"
          borderWidth={1}
          flex="1 1 400px"
          maxWidth="900px"
          minWidth="320px"
          p={2}
        >
          {isLoadingTaskInstances ? (
            <Skeleton height="310px" w="full" />
          ) : (
            <DurationChart
              // oxlint-disable-next-line unicorn/prefer-spread -- a spread would drop the optional chain
              entries={tiData?.task_instances.slice().reverse()}
              kind="Task Instance"
            />
          )}
        </Box>
      </HStack>
      {taskOverviewReactPlugins.map((plugin) => (
        <ReactPlugin key={plugin.name} reactApp={plugin} />
      ))}
    </VStack>
  );
};
