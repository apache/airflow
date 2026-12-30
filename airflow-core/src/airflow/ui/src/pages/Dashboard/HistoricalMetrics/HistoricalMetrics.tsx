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

import { Box, VStack, SimpleGrid, GridItem, Flex, Heading } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { PiBooks } from "react-icons/pi";

import { useAssetServiceGetAssetEvents, useDashboardServiceHistoricalMetrics } from "openapi/queries";

import { AssetEvents } from "src/components/Assets/AssetEvents";
import { ErrorAlert } from "src/components/ErrorAlert";

import {
  DASHBOARD_ASSET_EVENTS_DEFAULT_ORDER,
  getDashboardAssetEventsParams,
} from "src/queries/dashboardQueryParams";
import { useAutoRefresh } from "src/utils";

import { DagRunMetrics } from "./DagRunMetrics";
import { MetricSectionSkeleton } from "./MetricSectionSkeleton";
import { TaskInstanceMetrics } from "./TaskInstanceMetrics";

type HistoricalMetricsProps = {
  readonly endDate: string;
  readonly startDate: string;
};

export const HistoricalMetrics = ({ endDate, startDate }: HistoricalMetricsProps) => {
  const { t: translate } = useTranslation("dashboard");
  const [assetSortBy, setAssetSortBy] = useState(DASHBOARD_ASSET_EVENTS_DEFAULT_ORDER);

  const refetchInterval = useAutoRefresh({ checkPendingRuns: true });

  const { data, error, isLoading } = useDashboardServiceHistoricalMetrics(
    {
      startDate,
    },
    undefined,
    {
      refetchInterval,
    },
  );

  const { data: assetEventsData, isLoading: isLoadingAssetEvents } = useAssetServiceGetAssetEvents(
    getDashboardAssetEventsParams({ endDate, orderBy: assetSortBy, startDate }),
  );

  return (
    <Box width="100%">
      <Flex color="fg.muted" my={2}>
        <PiBooks />
        <Heading ml={1} size="xs">
          {translate("history")}
        </Heading>
      </Flex>
      <ErrorAlert error={error} />
      <VStack alignItems="left" gap={2}>
        <SimpleGrid columns={{ base: 1, lg: 10 }} gap={2}>
          <GridItem colSpan={{ base: 1, lg: 7 }}>
            {isLoading ? <MetricSectionSkeleton /> : undefined}
            {!isLoading && data !== undefined && (
              <Box>
                <DagRunMetrics
                  countsAreLowerBounds={data.dag_run_counts_are_lower_bounds ?? false}
                  dagRunStates={data.dag_run_states}
                  startDate={startDate}
                />
                <TaskInstanceMetrics
                  countsAreLowerBounds={data.task_instance_counts_are_lower_bounds ?? false}
                  startDate={startDate}
                  taskInstanceStates={data.task_instance_states}
                />
              </Box>
            )}
          </GridItem>
          <GridItem colSpan={{ base: 1, lg: 3 }}>
            <AssetEvents
              data={assetEventsData}
              isLoading={isLoadingAssetEvents}
              setOrderBy={setAssetSortBy}
            />
          </GridItem>
        </SimpleGrid>
      </VStack>
    </Box>
  );
};
