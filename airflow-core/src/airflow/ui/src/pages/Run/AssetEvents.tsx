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

import { Box } from "@chakra-ui/react";
import { useParams } from "react-router-dom";

import {
  useAssetServiceGetAssetEvents,
  useDagRunServiceGetDagRun,
  useDagRunServiceGetUpstreamAssetEvents,
} from "openapi/queries";

import { AssetEvents as AssetEventsTable } from "src/components/Assets/AssetEvents";
import type { TableState } from "src/components/DataTable/types";

import { useConfig } from "src/queries/useConfig";
import { isStatePending, useAutoRefresh } from "src/utils";

export const AssetEvents = () => {
  const { dagId = "", runId = "" } = useParams();

  const refetchInterval = useAutoRefresh({ dagId });
  const pageSize = useConfig("fallback_page_limit") as number;
  const [createdPage, setCreatedPage] = useState({ pageIndex: 0, runId });
  const pageIndex = createdPage.runId === runId ? createdPage.pageIndex : 0;
  const createdTableState: TableState = {
    pagination: { pageIndex, pageSize },
    sorting: [],
  };
  const setCreatedTableState = (state: TableState) =>
    setCreatedPage({ pageIndex: state.pagination.pageIndex, runId });

  const { data: dagRun } = useDagRunServiceGetDagRun(
    {
      dagId,
      dagRunId: runId,
    },
    undefined,
    { refetchInterval: (query) => isStatePending(query.state.data?.state) && refetchInterval },
  );

  const { data: upstreamData, isLoading: isUpstreamLoading } = useDagRunServiceGetUpstreamAssetEvents(
    { dagId, dagRunId: runId },
    undefined,
    {
      enabled: dagRun?.run_type === "asset_triggered",
      refetchInterval: () => isStatePending(dagRun?.state) && refetchInterval,
    },
  );

  const { data: createdData, isLoading: isCreatedLoading } = useAssetServiceGetAssetEvents(
    {
      limit: pageSize,
      offset: pageIndex * pageSize,
      orderBy: ["-timestamp"],
      sourceDagId: dagId,
      sourceRunId: runId,
    },
    undefined,
    { refetchInterval: () => isStatePending(dagRun?.state) && refetchInterval },
  );

  return (
    <Box>
      {dagRun?.run_type === "asset_triggered" ? (
        <AssetEventsTable
          data={upstreamData}
          isLoading={isUpstreamLoading}
          titleKey="common:sourceAssetEvent"
        />
      ) : undefined}
      <AssetEventsTable
        data={createdData}
        isLoading={isCreatedLoading}
        setTableUrlState={setCreatedTableState}
        tableUrlState={createdTableState}
        titleKey="common:createdAssetEvent"
      />
    </Box>
  );
};
