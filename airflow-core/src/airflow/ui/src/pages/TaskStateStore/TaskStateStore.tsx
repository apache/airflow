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
import { Badge, Flex, Text } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import { useTranslation } from "react-i18next";
import { useParams } from "react-router-dom";

import { useGetMappedTaskInstance, useListTaskStateStore } from "openapi/queries";
import type { TaskStateStoreResponse } from "openapi/requests";

import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { StoreValueCell } from "src/components/StoreValueCell";
import Time from "src/components/Time";

import { getRegionQueryParams, useTaskInstanceCoordinates } from "src/hooks/useTaskInstanceCoordinates";
import { isStatePending, useAutoRefresh } from "src/utils";

import { AddTaskStateStoreButton } from "./AddTaskStateStoreButton";
import { ClearAllTaskStateStoreButton } from "./ClearAllTaskStateStoreButton";
import { DeleteTaskStateStoreButton } from "./DeleteTaskStateStoreButton";
import { EditTaskStateStoreButton } from "./EditTaskStateStoreButton";

type ColumnsProps = {
  readonly dagId: string;
  readonly mapIndex: number;
  readonly runId: string;
  readonly taskId: string;
  readonly translate: (key: string) => string;
};

const getColumns = ({
  dagId,
  mapIndex,
  runId,
  taskId,
  translate,
}: ColumnsProps): Array<ColumnDef<DataTableFeatures, TaskStateStoreResponse>> => [
  // DataTable only ever sorts on the server, and listTaskStateStore takes no order_by -- it always
  // returns the entries by key. A sortable header here would move its arrow and nothing else.
  {
    accessorKey: "key",
    cell: ({ row: { original } }) => <Text>{original.key}</Text>,
    enableSorting: false,
    header: translate("common:key"),
  },
  {
    accessorKey: "value",
    cell: ({ row: { original } }) => <StoreValueCell value={original.value} />,
    enableSorting: false,
    header: translate("common:value"),
  },
  {
    accessorKey: "updated_at",
    cell: ({ row: { original } }) => <Time datetime={original.updated_at} />,
    enableSorting: false,
    header: translate("common:table.updatedAt"),
  },
  {
    accessorKey: "expires_at",
    cell: ({ row: { original } }) =>
      original.expires_at ? (
        <Time datetime={original.expires_at} />
      ) : (
        <Badge colorPalette="gray" variant="subtle">
          {translate("taskStateStore.expiresAt.never")}
        </Badge>
      ),
    enableSorting: false,
    header: translate("taskStateStore.expiresAt.column"),
  },
  {
    accessorKey: "actions",
    cell: ({ row: { original } }) => (
      <Flex justifyContent="end">
        <EditTaskStateStoreButton
          dagId={dagId}
          mapIndex={mapIndex}
          runId={runId}
          storeKey={original.key}
          taskId={taskId}
        />
        <DeleteTaskStateStoreButton
          dagId={dagId}
          mapIndex={mapIndex}
          runId={runId}
          storeKey={original.key}
          taskId={taskId}
        />
      </Flex>
    ),
    enableHiding: false,
    enableSorting: false,
    header: "",
  },
];

export const TaskStateStore = () => {
  const { dagId = "", mapIndex: rawMapIndex = "-1", runId = "", taskId = "" } = useParams();
  const mapIndex = parseInt(rawMapIndex, 10);
  const coordinates = useTaskInstanceCoordinates();
  const refetchInterval = useAutoRefresh({ dagId });

  const regionQuery = getRegionQueryParams(coordinates);
  const { data: taskInstance } = useGetMappedTaskInstance({
    path: {
      dag_id: dagId,
      dag_run_id: runId,
      map_index: mapIndex,
      task_id: taskId,
    },
    ...(regionQuery === undefined ? {} : { query: regionQuery }),
  });

  const { t: translate } = useTranslation(["dag", "common"]);
  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination } = tableURLState;

  const { data, error, isLoading } = useListTaskStateStore(
    {
      path: {
        dag_id: dagId,
        dag_run_id: runId,
        task_id: taskId,
      },
      query: {
        limit: pagination.pageSize,
        map_index: mapIndex,
        offset: pagination.pageIndex * pagination.pageSize,
        region_id: coordinates.regionId,
        region_index: coordinates.regionIndex,
      },
    },
    undefined,
    { refetchInterval: isStatePending(taskInstance?.state) && refetchInterval },
  );

  const columns = getColumns({ dagId, mapIndex, runId, taskId, translate });

  return (
    <>
      <ErrorAlert error={error} />
      <DataTable
        columns={columns}
        data={data?.task_state_store ?? []}
        displayMode="table"
        hideRowCountHeading
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="dag:taskStateStore.entry"
        noRowsMessage={translate("taskStateStore.emptyStore")}
        onStateChange={setTableURLState}
        primaryActions={
          <>
            {(data?.total_entries ?? 0) > 0 ? (
              <ClearAllTaskStateStoreButton dagId={dagId} mapIndex={mapIndex} runId={runId} taskId={taskId} />
            ) : undefined}
            <AddTaskStateStoreButton dagId={dagId} mapIndex={mapIndex} runId={runId} taskId={taskId} />
          </>
        }
        total={data?.total_entries ?? 0}
      />
    </>
  );
};
