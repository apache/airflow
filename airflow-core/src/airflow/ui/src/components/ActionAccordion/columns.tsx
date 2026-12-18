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
import type { Table } from "@tanstack/react-table";
import type { TFunction } from "i18next";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { Checkbox } from "src/system-components";

import type { DataTableFeatures } from "src/components/DataTable/features";
import type { MetaColumn } from "src/components/DataTable/types";
import { StateBadge } from "src/components/StateBadge";

// Keyed by coordinate rather than row id: a retry of the same execution comes back with a new
// id, and an exclusion the user ticked should survive that.
export const taskInstanceKey = (taskInstance: TaskInstanceResponse): string =>
  `${taskInstance.dag_id}:${taskInstance.dag_run_id}:${taskInstance.task_id}:${taskInstance.map_index}:${taskInstance.region_id}:${taskInstance.region_index}`;

// When provided, rows render a leading checkbox so the user can exclude individual
// task instances from the action. Excluded keys are tracked by the caller.
export type RowSelection = {
  excludedKeys: Set<string>;
  onToggle: (key: string, included: boolean) => void;
};

// Header "select all" checkbox that toggles every task instance in its table at once.
const renderSelectAllHeader = (
  selection: RowSelection,
  table: Table<DataTableFeatures, TaskInstanceResponse>,
) => {
  const keys = table.getRowModel().rows.map((row) => taskInstanceKey(row.original));
  const excludedCount = keys.filter((key) => selection.excludedKeys.has(key)).length;
  const allExcluded = keys.length > 0 && excludedCount === keys.length;
  const someExcluded = excludedCount > 0 && excludedCount < keys.length;

  return (
    <Checkbox
      borderWidth={1}
      checked={someExcluded ? "indeterminate" : !allExcluded}
      onCheckedChange={(event) => {
        const included = Boolean(event.checked);

        keys.forEach((key) => selection.onToggle(key, included));
      }}
    />
  );
};

type ColumnOptions = {
  readonly hasLoopIteration?: boolean;
  readonly hasMultipleDags?: boolean;
};

export const getColumns = (
  translate: TFunction,
  selection?: RowSelection,
  { hasLoopIteration = false, hasMultipleDags = false }: ColumnOptions = {},
): Array<MetaColumn<TaskInstanceResponse>> => [
  ...(selection
    ? [
        {
          accessorKey: "select",
          cell: ({ row: { original } }: { row: { original: TaskInstanceResponse } }) => {
            const key = taskInstanceKey(original);

            return (
              <Checkbox
                borderWidth={1}
                checked={!selection.excludedKeys.has(key)}
                onCheckedChange={(event) => selection.onToggle(key, Boolean(event.checked))}
              />
            );
          },
          enableSorting: false,
          header: ({ table }: { table: Table<DataTableFeatures, TaskInstanceResponse> }) =>
            renderSelectAllHeader(selection, table),
          meta: { skeletonWidth: 10 },
        } satisfies MetaColumn<TaskInstanceResponse>,
      ]
    : []),
  // A clear can reach tasks in other Dags, and same-named tasks there would be indistinguishable.
  ...(hasMultipleDags
    ? [
        {
          accessorKey: "dag_id",
          enableSorting: false,
          header: translate("dagId"),
        } satisfies MetaColumn<TaskInstanceResponse>,
      ]
    : []),
  // ActionAccordion holds these rows in memory with no query behind them, so a sort has nothing to
  // act on. DataTable never sorts client side.
  {
    accessorKey: "task_id",
    enableSorting: false,
    header: translate("taskId"),
  },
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
    enableSorting: false,
    header: translate("state"),
  },
  {
    accessorKey: "map_index",
    enableSorting: false,
    header: translate("mapIndex"),
  },
  ...(hasLoopIteration
    ? [
        {
          accessorKey: "loop_iteration",
          cell: ({ row: { original } }: { row: { original: TaskInstanceResponse } }) =>
            original.loop_iteration?.iteration,
          enableSorting: false,
          header: translate("taskInstance.iteration"),
        } satisfies MetaColumn<TaskInstanceResponse>,
      ]
    : []),
  {
    accessorKey: "dag_run_id",
    enableSorting: false,
    header: translate("runId"),
  },
];
