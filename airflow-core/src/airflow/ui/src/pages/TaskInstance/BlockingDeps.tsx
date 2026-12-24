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
import { Box, Table, Heading } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { useGetTaskInstanceDependencies } from "openapi/queries";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

type BlockingDepsProps = {
  readonly refetchInterval: number | false;
  readonly taskInstance: TaskInstanceResponse;
};

export const BlockingDeps = ({ refetchInterval, taskInstance }: BlockingDepsProps) => {
  const { t: translate } = useTranslation("dag");
  const { data } = useGetTaskInstanceDependencies(
    {
      path: {
        dag_id: taskInstance.dag_id,
        dag_run_id: taskInstance.dag_run_id,
        task_id: taskInstance.task_id,
      },
      query: {
        map_index: taskInstance.map_index,
        region_id: taskInstance.region_id,
        region_index: taskInstance.region_index,
      },
    },
    undefined,
    {
      refetchInterval,
    },
  );

  if (data === undefined || data.dependencies.length < 1) {
    return undefined;
  }

  return (
    <Box flexGrow={1} mt={3}>
      <Heading py={2} size="sm">
        {translate("blockingDeps.title")}
      </Heading>
      <Table.Root striped>
        <Table.Body>
          <Table.Row>
            <Table.ColumnHeader>{translate("blockingDeps.dependency")}</Table.ColumnHeader>
            <Table.ColumnHeader>{translate("blockingDeps.reason")}</Table.ColumnHeader>
          </Table.Row>
          {data.dependencies.map((dep) => (
            <Table.Row key={dep.name}>
              <Table.Cell>{dep.name}</Table.Cell>
              <Table.Cell>{dep.reason}</Table.Cell>
            </Table.Row>
          ))}
        </Table.Body>
      </Table.Root>
    </Box>
  );
};
