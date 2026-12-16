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

import { Table, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import type { HITLDetail } from "openapi/requests/types.gen.ts";

import { RouterLink } from "src/system-components";

import Time from "src/components/Time.tsx";

import { useDurationFormat } from "src/utils";
import { getTaskInstanceLink } from "src/utils/links.ts";

const HITLReviewRow = ({ label, value }: { readonly label: string; readonly value: ReactNode }) => (
  <Table.Row>
    <Table.Cell w="30%">{label}</Table.Cell>
    <Table.Cell>{value}</Table.Cell>
  </Table.Row>
);

export const HITLReviewDetailSummary = ({
  detail,
  onOpenTask,
}: {
  readonly detail: HITLDetail;
  readonly onOpenTask: () => void;
}) => {
  const { t: translate } = useTranslation(["hitl", "common"]);
  const { formatRelative } = useDurationFormat();
  const taskInstance = detail.task_instance;
  const mappedIndex =
    taskInstance.rendered_map_index ?? (taskInstance.map_index >= 0 ? taskInstance.map_index : undefined);

  return (
    <Table.Root>
      <Table.Body>
        <HITLReviewRow label={translate("common:dagId")} value={taskInstance.dag_id} />
        <HITLReviewRow label={translate("common:dagRunId")} value={taskInstance.dag_run_id} />
        <HITLReviewRow label={translate("common:mapIndex")} value={mappedIndex ?? "-"} />
        <HITLReviewRow
          label={translate("common:taskId")}
          value={
            <RouterLink onClick={onOpenTask} to={getTaskInstanceLink(taskInstance, "required_actions")}>
              {taskInstance.task_id}
            </RouterLink>
          }
        />
        <HITLReviewRow
          label={translate("common:table.createdAt")}
          value={
            <Text>
              <Time datetime={detail.created_at} />
              {` (${formatRelative(detail.created_at)})`}
            </Text>
          }
        />
        <HITLReviewRow label={translate("common:tryNumber")} value={taskInstance.try_number} />
      </Table.Body>
    </Table.Root>
  );
};
