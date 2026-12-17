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
// oxlint-disable-next-line airflow/flo-boundary -- outside Flo's five variants: outline in the danger palette
import { Box, Text, useDisclosure, Button as ChakraButton } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiTrash2 } from "react-icons/fi";

import { Button } from "flo";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { Accordion, Modal } from "src/system-components";

import { getColumns } from "src/components/ActionAccordion/columns";
import { ActionErrors } from "src/components/ActionErrors";
import { DataTable } from "src/components/DataTable";

import { useBulkTaskInstances } from "src/queries/useBulkTaskInstances";
import { formatNumber } from "src/utils";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly selectedTaskInstances: Array<TaskInstanceResponse>;
};

const BulkDeleteTaskInstancesButton = ({ deselectKeys, selectedTaskInstances }: Props) => {
  const { i18n, t: translate } = useTranslation();
  const { onClose, onOpen, open } = useDisclosure();
  const { bulkAction, data, error, isPending } = useBulkTaskInstances({
    deselectKeys,
    onSuccessConfirm: onClose,
  });

  const columns = getColumns(translate);

  // Group by dag_run_id for display
  const byRunId = new Map<string, Array<TaskInstanceResponse>>();

  for (const taskInstance of selectedTaskInstances) {
    const group = byRunId.get(taskInstance.dag_run_id) ?? [];

    group.push(taskInstance);
    byRunId.set(taskInstance.dag_run_id, group);
  }

  const isGrouped = byRunId.size > 1;

  return (
    <>
      <ChakraButton colorPalette="danger" onClick={onOpen} variant="outline">
        <FiTrash2 />
        {translate("dags:runAndTaskActions.delete.button", { type: translate("taskInstance_other") })}
      </ChakraButton>

      <Modal
        footerActions={
          <Button
            loading={isPending}
            onClick={() => {
              bulkAction({
                actions: [
                  {
                    action: "delete" as const,
                    action_on_non_existence: "skip",
                    entities: selectedTaskInstances.map((taskInstance) => ({
                      ...(taskInstance.region_id === undefined
                        ? {}
                        : { region_id: taskInstance.region_id, region_index: taskInstance.region_index }),
                      dag_id: taskInstance.dag_id,
                      dag_run_id: taskInstance.dag_run_id,
                      map_index: taskInstance.map_index,
                      task_id: taskInstance.task_id,
                    })),
                  },
                ],
              });
            }}
            variant="destructive"
          >
            <FiTrash2 />
            <Text fontWeight="bold">{translate("modal.confirm")}</Text>
          </Button>
        }
        onOpenChange={onClose}
        open={open}
        title={translate("dags:runAndTaskActions.delete.dialog.title", {
          type: translate("taskInstance_other"),
        })}
      >
        <Text color="fg.subtle" fontSize="sm" mb={4}>
          {translate("dags:runAndTaskActions.delete.dialog.warning", {
            type: translate("taskInstance_other"),
          })}
        </Text>

        <Box maxH="400px" overflowY="auto">
          {isGrouped ? (
            <Accordion.Root collapsible multiple variant="enclosed">
              {[...byRunId.entries()].map(([runId, tis]) => (
                <Accordion.Item key={runId} value={runId}>
                  <Accordion.ItemTrigger>
                    <Text fontSize="sm" fontWeight="semibold">
                      {translate("runId")}: {runId}{" "}
                      <Text as="span" color="fg.subtle" fontWeight="normal">
                        ({formatNumber(tis.length, i18n.language)})
                      </Text>
                    </Text>
                  </Accordion.ItemTrigger>
                  <Accordion.ItemContent>
                    <DataTable
                      columns={columns}
                      data={tis}
                      displayMode="table"
                      modelName="common:taskInstance"
                      total={tis.length}
                    />
                  </Accordion.ItemContent>
                </Accordion.Item>
              ))}
            </Accordion.Root>
          ) : (
            <DataTable
              columns={columns}
              data={selectedTaskInstances}
              displayMode="table"
              modelName="common:taskInstance"
              total={selectedTaskInstances.length}
            />
          )}
        </Box>

        <ActionErrors actionResponse={data?.delete} error={error} />
      </Modal>
    </>
  );
};

export default BulkDeleteTaskInstancesButton;
