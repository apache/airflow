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

import { Badge, Box, Flex, HStack, useDisclosure } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiX } from "react-icons/fi";
import { LuCheck } from "react-icons/lu";

import { Button } from "flo";

import type { TaskInstanceResponse, TaskInstanceState } from "openapi/requests/types.gen";

import { Modal, Menu, SegmentedControl } from "src/system-components";

import { ActionAccordion } from "src/components/ActionAccordion";
import { ActionErrors } from "src/components/ActionErrors";
import { allowedStates } from "src/components/MarkAs/utils";
import { StateBadge } from "src/components/StateBadge";

import { useBulkMarkAsDryRun } from "src/queries/useBulkMarkAsDryRun";
import { useBulkTaskInstances } from "src/queries/useBulkTaskInstances";
import { formatNumber } from "src/utils";
import { isLoopTaskInstance } from "src/utils/loopTaskInstance";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly selectedTaskInstances: Array<TaskInstanceResponse>;
};

const BulkMarkTaskInstancesAsButton = ({ deselectKeys, selectedTaskInstances }: Props) => {
  const { i18n, t: translate } = useTranslation();
  const { onClose, onOpen, open } = useDisclosure();
  const [state, setState] = useState<TaskInstanceState>("success");
  const [selectedOptions, setSelectedOptions] = useState<Array<string>>([]);
  const [note, setNote] = useState<string | null>(null);
  const { bulkAction, data, error, isPending, reset } = useBulkTaskInstances({
    deselectKeys,
    onSuccessConfirm: onClose,
  });

  const hasRegional = selectedTaskInstances.some(isLoopTaskInstance);
  const past = !hasRegional && selectedOptions.includes("past");
  const future = !hasRegional && selectedOptions.includes("future");
  const upstream = selectedOptions.includes("upstream");
  const downstream = selectedOptions.includes("downstream");

  const hasLogicalDate = selectedTaskInstances.some((taskInstance) => taskInstance.logical_date !== null);

  const affectedCount = (targetState: TaskInstanceState) =>
    selectedTaskInstances.filter((taskInstance) => taskInstance.state !== targetState).length;

  const { data: affectedTasks, isFetching } = useBulkMarkAsDryRun(open, {
    options: {
      includeDownstream: downstream,
      includeFuture: future,
      includePast: past,
      includeUpstream: upstream,
    },
    selectedTaskInstances,
    targetState: state,
  });

  const handleOpen = (newState: TaskInstanceState) => {
    setState(newState);
    setSelectedOptions([]);
    setNote(null);
    reset();
    onOpen();
  };

  const directlyAffected = selectedTaskInstances.filter((taskInstance) => taskInstance.state !== state);

  return (
    <Box>
      <Menu.Root positioning={{ gutter: 0, placement: "top" }}>
        <Menu.Trigger asChild>
          <Button variant="secondary">
            <HStack gap={1} mx={1}>
              <LuCheck />
              <span>/</span>
              <FiX />
            </HStack>
            {translate("dags:runAndTaskActions.markAs.button", { type: translate("taskInstance_other") })}
          </Button>
        </Menu.Trigger>
        <Menu.Content>
          {allowedStates.map((menuState) => {
            const count = affectedCount(menuState);

            return (
              <Menu.Item
                disabled={count === 0}
                key={menuState}
                onClick={() => {
                  if (count > 0) {
                    handleOpen(menuState);
                  }
                }}
                value={menuState}
              >
                <HStack justify="space-between" width="full">
                  <StateBadge state={menuState}>{translate(`common:states.${menuState}`)}</StateBadge>
                  <Badge colorPalette="gray" variant="subtle">
                    {formatNumber(count, i18n.language)}
                  </Badge>
                </HStack>
              </Menu.Item>
            );
          })}
        </Menu.Content>
      </Menu.Root>

      <Modal
        footerActions={
          <Button
            disabled={affectedTasks.total_entries === 0}
            loading={isPending || isFetching}
            onClick={() => {
              bulkAction({
                actions: [
                  {
                    action: "update" as const,
                    action_on_non_existence: "skip",
                    entities: directlyAffected.map((taskInstance) => ({
                      ...(taskInstance.region_id === undefined
                        ? {}
                        : { region_id: taskInstance.region_id, region_index: taskInstance.region_index }),
                      dag_id: taskInstance.dag_id,
                      dag_run_id: taskInstance.dag_run_id,
                      include_downstream: downstream,
                      include_future: future,
                      include_past: past,
                      include_upstream: upstream,
                      map_index: taskInstance.map_index,
                      new_state: state,
                      note,
                      task_id: taskInstance.task_id,
                    })),
                    update_mask: note === null ? ["new_state"] : ["new_state", "note"],
                  },
                ],
              });
            }}
          >
            {translate("modal.confirm")}
          </Button>
        }
        onOpenChange={onClose}
        open={open}
        title={
          <>
            {translate("dags:runAndTaskActions.markAs.title", {
              state,
              type: translate("taskInstance_other"),
            })}{" "}
            <StateBadge state={state} />
          </>
        }
      >
        <Flex justifyContent="center" mb={4}>
          <SegmentedControl
            defaultValues={[]}
            multiple
            onChange={setSelectedOptions}
            options={[
              {
                disabled: !hasLogicalDate || hasRegional,
                label: translate("dags:runAndTaskActions.options.past"),
                value: "past",
              },
              {
                disabled: !hasLogicalDate || hasRegional,
                label: translate("dags:runAndTaskActions.options.future"),
                value: "future",
              },
              {
                label: translate("dags:runAndTaskActions.options.upstream"),
                value: "upstream",
              },
              {
                label: translate("dags:runAndTaskActions.options.downstream"),
                value: "downstream",
              },
            ]}
          />
        </Flex>
        <ActionAccordion affectedTasks={affectedTasks} groupByRunId note={note} setNote={setNote} />
        <ActionErrors actionResponse={data?.update} error={error} />
      </Modal>
    </Box>
  );
};

export default BulkMarkTaskInstancesAsButton;
