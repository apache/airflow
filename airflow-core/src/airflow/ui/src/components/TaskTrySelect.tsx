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
// oxlint-disable-next-line airflow/flo-boundary -- shows the selected try by switching variant, outside Flo's five variants
import { createListCollection, HStack, VStack, Heading, Button as ChakraButton } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useTaskInstanceServiceGetMappedTaskInstanceTries } from "openapi/queries";
import type { TaskInstanceHistoryResponse, TaskInstanceResponse } from "openapi/requests/types.gen";

import { Select } from "src/system-components";

import { StateBadge } from "src/components/StateBadge";

import { isExactTryView } from "src/hooks/useTaskInstanceView";
import { isStatePending, useAutoRefresh } from "src/utils";

import TaskInstanceTooltip from "./TaskInstanceTooltip";

type Props = {
  readonly onSelectTryNumber?: (tryNumber: number) => void;
  readonly selectedTryNumber?: number;
  readonly taskInstance: TaskInstanceHistoryResponse | TaskInstanceResponse;
};

export const TaskTrySelect = ({ onSelectTryNumber, selectedTryNumber, taskInstance }: Props) => {
  const { t: translate } = useTranslation("components");
  const [searchParams] = useSearchParams();
  const inspectHistory = isExactTryView(searchParams);
  const {
    dag_id: dagId,
    dag_run_id: dagRunId,
    map_index: mapIndex,
    state,
    task_id: taskId,
    try_number: finalTryNumber,
  } = taskInstance;
  const refetchInterval = useAutoRefresh({ dagId });
  const { data: tiHistory } = useTaskInstanceServiceGetMappedTaskInstanceTries(
    {
      dagId,
      dagRunId,
      mapIndex,
      regionId: taskInstance.region_id,
      regionIndex: taskInstance.region_index,
      taskId,
    },
    undefined,
    {
      enabled: inspectHistory || finalTryNumber > 1,
      refetchInterval: (query) =>
        !inspectHistory &&
        (query.state.data?.task_instances.some((instance) => isStatePending(instance.state)) === true ||
          isStatePending(state)) &&
        refetchInterval,
      staleTime: 0,
    },
  );

  if (!inspectHistory && finalTryNumber <= 1) {
    return undefined;
  }

  const triesByNumber = new Map(
    (tiHistory?.task_instances ?? [])
      .filter((instance) => instance.try_number > 0)
      .map((instance) => [instance.try_number, instance]),
  );

  triesByNumber.set(finalTryNumber, taskInstance);

  const sortedTries = [...triesByNumber.values()].sort((tryA, tryB) => tryA.try_number - tryB.try_number);
  const lastTryNumber = sortedTries.at(-1)?.try_number ?? finalTryNumber;

  if (lastTryNumber <= 1) {
    return undefined;
  }
  const logAttemptDropdownLimit = 10;
  const showDropdown = lastTryNumber > logAttemptDropdownLimit;

  const tryOptions = createListCollection({
    items: sortedTries.map((instance) => ({
      task_instance: instance,
      value: instance.try_number.toString(),
    })),
  });

  return (
    <VStack alignItems="flex-start" gap={1} mb={3}>
      <Heading size="md">{translate("taskTries")}</Heading>
      {showDropdown ? (
        <Select.Root
          collection={tryOptions}
          data-testid="select-task-try"
          onValueChange={(details) => {
            if (onSelectTryNumber) {
              onSelectTryNumber(
                details.value[0] === undefined ? finalTryNumber : parseInt(details.value[0], 10),
              );
            }
          }}
          value={[selectedTryNumber?.toString() ?? finalTryNumber.toString()]}
          width="200px"
        >
          <Select.Trigger>
            <Select.ValueText placeholder={translate("taskTryPlaceholder")}>
              {(
                items: Array<{
                  task_instance: TaskInstanceHistoryResponse;
                  value: number;
                }>,
              ) => <StateBadge state={items[0]?.task_instance.state}>{items[0]?.value}</StateBadge>}
            </Select.ValueText>
          </Select.Trigger>
          <Select.Content flexDirection="column-reverse">
            {tryOptions.items.map((option) => (
              <Select.Item item={option} key={option.value}>
                <span>
                  {option.value}:
                  <StateBadge ml={2} state={option.task_instance.state}>
                    {option.task_instance.state}
                  </StateBadge>
                </span>
              </Select.Item>
            ))}
          </Select.Content>
        </Select.Root>
      ) : (
        <HStack>
          {sortedTries.map((instance) => (
            <TaskInstanceTooltip key={instance.try_number} taskInstance={instance}>
              <ChakraButton
                data-testid={`log-attempt-select-button-${instance.try_number}`}
                key={instance.try_number}
                onClick={() => {
                  if (onSelectTryNumber && instance.try_number) {
                    onSelectTryNumber(instance.try_number);
                  }
                }}
                variant={selectedTryNumber === instance.try_number ? "surface" : "outline"}
              >
                {instance.try_number}
                <StateBadge state={instance.state} />
              </ChakraButton>
            </TaskInstanceTooltip>
          ))}
        </HStack>
      )}
    </VStack>
  );
};
