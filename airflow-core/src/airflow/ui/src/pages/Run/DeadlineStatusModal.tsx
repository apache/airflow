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

import { Badge, HStack, Separator, Skeleton, Text, VStack } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { FiAlertTriangle, FiClock } from "react-icons/fi";

import { useDeadlinesServiceGetDeadlines } from "openapi/queries";
import type { DeadlineAlertResponse } from "openapi/requests/types.gen";

import { Modal, Pagination, RouterLink } from "src/system-components";

import { ErrorAlert } from "src/components/ErrorAlert";
import Time from "src/components/Time";

import { useDurationFormat } from "src/utils";
import {
  getDeadlineEndDate,
  getDeadlineTaskLabel,
  getDeadlineTaskLink,
  translateCompletionRule,
} from "src/utils/deadlines";

const PAGE_LIMIT = 10;

type DeadlineStatusModalProps = {
  readonly alertMap: Map<string, DeadlineAlertResponse>;
  readonly dagId: string;
  readonly dagRunId: string;
  readonly onClose: () => void;
  readonly open: boolean;
  readonly runEndDate: string | undefined;
};

export const DeadlineStatusModal = ({
  alertMap,
  dagId,
  dagRunId,
  onClose,
  open,
  runEndDate,
}: DeadlineStatusModalProps) => {
  const { t: translate } = useTranslation("dag");
  const { locale, renderDuration } = useDurationFormat();
  const [page, setPage] = useState(1);
  const offset = (page - 1) * PAGE_LIMIT;

  const { data, error, isLoading } = useDeadlinesServiceGetDeadlines(
    {
      dagId,
      dagRunId,
      limit: PAGE_LIMIT,
      offset,
      orderBy: ["deadline_time"],
    },
    undefined,
    { enabled: open },
  );

  const deadlines = data?.deadlines ?? [];
  const totalEntries = data?.total_entries ?? 0;

  const onOpenChange = () => {
    setPage(1);
    onClose();
  };

  return (
    <Modal
      footerProps={{
        children:
          totalEntries > PAGE_LIMIT ? (
            <Pagination.Root
              count={totalEntries}
              onPageChange={(event) => setPage(event.page)}
              padding={3}
              page={page}
              pageSize={PAGE_LIMIT}
            >
              <HStack justify="center">
                <Pagination.PrevTrigger />
                <Pagination.Items />
                <Pagination.NextTrigger />
              </HStack>
            </Pagination.Root>
          ) : undefined,
        padding: 0,
      }}
      onOpenChange={onOpenChange}
      open={open}
      scrollBehavior="inside"
      size="md"
      title={translate("deadlineStatus.label")}
    >
      <ErrorAlert error={error} />
      {isLoading ? (
        <VStack>
          {Array.from({ length: PAGE_LIMIT }).map((_, idx) => (
            // eslint-disable-next-line react/no-array-index-key
            <Skeleton height="52px" key={idx} width="100%" />
          ))}
        </VStack>
      ) : (
        <VStack gap={0} separator={<Separator />}>
          {deadlines.map((deadline) => {
            const alert =
              deadline.alert_id !== undefined && deadline.alert_id !== null
                ? alertMap.get(deadline.alert_id)
                : undefined;
            const completionRule = translateCompletionRule(translate, alert, locale);
            const taskLink = getDeadlineTaskLink(deadline);
            const deadlineTime = dayjs(deadline.deadline_time);
            const actualEndDate = getDeadlineEndDate(deadline, runEndDate);

            let actualDurationLabel: string | undefined;

            if (deadline.missed && actualEndDate !== undefined) {
              const diff = dayjs(actualEndDate).diff(deadlineTime);
              const dur = renderDuration(Math.abs(diff) / 1000);

              if (dur !== undefined) {
                actualDurationLabel =
                  diff >= 0
                    ? translate("deadlineStatus.finishedLate", { duration: dur })
                    : translate("deadlineStatus.finishedEarly", { duration: dur });
              }
            }

            return (
              <VStack alignItems="flex-start" gap={0.5} key={deadline.id} px={2} py={1.5} width="100%">
                <HStack gap={2}>
                  <Badge colorPalette={deadline.missed ? "red" : "blue"} size="sm" variant="solid">
                    {deadline.missed ? <FiAlertTriangle /> : <FiClock />}
                    {translate(deadline.missed ? "deadlineStatus.missed" : "deadlineStatus.upcoming")}
                  </Badge>
                  {Boolean(deadline.alert_name) && (
                    <Text color="fg.muted" fontSize="xs">
                      {deadline.alert_name}
                    </Text>
                  )}
                  {taskLink === undefined ? undefined : (
                    <RouterLink fontSize="xs" to={taskLink}>
                      {getDeadlineTaskLabel(deadline)}
                    </RouterLink>
                  )}
                </HStack>
                {completionRule === undefined ? undefined : (
                  <Text color="fg.muted" fontSize="xs">
                    {completionRule}
                  </Text>
                )}
                <HStack gap={1}>
                  <Text color="fg.muted" fontSize="xs">
                    {translate("deadlineStatus.expected")}:
                  </Text>
                  <Time datetime={deadline.deadline_time} fontSize="xs" />
                </HStack>
                <HStack gap={1}>
                  <Text color="fg.muted" fontSize="xs">
                    {translate("deadlineStatus.actual")}:
                  </Text>
                  {actualEndDate === undefined ? (
                    <Text color="fg.muted" fontSize="xs">
                      {translate("deadlineStatus.stillRunning")}
                    </Text>
                  ) : (
                    <Time datetime={actualEndDate} fontSize="xs" />
                  )}
                </HStack>
                {actualDurationLabel === undefined ? undefined : (
                  <Text color="fg.error" fontSize="xs" pl={1}>
                    {actualDurationLabel}
                  </Text>
                )}
              </VStack>
            );
          })}
        </VStack>
      )}
    </Modal>
  );
};
