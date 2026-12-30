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
import { Box, Flex, Text } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { FiAlertTriangle, FiClock } from "react-icons/fi";

import { Tooltip } from "src/system-components";

import { GANTT_TOP_PADDING_PX } from "src/layouts/Details/Grid/constants";

import { useTimezone } from "src/context/timezone";
import { useDurationFormat } from "src/utils";

export type Completion = {
  blocked: boolean;
  deadline?: { missed: boolean; time: string };
  end: number | null;
  historyLimit: number;
  minimumSamples: number;
  now: number;
  start: string | null;
};
type Props = {
  readonly chartWidth: number;
  readonly completion: Completion | undefined;
};

const legend = [
  ["runningEstimate", "running"],
  ["notStarted", "none"],
  ["failedEstimate", "failed"],
  ["blockedEstimate", "upstream_failed"],
] as const;

export const ForecastHeader = ({ chartWidth, completion }: Props) => {
  const { t: translate } = useTranslation(["components", "browse"]);
  const { selectedTimezone } = useTimezone();
  const { renderDuration } = useDurationFormat();
  const height = `${GANTT_TOP_PADDING_PX}px`;

  if (!completion) {
    return <Box aria-hidden flexShrink={0} h={height} />;
  }
  const { blocked, deadline, end, now, start } = completion;
  const compact = chartWidth < 650;
  const localNow = dayjs(now).tz(selectedTimezone);
  const clock = (timestamp: number | string) => {
    const date = dayjs(timestamp).tz(selectedTimezone);

    return date.format(
      date.format("YYYY-MM-DD") === localNow.format("YYYY-MM-DD") ? "HH:mm:ss" : "MMM D HH:mm:ss",
    );
  };
  const atRisk = deadline && end !== null && end > Date.parse(deadline.time);
  const deadlineColor = deadline?.missed ? "error.fg" : atRisk ? "warning.fg" : "info.fg";
  const elapsed = start ? renderDuration(Math.max(0, now - Date.parse(start)) / 1000) : undefined;
  const remaining = end === null ? undefined : renderDuration((end - now) / 1000);

  return (
    <Flex align="center" flexShrink={0} fontSize="xs" gap={4} h={height} overflow="hidden" px={2}>
      {compact ? undefined : (
        <Flex direction="column" gap={0} lineHeight="18px">
          {legend
            .filter(([, state]) => blocked || state === "running" || state === "none")
            .map(([key, state]) => (
              <Flex align="center" gap={2} key={key}>
                <Box
                  aria-hidden
                  bg={`${state}.subtle`}
                  borderColor={`${state}.fg`}
                  borderRadius="sm"
                  borderStyle="dashed"
                  borderWidth="1.5px"
                  h="11px"
                  w="22px"
                />
                <Text color="fg.muted">{translate(`durationChart.${key}`)}</Text>
              </Flex>
            ))}
        </Flex>
      )}
      <Flex
        align={compact ? "start" : "center"}
        bg="bg.subtle"
        borderRadius="md"
        direction={compact ? "column" : "row"}
        fontVariantNumeric="tabular-nums"
        gap={compact ? 0 : 4}
        minW={0}
        ms="auto"
        px={compact ? 1 : 3}
        py={1}
      >
        {elapsed ? (
          <Flex direction={compact ? "row" : "column"} gap={compact ? 1 : 0}>
            <Text color="fg.muted">{translate("durationChart.elapsed")}</Text>
            <Text fontWeight="medium">{elapsed}</Text>
          </Flex>
        ) : undefined}
        <Box>
          <Tooltip
            content={translate("durationChart.completionHint", {
              limit: completion.historyLimit,
              minimum: completion.minimumSamples,
            })}
          >
            <Flex align="center" as="button" color="fg.muted" cursor="help" gap={1}>
              <FiClock aria-hidden />
              {translate("durationChart.completion")}
            </Flex>
          </Tooltip>
          {end === null ? (
            <Text color={blocked ? "failed.fg" : "fg.muted"}>
              {translate(blocked ? "durationChart.blocked" : "durationChart.incomplete")}
            </Text>
          ) : (
            <Flex align="baseline" gap={1.5} whiteSpace="nowrap">
              <Text fontSize={compact ? "xs" : "sm"} fontWeight="semibold">
                {clock(end)}
              </Text>
              {compact ? undefined : (
                <Text color="fg.muted">{dayjs(end).tz(selectedTimezone).format("Z")}</Text>
              )}
              <Text>{translate("durationChart.remaining", { duration: remaining })}</Text>
            </Flex>
          )}
        </Box>
        {deadline ? (
          <Flex color={deadlineColor} direction={compact ? "row" : "column"} gap={compact ? 1 : 0}>
            <Flex align="center" gap={1}>
              {deadline.missed || atRisk ? <FiAlertTriangle aria-hidden /> : undefined}
              {translate("browse:deadlines.deadline", { count: 1 })}
            </Flex>
            <Text fontWeight="semibold">{clock(deadline.time)}</Text>
          </Flex>
        ) : undefined}
      </Flex>
    </Flex>
  );
};
