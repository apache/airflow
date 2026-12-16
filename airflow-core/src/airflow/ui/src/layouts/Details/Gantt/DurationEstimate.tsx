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
import { Box, Text } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";

import { ROW_HEIGHT, TASK_BAR_HEIGHT_PX } from "src/layouts/Details/Grid/constants";

import { useTimezone } from "src/context/timezone";
import { useDurationFormat } from "src/utils";

import type { Estimate } from "./medians";
import type { GanttDataItem } from "./utils";

type Props = {
  readonly actual: GanttDataItem | undefined;
  readonly estimate: Estimate | undefined;
  readonly minMs: number;
  readonly showLabel: boolean;
  readonly spanMs: number;
  readonly zIndex: number;
};

export const DurationEstimate = ({ actual, estimate, minMs, showLabel, spanMs, zIndex }: Props) => {
  const { renderDuration } = useDurationFormat();
  const { t: translate } = useTranslation("components");
  const { selectedTimezone } = useTimezone();
  const start = estimate?.start ?? actual?.x[1];

  if (start === undefined) {
    return undefined;
  }
  const end = estimate?.end ?? (actual?.medianMs === undefined ? start : actual.x[0] + actual.medianMs);
  const elapsed = actual ? renderDuration((actual.x[1] - actual.x[0]) / 1000) : undefined;
  const projected = estimate
    ? estimate.end - (estimate.blocked && actual ? actual.x[0] : estimate.start)
    : end > start
      ? end - start
      : undefined;
  const label =
    projected === undefined
      ? undefined
      : translate(estimate ? "durationChart.estimated" : "durationChart.remaining", {
          duration: renderDuration(projected / 1000),
        });
  const color = estimate?.blocked
    ? actual?.state === "failed"
      ? "failed"
      : "upstream_failed"
    : estimate
      ? "none"
      : "running";
  const offset = (time: number) => `${((time - minMs) * 100) / spanMs}%`;

  return (
    <Box inset={0} pointerEvents="none" position="absolute" zIndex={zIndex}>
      {estimate?.waitFrom !== undefined && estimate.waitFrom < start ? (
        <Box
          borderTopColor="up_for_retry.solid"
          borderTopStyle="dashed"
          borderTopWidth="1.5px"
          css={{ containerType: "inline-size" }}
          left={offset(estimate.waitFrom)}
          position="absolute"
          top="9px"
          w={`${((start - estimate.waitFrom) * 100) / spanMs}%`}
        >
          {estimate.retryAt === undefined ? undefined : (
            <Text
              bg="bg"
              color="up_for_retry.fg"
              css={{ "@container (width < 135px)": { display: "none" } }}
              fontSize="xs"
              left="50%"
              position="absolute"
              px={1}
              top={0}
              transform="translate(-50%, -50%)"
              whiteSpace="nowrap"
            >
              {translate("durationChart.retryAt", {
                time: dayjs(estimate.retryAt).tz(selectedTimezone).format("HH:mm:ss"),
              })}
            </Text>
          )}
        </Box>
      ) : undefined}
      {end > start ? (
        <Box
          aria-hidden
          bg={`${color}.subtle`}
          borderColor={`${color}.fg`}
          borderEndRadius="sm"
          borderStartRadius={estimate ? "sm" : undefined}
          borderStyle="dashed"
          borderWidth="1.5px"
          h={`${TASK_BAR_HEIGHT_PX}px`}
          left={offset(start)}
          minW={estimate ? "3px" : undefined}
          position="absolute"
          top="3px"
          w={`${(100 * (end - start)) / spanMs}%`}
        />
      ) : undefined}
      <Text
        color="fg"
        display={showLabel ? "block" : "none"}
        fontSize="xs"
        fontWeight="medium"
        left={offset(Math.max(start, end))}
        lineHeight={`${ROW_HEIGHT}px`}
        position="absolute"
        ps="7px"
        whiteSpace="nowrap"
      >
        {elapsed}
        {elapsed && label ? " · " : undefined}
        {label ? (
          <Text as="span" color={`${color}.fg`}>
            {label}
          </Text>
        ) : undefined}
      </Text>
    </Box>
  );
};
