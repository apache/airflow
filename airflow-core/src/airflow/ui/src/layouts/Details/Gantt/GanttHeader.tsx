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
import { Flex, Text } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";
import { FiFlag } from "react-icons/fi";

import { GANTT_TOP_PADDING_PX } from "src/layouts/Details/Grid/constants";

import { useTimezone } from "src/context/timezone";

export type GanttDeadline = { missed: boolean; time: number };
type Props = {
  readonly deadline: GanttDeadline | undefined;
  readonly labelWidth: number;
  readonly minMs: number;
};

export const GanttHeader = ({ deadline, labelWidth, minMs }: Props) => {
  const { t: translate } = useTranslation(["components", "browse", "common"]);
  const { selectedTimezone } = useTimezone();
  const targetColor = deadline?.missed ? "error.fg" : "info.fg";
  const targetDate = deadline && dayjs(deadline.time).tz(selectedTimezone);

  return (
    <>
      <Flex
        align="end"
        flexShrink={0}
        h={`${GANTT_TOP_PADDING_PX}px`}
        justify="end"
        pb={1}
        position="relative"
      >
        {deadline && targetDate ? (
          <Flex
            align="center"
            bg={deadline.missed ? "error.subtle" : "info.subtle"}
            borderRadius="md"
            color={targetColor}
            fontSize="xs"
            fontWeight="medium"
            gap={1}
            px={2}
            py={1}
          >
            <FiFlag aria-hidden />
            {deadline.missed
              ? translate("durationChart.deadlineMissed")
              : translate("browse:deadlines.deadline", { count: 1 })}{" "}
            {targetDate.format(
              targetDate.isSame(dayjs(minMs).tz(selectedTimezone), "day") ? "HH:mm:ss" : "MMM D HH:mm:ss",
            )}
          </Flex>
        ) : undefined}
      </Flex>
      {labelWidth ? (
        <Text
          bottom="6px"
          color="fg.muted"
          fontSize="xs"
          left="100%"
          position="absolute"
          textAlign="end"
          title={translate("durationChart.latestDuration")}
          w={`${labelWidth - 8}px`}
        >
          {translate("common:duration")}
        </Text>
      ) : undefined}
    </>
  );
};
