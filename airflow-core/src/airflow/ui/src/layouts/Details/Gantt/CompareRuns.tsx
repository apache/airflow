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
import { Box, createListCollection, Flex } from "@chakra-ui/react";
import dayjs from "dayjs";
import { useTranslation } from "react-i18next";

import type { GridRunsResponse } from "openapi/requests";

import { Checkbox, Select } from "src/system-components";

import { useTimezone } from "src/context/timezone";
import { useDurationFormat } from "src/utils";

import type { RunComparison } from "./comparison";

type Props = {
  readonly aligned: boolean;
  readonly comparison: RunComparison;
  readonly empty: boolean;
  readonly failed: boolean;
  readonly onAlign: (checked: boolean) => void;
  readonly runs: Array<GridRunsResponse>;
};

export const CompareRuns = ({ aligned, comparison, empty, failed, onAlign, runs }: Props) => {
  const { t: translate } = useTranslation("dag");
  const { selectedTimezone } = useTimezone();
  const { renderDuration } = useDurationFormat();
  const label = translate("gantt.compare");
  const collection = createListCollection({
    items: runs.map((run) => ({
      label: `${dayjs(run.start_date).tz(selectedTimezone).format("YYYY-MM-DD HH:mm:ss")} · ${renderDuration(run.duration)}`,
      value: run.run_id,
    })),
  });

  return (
    <Flex align="center" flexWrap="wrap" gap={2} h="100%" overflow="auto" px={2}>
      <Select.Root
        collection={collection}
        maxW="300px"
        minW={0}
        onValueChange={({ value }) => comparison.onChange(value[0])}
        positioning={{ sameWidth: false }}
        size="sm"
        value={comparison.runId ? [comparison.runId] : []}
      >
        <Select.Trigger
          clearable={Boolean(comparison.runId)}
          triggerProps={{
            "aria-label": label,
            pe: comparison.runId ? 16 : 8,
            title: translate("gantt.shortcut"),
          }}
        >
          {comparison.runId ? (
            <Box aria-hidden bg="brand.fg" borderRadius="sm" flexShrink={0} h="4px" w="16px" />
          ) : undefined}
          <Select.ValueText flex="1" minW={0} placeholder={label} truncate />
        </Select.Trigger>
        <Select.Content>
          {collection.items.map((item) => (
            <Select.Item item={item} key={item.value} title={item.value}>
              {item.label}
            </Select.Item>
          ))}
        </Select.Content>
      </Select.Root>
      {empty ? (
        <Box color="fg.muted" fontSize="xs">
          {translate("gantt.noMatches")}
        </Box>
      ) : comparison.runId ? (
        <Checkbox checked={aligned} onCheckedChange={({ checked }) => onAlign(checked === true)} size="sm">
          {translate("gantt.align")}
        </Checkbox>
      ) : undefined}
      {failed ? (
        <Box as="output" color="fg.error" fontSize="xs" fontWeight="medium">
          {translate("gantt.failureWarning")}
        </Box>
      ) : undefined}
    </Flex>
  );
};
