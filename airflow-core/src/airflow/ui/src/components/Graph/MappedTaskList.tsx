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
import { Link as RouterLink, useParams, useSearchParams } from "react-router-dom";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { MappedPager } from "src/components/MappedPager";
import { StateBadge } from "src/components/StateBadge";
import { MiddleTruncatedLabel } from "src/components/TaskName";

import { setExecutionCoordinates, stripExecutionParams } from "src/utils/executionParams";
import { useGraphTabPath } from "src/utils/tab";

import { MAPPED_ROW_HEIGHT_PX } from "./mappedNodeLayout";

type Props = {
  readonly dagId: string;
  readonly instances: Array<TaskInstanceResponse>;
  readonly onPageChange: (page: number) => void;
  /** Zero-based. */
  readonly page: number;
  readonly pageCount: number;
  readonly runId: string;
  readonly taskId: string;
};

/** The map indexes of one page, listed inside the expanded mapped task's node (each one's latest try). */
export const MappedTaskList = ({ dagId, instances, onPageChange, page, pageCount, runId, taskId }: Props) => {
  const { mapIndex: selectedMapIndex, taskId: selectedTaskId } = useParams();
  const [searchParams] = useSearchParams();
  const graphTabPath = useGraphTabPath();

  return (
    // The node's LinkOverlay stretches a link over the whole card; sit above it so rows get the clicks.
    // The node is filled with the operator's color, which stays light in dark mode; the list sits on the
    // theme bg so its hover and selected rows match the Grid's.
    <Box
      bg="bg"
      borderRadius="sm"
      className="nodrag nowheel"
      color="fg"
      mt={2}
      position="relative"
      zIndex={2}
    >
      {instances.map((instance) => {
        const isSelected = selectedTaskId === taskId && selectedMapIndex === String(instance.map_index);
        // Without a map_index_template the API falls back to the bare index, which the row already shows.
        const renderedLabel =
          instance.rendered_map_index === String(instance.map_index)
            ? undefined
            : (instance.rendered_map_index ?? undefined);

        return (
          <Flex
            _hover={isSelected ? undefined : { bg: "brand.muted" }}
            alignItems="center"
            asChild
            bg={isSelected ? "brand.emphasized" : undefined}
            borderRadius="sm"
            fontSize="xs"
            gap={2}
            height={`${MAPPED_ROW_HEIGHT_PX}px`}
            key={instance.map_index}
            px={1}
          >
            <RouterLink
              replace
              to={{
                pathname: `/dags/${dagId}/runs/${runId}/tasks/${taskId}/mapped/${instance.map_index}${graphTabPath}`,
                search: setExecutionCoordinates(
                  stripExecutionParams(searchParams),
                  instance.region_id,
                  instance.region_index,
                ).toString(),
              }}
            >
              {/* Leading with the index keeps rows apart when a long rendered label is truncated. */}
              <Text flexShrink={0} fontWeight={isSelected ? "bold" : "normal"}>
                [{instance.map_index}]
              </Text>
              <Flex
                color={isSelected ? undefined : "fg.muted"}
                flex={1}
                fontWeight={isSelected ? "bold" : "normal"}
                minWidth={0}
                title={renderedLabel}
              >
                {renderedLabel === undefined ? undefined : <MiddleTruncatedLabel label={renderedLabel} />}
              </Flex>
              <StateBadge flexShrink={0} fontSize="2xs" py={0.5} state={instance.state}>
                {instance.state}
              </StateBadge>
            </RouterLink>
          </Flex>
        );
      })}
      {pageCount > 1 ? (
        <Flex height={`${MAPPED_ROW_HEIGHT_PX}px`} justifyContent="flex-end">
          <MappedPager onPageChange={onPageChange} page={page} pageCount={pageCount} />
        </Flex>
      ) : undefined}
    </Box>
  );
};
