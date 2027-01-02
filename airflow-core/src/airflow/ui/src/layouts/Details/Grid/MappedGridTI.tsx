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
import { Badge, Box, Flex } from "@chakra-ui/react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { StateIcon } from "src/components/StateIcon";
import TaskInstanceTooltip from "src/components/TaskInstanceTooltip";

import { useColorMode } from "src/context/colorMode";
import { setExecutionCoordinates, stripExecutionParams } from "src/utils/executionParams";
import { useGraphTabPath } from "src/utils/tab";

import { SELECTED_TASK_OUTLINE_COLOR, TASK_BAR_HEIGHT_PX } from "./constants";

type Props = {
  readonly dagId: string;
  /** Missing while the page of this run is still loading, or when the run has no such map index. */
  readonly instance?: TaskInstanceResponse;
  readonly mapIndex: number;
  readonly rowId: string;
  readonly runId: string;
  readonly taskId: string;
};

/** The cell of one map index in one run. The row's selection band is drawn even when the cell is empty. */
export const MappedGridTI = ({ dagId, instance, mapIndex, rowId, runId, taskId }: Props) => {
  const { mapIndex: selectedMapIndex, runId: selectedRunId, taskId: selectedTaskId } = useParams();
  const [searchParams] = useSearchParams();
  const graphTabPath = useGraphTabPath();
  const { colorMode = "light" } = useColorMode();

  const isSelectedRow = selectedTaskId === taskId && selectedMapIndex === String(mapIndex);
  const isSelectedInstance = isSelectedRow && selectedRunId === runId;
  const outlineColor = SELECTED_TASK_OUTLINE_COLOR[colorMode];

  return (
    <Flex
      alignItems="center"
      bg={isSelectedRow ? "brand.emphasized" : undefined}
      data-run-id={runId}
      data-selected={isSelectedRow}
      data-task-id={rowId}
      height="20px"
      justifyContent="center"
      position="relative"
      transition="background-color 0.2s"
      width="18px"
    >
      {instance === undefined ? undefined : (
        <TaskInstanceTooltip openDelay={500} positioning={{ placement: "bottom" }} taskInstance={instance}>
          <Box
            as="span"
            borderRadius="sm"
            display="flex"
            outlineColor={isSelectedInstance ? outlineColor : undefined}
            outlineOffset="1px"
            outlineStyle={isSelectedInstance ? "solid" : undefined}
            outlineWidth={isSelectedInstance ? "2px" : undefined}
          >
            <Link
              data-testid={`grid-${runId}-${rowId}`}
              replace
              to={{
                pathname: `/dags/${dagId}/runs/${runId}/tasks/${taskId}/mapped/${mapIndex}${graphTabPath}`,
                search: setExecutionCoordinates(
                  stripExecutionParams(searchParams),
                  instance.region_id,
                  instance.region_index,
                ).toString(),
              }}
            >
              <Badge
                alignItems="center"
                borderRadius="sm"
                colorPalette={instance.state ?? "none"}
                display="flex"
                height={`${TASK_BAR_HEIGHT_PX}px`}
                justifyContent="center"
                minH={0}
                p={0}
                variant="solid"
                width={`${TASK_BAR_HEIGHT_PX}px`}
              >
                <StateIcon size={10} state={instance.state} />
              </Badge>
            </Link>
          </Box>
        </TaskInstanceTooltip>
      )}
    </Flex>
  );
};
