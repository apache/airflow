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
import { Badge, Flex } from "@chakra-ui/react";

import type { TaskInstanceState } from "openapi/requests/types.gen";

import { StateIcon } from "src/components/StateIcon";

import { TASK_BAR_HEIGHT_PX } from "./constants";

type Props = {
  readonly rowId: string;
  readonly runId: string;
  /** The state that sums up the group's instances at this map index; missing when none is loaded. */
  readonly state?: TaskInstanceState | null;
};

/** The cell of one map index of a mapped task group in one run: the state of its instances there. */
export const MappedGroupGridTI = ({ rowId, runId, state }: Props) => (
  <Flex
    alignItems="center"
    data-run-id={runId}
    data-task-id={rowId}
    height="20px"
    justifyContent="center"
    position="relative"
    width="18px"
  >
    {state === undefined ? undefined : (
      <Badge
        alignItems="center"
        borderRadius={4}
        colorPalette={state ?? "none"}
        data-state={state ?? "none"}
        data-testid={`grid-${runId}-${rowId}`}
        display="flex"
        height={`${TASK_BAR_HEIGHT_PX}px`}
        justifyContent="center"
        minH={0}
        p={0}
        variant="solid"
        width={`${TASK_BAR_HEIGHT_PX}px`}
      >
        <StateIcon size={10} state={state} />
      </Badge>
    )}
  </Flex>
);
