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
import { Box } from "@chakra-ui/react";

import type { IterationProgressResponse } from "openapi/requests/types.gen";

import { buildIterationPieBackground } from "./iterationProgress";

type Props = {
  readonly progress: IterationProgressResponse;
};

/** Shown in the Grid cell of a running iterated task in place of its state icon. */
export const IterationProgressPie = ({ progress }: Props) => (
  <Box
    borderRadius="inherit"
    data-testid="iteration-progress-pie"
    height="100%"
    style={{ background: buildIterationPieBackground(progress) }}
    width="100%"
  />
);
