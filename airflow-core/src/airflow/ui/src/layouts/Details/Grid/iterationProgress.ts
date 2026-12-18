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
import type { IterationProgressResponse } from "openapi/requests/types.gen";

const REMAINING_COLOR = "var(--chakra-colors-bg-emphasized)";

const stateColor = (state: string) => `var(--chakra-colors-${state}-solid)`;

/** A pie filled clockwise with the succeeded, skipped and failed indexed tasks, the rest left empty. */
export const buildIterationPieBackground = ({
  failed,
  skipped,
  succeeded,
  total,
}: IterationProgressResponse) => {
  if (total === null || total === 0) {
    return REMAINING_COLOR;
  }
  const succeededEnd = (100 * succeeded) / total;
  const skippedEnd = succeededEnd + (100 * skipped) / total;
  const failedEnd = skippedEnd + (100 * failed) / total;

  return [
    "conic-gradient(",
    `${stateColor("success")} 0 ${succeededEnd}%, `,
    `${stateColor("skipped")} ${succeededEnd}% ${skippedEnd}%, `,
    `${stateColor("failed")} ${skippedEnd}% ${failedEnd}%, `,
    `${REMAINING_COLOR} ${failedEnd}% 100%)`,
  ].join("");
};
