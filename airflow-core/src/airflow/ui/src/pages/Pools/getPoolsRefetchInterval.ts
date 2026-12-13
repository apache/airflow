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
import type { PoolResponse } from "openapi/requests/types.gen";

// Slot counts only move while tasks use the pools, so poll an idle list 10x less often.
export const getPoolsRefetchInterval = (
  pools: Array<PoolResponse> | undefined,
  interval: number | false,
): number | false => {
  if (interval === false) {
    return false;
  }

  return pools?.some((pool) => pool.occupied_slots > 0 || pool.scheduled_slots > 0)
    ? interval
    : interval * 10;
};
