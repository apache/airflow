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
import type { SkeletonStat } from "src/components/HeaderCardSkeleton";

/**
 * Widths for the loading card, mirroring the stats in `Header.tsx`.
 *
 * Several of those are conditional, so this is the common set rather than an exact count; keep it
 * in step when one is added or removed, since nothing enforces it.
 */
export const RUN_STAT_SKELETON: ReadonlyArray<SkeletonStat> = [
  { labelWidth: 72, valueWidth: 130 },
  { labelWidth: 56, valueWidth: 60 },
  { labelWidth: 48, valueWidth: 130 },
  { labelWidth: 44, valueWidth: 130 },
  { labelWidth: 56, valueWidth: 56 },
  { labelWidth: 80, valueWidth: 40 },
];
