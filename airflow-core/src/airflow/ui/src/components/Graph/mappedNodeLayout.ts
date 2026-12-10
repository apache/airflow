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
export const MAPPED_NODE_MIN_WIDTH_PX = 300;
export const MAPPED_ROW_HEIGHT_PX = 24;
const MAPPED_NODE_BASE_HEIGHT_PX = 90;
const MAPPED_LIST_PADDING_PX = 8;

/** Height of a mapped task node that lists `rowCount` map indexes under its header. */
export const getMappedNodeHeight = (rowCount: number) =>
  MAPPED_NODE_BASE_HEIGHT_PX + Math.max(1, rowCount) * MAPPED_ROW_HEIGHT_PX + MAPPED_LIST_PADDING_PX;
