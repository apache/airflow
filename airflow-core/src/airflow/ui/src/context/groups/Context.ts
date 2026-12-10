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
import { createContext } from "react";

export type GroupsContextType = {
  allGroupIds: Array<string>;
  allOperators: Array<string>;
  /** Page of map indexes shown per expanded mapped task; a missing task is on the first page. */
  mappedPages: Record<string, number>;
  /** Mapped tasks (not groups): their map indexes open and close like task groups, in `openGroupIds`. */
  mappedTaskIds: Array<string>;
  openGroupIds: Array<string>;
  setAllGroupIds: (groupIds: Array<string>) => void;
  setMappedPage: (taskId: string, page: number) => void;
  setOpenGroupIds: (groupIds: Array<string>) => void;
  toggleGroupId: (groupId: string) => void;
};

export const GroupsContext = createContext<GroupsContextType | undefined>(undefined);
