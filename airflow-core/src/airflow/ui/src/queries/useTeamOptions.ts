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
import { useQuery } from "@tanstack/react-query";

import { useTeamsServiceListTeamsKey } from "openapi/queries/common";
import { TeamsService } from "openapi/requests/services.gen";
import type { TeamCollectionResponse, TeamResponse } from "openapi/requests/types.gen";

export const useTeamOptions = () =>
  useQuery({
    queryFn: async ({ signal }) => {
      const teams: Array<TeamResponse> = [];
      let page: TeamCollectionResponse;

      do {
        signal.throwIfAborted();
        // eslint-disable-next-line no-await-in-loop -- The server can cap the page size, so each offset depends on the previous response.
        page = await TeamsService.listTeams({ limit: 100, offset: teams.length, orderBy: ["name"] });
        teams.push(...page.teams);
      } while (page.teams.length > 0 && teams.length < page.total_entries);

      return teams.map(({ name }) => ({ label: name, value: name }));
    },
    queryKey: [useTeamsServiceListTeamsKey, "options"],
  });
