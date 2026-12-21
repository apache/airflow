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
import { Box, Flex, Heading, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { MdStarOutline } from "react-icons/md";

import { useDagServiceGetDagsUi } from "openapi/queries";

import { FAVORITE_DAGS_LIMIT, FAVORITE_DAGS_PARAMS } from "src/queries/dashboardQueryParams";

import { FavoriteDagCard } from "./FavoriteDagCard";

export const FavoriteDags = () => {
  const { t: translate } = useTranslation("dashboard");
  const { data: favorites } = useDagServiceGetDagsUi(FAVORITE_DAGS_PARAMS);

  if (!favorites) {
    return undefined;
  }

  return (
    <Box>
      <Flex color="fg.muted" my={2}>
        <MdStarOutline />
        <Heading ml={1} size="xs">
          {translate("favorite.favoriteDags", { count: FAVORITE_DAGS_LIMIT })}
        </Heading>
      </Flex>

      {favorites.dags.length === 0 ? (
        <Text color="fg.muted" fontSize="sm" ml={1}>
          {translate("favorite.noFavoriteDags")}
        </Text>
      ) : (
        <Box overflowX={{ base: "auto", md: "visible" }} pb={{ base: 2, md: 0 }}>
          <Flex flexWrap={{ base: "nowrap", md: "wrap" }} gap={2} minW={{ base: "min-content", md: "auto" }}>
            {favorites.dags.map((dag) => (
              <FavoriteDagCard
                dagId={dag.dag_id}
                dagName={dag.dag_display_name}
                key={dag.dag_id}
                latestRuns={dag.latest_dag_runs}
              />
            ))}
          </Flex>
        </Box>
      )}
    </Box>
  );
};
