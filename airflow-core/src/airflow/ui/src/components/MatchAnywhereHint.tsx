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
import type { PropsWithChildren } from "react";

import { Button, Stack, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { LuRegex } from "react-icons/lu";

import type { AdvancedSearchToggleProps } from "src/components/AdvancedSearchToggle";

type Props = {
  readonly advancedSearch: Pick<AdvancedSearchToggleProps, "enabled" | "onToggle">;
  readonly search: string;
} & PropsWithChildren;

// Searches only match the start of a value by default, so a search for a word in the middle of a name
// comes back empty. When that happens, point at the "match anywhere" toggle and its cost.
export const MatchAnywhereHint = ({ advancedSearch, children, search }: Props) => {
  const { t: translate } = useTranslation();

  if (search === "" || advancedSearch.enabled) {
    return children;
  }

  return (
    <Stack alignItems="flex-start" data-testid="match-anywhere-hint" gap={2}>
      {children}
      <Text color="fg.muted" fontSize="sm">
        {translate("search.advanced.noResultsHint", { search })}
      </Text>
      <Button
        data-testid="match-anywhere-enable"
        onClick={() => advancedSearch.onToggle(true)}
        size="xs"
        variant="outline"
      >
        <LuRegex />
        {translate("search.advanced.title")}
      </Button>
    </Stack>
  );
};
