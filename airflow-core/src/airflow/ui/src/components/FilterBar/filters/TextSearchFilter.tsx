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
import { useRef, type ChangeEvent } from "react";

import { HStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { LuRegex } from "react-icons/lu";

import { InputWithAddon } from "src/system-components";

import { AdvancedSearchToggle } from "src/components/AdvancedSearchToggle";

import { SHORTCUTS } from "src/context/keyboardShortcuts";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useShortcut } from "src/hooks/useShortcut";

import { FilterPill } from "../FilterPill";
import type { FilterPluginProps } from "../types";
import { isValidFilterValue } from "../utils";

export const TextSearchFilter = ({ filter, onChange, onRemove }: FilterPluginProps) => {
  const { t: translate } = useTranslation("common");
  const hotkeyInputRef = useRef<HTMLInputElement>(null);
  const showAdvancedToggle = filter.config.supportsAdvancedSearch === true;
  const hasValue = isValidFilterValue(filter.config.type, filter.value);
  const advanced = useAdvancedSearch(filter.config.key, {
    resetOffset: hasValue && filter.config.resetOffsetOnToggle,
  });

  const handleInputChange = (event: ChangeEvent<HTMLInputElement>) => {
    const newValue = event.target.value;

    onChange(newValue || undefined);
  };

  useShortcut({
    ...SHORTCUTS.search.focusFilterSearch,
    callback: () => {
      if (!filter.config.hotkeyDisabled) {
        hotkeyInputRef.current?.focus();
      }
    },
    options: { enabled: !filter.config.hotkeyDisabled, preventDefault: true },
  });

  const isAdvanced = showAdvancedToggle && advanced.enabled;
  const stringValue = hasValue && typeof filter.value === "string" ? filter.value : "";

  return (
    <FilterPill
      displayValue={
        isAdvanced && stringValue !== "" ? (
          <HStack as="span" gap={1}>
            <LuRegex aria-label={translate("search.advanced.title")} />
            {stringValue}
          </HStack>
        ) : (
          stringValue
        )
      }
      filter={filter}
      hasValue={hasValue}
      onRemove={onRemove}
      renderInput={(props) => (
        <InputWithAddon
          {...props}
          data-testid="filter-pill-input"
          endAddon={
            showAdvancedToggle ? (
              <AdvancedSearchToggle enabled={advanced.enabled} onToggle={advanced.onToggle} variant="addon" />
            ) : undefined
          }
          label={filter.config.label}
          onChange={handleInputChange}
          placeholder={filter.config.placeholder}
          value={typeof filter.value === "string" ? filter.value : ""}
        />
      )}
    />
  );
};
