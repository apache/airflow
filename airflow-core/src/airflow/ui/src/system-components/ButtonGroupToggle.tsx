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
import type { ReactNode } from "react";

// oxlint-disable-next-line airflow/flo-boundary -- shows the selected option by switching variant, outside Flo's five variants
import { Button, ButtonGroup, type ButtonGroupProps } from "@chakra-ui/react";

import { IconButton } from ".";

export type ButtonGroupOption<T extends string = string> = {
  readonly dataTestId?: string;
  readonly disabled?: boolean;
  readonly label: ((isSelected: boolean) => ReactNode) | ReactNode;
  readonly title?: string;
  readonly value: T;
};

type ButtonGroupToggleProps<T extends string = string> = {
  readonly isIcon?: boolean;
  readonly onChange: (value: T) => void;
  readonly options: Array<ButtonGroupOption<T>>;
  readonly value: T;
} & Omit<ButtonGroupProps, "onChange">;

export const ButtonGroupToggle = <T extends string = string>({
  isIcon = false,
  onChange,
  options,
  value,
  ...rest
}: ButtonGroupToggleProps<T>) => {
  const ButtonComponent = isIcon ? IconButton : Button;

  return (
    <ButtonGroup attached colorPalette="brand" variant="outline" {...rest}>
      {options.map((option) => {
        const isSelected = option.value === value;
        const label = typeof option.label === "function" ? option.label(isSelected) : option.label;

        return (
          <ButtonComponent
            aria-label={option.title}
            aria-pressed={isSelected}
            data-testid={option.dataTestId}
            disabled={option.disabled}
            key={option.value}
            label={isIcon ? option.title : undefined}
            onClick={() => onChange(option.value)}
            title={isIcon ? undefined : option.title}
            value={option.value}
            variant={isSelected ? "solid" : "outline"}
          >
            {label}
          </ButtonComponent>
        );
      })}
    </ButtonGroup>
  );
};
