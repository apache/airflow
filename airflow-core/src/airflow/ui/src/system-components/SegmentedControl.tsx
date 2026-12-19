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
import { useEffect, useState } from "react";

import { Button, Group } from "@chakra-ui/react";

import type { Option } from "src/utils/option";

type SegmentedControlProps = {
  readonly defaultValues?: Array<string>;
  readonly multiple?: boolean;
  /** With `multiple`, values of which at most one can be selected: picking one drops the others. */
  readonly mutuallyExclusive?: Array<string>;
  readonly onChange?: (options: Array<string>) => void;
  readonly options: Array<Option>;
};

const SegmentedControl = ({
  defaultValues,
  multiple = false,
  mutuallyExclusive,
  onChange,
  options,
}: SegmentedControlProps) => {
  const [selectedOptions, setSelectedOptions] = useState<Array<string>>(defaultValues ?? []);

  const onClick = (selected: string) => {
    if (multiple) {
      if (selectedOptions.includes(selected)) {
        setSelectedOptions((prevState) => prevState.filter((value) => value !== selected));
      } else {
        const dropped = mutuallyExclusive?.includes(selected) ? mutuallyExclusive : [];

        setSelectedOptions((prevState) => [
          ...prevState.filter((value) => !dropped.includes(value)),
          selected,
        ]);
      }
    } else {
      if (!selectedOptions.includes(selected)) {
        setSelectedOptions([selected]);
      }
    }
  };

  useEffect(() => onChange?.(selectedOptions), [onChange, selectedOptions]);

  return (
    <Group
      backgroundColor="bg.muted"
      borderColor="border.emphasized"
      borderRadius="lg"
      borderWidth={1}
      mb={3}
      p={1}
    >
      {options.map(({ disabled, label, value }: Option) => (
        <Button
          _hover={{ backgroundColor: "bg.emphasized" }}
          bg={selectedOptions.includes(value) ? "bg.panel" : undefined}
          borderColor={selectedOptions.includes(value) ? "border.emphasized" : "transparent"}
          borderWidth={selectedOptions.includes(value) ? 1 : 0}
          disabled={disabled}
          key={value}
          onClick={() => onClick(value)}
          size="md"
          variant="ghost"
        >
          {label}
        </Button>
      ))}
    </Group>
  );
};

export default SegmentedControl;
