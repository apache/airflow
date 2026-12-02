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
import { Box, Button } from "@chakra-ui/react";

type Props = {
  label: string;
  from: number;
  to: number;
  selected: number[];
  onChange: (next: number[]) => void;
  format?: (n: number) => string;
  disabled?: boolean;
};

/** A row of toggle buttons for choosing several whole numbers (days of the month, business day numbers, months). */
export function NumberChips({ label, from, to, selected, onChange, format = String, disabled }: Props) {
  const toggle = (n: number) =>
    onChange(selected.includes(n) ? selected.filter((x) => x !== n) : [...selected, n].sort((a, b) => a - b));
  return (
    <Box display="flex" flexWrap="wrap" gap={1} my={1.5} role="group" aria-label={label}>
      {Array.from({ length: to - from + 1 }, (_, i) => from + i).map((n) => (
        <Button
          key={n}
          type="button"
          size="xs"
          minW={9}
          colorPalette="brand"
          variant={selected.includes(n) ? "solid" : "outline"}
          aria-pressed={selected.includes(n)}
          disabled={disabled}
          onClick={() => toggle(n)}
        >
          {format(n)}
        </Button>
      ))}
    </Box>
  );
}
