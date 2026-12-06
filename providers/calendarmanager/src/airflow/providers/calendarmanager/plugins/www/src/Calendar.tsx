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
import { Box, Button, Grid, Text } from "@chakra-ui/react";

import {
  MONTH_NAMES,
  WEEKDAY_SHORT,
  addMonths,
  isWeekday,
  monthDays,
  monthGrid,
  monthOf,
  today,
  type Month,
} from "./dates";
import { LinkButton } from "./ui";

/** A legend swatch. */
const Key = ({ bg, round }: { bg: string; round?: boolean }) => (
  <Box as="i" display="inline-block" w="10px" h="10px" borderRadius={round ? "full" : "2px"} bg={bg} mr={1} />
);

export type CalendarProps = {
  month: Month;
  onMonth: (m: Month) => void;
  /** Days chosen by clicking (picked days, or holidays). */
  picked?: ReadonlySet<string>;
  /** Days the schedule runs, from the preview. */
  runs?: ReadonlySet<string>;
  /** Holidays, shown as a marker. */
  holidays?: ReadonlySet<string>;
  /** The names of the holidays on each day, shown as a tooltip and read out by screen readers. */
  holidayNames?: ReadonlyMap<string, string[]>;
  /** Clicking a day; without it the calendar is read-only. */
  onToggle?: (day: string) => void;
  /** Add or remove several days at once ("Mon-Fri of this month"); needs onToggle's mode. */
  onBulk?: (days: string[], on: boolean) => void;
};

export function Calendar({
  month,
  onMonth,
  picked,
  runs,
  holidays,
  holidayNames,
  onToggle,
  onBulk,
}: CalendarProps) {
  const now = today();
  const weeks = monthGrid(month);
  return (
    <Box maxW="360px" my={3.5} role="group" aria-label={`${MONTH_NAMES[month.month - 1]} ${month.year}`}>
      <Box display="flex" alignItems="center" gap={2} mb={1.5}>
        <Button
          type="button"
          size="xs"
          variant="outline"
          aria-label="Previous month"
          onClick={() => onMonth(addMonths(month, -1))}
        >
          ‹
        </Button>
        <Text flex={1} textAlign="center" fontWeight="medium">
          {MONTH_NAMES[month.month - 1]} {month.year}
        </Text>
        <Button
          type="button"
          size="xs"
          variant="outline"
          aria-label="Next month"
          onClick={() => onMonth(addMonths(month, 1))}
        >
          ›
        </Button>
        <LinkButton type="button" onClick={() => onMonth(monthOf(now))}>
          Today
        </LinkButton>
      </Box>
      <Grid templateColumns="repeat(7, 1fr)" gap="3px" role="grid">
        {WEEKDAY_SHORT.map((w) => (
          <Box key={w} textAlign="center" fontSize="xs" color="fg.muted" py={0.5} role="columnheader">
            {w}
          </Box>
        ))}
        {weeks.flat().map(({ day, inMonth }) => {
          const isPicked = picked?.has(day) ?? false;
          const isRun = runs?.has(day) ?? false;
          const isHoliday = holidays?.has(day) ?? false;
          const named = holidayNames?.get(day);
          const label = [
            day,
            picked?.has(day) && "picked",
            runs?.has(day) && "runs",
            holidays?.has(day) && (named ? `holiday: ${named.join(", ")}` : "holiday"),
          ]
            .filter(Boolean)
            .join(", ");
          return (
            <Button
              key={day}
              type="button"
              role="gridcell"
              size="sm"
              h="38px"
              minW={0}
              px={0}
              position="relative"
              fontWeight="normal"
              variant={isPicked ? "solid" : "outline"}
              colorPalette={isPicked ? "brand" : "gray"}
              bg={isPicked ? undefined : isRun ? "bg.success" : isWeekday(day) ? undefined : "bg.muted"}
              borderColor={isPicked ? undefined : isRun ? "border.success" : "border"}
              opacity={inMonth ? 1 : 0.35}
              outline={day === now ? "2px solid" : undefined}
              outlineColor={day === now ? "brand.focusRing" : undefined}
              outlineOffset="-2px"
              cursor={onToggle ? "pointer" : "default"}
              data-run={isRun || undefined}
              data-holiday={isHoliday || undefined}
              aria-label={label}
              aria-selected={picked ? isPicked : undefined}
              title={named?.join(", ")}
              aria-disabled={!onToggle}
              onClick={() => onToggle?.(day)}
              tabIndex={onToggle ? 0 : -1}
            >
              {Number(day.slice(8, 10))}
              {isHoliday && (
                <Box
                  as="span"
                  position="absolute"
                  top="3px"
                  right="3px"
                  w="7px"
                  h="7px"
                  borderRadius="full"
                  bg="danger.solid"
                />
              )}
            </Button>
          );
        })}
      </Grid>
      {onBulk && (
        <Box display="flex" gap={2} mt={1}>
          <LinkButton type="button" onClick={() => onBulk(monthDays(month).filter(isWeekday), true)}>
            Add Mon-Fri of this month
          </LinkButton>
          <LinkButton type="button" onClick={() => onBulk(monthDays(month), false)}>
            Clear this month
          </LinkButton>
        </Box>
      )}
      <Box display="flex" gap={3.5} fontSize="xs" color="fg.muted" mt={1} aria-hidden="true">
        {picked && (
          <span>
            <Key bg="brand.solid" /> picked
          </span>
        )}
        {runs && (
          <span>
            <Key bg="success.solid" /> runs
          </span>
        )}
        {holidays && (
          <span>
            <Key bg="danger.solid" round /> holiday
          </span>
        )}
      </Box>
    </Box>
  );
}
