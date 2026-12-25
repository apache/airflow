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
import { HStack, Badge, Text, Skeleton } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { Link, type To } from "react-router-dom";

import { formatNumber } from "src/utils";

import { TrendCountChart, type ChartEvent, type TrendCountChartVariant } from "./TrendCountChart";

type Props = {
  readonly colorPalette: string;
  readonly count: number;
  readonly endDate: string;
  readonly events: Array<ChartEvent>;
  readonly isLoading?: boolean;
  readonly label: string;
  readonly route: To;
  readonly startDate: string;
  readonly variant?: TrendCountChartVariant;
};

export const TrendCountButton = ({
  colorPalette,
  count,
  endDate,
  events,
  isLoading,
  label,
  route,
  startDate,
  variant,
}: Props) => {
  const { i18n } = useTranslation();

  return isLoading ? (
    <Skeleton borderRadius="sm" height="45px" width="350px" />
  ) : (
    <Link to={route}>
      <HStack
        _hover={{ bg: "bg.subtle" }}
        borderColor="border.emphasized"
        borderRadius="sm"
        borderWidth={1}
        data-testid="trend-count-button"
        p={3}
        transition="background-color 0.2s"
        width="350px"
      >
        <Badge borderRadius="md" colorPalette={colorPalette} variant="solid">
          {formatNumber(count, i18n.language)}
        </Badge>
        <Text fontSize="sm" fontWeight="bold">
          {label}
        </Text>
        <TrendCountChart endDate={endDate} events={events} startDate={startDate} variant={variant} />
      </HStack>
    </Link>
  );
};
