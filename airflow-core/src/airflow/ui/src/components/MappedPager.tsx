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
import { HStack, IconButton, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiChevronLeft, FiChevronRight } from "react-icons/fi";

type Props = {
  /** Text color, for a pager on a filled background such as a Graph node. */
  readonly color?: string;
  readonly onPageChange: (page: number) => void;
  /** Zero-based. */
  readonly page: number;
  readonly pageCount: number;
};

/** Compact "‹ 2/5 ›" paging for the map indexes of an expanded mapped task; one page needs none. */
export const MappedPager = ({ color = "fg.muted", onPageChange, page, pageCount }: Props) => {
  const { t: translate } = useTranslation("common");

  if (pageCount <= 1) {
    return undefined;
  }

  return (
    // Sits in rows and nodes that navigate or drag on click.
    <HStack
      className="nodrag"
      color={color}
      gap={0}
      onClick={(event) => event.stopPropagation()}
      onPointerDown={(event) => event.stopPropagation()}
    >
      <IconButton
        aria-label={translate("pagination.previousPage")}
        color="inherit"
        disabled={page <= 0}
        onClick={() => onPageChange(page - 1)}
        size="2xs"
        variant="ghost"
      >
        <FiChevronLeft />
      </IconButton>
      <Text fontSize="xs" fontVariantNumeric="tabular-nums">
        {page + 1}/{pageCount}
      </Text>
      <IconButton
        aria-label={translate("pagination.nextPage")}
        color="inherit"
        disabled={page >= pageCount - 1}
        onClick={() => onPageChange(page + 1)}
        size="2xs"
        variant="ghost"
      >
        <FiChevronRight />
      </IconButton>
    </HStack>
  );
};
