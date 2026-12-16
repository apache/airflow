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
import { type ReactNode, useCallback, useRef } from "react";

import { Box, Flex, Heading, HStack, Stack, Text, VStack } from "@chakra-ui/react";
import {
  type ColumnVisibilityState,
  type PaginationState,
  type RowData,
  type SortingState,
  type Table as TanStackTable,
  type Updater,
  useTable,
} from "@tanstack/react-table";
import { useTranslation } from "react-i18next";
import { HiChevronLeft, HiChevronRight } from "react-icons/hi2";
import { useLocalStorage } from "usehooks-ts";

import { IconButton, Pagination, Toaster } from "src/system-components";

import { CardList } from "src/components/DataTable/CardList";
import { FilterMenuButton } from "src/components/DataTable/FilterMenuButton";
import { TableList } from "src/components/DataTable/TableList";
import { ToggleTableDisplay } from "src/components/DataTable/ToggleTableDisplay";
import { dataTableFeatures, type DataTableFeatures } from "src/components/DataTable/features";
import { createSkeletonMock } from "src/components/DataTable/skeleton";
import type { CardDef, MetaColumn, TableState } from "src/components/DataTable/types";

import { formatNumber } from "src/utils";

type DataTableProps<TData extends RowData> = {
  readonly cardDef?: CardDef<TData>;
  readonly columns: Array<MetaColumn<TData>>;
  readonly data: Array<TData>;
  readonly displayMode?: "card" | "table";
  /** Lets shift-click on a column header add it as a secondary sort; the page must send every sort to its endpoint. */
  readonly enableMultiSort?: boolean;
  readonly errorMessage?: ReactNode | string;
  /**
   * Controls that change *which* rows the table returns — a `SearchBar`, a `FilterBar`, or both
   * stacked in a `VStack`. Rendered on the left of the header row under the row count heading,
   * wrapping onto further lines as filters accumulate.
   *
   * Anything that changes how already-returned rows are drawn belongs in `presentationActions`.
   */
  readonly filterActions?: ReactNode;
  /** Stable row ids, so an expanded row stays open across refetches and re-sorts. Defaults to the row index. */
  readonly getRowId?: (row: TData) => string;
  /** Rendered next to the row count heading, and on its own when the heading is hidden. */
  readonly headingExtra?: ReactNode;
  readonly hideRowCountHeading?: boolean;
  readonly initialState?: TableState;
  readonly isLoading?: boolean;
  /**
   * i18n key naming the model this table lists — namespaced (`common:dagRun`) or bare for `common`.
   *
   * Pass the base key, never a plural variant: the heading resolves it as `t(modelName, { count })`,
   * so i18next appends `_one`/`_other` itself and `common:event_one` would render "Event" at every
   * count. Both variants must exist, and `_other` is also read on its own for tables with no `total`
   * — `modelName.test.ts` checks this for every call site.
   *
   * It also keys the persisted column visibility, so tables sharing a `modelName` share hidden
   * columns, and changing it resets that state for existing users.
   */
  readonly modelName: string;
  readonly nextCursor?: string | null;
  readonly noRowsMessage?: ReactNode;
  readonly onDisplayToggleChange?: (mode: "card" | "table") => void;
  readonly onStateChange?: (state: TableState) => void;
  /**
   * Whether a search on this table only matches the start of values (match anywhere is off). The
   * empty state then explains that, since people often expect a search to match anywhere.
   */
  readonly prefixSearch?: boolean;
  /**
   * Controls that change how the returned rows are presented rather than which rows they are —
   * sort selects, expand/collapse toggles. Rendered on the right of the header row immediately
   * before the columns menu and the display toggle, which do the same kind of job.
   *
   * Pass `undefined` rather than an empty fragment when there is nothing to show; an empty
   * fragment still counts as present and reserves space in the row.
   */
  readonly presentationActions?: ReactNode;
  readonly previousCursor?: string | null;
  /**
   * The page's calls to action, which create or import records — "Add Variable", "Add Pool".
   * Rendered on the right of the header row level with the heading, above `presentationActions`,
   * so the primary action stays the most prominent control.
   *
   * Only for actions on the collection as a whole: per-row actions belong in a column, and
   * actions over a selection belong in the `ActionBar` below the table.
   */
  readonly primaryActions?: ReactNode;
  /**
   * Content shown in a full-width row under each expanded row. Rows open and close through
   * `row.getToggleExpandedHandler()` in a cell. See https://tanstack.com/table/latest/docs/framework/react/examples/sub-components
   */
  readonly renderSubComponent?: (row: TData) => ReactNode;
  /** Stack primary actions above the search row on small screens and fit scrolling to the rows. */
  readonly responsiveHeader?: boolean;
  /** Defaults to showing the column visibility menu only when there are many columns. */
  readonly showColumnsMenu?: boolean;
  readonly showDisplayToggle?: boolean;
  readonly skeletonCount?: number;
  readonly total?: number;
  readonly totalEntriesLimit?: number;
};

// Columns with hiding disabled are left out of the columns menu, so a hidden state stored for them
// (e.g. saved before hiding was disabled) could never be undone. Such columns always show.
const buildColumnVisibility = <TData extends RowData>(
  columns: Array<MetaColumn<TData>>,
  visibility: ColumnVisibilityState,
): ColumnVisibilityState => {
  const unhideableIds = new Set(
    columns
      .filter((column) => column.enableHiding === false)
      .map((column) => column.id ?? ("accessorKey" in column ? String(column.accessorKey) : undefined)),
  );

  return Object.fromEntries(Object.entries(visibility).filter(([id]) => !unhideableIds.has(id)));
};

export const DataTable = <TData extends RowData>({
  cardDef,
  columns,
  data,
  displayMode = "table",
  enableMultiSort = false,
  errorMessage,
  filterActions,
  getRowId,
  headingExtra,
  hideRowCountHeading,
  initialState,
  isLoading,
  modelName,
  nextCursor,
  noRowsMessage,
  onDisplayToggleChange,
  onStateChange,
  prefixSearch = false,
  presentationActions,
  previousCursor,
  primaryActions,
  renderSubComponent,
  responsiveHeader = false,
  showColumnsMenu,
  showDisplayToggle,
  skeletonCount = 10,
  total,
  totalEntriesLimit,
}: DataTableProps<TData>) => {
  "use no memo"; // remove if https://github.com/TanStack/table/issues/5567 is resolved

  const { i18n, t: translate } = useTranslation(["common"]);
  const ref = useRef<{ tableRef: TanStackTable<DataTableFeatures, TData> | undefined }>({
    tableRef: undefined,
  });

  // v9 dropped the table-wide `onStateChange`, so each controlled slice reports its update here and
  // the page still receives the whole controlled state, as before.
  const emitStateChange = useCallback(
    (next: Partial<Pick<TableState, "pagination" | "sorting">>) => {
      if (ref.current.tableRef && onStateChange) {
        const current = ref.current.tableRef.store.state;

        onStateChange({
          columnVisibility: current.columnVisibility,
          pagination: current.pagination,
          sorting: current.sorting,
          ...next,
        });
      }
    },
    [onStateChange],
  );

  const handlePaginationChange = useCallback(
    (updater: Updater<PaginationState>) => {
      const current = ref.current.tableRef?.store.state.pagination;

      if (current) {
        emitStateChange({ pagination: typeof updater === "function" ? updater(current) : updater });
      }
    },
    [emitStateChange],
  );

  const handleSortingChange = useCallback(
    (updater: Updater<SortingState>) => {
      const current = ref.current.tableRef?.store.state.sorting;

      if (current) {
        emitStateChange({ sorting: typeof updater === "function" ? updater(current) : updater });
      }
    },
    [emitStateChange],
  );

  const [storedColumnVisibility, setColumnVisibility] = useLocalStorage<ColumnVisibilityState>(
    `dataTable:${modelName}:columnVisibility`,
    initialState?.columnVisibility ?? {},
  );
  // Stored visibility only covers columns that existed when it was saved, so columns added
  // later still need their default visibility.
  const columnVisibility = buildColumnVisibility(columns, {
    ...initialState?.columnVisibility,
    ...storedColumnVisibility,
  });

  // An absent total means the endpoint gives no count (e.g. cursor pagination), which the heading
  // reflects by naming the model without a number. Everything else still needs a real number.
  const rowTotal = total ?? 0;

  // Card mode is only reachable with a cardDef; without one the table renders and needs table skeletons
  const display = displayMode === "card" && Boolean(cardDef) ? "card" : "table";
  const rest = isLoading ? createSkeletonMock(display, skeletonCount, columns) : {};

  const table = useTable({
    // Refetches replace `data`, which would otherwise close every expanded row.
    autoResetExpanded: false,
    columns,
    data,
    enableHiding: true,
    enableMultiSort,
    features: dataTableFeatures,
    getRowCanExpand: () => renderSubComponent !== undefined,
    getRowId,
    manualPagination: true,
    manualSorting: true,
    onColumnVisibilityChange: setColumnVisibility,
    onPaginationChange: handlePaginationChange,
    onSortingChange: handleSortingChange,
    rowCount: rowTotal,
    // We need to manually set the sort toggle buttons for undefined values
    sortDescFirst: false,
    state: { ...initialState, columnVisibility },
    ...rest,
  });

  ref.current.tableRef = table;

  const { rows } = table.getRowModel();

  const rowCount = table.getRowCount();
  const { setPageIndex } = table;

  const { pagination } = table.state;
  const { pageIndex, pageSize } = pagination;

  const hasNext = nextCursor !== undefined && nextCursor !== null;
  const hasPrevious = previousCursor !== undefined && previousCursor !== null;
  const hasCursorPagination = hasNext || hasPrevious;
  // Page count is derived from the total, so without one there is nothing to paginate over
  const hasOffsetPagination =
    !hasCursorPagination &&
    total !== undefined &&
    initialState?.pagination !== undefined &&
    (pageIndex !== 0 || rows.length !== rowTotal);

  const translateModelName = (count: number) => translate(modelName, { count });
  const noRowsText = noRowsMessage ?? translate("noItemsFound", { modelName: translateModelName(0) });
  const noRowsNode = prefixSearch ? (
    <Stack gap={2}>
      {noRowsText}
      <Text color="fg.muted" data-testid="prefix-search-hint" fontSize="sm">
        {translate("search.advanced.noResultsHint")}
      </Text>
    </Stack>
  ) : (
    noRowsText
  );
  // i18next derives the plural form from the count, but in some languages (Russian) no integer count
  // ever selects `_other`, so read the count-free plural key directly instead of passing a stand-in.
  const pluralModelName = translate(`${modelName}_other`);
  // Cursor pagination reports the total capped at totalEntriesLimit, so a total that reaches the
  // cap means "at least this many" and is rendered as "N+".
  const isCapped = total !== undefined && totalEntriesLimit !== undefined && total >= totalEntriesLimit;

  // Default to showing the columns menu only if there are actually many columns displayed
  const renderColumnsMenu =
    display === "table" &&
    (showColumnsMenu ?? columns.length > 5) &&
    table.getAllLeafColumns().some((column) => column.getCanHide());
  const hasRowCount = total !== undefined && !isLoading;
  // `filterActions` sits directly below this heading, so unmounting it while the count is unknown
  // drags the filter controls up and drops them back once results arrive.
  const headingNode = hideRowCountHeading ? undefined : (
    <Heading py={1} size="md">
      {hasRowCount
        ? `${formatNumber(total, i18n.language)}${isCapped ? "+" : ""} ${translateModelName(total)}`
        : pluralModelName}
    </Heading>
  );
  const hasHeading = headingNode !== undefined || headingExtra !== undefined;
  const hasControls =
    renderColumnsMenu || (Boolean(showDisplayToggle) && onDisplayToggleChange !== undefined);
  const hasPresentation = presentationActions !== undefined;
  const renderHeaderRow =
    hasHeading ||
    hasPresentation ||
    filterActions !== undefined ||
    primaryActions !== undefined ||
    hasControls;

  // On narrow screens the desktop columns give way to a single grid of occupied slots.
  const columnDisplay = responsiveHeader ? ({ base: "contents", md: "flex" } as const) : undefined;

  return (
    <Box display="flex" flex={1} flexDirection="column" minH={0} minW={0} w="100%">
      <Toaster />
      {renderHeaderRow ? (
        <Flex
          alignItems={responsiveHeader ? { base: "center", md: "flex-end" } : "flex-end"}
          data-testid="data-table-header"
          display={responsiveHeader ? { base: "grid", md: "flex" } : "flex"}
          flexShrink={responsiveHeader ? 0 : undefined}
          gap={2}
          gridTemplateColumns="minmax(0, 1fr) auto min-content"
          justifyContent="space-between"
          mb={2}
          minH={10}
        >
          <VStack alignItems="flex-start" display={columnDisplay} flex="1" gap={2} minW={0} w="100%">
            {hasHeading ? (
              <HStack gap={2} gridColumn={hasPresentation ? "1" : "1 / -1"} minW={0} wrap="wrap">
                {headingNode}
                {headingExtra}
              </HStack>
            ) : undefined}
            {filterActions === undefined ? undefined : (
              <HStack
                gap={2}
                gridColumn={hasControls ? "1 / 3" : "1 / -1"}
                minW={0}
                order={responsiveHeader ? { base: 2, md: 0 } : undefined}
                w="100%"
                wrap="wrap"
              >
                {filterActions}
              </HStack>
            )}
          </VStack>
          <VStack alignItems="flex-end" display={columnDisplay} gap={2}>
            {primaryActions === undefined ? undefined : (
              <Stack
                alignItems={responsiveHeader ? { base: "stretch", md: "center" } : "center"}
                direction={responsiveHeader ? { base: "column", md: "row" } : "row"}
                gap={2}
                gridColumn="1 / -1"
                order={responsiveHeader ? { base: 1, md: 0 } : undefined}
              >
                {primaryActions}
              </Stack>
            )}
            {hasPresentation || hasControls ? (
              <HStack display={columnDisplay} gap={2}>
                {hasPresentation ? (
                  <HStack gridColumn="2 / -1" justifySelf="end">
                    {presentationActions}
                  </HStack>
                ) : undefined}
                {hasControls ? (
                  <HStack gap={2} gridColumn="3" order={responsiveHeader ? { base: 2, md: 0 } : undefined}>
                    {renderColumnsMenu ? <FilterMenuButton table={table} /> : undefined}
                    {showDisplayToggle && onDisplayToggleChange ? (
                      <ToggleTableDisplay display={display} setDisplay={onDisplayToggleChange} />
                    ) : undefined}
                  </HStack>
                ) : undefined}
              </HStack>
            ) : undefined}
          </VStack>
        </Flex>
      ) : undefined}
      {errorMessage}
      <Box
        flex={responsiveHeader ? "0 1 auto" : 1}
        mb={responsiveHeader ? "auto" : undefined}
        minH={0}
        overflow="auto"
      >
        {display === "card" && cardDef !== undefined ? (
          <CardList cardDef={cardDef} isLoading={isLoading} noRowsMessage={noRowsNode} rows={rows} />
        ) : (
          <TableList noRowsMessage={noRowsNode} renderSubComponent={renderSubComponent} table={table} />
        )}
      </Box>
      {hasOffsetPagination ? (
        <Pagination.Root
          count={rowCount}
          my={2}
          onPageChange={(page) => setPageIndex(page.page - 1)}
          page={pageIndex + 1}
          pageSize={pageSize}
          siblingCount={1}
        >
          <HStack>
            <Pagination.PrevTrigger data-testid="prev" />
            <Pagination.Items />
            <Pagination.NextTrigger data-testid="next" />
          </HStack>
        </Pagination.Root>
      ) : undefined}
      {/* Pagination.Root is designed for offset-based pagination and requires count/page/pageSize.
          Cursor pagination doesn't have these values, and passing fake values causes
          incorrect disabled styling on the triggers. Use plain IconButtons instead. */}
      {hasCursorPagination && initialState ? (
        <HStack my={2}>
          <IconButton
            aria-label={translate("pagination.previousPage")}
            data-testid="prev"
            disabled={!hasPrevious}
            onClick={() => {
              if (onStateChange && previousCursor !== undefined && previousCursor !== null) {
                onStateChange({ ...initialState, cursor: previousCursor });
              }
            }}
          >
            <HiChevronLeft />
          </IconButton>
          <IconButton
            aria-label={translate("pagination.nextPage")}
            data-testid="next"
            disabled={!hasNext}
            onClick={() => {
              if (onStateChange && nextCursor !== undefined && nextCursor !== null) {
                onStateChange({ ...initialState, cursor: nextCursor });
              }
            }}
          >
            <HiChevronRight />
          </IconButton>
        </HStack>
      ) : undefined}
    </Box>
  );
};
