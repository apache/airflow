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
import { Box, Flex, HStack, Skeleton, VStack, type SelectValueChangeDetails } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { LuFolderInput, LuFolderOutput } from "react-icons/lu";
import { useSearchParams } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import { useDagBundleServiceGetDagBundles } from "openapi/queries";
import type { DagRunState, DAGWithLatestDagRunsResponse } from "openapi/requests/types.gen";

import { ActionBar, IconButton, Tooltip } from "src/system-components";

import { DagsLayout } from "src/layouts/DagsLayout";

import { DataTable } from "src/components/DataTable";
import { SelectionProvider } from "src/components/DataTable/RowSelection";
import type { CardDef } from "src/components/DataTable/types";
import { useRowSelection } from "src/components/DataTable/useRowSelection";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import {
  pausedStateFromSearchParams,
  pausedStateToQuery,
} from "src/components/FilterBar/filters/pausedStateParams";
import { PluginActionsProvider } from "src/components/PluginActions/PluginActionsProvider";
import { SearchBar } from "src/components/SearchBar";

import { DAGS_LIST_DISPLAY_KEY, DAGS_LIST_SHOW_FOLDERS_KEY } from "src/constants/localStorage";
import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useConfig } from "src/queries/useConfig";
import { useDagFolders } from "src/queries/useDagFolders";
import { useDagRunStateCounts } from "src/queries/useDagRunStateCounts";
import { useDags } from "src/queries/useDags";
import { useRecentTaskStateCounts } from "src/queries/useRecentTaskStateCounts";
import { formatNumber, useDocumentTitle } from "src/utils";

import { DagImportErrors } from "../Dashboard/Stats/DagImportErrors";
import BulkPauseDrainDagsButton from "./BulkPauseDrainDagsButton";
import BulkUnpauseDagsButton from "./BulkUnpauseDagsButton";
import { DagCard } from "./DagCard";
import { buildFolderTreeNodes, DagFolderTree, type FolderSelection } from "./DagFolderTree";
import { DagsFilters } from "./DagsFilters";
import { createColumns } from "./DagsListColumns";
import { useDagsListCounts, type RunStateCounts } from "./DagsListCountsContext";
import { DagsListCountsProvider } from "./DagsListCountsProvider";
import { SortSelect } from "./SortSelect";
import { getRowKey } from "./dagsListRowKey";
import { MAX_RECENT_RUNS } from "./recentRunsLayout";
import { usePausedDefault } from "./usePausedDefault";

const {
  BUNDLE_NAME,
  DAG_FOLDER,
  DAG_RUN_STATE,
  DAG_RUN_STATE_WITHIN_HOURS,
  FAVORITE,
  HAS_IMPORT_ERRORS,
  LAST_DAG_RUN_STATE,
  NAME_PATTERN,
  NEEDS_REVIEW,
  OFFSET,
  OWNERS,
  TAGS,
  TAGS_MATCH_MODE,
  TEAMS,
  TIMETABLE_TYPE,
}: SearchParamsKeysType = SearchParamsKeys;

// Both the component and the CardDef holding it are module-level constants: `flexRender` renders
// `card` as a component type, so rebuilding either per render would remount every card on each
// auto-refresh tick. The counts it needs come from context instead — see `DagsListCountsContext`.
const DagCardCell = ({ row }: { readonly row: DAGWithLatestDagRunsResponse }) => {
  const { recentTasks, runStateCounts } = useDagsListCounts();

  return (
    <DagCard
      dag={row}
      recentTasks={recentTasks}
      runStateCounts={runStateCounts.countsByDag[row.dag_id]}
      runStateCountsLoading={runStateCounts.isLoading}
      stateCountLimit={runStateCounts.stateCountLimit}
    />
  );
};

const CARD_DEF: CardDef<DAGWithLatestDagRunsResponse> = {
  card: DagCardCell,
  meta: {
    customSkeleton: <Skeleton height="140px" width="100%" />,
  },
};

// Extracted so the list's own tree stays within the JSX depth limit, and because the bar is a
// self-contained thing: it only needs the selection, not the table around it.
const BulkActionBar = ({
  clearSelections,
  deselectKeys,
  open,
  selectedCount,
  selectedDags,
}: {
  readonly clearSelections: () => void;
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly open: boolean;
  readonly selectedCount: number;
  readonly selectedDags: Array<DAGWithLatestDagRunsResponse>;
}) => {
  // Default namespace: `selected` lives in `common`, not `dags`.
  const { i18n, t: translate } = useTranslation();

  return (
    <ActionBar.Root closeOnInteractOutside={false} open={open}>
      <ActionBar.Content>
        <ActionBar.SelectionTrigger>
          {formatNumber(selectedCount, i18n.language)} {translate("selected")}
        </ActionBar.SelectionTrigger>
        <ActionBar.Separator />
        <BulkPauseDrainDagsButton deselectKeys={deselectKeys} selectedDags={selectedDags} />
        <BulkUnpauseDagsButton deselectKeys={deselectKeys} selectedDags={selectedDags} />
        <ActionBar.CloseTrigger onClick={clearSelections} />
      </ActionBar.Content>
    </ActionBar.Root>
  );
};

// While the folder drawer is open, the toggle reaches back across the gap to the drawer and shares
// its background, so the drawer reads as opening out of the button.
const OPEN_FOLDER_TOGGLE_PROPS = {
  bg: "bg.muted",
  borderEndRadius: "full",
  borderStartRadius: 0,
  flexShrink: 0,
  marginStart: -4,
  paddingStart: 4,
  variant: "ghost",
  width: "52px",
} as const;

export const DagsList = () => {
  const { t: translate } = useTranslation();

  useDocumentTitle(translate("common:nav.dags"));

  const [searchParams, setSearchParams] = useSearchParams();
  const [display, setDisplay] = useLocalStorage<"card" | "table">(DAGS_LIST_DISPLAY_KEY, "card");
  const dagRunsLimit = display === "card" ? MAX_RECENT_RUNS : 1;

  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  // Derived through the pill's own mapping so the query can never filter on more than the pill shows.
  const pausedDefault = usePausedDefault();
  const pausedState = pausedStateFromSearchParams(searchParams) ?? pausedDefault;
  const { paused, schedulingState } = pausedStateToQuery(pausedState);
  const showFavorites = searchParams.get(FAVORITE);
  const importErrors = searchParams.get(HAS_IMPORT_ERRORS);

  const lastDagRunState = searchParams.get(LAST_DAG_RUN_STATE) as DagRunState;
  const dagRunState = searchParams.get(DAG_RUN_STATE) as DagRunState;
  const withinHoursParam = Number(searchParams.get(DAG_RUN_STATE_WITHIN_HOURS));
  const withinHours =
    Number.isFinite(withinHoursParam) && withinHoursParam > 0 ? withinHoursParam : undefined;
  const selectedTags = searchParams.getAll(TAGS);
  const selectedMatchMode = searchParams.get(TAGS_MATCH_MODE) === "all" ? "all" : "any";
  const pendingReviews = searchParams.get(NEEDS_REVIEW);
  const owners = searchParams.getAll(OWNERS).filter((value) => value !== "");
  const teams = searchParams.getAll(TEAMS);
  const timetableType = searchParams.getAll(TIMETABLE_TYPE).filter((value) => value !== "");
  // One bundle dimension, written only by the scope switcher in the folder panel, so the tree and
  // the request cannot disagree. A folder path only means something inside its own bundle.
  const selectedBundle = searchParams.get(BUNDLE_NAME) ?? undefined;
  const selectedFolder = searchParams.get(DAG_FOLDER) ?? undefined;

  const { folders, isLoading: foldersLoading } = useDagFolders();
  // The bundle endpoint is the authoritative list; folder rows are merged in so the switcher still
  // works where that endpoint is not readable.
  const { data: dagBundlesData } = useDagBundleServiceGetDagBundles({ limit: 100, orderBy: ["name"] });
  const bundleNames = [
    ...new Set([
      ...(dagBundlesData?.dag_bundles ?? []).map(({ name }) => name),
      ...folders.map((folder) => folder.bundle_name),
    ]),
  ].sort((first, second) => first.localeCompare(second));
  const scopedFolders =
    selectedBundle === undefined
      ? folders
      : folders.filter((folder) => folder.bundle_name === selectedBundle);
  const [showFolders, setShowFolders] = useLocalStorage<boolean>(DAGS_LIST_SHOW_FOLDERS_KEY, true);
  // Keep the panel out of the way for flat deployments (all Dags at the bundle root). Still offer it
  // while loading, or when a folder/bundle is selected so the user can always navigate back to "All Dags".
  const hasFolderTree =
    foldersLoading ||
    buildFolderTreeNodes(folders).length > 0 ||
    Boolean(selectedFolder) ||
    Boolean(selectedBundle);
  const showFolderTree = hasFolderTree && showFolders;

  const { setTableURLState, tableURLState } = useTableURLState();

  const { pagination, sorting } = tableURLState;
  const dagDisplayNamePattern = searchParams.get(NAME_PATTERN) ?? "";
  const advancedSearch = useAdvancedSearch("dags");

  const orderBy = sorting.length
    ? sorting.map((sort) => `${sort.desc ? "-" : ""}${sort.id}`)
    : ["dag_display_name"];

  const handleSearchChange = (value: string) => {
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    if (value) {
      searchParams.set(NAME_PATTERN, value);
    } else {
      searchParams.delete(NAME_PATTERN);
    }
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
  };

  const handleFolderChange = ({ bundleName, folder }: FolderSelection) => {
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    if (folder === undefined || folder === "") {
      searchParams.delete(DAG_FOLDER);
    } else {
      searchParams.set(DAG_FOLDER, folder);
    }
    if (bundleName === undefined || bundleName === "") {
      searchParams.delete(BUNDLE_NAME);
    } else {
      searchParams.set(BUNDLE_NAME, bundleName);
    }
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
  };

  // Switching scope resets the folder: a path from another bundle would search the wrong place.
  const handleBundleChange = (bundleName: string | undefined) => {
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    if (bundleName === undefined) {
      searchParams.delete(BUNDLE_NAME);
    } else {
      searchParams.set(BUNDLE_NAME, bundleName);
    }
    searchParams.delete(DAG_FOLDER);
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
  };

  let isFavorite = undefined;
  let hasImportErrors = undefined;
  let pendingHitl = undefined;

  if (showFavorites === "true") {
    isFavorite = true;
  } else if (showFavorites === "false") {
    isFavorite = false;
  }

  if (importErrors === "true") {
    hasImportErrors = true;
  } else if (importErrors === "false") {
    hasImportErrors = false;
  }

  if (pendingReviews === "true") {
    pendingHitl = true;
  } else if (pendingReviews === "false") {
    pendingHitl = false;
  }

  const { data, error, isLoading } = useDags({
    advancedSearch: advancedSearch.enabled,
    bundleName: selectedBundle,
    dagDisplayNamePattern: Boolean(dagDisplayNamePattern) ? dagDisplayNamePattern : undefined,
    dagRunsLimit,
    dagRunState,
    dagRunStateWithinHours: Boolean(dagRunState) ? withinHours : undefined,
    excludeStale: hasImportErrors !== true,
    hasImportErrors,
    isFavorite,
    lastDagRunState,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
    orderBy,
    owners,
    paused,
    pendingHitl,
    relativeFilelocPrefix: selectedFolder,
    schedulingState,
    tags: selectedTags,
    tagsMatchMode: selectedMatchMode,
    teams: teams.length > 0 ? teams : undefined,
    timetableType: timetableType.length > 0 ? timetableType : undefined,
  });

  const { data: runStateCountsData, isLoading: runStateCountsLoading } = useDagRunStateCounts({
    dagIds: data?.dags.map((dag) => dag.dag_id) ?? [],
    dags: data?.dags,
  });
  const runStateCounts: RunStateCounts = {
    countsByDag: Object.fromEntries(
      (runStateCountsData?.dags ?? []).map((entry) => [entry.dag_id, entry.state_counts]),
    ),
    isLoading: runStateCountsLoading,
    stateCountLimit: runStateCountsData?.state_count_limit,
  };

  const recentTasks = useRecentTaskStateCounts(data?.dags);
  // Resolved once for the whole list and handed to the cards and cells through context;
  // see `DagsListCountsProvider` for why these cannot be threaded through the renderers.
  const pluginActions = usePluginActions("dag");

  const columns = createColumns(translate, {
    multiTeam: multiTeamEnabled,
    showRecentTasks: recentTasks.show,
  });

  const { allRowsSelected, clearSelections, deselectKeys, handleRowSelect, handleSelectAll, selectedRows } =
    useRowSelection({
      data: data?.dags,
      getKey: getRowKey,
    });
  const selectedDags = (data?.dags ?? []).filter((dag) => selectedRows.has(getRowKey(dag)));

  const handleSortChange = ({ value }: SelectValueChangeDetails<Array<string>>) => {
    setTableURLState({
      pagination,
      sorting: value.map((val) => ({
        desc: val.startsWith("-"),
        id: val.replace("-", ""),
      })),
    });
  };

  const handleDisplayToggleChange = (nextDisplay: "card" | "table") => {
    setDisplay(nextDisplay);
    if (nextDisplay !== "table") {
      // The card view has no selection affordance, so drop any stale selection made in table view.
      clearSelections();
    }
  };

  const totalEntries = data?.total_entries ?? 0;

  return (
    <DagsLayout>
      <Flex align="flex-start" gap={4} pb={8}>
        {/* Only show the folder sidebar when there is something to navigate; deployments with all
            Dags at the bundle root would otherwise get an empty panel. */}
        {showFolderTree ? (
          <Box
            bg="bg.muted"
            borderRadius="md"
            flexShrink={0}
            overflowY="auto"
            p={3}
            position="sticky"
            top={0}
            width="280px"
          >
            <DagFolderTree
              bundles={bundleNames}
              folders={scopedFolders}
              groupByBundle={selectedBundle === undefined && bundleNames.length > 1}
              isLoading={foldersLoading}
              onSelectBundle={handleBundleChange}
              onSelectFolder={handleFolderChange}
              selectedBundle={selectedBundle}
              selectedFolder={selectedFolder}
            />
          </Box>
        ) : undefined}
        <Box flex={1} minWidth={0}>
          <PluginActionsProvider value={pluginActions}>
            <DagsListCountsProvider recentTasks={recentTasks} runStateCounts={runStateCounts}>
              <SelectionProvider
                allRowsSelected={allRowsSelected}
                onRowSelect={handleRowSelect}
                onSelectAll={handleSelectAll}
                selectedRows={selectedRows}
              >
                <DataTable
                  cardDef={CARD_DEF}
                  columns={columns}
                  data={data?.dags ?? []}
                  displayMode={display}
                  enableMultiSort
                  errorMessage={<ErrorAlert error={error} />}
                  filterActions={
                    <VStack alignItems="flex-start" gap={2} w="100%">
                      <SearchBar
                        advancedSearch={advancedSearch}
                        defaultValue={dagDisplayNamePattern}
                        onChange={handleSearchChange}
                        placeholder={translate("dags:search.dags")}
                      />
                      <HStack alignItems="flex-start" gap={1} w="100%">
                        {hasFolderTree ? (
                          <Tooltip
                            content={translate(showFolders ? "dags:folders.hide" : "dags:folders.show")}
                            openDelay={200}
                            portalled
                          >
                            <IconButton
                              aria-label={translate(showFolders ? "dags:folders.hide" : "dags:folders.show")}
                              aria-pressed={showFolders}
                              onClick={() => setShowFolders(!showFolders)}
                              {...(showFolders
                                ? OPEN_FOLDER_TOGGLE_PROPS
                                : { borderRadius: "full", variant: "outline" })}
                            >
                              {showFolders ? <LuFolderOutput /> : <LuFolderInput />}
                            </IconButton>
                          </Tooltip>
                        ) : undefined}
                        <DagsFilters />
                      </HStack>
                    </VStack>
                  }
                  headingExtra={<DagImportErrors bundleName={selectedBundle} iconOnly />}
                  initialState={tableURLState}
                  isLoading={isLoading}
                  modelName="common:dag"
                  onDisplayToggleChange={handleDisplayToggleChange}
                  onStateChange={setTableURLState}
                  prefixSearch={dagDisplayNamePattern !== "" && !advancedSearch.enabled}
                  presentationActions={
                    display === "card" ? (
                      <SortSelect handleSortChange={handleSortChange} orderBy={orderBy[0]} />
                    ) : undefined
                  }
                  showDisplayToggle
                  skeletonCount={display === "card" ? 5 : undefined}
                  total={totalEntries}
                />
                <BulkActionBar
                  clearSelections={clearSelections}
                  deselectKeys={deselectKeys}
                  open={display === "table" && selectedRows.size > 0}
                  selectedCount={selectedRows.size}
                  selectedDags={selectedDags}
                />
              </SelectionProvider>
            </DagsListCountsProvider>
          </PluginActionsProvider>
        </Box>
      </Flex>
    </DagsLayout>
  );
};
