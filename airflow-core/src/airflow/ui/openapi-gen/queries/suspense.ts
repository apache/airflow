// generated with @7nohe/openapi-react-query-codegen@3.2.1 

import { useSuspenseQuery, type UseSuspenseQueryOptions } from "@tanstack/react-query";
import { AxiosError } from "axios";
import { dagStats, getAsset, getAssetAlias, getAssetAliases, getAssetEvents, getAssetPartitions, getAssetQueuedEvents, getAssetStateStore, getAssets, getAssetsUi, getAuthMenus, getBackfill, getBackfillProgress, getCalendar, getCalendarDeadlines, getCallbackLogs, getCliLoginMetadata, getConfig, getConfigValue, getConfigs, getConnection, getConnectionTest, getConnections, getCurrentUserInfo, getDag, getDagAssetQueuedEvent, getDagAssetQueuedEvents, getDagBundle, getDagBundleCount, getDagBundleFiles, getDagBundles, getDagDeadlineAlerts, getDagDetails, getDagFolders, getDagRun, getDagRunStateCountsUi, getDagRunStats, getDagRuns, getDagSource, getDagStats, getDagStructure, getDagTags, getDagTimetableTypesUi, getDagVersion, getDagVersionDiff, getDagVersions, getDags, getDagsUi, getDeadlines, getDependencies, getDurableExecution, getEventLog, getEventLogs, getExecution, getExternalLogUrl, getExtraLinks, getGanttData, getGridRuns, getGridTiSummariesStream, getHealth, getHitlDetail, getHitlDetailTryDetail, getHitlDetails, getImportError, getImportErrors, getJobs, getLatestRunInfo, getLog, getLoopHistory, getLoopSummary, getMappedTaskInstance, getMappedTaskInstanceTries, getMappedTaskInstanceTryDetails, getMappedTaskInstances, getPartitionedDagRuns, getPendingPartitionedDagRun, getPlugins, getPool, getPools, getProvider, getProviders, getRecentTaskInstanceStateCountsUi, getTask, getTaskInstance, getTaskInstanceDependencies, getTaskInstanceDependenciesByMapIndex, getTaskInstanceTries, getTaskInstanceTryDetails, getTaskInstances, getTaskStateStore, getTasks, getTrigger, getTriggerLogs, getTriggers, getUpstreamAssetEvents, getVariable, getVariables, getVersion, getXcomEntries, getXcomEntry, historicalMetrics, hookMetaData, importErrors, listAssetStateStore, listBackfillDagRuns, listBackfills, listDagWarnings, listTaskStateStore, listTeams, login, logout, nextRunAssets, structureData, waitDagRunUntilFinished, type Options } from "../requests/sdk.gen";
import type { DagStatsData, GetAssetAliasData, GetAssetAliasError, GetAssetAliasesData, GetAssetAliasesError, GetAssetData, GetAssetError, GetAssetEventsData, GetAssetEventsError, GetAssetPartitionsData, GetAssetPartitionsError, GetAssetQueuedEventsData, GetAssetQueuedEventsError, GetAssetStateStoreData, GetAssetStateStoreError, GetAssetsData, GetAssetsError, GetAssetsUiData, GetAssetsUiError, GetAuthMenusData, GetBackfillData, GetBackfillError, GetBackfillProgressData, GetBackfillProgressError, GetCalendarData, GetCalendarDeadlinesData, GetCalendarDeadlinesError, GetCalendarError, GetCallbackLogsData, GetCallbackLogsError, GetCliLoginMetadataData, GetConfigData, GetConfigError, GetConfigValueData, GetConfigValueError, GetConfigsData, GetConfigsError, GetConnectionData, GetConnectionError, GetConnectionTestData, GetConnectionTestError, GetConnectionsData, GetConnectionsError, GetCurrentUserInfoData, GetDagAssetQueuedEventData, GetDagAssetQueuedEventError, GetDagAssetQueuedEventsData, GetDagAssetQueuedEventsError, GetDagBundleCountData, GetDagBundleData, GetDagBundleError, GetDagBundleFilesData, GetDagBundleFilesError, GetDagBundlesData, GetDagBundlesError, GetDagData, GetDagDeadlineAlertsData, GetDagDeadlineAlertsError, GetDagDetailsData, GetDagDetailsError, GetDagError, GetDagFoldersData, GetDagRunData, GetDagRunError, GetDagRunStateCountsUiData, GetDagRunStateCountsUiError, GetDagRunStatsData, GetDagRunStatsError, GetDagRunsData, GetDagRunsError, GetDagSourceData, GetDagSourceError, GetDagStatsData, GetDagStatsError, GetDagStructureData, GetDagStructureError, GetDagTagsData, GetDagTagsError, GetDagTimetableTypesUiData, GetDagTimetableTypesUiError, GetDagVersionData, GetDagVersionDiffData, GetDagVersionDiffError, GetDagVersionError, GetDagVersionsData, GetDagVersionsError, GetDagsData, GetDagsError, GetDagsUiData, GetDagsUiError, GetDeadlinesData, GetDeadlinesError, GetDependenciesData, GetDependenciesError, GetDurableExecutionData, GetDurableExecutionError, GetEventLogData, GetEventLogError, GetEventLogsData, GetEventLogsError, GetExecutionData, GetExecutionError, GetExternalLogUrlData, GetExternalLogUrlError, GetExtraLinksData, GetExtraLinksError, GetGanttDataData, GetGanttDataError, GetGridRunsData, GetGridRunsError, GetGridTiSummariesStreamData, GetGridTiSummariesStreamError, GetHealthData, GetHitlDetailData, GetHitlDetailError, GetHitlDetailTryDetailData, GetHitlDetailTryDetailError, GetHitlDetailsData, GetHitlDetailsError, GetImportErrorData, GetImportErrorError, GetImportErrorsData, GetImportErrorsError, GetJobsData, GetJobsError, GetLatestRunInfoData, GetLatestRunInfoError, GetLogData, GetLogError, GetLoopHistoryData, GetLoopHistoryError, GetLoopSummaryData, GetLoopSummaryError, GetMappedTaskInstanceData, GetMappedTaskInstanceError, GetMappedTaskInstanceTriesData, GetMappedTaskInstanceTriesError, GetMappedTaskInstanceTryDetailsData, GetMappedTaskInstanceTryDetailsError, GetMappedTaskInstancesData, GetMappedTaskInstancesError, GetPartitionedDagRunsData, GetPartitionedDagRunsError, GetPendingPartitionedDagRunData, GetPendingPartitionedDagRunError, GetPluginsData, GetPluginsError, GetPoolData, GetPoolError, GetPoolsData, GetPoolsError, GetProviderData, GetProviderError, GetProvidersData, GetProvidersError, GetRecentTaskInstanceStateCountsUiData, GetRecentTaskInstanceStateCountsUiError, GetTaskData, GetTaskError, GetTaskInstanceData, GetTaskInstanceDependenciesByMapIndexData, GetTaskInstanceDependenciesByMapIndexError, GetTaskInstanceDependenciesData, GetTaskInstanceDependenciesError, GetTaskInstanceError, GetTaskInstanceTriesData, GetTaskInstanceTriesError, GetTaskInstanceTryDetailsData, GetTaskInstanceTryDetailsError, GetTaskInstancesData, GetTaskInstancesError, GetTaskStateStoreData, GetTaskStateStoreError, GetTasksData, GetTasksError, GetTriggerData, GetTriggerError, GetTriggerLogsData, GetTriggerLogsError, GetTriggersData, GetTriggersError, GetUpstreamAssetEventsData, GetUpstreamAssetEventsError, GetVariableData, GetVariableError, GetVariablesData, GetVariablesError, GetVersionData, GetXcomEntriesData, GetXcomEntriesError, GetXcomEntryData, GetXcomEntryError, HistoricalMetricsData, HistoricalMetricsError, HookMetaDataData, ImportErrorsData, ImportErrorsError, ListAssetStateStoreData, ListAssetStateStoreError, ListBackfillDagRunsData, ListBackfillDagRunsError, ListBackfillsData, ListBackfillsError, ListDagWarningsData, ListDagWarningsError, ListTaskStateStoreData, ListTaskStateStoreError, ListTeamsData, ListTeamsError, LoginData, LoginError, LogoutData, NextRunAssetsData, NextRunAssetsError, StructureDataData, StructureDataError, WaitDagRunUntilFinishedData, WaitDagRunUntilFinishedError } from "../requests/types.gen";
import * as Common from "./common";

/**
 * Get Assets
 *
 * Get assets.
 */
export const useGetAssetsSuspense = <TData = NonNullable<Common.GetAssetsDefaultResponse>, TError = AxiosError<GetAssetsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset Aliases
 *
 * Get asset aliases.
 */
export const useGetAssetAliasesSuspense = <TData = NonNullable<Common.GetAssetAliasesDefaultResponse>, TError = AxiosError<GetAssetAliasesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetAliasesData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetAliasesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetAliases({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset Alias
 *
 * Get an asset alias.
 */
export const useGetAssetAliasSuspense = <TData = NonNullable<Common.GetAssetAliasDefaultResponse>, TError = AxiosError<GetAssetAliasError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetAliasData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetAliasKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetAlias({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset Events
 *
 * Get asset events.
 */
export const useGetAssetEventsSuspense = <TData = NonNullable<Common.GetAssetEventsDefaultResponse>, TError = AxiosError<GetAssetEventsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetEventsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset Queued Events
 *
 * Get queued asset events for an asset.
 */
export const useGetAssetQueuedEventsSuspense = <TData = NonNullable<Common.GetAssetQueuedEventsDefaultResponse>, TError = AxiosError<GetAssetQueuedEventsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetQueuedEventsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetQueuedEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset
 *
 * Get an asset.
 */
export const useGetAssetSuspense = <TData = NonNullable<Common.GetAssetDefaultResponse>, TError = AxiosError<GetAssetError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAsset({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Asset Queued Events
 *
 * Get queued asset events for a Dag.
 */
export const useGetDagAssetQueuedEventsSuspense = <TData = NonNullable<Common.GetDagAssetQueuedEventsDefaultResponse>, TError = AxiosError<GetDagAssetQueuedEventsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagAssetQueuedEventsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagAssetQueuedEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Asset Queued Event
 *
 * Get a queued asset event for a Dag.
 */
export const useGetDagAssetQueuedEventSuspense = <TData = NonNullable<Common.GetDagAssetQueuedEventDefaultResponse>, TError = AxiosError<GetDagAssetQueuedEventError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagAssetQueuedEventData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagAssetQueuedEventKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagAssetQueuedEvent({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Backfills
 *
 * List backfills.
 *
 * Leave out `dag_id` to list backfills across all Dags the user can read.
 */
export const useListBackfillsSuspense = <TData = NonNullable<Common.ListBackfillsDefaultResponse>, TError = AxiosError<ListBackfillsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListBackfillsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListBackfillsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listBackfills({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Backfill
 */
export const useGetBackfillSuspense = <TData = NonNullable<Common.GetBackfillDefaultResponse>, TError = AxiosError<GetBackfillError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetBackfillData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetBackfillKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getBackfill({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Backfill Dag Runs
 *
 * List Dag runs associated with a backfill, including skipped slots.
 */
export const useListBackfillDagRunsSuspense = <TData = NonNullable<Common.ListBackfillDagRunsDefaultResponse>, TError = AxiosError<ListBackfillDagRunsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListBackfillDagRunsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListBackfillDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listBackfillDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Connection
 *
 * Get a connection entry.
 */
export const useGetConnectionSuspense = <TData = NonNullable<Common.GetConnectionDefaultResponse>, TError = AxiosError<GetConnectionError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConnectionData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConnectionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnection({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Connection Test
 *
 * Poll for the status of an enqueued connection test by its token (passed as a header).
 */
export const useGetConnectionTestSuspense = <TData = NonNullable<Common.GetConnectionTestDefaultResponse>, TError = AxiosError<GetConnectionTestError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConnectionTestData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConnectionTestKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnectionTest({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Connections
 *
 * Get all connection entries.
 */
export const useGetConnectionsSuspense = <TData = NonNullable<Common.GetConnectionsDefaultResponse>, TError = AxiosError<GetConnectionsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConnectionsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConnectionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConnections({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Run
 */
export const useGetDagRunSuspense = <TData = NonNullable<Common.GetDagRunDefaultResponse>, TError = AxiosError<GetDagRunError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagRunData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagRunKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Runs
 *
 * Get all Dag Runs.
 *
 * This endpoint allows specifying `~` as the dag_id to retrieve Dag Runs for all Dags.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many runs match).
 * ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null``
 * on the first page.
 */
export const useGetDagRunsSuspense = <TData = NonNullable<Common.GetDagRunsDefaultResponse>, TError = AxiosError<GetDagRunsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagRunsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Upstream Asset Events
 *
 * If dag run is asset-triggered, return the asset events that triggered it.
 */
export const useGetUpstreamAssetEventsSuspense = <TData = NonNullable<Common.GetUpstreamAssetEventsDefaultResponse>, TError = AxiosError<GetUpstreamAssetEventsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetUpstreamAssetEventsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetUpstreamAssetEventsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getUpstreamAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Experimental: Wait for a dag run to complete, and return task results if requested.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.
 */
export const useWaitDagRunUntilFinishedSuspense = <TData = NonNullable<Common.WaitDagRunUntilFinishedDefaultResponse>, TError = AxiosError<WaitDagRunUntilFinishedError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<WaitDagRunUntilFinishedData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseWaitDagRunUntilFinishedKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => waitDagRunUntilFinished({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Source
 *
 * Get source code using file token.
 */
export const useGetDagSourceSuspense = <TData = NonNullable<Common.GetDagSourceDefaultResponse>, TError = AxiosError<GetDagSourceError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagSourceData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagSourceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagSource({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Bundles
 *
 * List the Dag bundles Airflow knows about.
 *
 * Reports the version of each bundle Airflow currently holds and when a Dag processor last
 * refreshed it, so whoever deployed the code can tell whether it has been picked up yet.
 *
 * Needs ``AccessView.DAG_BUNDLES``. In a multi-team deployment it is checked against each
 * bundle's team, and bundles of a team the caller cannot see are left out.
 */
export const useGetDagBundlesSuspense = <TData = NonNullable<Common.GetDagBundlesDefaultResponse>, TError = AxiosError<GetDagBundlesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagBundlesData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagBundlesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Bundle
 *
 * Get a Dag bundle.
 */
export const useGetDagBundleSuspense = <TData = NonNullable<Common.GetDagBundleDefaultResponse>, TError = AxiosError<GetDagBundleError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagBundleData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagBundleKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundle({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Bundle Files
 *
 * List the files in a Dag bundle, ordered by path.
 *
 * Every file the bundle holds is listed, with counts covering the whole file: the bundle is
 * authorized as a unit, so its contents are not narrowed to the Dags the caller may read. What a
 * file's Dags contain, and the text of its import error, stay behind their own permissions.
 *
 * ``can_read_import_error`` is per caller, unlike the counts: it says whether ``GET /importErrors``
 * would return the file's error to them.
 *
 * ``dag_count`` counts live Dags only. Dag rows are never deleted: a file that fails to import
 * has every Dag in it marked stale, and so does a file dropped from the bundle. A file therefore
 * stays listed on the strength of a live Dag *or* an import error, so a file that has just broken
 * does not vanish from the page someone opened to find out why, while a file deleted long ago
 * drops out instead of lingering forever.
 *
 * Parse times come from the Dags in the file rather than the file itself, which is the only
 * record Airflow keeps: a file whose every Dag was removed keeps no parse time of its own.
 */
export const useGetDagBundleFilesSuspense = <TData = NonNullable<Common.GetDagBundleFilesDefaultResponse>, TError = AxiosError<GetDagBundleFilesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagBundleFilesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagBundleFilesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundleFiles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Stats
 *
 * Get Dag statistics.
 */
export const useGetDagStatsSuspense = <TData = NonNullable<Common.GetDagStatsDefaultResponse>, TError = AxiosError<GetDagStatsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagStatsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Config
 */
export const useGetConfigSuspense = <TData = NonNullable<Common.GetConfigDefaultResponse>, TError = AxiosError<GetConfigError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConfigData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConfigKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfig({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Config Value
 */
export const useGetConfigValueSuspense = <TData = NonNullable<Common.GetConfigValueDefaultResponse>, TError = AxiosError<GetConfigValueError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConfigValueData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConfigValueKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfigValue({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Dag Warnings
 *
 * Get a list of Dag warnings.
 *
 * Some warnings are computed for a whole Dag file rather than for a single Dag.
 * Their message is replaced with a placeholder when the file also defines Dags the user cannot read.
 */
export const useListDagWarningsSuspense = <TData = NonNullable<Common.ListDagWarningsDefaultResponse>, TError = AxiosError<ListDagWarningsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListDagWarningsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListDagWarningsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listDagWarnings({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dags
 *
 * Get all Dags.
 */
export const useGetDagsSuspense = <TData = NonNullable<Common.GetDagsDefaultResponse>, TError = AxiosError<GetDagsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag
 *
 * Get basic information about a Dag.
 */
export const useGetDagSuspense = <TData = NonNullable<Common.GetDagDefaultResponse>, TError = AxiosError<GetDagError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDag({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Details
 *
 * Get details of Dag.
 */
export const useGetDagDetailsSuspense = <TData = NonNullable<Common.GetDagDetailsDefaultResponse>, TError = AxiosError<GetDagDetailsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagDetailsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Event Log
 */
export const useGetEventLogSuspense = <TData = NonNullable<Common.GetEventLogDefaultResponse>, TError = AxiosError<GetEventLogError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetEventLogData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetEventLogKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getEventLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Event Logs
 *
 * Get all Event Logs.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many events match).
 * ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null`` on
 * the first page.
 */
export const useGetEventLogsSuspense = <TData = NonNullable<Common.GetEventLogsDefaultResponse>, TError = AxiosError<GetEventLogsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetEventLogsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetEventLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getEventLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Extra Links
 *
 * Get extra links for task instance.
 */
export const useGetExtraLinksSuspense = <TData = NonNullable<Common.GetExtraLinksDefaultResponse>, TError = AxiosError<GetExtraLinksError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetExtraLinksData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetExtraLinksKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExtraLinks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Import Error
 *
 * Get an import error.
 */
export const useGetImportErrorSuspense = <TData = NonNullable<Common.GetImportErrorDefaultResponse>, TError = AxiosError<GetImportErrorError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetImportErrorData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetImportErrorKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getImportError({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Import Errors
 *
 * Get all import errors.
 */
export const useGetImportErrorsSuspense = <TData = NonNullable<Common.GetImportErrorsDefaultResponse>, TError = AxiosError<GetImportErrorsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetImportErrorsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetImportErrorsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getImportErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Jobs
 *
 * Get all jobs.
 */
export const useGetJobsSuspense = <TData = NonNullable<Common.GetJobsDefaultResponse>, TError = AxiosError<GetJobsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetJobsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetJobsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getJobs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Plugins
 */
export const useGetPluginsSuspense = <TData = NonNullable<Common.GetPluginsDefaultResponse>, TError = AxiosError<GetPluginsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetPluginsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetPluginsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPlugins({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Import Errors
 */
export const useImportErrorsSuspense = <TData = NonNullable<Common.ImportErrorsDefaultResponse>, TError = AxiosError<ImportErrorsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ImportErrorsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseImportErrorsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => importErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Pool
 *
 * Get a pool.
 */
export const useGetPoolSuspense = <TData = NonNullable<Common.GetPoolDefaultResponse>, TError = AxiosError<GetPoolError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetPoolData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetPoolKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPool({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Pools
 *
 * Get all pools entries.
 */
export const useGetPoolsSuspense = <TData = NonNullable<Common.GetPoolsDefaultResponse>, TError = AxiosError<GetPoolsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetPoolsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetPoolsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPools({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Providers
 *
 * Get providers.
 */
export const useGetProvidersSuspense = <TData = NonNullable<Common.GetProvidersDefaultResponse>, TError = AxiosError<GetProvidersError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetProvidersData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetProvidersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getProviders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Provider
 *
 * Get detailed information about an installed provider.
 */
export const useGetProviderSuspense = <TData = NonNullable<Common.GetProviderDefaultResponse>, TError = AxiosError<GetProviderError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetProviderData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetProviderKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getProvider({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Asset State Store
 *
 * List all state store entries for an asset.
 */
export const useListAssetStateStoreSuspense = <TData = NonNullable<Common.ListAssetStateStoreDefaultResponse>, TError = AxiosError<ListAssetStateStoreError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListAssetStateStoreData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListAssetStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset State Store
 *
 * Get a single asset state store entry.
 */
export const useGetAssetStateStoreSuspense = <TData = NonNullable<Common.GetAssetStateStoreDefaultResponse>, TError = AxiosError<GetAssetStateStoreError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetStateStoreData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Task State Store
 *
 * List all task state store entries for a task instance.
 */
export const useListTaskStateStoreSuspense = <TData = NonNullable<Common.ListTaskStateStoreDefaultResponse>, TError = AxiosError<ListTaskStateStoreError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListTaskStateStoreData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListTaskStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task State Store
 *
 * Get a single task state store entry.
 */
export const useGetTaskStateStoreSuspense = <TData = NonNullable<Common.GetTaskStateStoreDefaultResponse>, TError = AxiosError<GetTaskStateStoreError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskStateStoreData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskStateStoreKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Xcom Entry
 *
 * Get an XCom entry.
 */
export const useGetXcomEntrySuspense = <TData = NonNullable<Common.GetXcomEntryDefaultResponse>, TError = AxiosError<GetXcomEntryError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetXcomEntryData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetXcomEntryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getXcomEntry({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Xcom Entries
 *
 * Get all XCom entries.
 *
 * This endpoint allows specifying `~` as the dag_id, dag_run_id, task_id to retrieve XCom entries for all Dags.
 */
export const useGetXcomEntriesSuspense = <TData = NonNullable<Common.GetXcomEntriesDefaultResponse>, TError = AxiosError<GetXcomEntriesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetXcomEntriesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetXcomEntriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getXcomEntries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instance
 *
 * Get task instance.
 */
export const useGetTaskInstanceSuspense = <TData = NonNullable<Common.GetTaskInstanceDefaultResponse>, TError = AxiosError<GetTaskInstanceError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstanceData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstanceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Mapped Task Instances
 *
 * Get list of mapped task instances.
 */
export const useGetMappedTaskInstancesSuspense = <TData = NonNullable<Common.GetMappedTaskInstancesDefaultResponse>, TError = AxiosError<GetMappedTaskInstancesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetMappedTaskInstancesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetMappedTaskInstancesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const useGetTaskInstanceDependenciesByMapIndexSuspense = <TData = NonNullable<Common.GetTaskInstanceDependenciesByMapIndexDefaultResponse>, TError = AxiosError<GetTaskInstanceDependenciesByMapIndexError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstanceDependenciesByMapIndexData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstanceDependenciesByMapIndexKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceDependenciesByMapIndex({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const useGetTaskInstanceDependenciesSuspense = <TData = NonNullable<Common.GetTaskInstanceDependenciesDefaultResponse>, TError = AxiosError<GetTaskInstanceDependenciesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstanceDependenciesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstanceDependenciesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instance Tries
 *
 * Get list of task instances history.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const useGetTaskInstanceTriesSuspense = <TData = NonNullable<Common.GetTaskInstanceTriesDefaultResponse>, TError = AxiosError<GetTaskInstanceTriesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstanceTriesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstanceTriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Mapped Task Instance Tries
 *
 * Get list of task instances history for a mapped task instance.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const useGetMappedTaskInstanceTriesSuspense = <TData = NonNullable<Common.GetMappedTaskInstanceTriesDefaultResponse>, TError = AxiosError<GetMappedTaskInstanceTriesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetMappedTaskInstanceTriesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetMappedTaskInstanceTriesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Mapped Task Instance
 *
 * Get task instance.
 */
export const useGetMappedTaskInstanceSuspense = <TData = NonNullable<Common.GetMappedTaskInstanceDefaultResponse>, TError = AxiosError<GetMappedTaskInstanceError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetMappedTaskInstanceData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetMappedTaskInstanceKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instances
 *
 * Get list of task instances.
 *
 * This endpoint allows specifying `~` as the dag_id, dag_run_id
 * to retrieve task instances for all Dags and Dag runs.
 *
 * Supports two pagination modes:
 *
 * **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.
 *
 * **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
 * When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
 * `total_entries_limit` (a value equal to that limit means at least that many task instances
 * match). ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is
 * ``null`` on the first page.
 */
export const useGetTaskInstancesSuspense = <TData = NonNullable<Common.GetTaskInstancesDefaultResponse>, TError = AxiosError<GetTaskInstancesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstancesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstancesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task Instance Try Details
 *
 * Get task instance details by try number.
 */
export const useGetTaskInstanceTryDetailsSuspense = <TData = NonNullable<Common.GetTaskInstanceTryDetailsDefaultResponse>, TError = AxiosError<GetTaskInstanceTryDetailsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskInstanceTryDetailsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskInstanceTryDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Mapped Task Instance Try Details
 */
export const useGetMappedTaskInstanceTryDetailsSuspense = <TData = NonNullable<Common.GetMappedTaskInstanceTryDetailsDefaultResponse>, TError = AxiosError<GetMappedTaskInstanceTryDetailsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetMappedTaskInstanceTryDetailsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetMappedTaskInstanceTryDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getMappedTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Tasks
 *
 * Get tasks for Dag.
 */
export const useGetTasksSuspense = <TData = NonNullable<Common.GetTasksDefaultResponse>, TError = AxiosError<GetTasksError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTasksData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTasksKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTasks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Task
 *
 * Get simplified representation of a task.
 *
 * Pass ``version_number`` (e.g. a task instance's ``dag_version.version_number``) to get the task
 * as defined in that Dag version. Without it the latest version is used. Returns 404 if that
 * version of the Dag does not exist.
 */
export const useGetTaskSuspense = <TData = NonNullable<Common.GetTaskDefaultResponse>, TError = AxiosError<GetTaskError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTaskData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTaskKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTask({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Triggers
 *
 * Get the triggers the caller can see, of every kind, and how each is doing.
 *
 * A trigger is visible to whoever can see what it is used by: the task instance or Dag run of its Dag, or
 * an asset one of its watchers watches.
 */
export const useGetTriggersSuspense = <TData = NonNullable<Common.GetTriggersDefaultResponse>, TError = AxiosError<GetTriggersError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTriggersData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTriggersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTriggers({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Trigger
 *
 * Get a trigger, who it runs for, and how it is doing.
 */
export const useGetTriggerSuspense = <TData = NonNullable<Common.GetTriggerDefaultResponse>, TError = AxiosError<GetTriggerError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTriggerData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTriggerKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTrigger({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Trigger Logs
 *
 * Get the most recent lines a trigger logged, whatever its kind.
 *
 * For a deferred task's trigger, the trigger part of that task try's log; for a callback's trigger, the
 * callback's log; for an asset watcher, its own log files. Lines come from the triggerer running it now,
 * from remote logging, and from the API server's own log folder, merged in time order. The trigger must be
 * visible to the caller, as in GET /triggers/{trigger_id}, and the logs of the task, callback or Dag that uses
 * it readable.
 *
 * A response has a continuation token while the trigger's triggerer is live. Passed back, it gets only the
 * lines logged since. A deferred task's or callback's token reads them from the triggerer that handed it out
 * alone. An asset watcher's also reads on while its triggerer is late and after it moves to another
 * triggerer: the rest of its lines on the one it left, then those on the one it is on now. An answer with no
 * token means the lines can't be read that way any more, as when a deferred task's or callback's trigger
 * moved to another triggerer: ask again without one. ``has_more``, or the ``Airflow-Has-More`` header of an
 * NDJSON answer, says the read stopped at the most one request reads: ask again with the token at once for
 * the rest.
 *
 * An API server reads a few trigger logs at once; past that it answers 429 at once: ask again shortly, with the
 * same token.
 */
export const useGetTriggerLogsSuspense = <TData = NonNullable<Common.GetTriggerLogsDefaultResponse>, TError = AxiosError<GetTriggerLogsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetTriggerLogsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetTriggerLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getTriggerLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Variable
 *
 * Get a variable entry.
 */
export const useGetVariableSuspense = <TData = NonNullable<Common.GetVariableDefaultResponse>, TError = AxiosError<GetVariableError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetVariableData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetVariableKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVariable({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Variables
 *
 * Get all Variables entries.
 */
export const useGetVariablesSuspense = <TData = NonNullable<Common.GetVariablesDefaultResponse>, TError = AxiosError<GetVariablesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetVariablesData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetVariablesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVariables({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Log
 *
 * Get logs for a specific task instance.
 */
export const useGetLogSuspense = <TData = NonNullable<Common.GetLogDefaultResponse>, TError = AxiosError<GetLogError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetLogData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetLogKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get External Log Url
 *
 * Get external log URL for a specific task instance.
 */
export const useGetExternalLogUrlSuspense = <TData = NonNullable<Common.GetExternalLogUrlDefaultResponse>, TError = AxiosError<GetExternalLogUrlError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetExternalLogUrlData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetExternalLogUrlKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExternalLogUrl({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Tags
 *
 * Get all Dag tags.
 */
export const useGetDagTagsSuspense = <TData = NonNullable<Common.GetDagTagsDefaultResponse>, TError = AxiosError<GetDagTagsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagTagsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagTagsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagTags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Experimental: Compare what two stored versions of a Dag currently hold.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.
 *
 * Reports observed state — what the two stored versions currently hold — not why a version was created. Version access returns the changed structure with identifying path components masked; the raw values behind those changes, and the paths that name them, are disclosed only to a caller who may also read the Dag's code.
 */
export const useGetDagVersionDiffSuspense = <TData = NonNullable<Common.GetDagVersionDiffDefaultResponse>, TError = AxiosError<GetDagVersionDiffError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagVersionDiffData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagVersionDiffKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersionDiff({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Version
 *
 * Get one Dag Version.
 */
export const useGetDagVersionSuspense = <TData = NonNullable<Common.GetDagVersionDefaultResponse>, TError = AxiosError<GetDagVersionError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagVersionData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagVersionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Versions
 *
 * Get all Dag Versions.
 *
 * This endpoint allows specifying `~` as the dag_id to retrieve Dag Versions for all Dags.
 */
export const useGetDagVersionsSuspense = <TData = NonNullable<Common.GetDagVersionsDefaultResponse>, TError = AxiosError<GetDagVersionsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagVersionsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagVersionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagVersions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Hitl Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const useGetHitlDetailSuspense = <TData = NonNullable<Common.GetHitlDetailDefaultResponse>, TError = AxiosError<GetHitlDetailError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetHitlDetailData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetHitlDetailKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Hitl Detail Try Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const useGetHitlDetailTryDetailSuspense = <TData = NonNullable<Common.GetHitlDetailTryDetailDefaultResponse>, TError = AxiosError<GetHitlDetailTryDetailError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetHitlDetailTryDetailData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetHitlDetailTryDetailKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetailTryDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Hitl Details
 *
 * Get Human-in-the-loop details.
 */
export const useGetHitlDetailsSuspense = <TData = NonNullable<Common.GetHitlDetailsDefaultResponse>, TError = AxiosError<GetHitlDetailsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetHitlDetailsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetHitlDetailsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHitlDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Health
 */
export const useGetHealthSuspense = <TData = NonNullable<Common.GetHealthDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetHealthData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetHealthKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getHealth({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Version
 *
 * Get version information.
 */
export const useGetVersionSuspense = <TData = NonNullable<Common.GetVersionDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetVersionData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetVersionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Login
 *
 * Redirect to the login URL depending on the AuthManager configured.
 */
export const useLoginSuspense = <TData = NonNullable<Common.LoginDefaultResponse>, TError = AxiosError<LoginError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<LoginData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseLoginKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => login({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Cli Login Metadata
 *
 * Return the login methods the AuthManager configured offers to command-line clients.
 */
export const useGetCliLoginMetadataSuspense = <TData = NonNullable<Common.GetCliLoginMetadataDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetCliLoginMetadataData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetCliLoginMetadataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCliLoginMetadata({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Logout
 *
 * Logout the user.
 */
export const useLogoutSuspense = <TData = NonNullable<Common.LogoutDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<LogoutData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseLogoutKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => logout({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Auth Menus
 */
export const useGetAuthMenusSuspense = <TData = NonNullable<Common.GetAuthMenusDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAuthMenusData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAuthMenusKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAuthMenus({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Current User Info
 *
 * Convienently get the current authenticated user information.
 */
export const useGetCurrentUserInfoSuspense = <TData = NonNullable<Common.GetCurrentUserInfoDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetCurrentUserInfoData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetCurrentUserInfoKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCurrentUserInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Assets
 *
 * Get assets. Like the public endpoint, but also supports sorting by group and last asset event timestamp.
 */
export const useGetAssetsUiSuspense = <TData = NonNullable<Common.GetAssetsUiDefaultResponse>, TError = AxiosError<GetAssetsUiError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetsUiData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Next Run Assets
 */
export const useNextRunAssetsSuspense = <TData = NonNullable<Common.NextRunAssetsDefaultResponse>, TError = AxiosError<NextRunAssetsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<NextRunAssetsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseNextRunAssetsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => nextRunAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Asset Partitions
 *
 * Return the partition keys of an asset with the status of each.
 */
export const useGetAssetPartitionsSuspense = <TData = NonNullable<Common.GetAssetPartitionsDefaultResponse>, TError = AxiosError<GetAssetPartitionsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetAssetPartitionsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetAssetPartitionsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getAssetPartitions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Run Stats
 *
 * Get duration statistics for a DAG based on its historical completed runs.
 */
export const useGetDagRunStatsSuspense = <TData = NonNullable<Common.GetDagRunStatsDefaultResponse>, TError = AxiosError<GetDagRunStatsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagRunStatsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagRunStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRunStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Execution
 *
 * List a Dag run's live task instances with the region structure that locates them.
 *
 * Supplying ``try_number`` selects the tries with that number instead, including archived
 * ones. Use ``region_id``, ``region_index`` and ``try_number`` for exact links.
 */
export const useGetExecutionSuspense = <TData = NonNullable<Common.GetExecutionDefaultResponse>, TError = AxiosError<GetExecutionError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetExecutionData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetExecutionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Partitioned Dag Runs
 *
 * Return PartitionedDagRuns. Filter by dag_id and/or has_created_dag_run_id.
 */
export const useGetPartitionedDagRunsSuspense = <TData = NonNullable<Common.GetPartitionedDagRunsDefaultResponse>, TError = AxiosError<GetPartitionedDagRunsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetPartitionedDagRunsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetPartitionedDagRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPartitionedDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Pending Partitioned Dag Run
 *
 * Return full details for pending PartitionedDagRun.
 */
export const useGetPendingPartitionedDagRunSuspense = <TData = NonNullable<Common.GetPendingPartitionedDagRunDefaultResponse>, TError = AxiosError<GetPendingPartitionedDagRunError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetPendingPartitionedDagRunData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetPendingPartitionedDagRunKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getPendingPartitionedDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Configs
 *
 * Get configs for UI.
 */
export const useGetConfigsSuspense = <TData = NonNullable<Common.GetConfigsDefaultResponse>, TError = AxiosError<GetConfigsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetConfigsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetConfigsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getConfigs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Hook Meta Data
 *
 * Retrieve information about available connection types (hook classes) and their parameters.
 */
export const useHookMetaDataSuspense = <TData = NonNullable<Common.HookMetaDataDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<HookMetaDataData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseHookMetaDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => hookMetaData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Bundle Count
 *
 * Count the Dag bundles holding a Dag or an import error the caller may read.
 *
 * Readable by anyone who can read Dags, unlike ``GET /dagBundles``, so the UI can tell whether a
 * bundle name is worth showing next to an import error. Stale Dags count, and so do import errors
 * in files that never registered a Dag, which ``GET /importErrors`` shows to holders of
 * ``AccessView.IMPORT_ERRORS_ALL``: a bundle whose files all fail to import is where the name
 * matters most.
 */
export const useGetDagBundleCountSuspense = <TData = NonNullable<Common.GetDagBundleCountDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagBundleCountData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagBundleCountKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagBundleCount({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dags
 *
 * Get Dags with recent DagRun.
 */
export const useGetDagsUiSuspense = <TData = NonNullable<Common.GetDagsUiDefaultResponse>, TError = AxiosError<GetDagsUiError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagsUiData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Timetable Types
 *
 * Get timetable types used by readable Dags.
 */
export const useGetDagTimetableTypesUiSuspense = <TData = NonNullable<Common.GetDagTimetableTypesUiDefaultResponse>, TError = AxiosError<GetDagTimetableTypesUiError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagTimetableTypesUiData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagTimetableTypesUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagTimetableTypesUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Folders
 *
 * Get the distinct folders the readable Dags and import errors live in, scoped to their bundle.
 *
 * A folder is the directory part of a Dag's ``relative_fileloc`` (relative to its
 * bundle root). Because ``relative_fileloc`` is relative to each bundle, the same
 * path can exist in several bundles, so every folder is paired with its bundle
 * name to keep them apart. Dags located directly at the bundle root are
 * represented by an empty ``folder`` string so root-only bundles appear
 * alongside multi-folder bundles and bundle roots stay distinguishable. The
 * result powers the folder navigation tree in the UI, which reconstructs the
 * hierarchy by splitting each path on ``/`` and groups it under its bundle
 * when more than one bundle is present.
 *
 * Stale Dags are left out to match the Dag list, which hides them by default: keeping
 * them would surface folders (or whole bundles, once they stop being parsed) that
 * select down to an empty list.
 *
 * Folders of import errors the caller may read through ``GET /importErrors`` are included
 * too, so a folder whose files all fail to parse can still be selected to see its errors.
 */
export const useGetDagFoldersSuspense = <TData = NonNullable<Common.GetDagFoldersDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagFoldersData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagFoldersKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagFolders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Latest Run Info
 *
 * Get latest run.
 */
export const useGetLatestRunInfoSuspense = <TData = NonNullable<Common.GetLatestRunInfoDefaultResponse>, TError = AxiosError<GetLatestRunInfoError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetLatestRunInfoData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetLatestRunInfoKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLatestRunInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Run State Counts
 *
 * Return per-Dag DagRun state counts (zero-filled) for the Dag list page.
 */
export const useGetDagRunStateCountsUiSuspense = <TData = NonNullable<Common.GetDagRunStateCountsUiDefaultResponse>, TError = AxiosError<GetDagRunStateCountsUiError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagRunStateCountsUiData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagRunStateCountsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagRunStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Recent Task Instance State Counts
 *
 * Return recent task-instance state counts for the Dags of the given runs, for the Dag list page.
 *
 * Like the Airflow 2 "Recent Tasks" column, a Dag's counts cover all of its running Dag
 * runs, or its latest run when none is running.
 *
 * The Dag list response already carries the latest run of each Dag, so the caller passes
 * those run ids straight in. Deriving the latest run again here would mean an
 * ``ORDER BY run_after DESC LIMIT 1`` per Dag, which has no supporting index and degrades
 * badly once a Dag has many runs. Runs the caller may not read are dropped.
 */
export const useGetRecentTaskInstanceStateCountsUiSuspense = <TData = NonNullable<Common.GetRecentTaskInstanceStateCountsUiDefaultResponse>, TError = AxiosError<GetRecentTaskInstanceStateCountsUiError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetRecentTaskInstanceStateCountsUiData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetRecentTaskInstanceStateCountsUiKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getRecentTaskInstanceStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dependencies
 *
 * Dependencies graph.
 */
export const useGetDependenciesSuspense = <TData = NonNullable<Common.GetDependenciesDefaultResponse>, TError = AxiosError<GetDependenciesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDependenciesData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDependenciesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Historical Metrics
 *
 * Return cluster activity historical metrics.
 */
export const useHistoricalMetricsSuspense = <TData = NonNullable<Common.HistoricalMetricsDefaultResponse>, TError = AxiosError<HistoricalMetricsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<HistoricalMetricsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseHistoricalMetricsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => historicalMetrics({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Dag Stats
 *
 * Return basic Dag stats with counts of Dags in various states.
 */
export const useDagStatsSuspense = <TData = NonNullable<Common.DagStatsDefaultResponse>, TError = AxiosError<unknown>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<DagStatsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseDagStatsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => dagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Deadlines
 *
 * Get deadlines for a Dag run.
 *
 * This endpoint allows specifying `~` as the dag_id and dag_run_id to retrieve Deadlines for all
 * Dags and Dag runs.
 */
export const useGetDeadlinesSuspense = <TData = NonNullable<Common.GetDeadlinesDefaultResponse>, TError = AxiosError<GetDeadlinesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDeadlinesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDeadlinesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Deadline Alerts
 *
 * Get deadline alerts defined on a Dag, optionally filtered by name pattern.
 */
export const useGetDagDeadlineAlertsSuspense = <TData = NonNullable<Common.GetDagDeadlineAlertsDefaultResponse>, TError = AxiosError<GetDagDeadlineAlertsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagDeadlineAlertsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagDeadlineAlertsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagDeadlineAlerts({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Callback Logs
 *
 * Get the execution logs of a deadline callback.
 */
export const useGetCallbackLogsSuspense = <TData = NonNullable<Common.GetCallbackLogsDefaultResponse>, TError = AxiosError<GetCallbackLogsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetCallbackLogsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetCallbackLogsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCallbackLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Durable Execution
 *
 * Get the durable execution history of a task instance; empty when the task is not durable.
 */
export const useGetDurableExecutionSuspense = <TData = NonNullable<Common.GetDurableExecutionDefaultResponse>, TError = AxiosError<GetDurableExecutionError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDurableExecutionData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDurableExecutionKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDurableExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Structure Data
 *
 * Get Structure Data.
 */
export const useStructureDataSuspense = <TData = NonNullable<Common.StructureDataDefaultResponse>, TError = AxiosError<StructureDataError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<StructureDataData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseStructureDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => structureData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Backfill Progress
 *
 * Return Dag run progress counts for a backfill, excluding skipped slots.
 */
export const useGetBackfillProgressSuspense = <TData = NonNullable<Common.GetBackfillProgressDefaultResponse>, TError = AxiosError<GetBackfillProgressError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetBackfillProgressData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetBackfillProgressKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getBackfillProgress({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Dag Structure
 *
 * Return dag structure for grid view.
 */
export const useGetDagStructureSuspense = <TData = NonNullable<Common.GetDagStructureDefaultResponse>, TError = AxiosError<GetDagStructureError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetDagStructureData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetDagStructureKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getDagStructure({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Grid Runs
 *
 * Get info about a run for the grid.
 */
export const useGetGridRunsSuspense = <TData = NonNullable<Common.GetGridRunsDefaultResponse>, TError = AxiosError<GetGridRunsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetGridRunsData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetGridRunsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGridRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Grid Ti Summaries Stream
 *
 * Stream TI summaries for multiple Dag runs as NDJSON (one JSON line per run).
 *
 * Each line is a serialized ``GridTISummaries`` object emitted as soon as that
 * run's task instances have been processed, so the client can render columns
 * progressively without waiting for all runs to complete.
 *
 * The serialized Dag structure is served from the app-wide ``DBDagBag`` cache
 * (keyed by ``dag_version_id``), which avoids repeated deserialization across
 * runs of the same version *and* across requests.
 */
export const useGetGridTiSummariesStreamSuspense = <TData = NonNullable<Common.GetGridTiSummariesStreamDefaultResponse>, TError = AxiosError<GetGridTiSummariesStreamError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetGridTiSummariesStreamData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetGridTiSummariesStreamKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGridTiSummariesStream({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Loop Summary
 *
 * Summarize one loop invocation from the run's live task instances.
 */
export const useGetLoopSummarySuspense = <TData = NonNullable<Common.GetLoopSummaryDefaultResponse>, TError = AxiosError<GetLoopSummaryError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetLoopSummaryData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetLoopSummaryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLoopSummary({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Loop History
 *
 * Show loop invocations from recent runs, oldest first.
 */
export const useGetLoopHistorySuspense = <TData = NonNullable<Common.GetLoopHistoryDefaultResponse>, TError = AxiosError<GetLoopHistoryError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetLoopHistoryData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetLoopHistoryKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getLoopHistory({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Gantt Data
 *
 * Get all task instance tries for Gantt chart.
 */
export const useGetGanttDataSuspense = <TData = NonNullable<Common.GetGanttDataDefaultResponse>, TError = AxiosError<GetGanttDataError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetGanttDataData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetGanttDataKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getGanttData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Calendar
 *
 * Get calendar data for a Dag including historical and planned Dag runs.
 */
export const useGetCalendarSuspense = <TData = NonNullable<Common.GetCalendarDefaultResponse>, TError = AxiosError<GetCalendarError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetCalendarData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetCalendarKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCalendar({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * Get Calendar Deadlines
 *
 * Get aggregated deadline counts for a Dag, bucketed by deadline_time and missed status.
 */
export const useGetCalendarDeadlinesSuspense = <TData = NonNullable<Common.GetCalendarDeadlinesDefaultResponse>, TError = AxiosError<GetCalendarDeadlinesError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<GetCalendarDeadlinesData, true>, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseGetCalendarDeadlinesKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => getCalendarDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
/**
 * List Teams
 */
export const useListTeamsSuspense = <TData = NonNullable<Common.ListTeamsDefaultResponse>, TError = AxiosError<ListTeamsError>, TQueryKey extends Array<unknown> = unknown[]>(clientOptions: Options<ListTeamsData, true> = {}, queryKey?: TQueryKey, options?: Omit<UseSuspenseQueryOptions<TData, TError>, "queryKey" | "queryFn">) => useSuspenseQuery<TData, TError>({ queryKey: Common.UseListTeamsKeyFn(clientOptions, queryKey), queryFn: ({ signal }) => listTeams({ ...clientOptions, signal, throwOnError: true }).then(response => response.data as TData) as TData, ...options });
