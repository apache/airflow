// generated with @7nohe/openapi-react-query-codegen@3.2.1 

import { type FetchQueryOptions, type QueryClient } from "@tanstack/react-query";
import { dagStats, getAsset, getAssetAlias, getAssetAliases, getAssetEvents, getAssetPartitions, getAssetQueuedEvents, getAssetStateStore, getAssets, getAssetsUi, getAuthMenus, getBackfill, getBackfillProgress, getCalendar, getCalendarDeadlines, getCallbackLogs, getCliLoginMetadata, getConfig, getConfigValue, getConfigs, getConnection, getConnectionTest, getConnections, getCurrentUserInfo, getDag, getDagAssetQueuedEvent, getDagAssetQueuedEvents, getDagBundle, getDagBundleCount, getDagBundleFiles, getDagBundles, getDagDeadlineAlerts, getDagDetails, getDagFolders, getDagRun, getDagRunStateCountsUi, getDagRunStats, getDagRuns, getDagSource, getDagStats, getDagStructure, getDagTags, getDagTimetableTypesUi, getDagVersion, getDagVersionDiff, getDagVersions, getDags, getDagsUi, getDeadlines, getDependencies, getDurableExecution, getEventLog, getEventLogs, getExecution, getExternalLogUrl, getExtraLinks, getGanttData, getGridRuns, getGridTiSummariesStream, getHealth, getHitlDetail, getHitlDetailTryDetail, getHitlDetails, getImportError, getImportErrors, getJobs, getLatestRunInfo, getLog, getLoopHistory, getLoopSummary, getMappedTaskInstance, getMappedTaskInstanceTries, getMappedTaskInstanceTryDetails, getMappedTaskInstances, getPartitionedDagRuns, getPendingPartitionedDagRun, getPlugins, getPool, getPools, getProvider, getProviders, getRecentTaskInstanceStateCountsUi, getTask, getTaskInstance, getTaskInstanceDependencies, getTaskInstanceDependenciesByMapIndex, getTaskInstanceTries, getTaskInstanceTryDetails, getTaskInstances, getTaskStateStore, getTasks, getTrigger, getTriggerLogs, getTriggers, getUpstreamAssetEvents, getVariable, getVariables, getVersion, getXcomEntries, getXcomEntry, historicalMetrics, hookMetaData, importErrors, listAssetStateStore, listBackfillDagRuns, listBackfills, listDagWarnings, listTaskStateStore, listTeams, login, logout, nextRunAssets, structureData, waitDagRunUntilFinished, type Options } from "../requests/sdk.gen";
import type { DagStatsData, GetAssetAliasData, GetAssetAliasesData, GetAssetData, GetAssetEventsData, GetAssetPartitionsData, GetAssetQueuedEventsData, GetAssetStateStoreData, GetAssetsData, GetAssetsUiData, GetAuthMenusData, GetBackfillData, GetBackfillProgressData, GetCalendarData, GetCalendarDeadlinesData, GetCallbackLogsData, GetCliLoginMetadataData, GetConfigData, GetConfigValueData, GetConfigsData, GetConnectionData, GetConnectionTestData, GetConnectionsData, GetCurrentUserInfoData, GetDagAssetQueuedEventData, GetDagAssetQueuedEventsData, GetDagBundleCountData, GetDagBundleData, GetDagBundleFilesData, GetDagBundlesData, GetDagData, GetDagDeadlineAlertsData, GetDagDetailsData, GetDagFoldersData, GetDagRunData, GetDagRunStateCountsUiData, GetDagRunStatsData, GetDagRunsData, GetDagSourceData, GetDagStatsData, GetDagStructureData, GetDagTagsData, GetDagTimetableTypesUiData, GetDagVersionData, GetDagVersionDiffData, GetDagVersionsData, GetDagsData, GetDagsUiData, GetDeadlinesData, GetDependenciesData, GetDurableExecutionData, GetEventLogData, GetEventLogsData, GetExecutionData, GetExternalLogUrlData, GetExtraLinksData, GetGanttDataData, GetGridRunsData, GetGridTiSummariesStreamData, GetHealthData, GetHitlDetailData, GetHitlDetailTryDetailData, GetHitlDetailsData, GetImportErrorData, GetImportErrorsData, GetJobsData, GetLatestRunInfoData, GetLogData, GetLoopHistoryData, GetLoopSummaryData, GetMappedTaskInstanceData, GetMappedTaskInstanceTriesData, GetMappedTaskInstanceTryDetailsData, GetMappedTaskInstancesData, GetPartitionedDagRunsData, GetPendingPartitionedDagRunData, GetPluginsData, GetPoolData, GetPoolsData, GetProviderData, GetProvidersData, GetRecentTaskInstanceStateCountsUiData, GetTaskData, GetTaskInstanceData, GetTaskInstanceDependenciesByMapIndexData, GetTaskInstanceDependenciesData, GetTaskInstanceTriesData, GetTaskInstanceTryDetailsData, GetTaskInstancesData, GetTaskStateStoreData, GetTasksData, GetTriggerData, GetTriggerLogsData, GetTriggersData, GetUpstreamAssetEventsData, GetVariableData, GetVariablesData, GetVersionData, GetXcomEntriesData, GetXcomEntryData, HistoricalMetricsData, HookMetaDataData, ImportErrorsData, ListAssetStateStoreData, ListBackfillDagRunsData, ListBackfillsData, ListDagWarningsData, ListTaskStateStoreData, ListTeamsData, LoginData, LogoutData, NextRunAssetsData, StructureDataData, WaitDagRunUntilFinishedData } from "../requests/types.gen";
import * as Common from "./common";

/**
 * Get Assets
 *
 * Get assets.
 */
export const prefetchUseGetAssets = (queryClient: QueryClient, clientOptions: Options<GetAssetsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetAssetsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetsKeyFn(clientOptions), queryFn: ({ signal }) => getAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset Aliases
 *
 * Get asset aliases.
 */
export const prefetchUseGetAssetAliases = (queryClient: QueryClient, clientOptions: Options<GetAssetAliasesData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetAssetAliasesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetAliasesKeyFn(clientOptions), queryFn: ({ signal }) => getAssetAliases({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset Alias
 *
 * Get an asset alias.
 */
export const prefetchUseGetAssetAlias = (queryClient: QueryClient, clientOptions: Options<GetAssetAliasData, true>, options?: Omit<FetchQueryOptions<Common.GetAssetAliasDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetAliasKeyFn(clientOptions), queryFn: ({ signal }) => getAssetAlias({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset Events
 *
 * Get asset events.
 */
export const prefetchUseGetAssetEvents = (queryClient: QueryClient, clientOptions: Options<GetAssetEventsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetAssetEventsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetEventsKeyFn(clientOptions), queryFn: ({ signal }) => getAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset Queued Events
 *
 * Get queued asset events for an asset.
 */
export const prefetchUseGetAssetQueuedEvents = (queryClient: QueryClient, clientOptions: Options<GetAssetQueuedEventsData, true>, options?: Omit<FetchQueryOptions<Common.GetAssetQueuedEventsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetQueuedEventsKeyFn(clientOptions), queryFn: ({ signal }) => getAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset
 *
 * Get an asset.
 */
export const prefetchUseGetAsset = (queryClient: QueryClient, clientOptions: Options<GetAssetData, true>, options?: Omit<FetchQueryOptions<Common.GetAssetDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetKeyFn(clientOptions), queryFn: ({ signal }) => getAsset({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Asset Queued Events
 *
 * Get queued asset events for a Dag.
 */
export const prefetchUseGetDagAssetQueuedEvents = (queryClient: QueryClient, clientOptions: Options<GetDagAssetQueuedEventsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagAssetQueuedEventsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagAssetQueuedEventsKeyFn(clientOptions), queryFn: ({ signal }) => getDagAssetQueuedEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Asset Queued Event
 *
 * Get a queued asset event for a Dag.
 */
export const prefetchUseGetDagAssetQueuedEvent = (queryClient: QueryClient, clientOptions: Options<GetDagAssetQueuedEventData, true>, options?: Omit<FetchQueryOptions<Common.GetDagAssetQueuedEventDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagAssetQueuedEventKeyFn(clientOptions), queryFn: ({ signal }) => getDagAssetQueuedEvent({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Backfills
 *
 * List backfills.
 *
 * Leave out `dag_id` to list backfills across all Dags the user can read.
 */
export const prefetchUseListBackfills = (queryClient: QueryClient, clientOptions: Options<ListBackfillsData, true> = {}, options?: Omit<FetchQueryOptions<Common.ListBackfillsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListBackfillsKeyFn(clientOptions), queryFn: ({ signal }) => listBackfills({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Backfill
 */
export const prefetchUseGetBackfill = (queryClient: QueryClient, clientOptions: Options<GetBackfillData, true>, options?: Omit<FetchQueryOptions<Common.GetBackfillDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetBackfillKeyFn(clientOptions), queryFn: ({ signal }) => getBackfill({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Backfill Dag Runs
 *
 * List Dag runs associated with a backfill, including skipped slots.
 */
export const prefetchUseListBackfillDagRuns = (queryClient: QueryClient, clientOptions: Options<ListBackfillDagRunsData, true>, options?: Omit<FetchQueryOptions<Common.ListBackfillDagRunsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListBackfillDagRunsKeyFn(clientOptions), queryFn: ({ signal }) => listBackfillDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Connection
 *
 * Get a connection entry.
 */
export const prefetchUseGetConnection = (queryClient: QueryClient, clientOptions: Options<GetConnectionData, true>, options?: Omit<FetchQueryOptions<Common.GetConnectionDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConnectionKeyFn(clientOptions), queryFn: ({ signal }) => getConnection({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Connection Test
 *
 * Poll for the status of an enqueued connection test by its token (passed as a header).
 */
export const prefetchUseGetConnectionTest = (queryClient: QueryClient, clientOptions: Options<GetConnectionTestData, true>, options?: Omit<FetchQueryOptions<Common.GetConnectionTestDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConnectionTestKeyFn(clientOptions), queryFn: ({ signal }) => getConnectionTest({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Connections
 *
 * Get all connection entries.
 */
export const prefetchUseGetConnections = (queryClient: QueryClient, clientOptions: Options<GetConnectionsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetConnectionsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConnectionsKeyFn(clientOptions), queryFn: ({ signal }) => getConnections({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Run
 */
export const prefetchUseGetDagRun = (queryClient: QueryClient, clientOptions: Options<GetDagRunData, true>, options?: Omit<FetchQueryOptions<Common.GetDagRunDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagRunKeyFn(clientOptions), queryFn: ({ signal }) => getDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetDagRuns = (queryClient: QueryClient, clientOptions: Options<GetDagRunsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagRunsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagRunsKeyFn(clientOptions), queryFn: ({ signal }) => getDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Upstream Asset Events
 *
 * If dag run is asset-triggered, return the asset events that triggered it.
 */
export const prefetchUseGetUpstreamAssetEvents = (queryClient: QueryClient, clientOptions: Options<GetUpstreamAssetEventsData, true>, options?: Omit<FetchQueryOptions<Common.GetUpstreamAssetEventsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetUpstreamAssetEventsKeyFn(clientOptions), queryFn: ({ signal }) => getUpstreamAssetEvents({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Experimental: Wait for a dag run to complete, and return task results if requested.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.
 */
export const prefetchUseWaitDagRunUntilFinished = (queryClient: QueryClient, clientOptions: Options<WaitDagRunUntilFinishedData, true>, options?: Omit<FetchQueryOptions<Common.WaitDagRunUntilFinishedDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseWaitDagRunUntilFinishedKeyFn(clientOptions), queryFn: ({ signal }) => waitDagRunUntilFinished({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Source
 *
 * Get source code using file token.
 */
export const prefetchUseGetDagSource = (queryClient: QueryClient, clientOptions: Options<GetDagSourceData, true>, options?: Omit<FetchQueryOptions<Common.GetDagSourceDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagSourceKeyFn(clientOptions), queryFn: ({ signal }) => getDagSource({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetDagBundles = (queryClient: QueryClient, clientOptions: Options<GetDagBundlesData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagBundlesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagBundlesKeyFn(clientOptions), queryFn: ({ signal }) => getDagBundles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Bundle
 *
 * Get a Dag bundle.
 */
export const prefetchUseGetDagBundle = (queryClient: QueryClient, clientOptions: Options<GetDagBundleData, true>, options?: Omit<FetchQueryOptions<Common.GetDagBundleDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagBundleKeyFn(clientOptions), queryFn: ({ signal }) => getDagBundle({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetDagBundleFiles = (queryClient: QueryClient, clientOptions: Options<GetDagBundleFilesData, true>, options?: Omit<FetchQueryOptions<Common.GetDagBundleFilesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagBundleFilesKeyFn(clientOptions), queryFn: ({ signal }) => getDagBundleFiles({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Stats
 *
 * Get Dag statistics.
 */
export const prefetchUseGetDagStats = (queryClient: QueryClient, clientOptions: Options<GetDagStatsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagStatsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagStatsKeyFn(clientOptions), queryFn: ({ signal }) => getDagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Config
 */
export const prefetchUseGetConfig = (queryClient: QueryClient, clientOptions: Options<GetConfigData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetConfigDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConfigKeyFn(clientOptions), queryFn: ({ signal }) => getConfig({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Config Value
 */
export const prefetchUseGetConfigValue = (queryClient: QueryClient, clientOptions: Options<GetConfigValueData, true>, options?: Omit<FetchQueryOptions<Common.GetConfigValueDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConfigValueKeyFn(clientOptions), queryFn: ({ signal }) => getConfigValue({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Dag Warnings
 *
 * Get a list of Dag warnings.
 *
 * Some warnings are computed for a whole Dag file rather than for a single Dag.
 * Their message is replaced with a placeholder when the file also defines Dags the user cannot read.
 */
export const prefetchUseListDagWarnings = (queryClient: QueryClient, clientOptions: Options<ListDagWarningsData, true> = {}, options?: Omit<FetchQueryOptions<Common.ListDagWarningsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListDagWarningsKeyFn(clientOptions), queryFn: ({ signal }) => listDagWarnings({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dags
 *
 * Get all Dags.
 */
export const prefetchUseGetDags = (queryClient: QueryClient, clientOptions: Options<GetDagsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagsKeyFn(clientOptions), queryFn: ({ signal }) => getDags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag
 *
 * Get basic information about a Dag.
 */
export const prefetchUseGetDag = (queryClient: QueryClient, clientOptions: Options<GetDagData, true>, options?: Omit<FetchQueryOptions<Common.GetDagDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagKeyFn(clientOptions), queryFn: ({ signal }) => getDag({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Details
 *
 * Get details of Dag.
 */
export const prefetchUseGetDagDetails = (queryClient: QueryClient, clientOptions: Options<GetDagDetailsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagDetailsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagDetailsKeyFn(clientOptions), queryFn: ({ signal }) => getDagDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Event Log
 */
export const prefetchUseGetEventLog = (queryClient: QueryClient, clientOptions: Options<GetEventLogData, true>, options?: Omit<FetchQueryOptions<Common.GetEventLogDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetEventLogKeyFn(clientOptions), queryFn: ({ signal }) => getEventLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetEventLogs = (queryClient: QueryClient, clientOptions: Options<GetEventLogsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetEventLogsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetEventLogsKeyFn(clientOptions), queryFn: ({ signal }) => getEventLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Extra Links
 *
 * Get extra links for task instance.
 */
export const prefetchUseGetExtraLinks = (queryClient: QueryClient, clientOptions: Options<GetExtraLinksData, true>, options?: Omit<FetchQueryOptions<Common.GetExtraLinksDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetExtraLinksKeyFn(clientOptions), queryFn: ({ signal }) => getExtraLinks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Import Error
 *
 * Get an import error.
 */
export const prefetchUseGetImportError = (queryClient: QueryClient, clientOptions: Options<GetImportErrorData, true>, options?: Omit<FetchQueryOptions<Common.GetImportErrorDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetImportErrorKeyFn(clientOptions), queryFn: ({ signal }) => getImportError({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Import Errors
 *
 * Get all import errors.
 */
export const prefetchUseGetImportErrors = (queryClient: QueryClient, clientOptions: Options<GetImportErrorsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetImportErrorsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetImportErrorsKeyFn(clientOptions), queryFn: ({ signal }) => getImportErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Jobs
 *
 * Get all jobs.
 */
export const prefetchUseGetJobs = (queryClient: QueryClient, clientOptions: Options<GetJobsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetJobsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetJobsKeyFn(clientOptions), queryFn: ({ signal }) => getJobs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Plugins
 */
export const prefetchUseGetPlugins = (queryClient: QueryClient, clientOptions: Options<GetPluginsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetPluginsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetPluginsKeyFn(clientOptions), queryFn: ({ signal }) => getPlugins({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Import Errors
 */
export const prefetchUseImportErrors = (queryClient: QueryClient, clientOptions: Options<ImportErrorsData, true> = {}, options?: Omit<FetchQueryOptions<Common.ImportErrorsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseImportErrorsKeyFn(clientOptions), queryFn: ({ signal }) => importErrors({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Pool
 *
 * Get a pool.
 */
export const prefetchUseGetPool = (queryClient: QueryClient, clientOptions: Options<GetPoolData, true>, options?: Omit<FetchQueryOptions<Common.GetPoolDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetPoolKeyFn(clientOptions), queryFn: ({ signal }) => getPool({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Pools
 *
 * Get all pools entries.
 */
export const prefetchUseGetPools = (queryClient: QueryClient, clientOptions: Options<GetPoolsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetPoolsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetPoolsKeyFn(clientOptions), queryFn: ({ signal }) => getPools({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Providers
 *
 * Get providers.
 */
export const prefetchUseGetProviders = (queryClient: QueryClient, clientOptions: Options<GetProvidersData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetProvidersDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetProvidersKeyFn(clientOptions), queryFn: ({ signal }) => getProviders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Provider
 *
 * Get detailed information about an installed provider.
 */
export const prefetchUseGetProvider = (queryClient: QueryClient, clientOptions: Options<GetProviderData, true>, options?: Omit<FetchQueryOptions<Common.GetProviderDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetProviderKeyFn(clientOptions), queryFn: ({ signal }) => getProvider({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Asset State Store
 *
 * List all state store entries for an asset.
 */
export const prefetchUseListAssetStateStore = (queryClient: QueryClient, clientOptions: Options<ListAssetStateStoreData, true>, options?: Omit<FetchQueryOptions<Common.ListAssetStateStoreDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListAssetStateStoreKeyFn(clientOptions), queryFn: ({ signal }) => listAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset State Store
 *
 * Get a single asset state store entry.
 */
export const prefetchUseGetAssetStateStore = (queryClient: QueryClient, clientOptions: Options<GetAssetStateStoreData, true>, options?: Omit<FetchQueryOptions<Common.GetAssetStateStoreDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetStateStoreKeyFn(clientOptions), queryFn: ({ signal }) => getAssetStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Task State Store
 *
 * List all task state store entries for a task instance.
 */
export const prefetchUseListTaskStateStore = (queryClient: QueryClient, clientOptions: Options<ListTaskStateStoreData, true>, options?: Omit<FetchQueryOptions<Common.ListTaskStateStoreDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListTaskStateStoreKeyFn(clientOptions), queryFn: ({ signal }) => listTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task State Store
 *
 * Get a single task state store entry.
 */
export const prefetchUseGetTaskStateStore = (queryClient: QueryClient, clientOptions: Options<GetTaskStateStoreData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskStateStoreDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskStateStoreKeyFn(clientOptions), queryFn: ({ signal }) => getTaskStateStore({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Xcom Entry
 *
 * Get an XCom entry.
 */
export const prefetchUseGetXcomEntry = (queryClient: QueryClient, clientOptions: Options<GetXcomEntryData, true>, options?: Omit<FetchQueryOptions<Common.GetXcomEntryDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetXcomEntryKeyFn(clientOptions), queryFn: ({ signal }) => getXcomEntry({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Xcom Entries
 *
 * Get all XCom entries.
 *
 * This endpoint allows specifying `~` as the dag_id, dag_run_id, task_id to retrieve XCom entries for all Dags.
 */
export const prefetchUseGetXcomEntries = (queryClient: QueryClient, clientOptions: Options<GetXcomEntriesData, true>, options?: Omit<FetchQueryOptions<Common.GetXcomEntriesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetXcomEntriesKeyFn(clientOptions), queryFn: ({ signal }) => getXcomEntries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task Instance
 *
 * Get task instance.
 */
export const prefetchUseGetTaskInstance = (queryClient: QueryClient, clientOptions: Options<GetTaskInstanceData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstanceDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstanceKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Mapped Task Instances
 *
 * Get list of mapped task instances.
 */
export const prefetchUseGetMappedTaskInstances = (queryClient: QueryClient, clientOptions: Options<GetMappedTaskInstancesData, true>, options?: Omit<FetchQueryOptions<Common.GetMappedTaskInstancesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetMappedTaskInstancesKeyFn(clientOptions), queryFn: ({ signal }) => getMappedTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const prefetchUseGetTaskInstanceDependenciesByMapIndex = (queryClient: QueryClient, clientOptions: Options<GetTaskInstanceDependenciesByMapIndexData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstanceDependenciesByMapIndexDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstanceDependenciesByMapIndexKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstanceDependenciesByMapIndex({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task Instance Dependencies
 *
 * Get dependencies blocking task from getting scheduled.
 */
export const prefetchUseGetTaskInstanceDependencies = (queryClient: QueryClient, clientOptions: Options<GetTaskInstanceDependenciesData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstanceDependenciesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstanceDependenciesKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstanceDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task Instance Tries
 *
 * Get list of task instances history.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const prefetchUseGetTaskInstanceTries = (queryClient: QueryClient, clientOptions: Options<GetTaskInstanceTriesData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstanceTriesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstanceTriesKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Mapped Task Instance Tries
 *
 * Get list of task instances history for a mapped task instance.
 *
 * Tries recorded before the task had regions are not included once it has them.
 */
export const prefetchUseGetMappedTaskInstanceTries = (queryClient: QueryClient, clientOptions: Options<GetMappedTaskInstanceTriesData, true>, options?: Omit<FetchQueryOptions<Common.GetMappedTaskInstanceTriesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetMappedTaskInstanceTriesKeyFn(clientOptions), queryFn: ({ signal }) => getMappedTaskInstanceTries({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Mapped Task Instance
 *
 * Get task instance.
 */
export const prefetchUseGetMappedTaskInstance = (queryClient: QueryClient, clientOptions: Options<GetMappedTaskInstanceData, true>, options?: Omit<FetchQueryOptions<Common.GetMappedTaskInstanceDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetMappedTaskInstanceKeyFn(clientOptions), queryFn: ({ signal }) => getMappedTaskInstance({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetTaskInstances = (queryClient: QueryClient, clientOptions: Options<GetTaskInstancesData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstancesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstancesKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstances({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task Instance Try Details
 *
 * Get task instance details by try number.
 */
export const prefetchUseGetTaskInstanceTryDetails = (queryClient: QueryClient, clientOptions: Options<GetTaskInstanceTryDetailsData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskInstanceTryDetailsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskInstanceTryDetailsKeyFn(clientOptions), queryFn: ({ signal }) => getTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Mapped Task Instance Try Details
 */
export const prefetchUseGetMappedTaskInstanceTryDetails = (queryClient: QueryClient, clientOptions: Options<GetMappedTaskInstanceTryDetailsData, true>, options?: Omit<FetchQueryOptions<Common.GetMappedTaskInstanceTryDetailsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetMappedTaskInstanceTryDetailsKeyFn(clientOptions), queryFn: ({ signal }) => getMappedTaskInstanceTryDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Tasks
 *
 * Get tasks for Dag.
 */
export const prefetchUseGetTasks = (queryClient: QueryClient, clientOptions: Options<GetTasksData, true>, options?: Omit<FetchQueryOptions<Common.GetTasksDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTasksKeyFn(clientOptions), queryFn: ({ signal }) => getTasks({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Task
 *
 * Get simplified representation of a task.
 *
 * Pass ``version_number`` (e.g. a task instance's ``dag_version.version_number``) to get the task
 * as defined in that Dag version. Without it the latest version is used. Returns 404 if that
 * version of the Dag does not exist.
 */
export const prefetchUseGetTask = (queryClient: QueryClient, clientOptions: Options<GetTaskData, true>, options?: Omit<FetchQueryOptions<Common.GetTaskDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTaskKeyFn(clientOptions), queryFn: ({ signal }) => getTask({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Triggers
 *
 * Get the triggers the caller can see, of every kind, and how each is doing.
 *
 * A trigger is visible to whoever can see what it is used by: the task instance or Dag run of its Dag, or
 * an asset one of its watchers watches.
 */
export const prefetchUseGetTriggers = (queryClient: QueryClient, clientOptions: Options<GetTriggersData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetTriggersDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTriggersKeyFn(clientOptions), queryFn: ({ signal }) => getTriggers({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Trigger
 *
 * Get a trigger, who it runs for, and how it is doing.
 */
export const prefetchUseGetTrigger = (queryClient: QueryClient, clientOptions: Options<GetTriggerData, true>, options?: Omit<FetchQueryOptions<Common.GetTriggerDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTriggerKeyFn(clientOptions), queryFn: ({ signal }) => getTrigger({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetTriggerLogs = (queryClient: QueryClient, clientOptions: Options<GetTriggerLogsData, true>, options?: Omit<FetchQueryOptions<Common.GetTriggerLogsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetTriggerLogsKeyFn(clientOptions), queryFn: ({ signal }) => getTriggerLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Variable
 *
 * Get a variable entry.
 */
export const prefetchUseGetVariable = (queryClient: QueryClient, clientOptions: Options<GetVariableData, true>, options?: Omit<FetchQueryOptions<Common.GetVariableDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetVariableKeyFn(clientOptions), queryFn: ({ signal }) => getVariable({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Variables
 *
 * Get all Variables entries.
 */
export const prefetchUseGetVariables = (queryClient: QueryClient, clientOptions: Options<GetVariablesData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetVariablesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetVariablesKeyFn(clientOptions), queryFn: ({ signal }) => getVariables({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Log
 *
 * Get logs for a specific task instance.
 */
export const prefetchUseGetLog = (queryClient: QueryClient, clientOptions: Options<GetLogData, true>, options?: Omit<FetchQueryOptions<Common.GetLogDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetLogKeyFn(clientOptions), queryFn: ({ signal }) => getLog({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get External Log Url
 *
 * Get external log URL for a specific task instance.
 */
export const prefetchUseGetExternalLogUrl = (queryClient: QueryClient, clientOptions: Options<GetExternalLogUrlData, true>, options?: Omit<FetchQueryOptions<Common.GetExternalLogUrlDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetExternalLogUrlKeyFn(clientOptions), queryFn: ({ signal }) => getExternalLogUrl({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Tags
 *
 * Get all Dag tags.
 */
export const prefetchUseGetDagTags = (queryClient: QueryClient, clientOptions: Options<GetDagTagsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagTagsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagTagsKeyFn(clientOptions), queryFn: ({ signal }) => getDagTags({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Experimental: Compare what two stored versions of a Dag currently hold.
 *
 * 🚧 This is an experimental endpoint and may change or be removed without notice.
 *
 * Reports observed state — what the two stored versions currently hold — not why a version was created. Version access returns the changed structure with identifying path components masked; the raw values behind those changes, and the paths that name them, are disclosed only to a caller who may also read the Dag's code.
 */
export const prefetchUseGetDagVersionDiff = (queryClient: QueryClient, clientOptions: Options<GetDagVersionDiffData, true>, options?: Omit<FetchQueryOptions<Common.GetDagVersionDiffDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagVersionDiffKeyFn(clientOptions), queryFn: ({ signal }) => getDagVersionDiff({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Version
 *
 * Get one Dag Version.
 */
export const prefetchUseGetDagVersion = (queryClient: QueryClient, clientOptions: Options<GetDagVersionData, true>, options?: Omit<FetchQueryOptions<Common.GetDagVersionDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagVersionKeyFn(clientOptions), queryFn: ({ signal }) => getDagVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Versions
 *
 * Get all Dag Versions.
 *
 * This endpoint allows specifying `~` as the dag_id to retrieve Dag Versions for all Dags.
 */
export const prefetchUseGetDagVersions = (queryClient: QueryClient, clientOptions: Options<GetDagVersionsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagVersionsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagVersionsKeyFn(clientOptions), queryFn: ({ signal }) => getDagVersions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Hitl Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const prefetchUseGetHitlDetail = (queryClient: QueryClient, clientOptions: Options<GetHitlDetailData, true>, options?: Omit<FetchQueryOptions<Common.GetHitlDetailDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetHitlDetailKeyFn(clientOptions), queryFn: ({ signal }) => getHitlDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Hitl Detail Try Detail
 *
 * Get a Human-in-the-loop detail of a specific task instance.
 */
export const prefetchUseGetHitlDetailTryDetail = (queryClient: QueryClient, clientOptions: Options<GetHitlDetailTryDetailData, true>, options?: Omit<FetchQueryOptions<Common.GetHitlDetailTryDetailDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetHitlDetailTryDetailKeyFn(clientOptions), queryFn: ({ signal }) => getHitlDetailTryDetail({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Hitl Details
 *
 * Get Human-in-the-loop details.
 */
export const prefetchUseGetHitlDetails = (queryClient: QueryClient, clientOptions: Options<GetHitlDetailsData, true>, options?: Omit<FetchQueryOptions<Common.GetHitlDetailsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetHitlDetailsKeyFn(clientOptions), queryFn: ({ signal }) => getHitlDetails({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Health
 */
export const prefetchUseGetHealth = (queryClient: QueryClient, clientOptions: Options<GetHealthData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetHealthDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetHealthKeyFn(clientOptions), queryFn: ({ signal }) => getHealth({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Version
 *
 * Get version information.
 */
export const prefetchUseGetVersion = (queryClient: QueryClient, clientOptions: Options<GetVersionData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetVersionDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetVersionKeyFn(clientOptions), queryFn: ({ signal }) => getVersion({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Login
 *
 * Redirect to the login URL depending on the AuthManager configured.
 */
export const prefetchUseLogin = (queryClient: QueryClient, clientOptions: Options<LoginData, true> = {}, options?: Omit<FetchQueryOptions<Common.LoginDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseLoginKeyFn(clientOptions), queryFn: ({ signal }) => login({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Cli Login Metadata
 *
 * Return the login methods the AuthManager configured offers to command-line clients.
 */
export const prefetchUseGetCliLoginMetadata = (queryClient: QueryClient, clientOptions: Options<GetCliLoginMetadataData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetCliLoginMetadataDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetCliLoginMetadataKeyFn(clientOptions), queryFn: ({ signal }) => getCliLoginMetadata({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Logout
 *
 * Logout the user.
 */
export const prefetchUseLogout = (queryClient: QueryClient, clientOptions: Options<LogoutData, true> = {}, options?: Omit<FetchQueryOptions<Common.LogoutDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseLogoutKeyFn(clientOptions), queryFn: ({ signal }) => logout({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Auth Menus
 */
export const prefetchUseGetAuthMenus = (queryClient: QueryClient, clientOptions: Options<GetAuthMenusData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetAuthMenusDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAuthMenusKeyFn(clientOptions), queryFn: ({ signal }) => getAuthMenus({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Current User Info
 *
 * Convienently get the current authenticated user information.
 */
export const prefetchUseGetCurrentUserInfo = (queryClient: QueryClient, clientOptions: Options<GetCurrentUserInfoData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetCurrentUserInfoDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetCurrentUserInfoKeyFn(clientOptions), queryFn: ({ signal }) => getCurrentUserInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Assets
 *
 * Get assets. Like the public endpoint, but also supports sorting by group and last asset event timestamp.
 */
export const prefetchUseGetAssetsUi = (queryClient: QueryClient, clientOptions: Options<GetAssetsUiData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetAssetsUiDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetsUiKeyFn(clientOptions), queryFn: ({ signal }) => getAssetsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Next Run Assets
 */
export const prefetchUseNextRunAssets = (queryClient: QueryClient, clientOptions: Options<NextRunAssetsData, true>, options?: Omit<FetchQueryOptions<Common.NextRunAssetsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseNextRunAssetsKeyFn(clientOptions), queryFn: ({ signal }) => nextRunAssets({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Asset Partitions
 *
 * Return the partition keys of an asset with the status of each.
 */
export const prefetchUseGetAssetPartitions = (queryClient: QueryClient, clientOptions: Options<GetAssetPartitionsData, true>, options?: Omit<FetchQueryOptions<Common.GetAssetPartitionsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetAssetPartitionsKeyFn(clientOptions), queryFn: ({ signal }) => getAssetPartitions({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Run Stats
 *
 * Get duration statistics for a DAG based on its historical completed runs.
 */
export const prefetchUseGetDagRunStats = (queryClient: QueryClient, clientOptions: Options<GetDagRunStatsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagRunStatsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagRunStatsKeyFn(clientOptions), queryFn: ({ signal }) => getDagRunStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Execution
 *
 * List a Dag run's live task instances with the region structure that locates them.
 *
 * Supplying ``try_number`` selects the tries with that number instead, including archived
 * ones. Use ``region_id``, ``region_index`` and ``try_number`` for exact links.
 */
export const prefetchUseGetExecution = (queryClient: QueryClient, clientOptions: Options<GetExecutionData, true>, options?: Omit<FetchQueryOptions<Common.GetExecutionDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetExecutionKeyFn(clientOptions), queryFn: ({ signal }) => getExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Partitioned Dag Runs
 *
 * Return PartitionedDagRuns. Filter by dag_id and/or has_created_dag_run_id.
 */
export const prefetchUseGetPartitionedDagRuns = (queryClient: QueryClient, clientOptions: Options<GetPartitionedDagRunsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetPartitionedDagRunsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetPartitionedDagRunsKeyFn(clientOptions), queryFn: ({ signal }) => getPartitionedDagRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Pending Partitioned Dag Run
 *
 * Return full details for pending PartitionedDagRun.
 */
export const prefetchUseGetPendingPartitionedDagRun = (queryClient: QueryClient, clientOptions: Options<GetPendingPartitionedDagRunData, true>, options?: Omit<FetchQueryOptions<Common.GetPendingPartitionedDagRunDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetPendingPartitionedDagRunKeyFn(clientOptions), queryFn: ({ signal }) => getPendingPartitionedDagRun({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Configs
 *
 * Get configs for UI.
 */
export const prefetchUseGetConfigs = (queryClient: QueryClient, clientOptions: Options<GetConfigsData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetConfigsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetConfigsKeyFn(clientOptions), queryFn: ({ signal }) => getConfigs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Hook Meta Data
 *
 * Retrieve information about available connection types (hook classes) and their parameters.
 */
export const prefetchUseHookMetaData = (queryClient: QueryClient, clientOptions: Options<HookMetaDataData, true> = {}, options?: Omit<FetchQueryOptions<Common.HookMetaDataDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseHookMetaDataKeyFn(clientOptions), queryFn: ({ signal }) => hookMetaData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetDagBundleCount = (queryClient: QueryClient, clientOptions: Options<GetDagBundleCountData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagBundleCountDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagBundleCountKeyFn(clientOptions), queryFn: ({ signal }) => getDagBundleCount({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dags
 *
 * Get Dags with recent DagRun.
 */
export const prefetchUseGetDagsUi = (queryClient: QueryClient, clientOptions: Options<GetDagsUiData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagsUiDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagsUiKeyFn(clientOptions), queryFn: ({ signal }) => getDagsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Timetable Types
 *
 * Get timetable types used by readable Dags.
 */
export const prefetchUseGetDagTimetableTypesUi = (queryClient: QueryClient, clientOptions: Options<GetDagTimetableTypesUiData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagTimetableTypesUiDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagTimetableTypesUiKeyFn(clientOptions), queryFn: ({ signal }) => getDagTimetableTypesUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetDagFolders = (queryClient: QueryClient, clientOptions: Options<GetDagFoldersData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDagFoldersDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagFoldersKeyFn(clientOptions), queryFn: ({ signal }) => getDagFolders({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Latest Run Info
 *
 * Get latest run.
 */
export const prefetchUseGetLatestRunInfo = (queryClient: QueryClient, clientOptions: Options<GetLatestRunInfoData, true>, options?: Omit<FetchQueryOptions<Common.GetLatestRunInfoDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetLatestRunInfoKeyFn(clientOptions), queryFn: ({ signal }) => getLatestRunInfo({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Run State Counts
 *
 * Return per-Dag DagRun state counts (zero-filled) for the Dag list page.
 */
export const prefetchUseGetDagRunStateCountsUi = (queryClient: QueryClient, clientOptions: Options<GetDagRunStateCountsUiData, true>, options?: Omit<FetchQueryOptions<Common.GetDagRunStateCountsUiDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagRunStateCountsUiKeyFn(clientOptions), queryFn: ({ signal }) => getDagRunStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetRecentTaskInstanceStateCountsUi = (queryClient: QueryClient, clientOptions: Options<GetRecentTaskInstanceStateCountsUiData, true>, options?: Omit<FetchQueryOptions<Common.GetRecentTaskInstanceStateCountsUiDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetRecentTaskInstanceStateCountsUiKeyFn(clientOptions), queryFn: ({ signal }) => getRecentTaskInstanceStateCountsUi({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dependencies
 *
 * Dependencies graph.
 */
export const prefetchUseGetDependencies = (queryClient: QueryClient, clientOptions: Options<GetDependenciesData, true> = {}, options?: Omit<FetchQueryOptions<Common.GetDependenciesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDependenciesKeyFn(clientOptions), queryFn: ({ signal }) => getDependencies({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Historical Metrics
 *
 * Return cluster activity historical metrics.
 */
export const prefetchUseHistoricalMetrics = (queryClient: QueryClient, clientOptions: Options<HistoricalMetricsData, true>, options?: Omit<FetchQueryOptions<Common.HistoricalMetricsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseHistoricalMetricsKeyFn(clientOptions), queryFn: ({ signal }) => historicalMetrics({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Dag Stats
 *
 * Return basic Dag stats with counts of Dags in various states.
 */
export const prefetchUseDagStats = (queryClient: QueryClient, clientOptions: Options<DagStatsData, true> = {}, options?: Omit<FetchQueryOptions<Common.DagStatsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseDagStatsKeyFn(clientOptions), queryFn: ({ signal }) => dagStats({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Deadlines
 *
 * Get deadlines for a Dag run.
 *
 * This endpoint allows specifying `~` as the dag_id and dag_run_id to retrieve Deadlines for all
 * Dags and Dag runs.
 */
export const prefetchUseGetDeadlines = (queryClient: QueryClient, clientOptions: Options<GetDeadlinesData, true>, options?: Omit<FetchQueryOptions<Common.GetDeadlinesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDeadlinesKeyFn(clientOptions), queryFn: ({ signal }) => getDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Deadline Alerts
 *
 * Get deadline alerts defined on a Dag, optionally filtered by name pattern.
 */
export const prefetchUseGetDagDeadlineAlerts = (queryClient: QueryClient, clientOptions: Options<GetDagDeadlineAlertsData, true>, options?: Omit<FetchQueryOptions<Common.GetDagDeadlineAlertsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagDeadlineAlertsKeyFn(clientOptions), queryFn: ({ signal }) => getDagDeadlineAlerts({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Callback Logs
 *
 * Get the execution logs of a deadline callback.
 */
export const prefetchUseGetCallbackLogs = (queryClient: QueryClient, clientOptions: Options<GetCallbackLogsData, true>, options?: Omit<FetchQueryOptions<Common.GetCallbackLogsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetCallbackLogsKeyFn(clientOptions), queryFn: ({ signal }) => getCallbackLogs({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Durable Execution
 *
 * Get the durable execution history of a task instance; empty when the task is not durable.
 */
export const prefetchUseGetDurableExecution = (queryClient: QueryClient, clientOptions: Options<GetDurableExecutionData, true>, options?: Omit<FetchQueryOptions<Common.GetDurableExecutionDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDurableExecutionKeyFn(clientOptions), queryFn: ({ signal }) => getDurableExecution({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Structure Data
 *
 * Get Structure Data.
 */
export const prefetchUseStructureData = (queryClient: QueryClient, clientOptions: Options<StructureDataData, true>, options?: Omit<FetchQueryOptions<Common.StructureDataDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseStructureDataKeyFn(clientOptions), queryFn: ({ signal }) => structureData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Backfill Progress
 *
 * Return Dag run progress counts for a backfill, excluding skipped slots.
 */
export const prefetchUseGetBackfillProgress = (queryClient: QueryClient, clientOptions: Options<GetBackfillProgressData, true>, options?: Omit<FetchQueryOptions<Common.GetBackfillProgressDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetBackfillProgressKeyFn(clientOptions), queryFn: ({ signal }) => getBackfillProgress({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Dag Structure
 *
 * Return dag structure for grid view.
 */
export const prefetchUseGetDagStructure = (queryClient: QueryClient, clientOptions: Options<GetDagStructureData, true>, options?: Omit<FetchQueryOptions<Common.GetDagStructureDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetDagStructureKeyFn(clientOptions), queryFn: ({ signal }) => getDagStructure({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Grid Runs
 *
 * Get info about a run for the grid.
 */
export const prefetchUseGetGridRuns = (queryClient: QueryClient, clientOptions: Options<GetGridRunsData, true>, options?: Omit<FetchQueryOptions<Common.GetGridRunsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetGridRunsKeyFn(clientOptions), queryFn: ({ signal }) => getGridRuns({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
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
export const prefetchUseGetGridTiSummariesStream = (queryClient: QueryClient, clientOptions: Options<GetGridTiSummariesStreamData, true>, options?: Omit<FetchQueryOptions<Common.GetGridTiSummariesStreamDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetGridTiSummariesStreamKeyFn(clientOptions), queryFn: ({ signal }) => getGridTiSummariesStream({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Loop Summary
 *
 * Summarize one loop invocation from the run's live task instances.
 */
export const prefetchUseGetLoopSummary = (queryClient: QueryClient, clientOptions: Options<GetLoopSummaryData, true>, options?: Omit<FetchQueryOptions<Common.GetLoopSummaryDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetLoopSummaryKeyFn(clientOptions), queryFn: ({ signal }) => getLoopSummary({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Loop History
 *
 * Show loop invocations from recent runs, oldest first.
 */
export const prefetchUseGetLoopHistory = (queryClient: QueryClient, clientOptions: Options<GetLoopHistoryData, true>, options?: Omit<FetchQueryOptions<Common.GetLoopHistoryDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetLoopHistoryKeyFn(clientOptions), queryFn: ({ signal }) => getLoopHistory({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Gantt Data
 *
 * Get all task instance tries for Gantt chart.
 */
export const prefetchUseGetGanttData = (queryClient: QueryClient, clientOptions: Options<GetGanttDataData, true>, options?: Omit<FetchQueryOptions<Common.GetGanttDataDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetGanttDataKeyFn(clientOptions), queryFn: ({ signal }) => getGanttData({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Calendar
 *
 * Get calendar data for a Dag including historical and planned Dag runs.
 */
export const prefetchUseGetCalendar = (queryClient: QueryClient, clientOptions: Options<GetCalendarData, true>, options?: Omit<FetchQueryOptions<Common.GetCalendarDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetCalendarKeyFn(clientOptions), queryFn: ({ signal }) => getCalendar({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * Get Calendar Deadlines
 *
 * Get aggregated deadline counts for a Dag, bucketed by deadline_time and missed status.
 */
export const prefetchUseGetCalendarDeadlines = (queryClient: QueryClient, clientOptions: Options<GetCalendarDeadlinesData, true>, options?: Omit<FetchQueryOptions<Common.GetCalendarDeadlinesDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseGetCalendarDeadlinesKeyFn(clientOptions), queryFn: ({ signal }) => getCalendarDeadlines({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
/**
 * List Teams
 */
export const prefetchUseListTeams = (queryClient: QueryClient, clientOptions: Options<ListTeamsData, true> = {}, options?: Omit<FetchQueryOptions<Common.ListTeamsDefaultResponse>, "queryKey" | "queryFn">) => queryClient.prefetchQuery({ queryKey: Common.UseListTeamsKeyFn(clientOptions), queryFn: ({ signal }) => listTeams({ ...clientOptions, signal, throwOnError: true }).then(response => response.data), ...options });
