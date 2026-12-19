// generated with @7nohe/openapi-react-query-codegen@1.6.2 

import { type QueryClient } from "@tanstack/react-query";
import { AssetService, AssetStateStoreService, AuthLinksService, BackfillService, CalendarService, ConfigService, ConnectionService, DagBundleService, DagRunService, DagService, DagSourceService, DagStatsService, DagVersionService, DagWarningService, DashboardService, DeadlinesService, DependenciesService, DurableExecutionService, EventLogService, ExperimentalService, ExtraLinksService, GanttService, GridService, ImportErrorService, JobService, LoginService, MonitorService, PartitionedDagRunService, PluginService, PoolService, ProviderService, StructureService, TaskInstanceService, TaskService, TaskStateStoreService, TeamsService, TimeScheduleService, TriggerService, VariableService, VersionService, XcomService } from "../requests/services.gen";
import { DagRunState, DagSchedulingState, ReprocessBehavior, TriggerKind, TriggerStatus } from "../requests/types.gen";
import * as Common from "./common";
/**
* Get Assets
* Get assets.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.namePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.namePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.uri Exact-match filter on the full asset URI. Compiles to an indexed equality comparison (``uri = ...``). Repeat the parameter (``?uri=a&uri=b``) to match multiple assets.
* @param data.uriPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `uri_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.uriPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagIds
* @param data.triggerId Return only the assets this trigger's watchers watch.
* @param data.onlyActive
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, name, uri, created_at, updated_at`
* @returns AssetCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetsData = (queryClient: QueryClient, { dagIds, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, triggerId, uri, uriPattern, uriPrefixPattern }: {
  dagIds?: string[] | undefined;
  limit?: number | undefined;
  namePattern?: string | null | undefined;
  namePrefixPattern?: string | null | undefined;
  offset?: number | undefined;
  onlyActive?: boolean | undefined;
  orderBy?: string[] | undefined;
  triggerId?: number | null | undefined;
  uri?: string[] | undefined;
  uriPattern?: string | null | undefined;
  uriPrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetsKeyFn({ dagIds, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, triggerId, uri, uriPattern, uriPrefixPattern }), queryFn: () => AssetService.getAssets({ dagIds, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, triggerId, uri, uriPattern, uriPrefixPattern }) });
/**
* Get Asset Aliases
* Get asset aliases.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.namePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.namePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, name`
* @returns AssetAliasCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetAliasesData = (queryClient: QueryClient, { limit, namePattern, namePrefixPattern, offset, orderBy }: {
  limit?: number | undefined;
  namePattern?: string | null | undefined;
  namePrefixPattern?: string | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetAliasesKeyFn({ limit, namePattern, namePrefixPattern, offset, orderBy }), queryFn: () => AssetService.getAssetAliases({ limit, namePattern, namePrefixPattern, offset, orderBy }) });
/**
* Get Asset Alias
* Get an asset alias.
* @param data The data for the request.
* @param data.assetAliasId
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetAliasData = (queryClient: QueryClient, { assetAliasId }: {
  assetAliasId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetAliasKeyFn({ assetAliasId }), queryFn: () => AssetService.getAssetAlias({ assetAliasId }) });
/**
* Get Asset Events
* Get asset events.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `source_task_id, source_dag_id, source_run_id, source_map_index, timestamp`
* @param data.assetId
* @param data.triggerId Return only the events of the assets this trigger's watchers watch.
* @param data.sourceDagId
* @param data.sourceTaskId
* @param data.sourceTaskInstanceId
* @param data.sourceRunId
* @param data.sourceMapIndex
* @param data.partitionKey
* @param data.partitionKeyRegexpPattern Filter results by matching this regular expression against the field value.
* @param data.namePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.namePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.extra Filter by JSON key-value pairs. Repeat for multiple conditions (AND logic). Format: key=value (e.g. extra=region=us&extra=env=prod).
* @param data.timestampGte
* @param data.timestampGt
* @param data.timestampLte
* @param data.timestampLt
* @returns AssetEventCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetEventsData = (queryClient: QueryClient, { assetId, extra, limit, namePattern, namePrefixPattern, offset, orderBy, partitionKey, partitionKeyRegexpPattern, sourceDagId, sourceMapIndex, sourceRunId, sourceTaskId, sourceTaskInstanceId, timestampGt, timestampGte, timestampLt, timestampLte, triggerId }: {
  assetId?: number | null | undefined;
  extra?: string[] | undefined;
  limit?: number | undefined;
  namePattern?: string | null | undefined;
  namePrefixPattern?: string | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  partitionKey?: string | null | undefined;
  partitionKeyRegexpPattern?: string | null | undefined;
  sourceDagId?: string | null | undefined;
  sourceMapIndex?: number | null | undefined;
  sourceRunId?: string | null | undefined;
  sourceTaskId?: string | null | undefined;
  sourceTaskInstanceId?: string | null | undefined;
  timestampGt?: string | null | undefined;
  timestampGte?: string | null | undefined;
  timestampLt?: string | null | undefined;
  timestampLte?: string | null | undefined;
  triggerId?: number | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetEventsKeyFn({ assetId, extra, limit, namePattern, namePrefixPattern, offset, orderBy, partitionKey, partitionKeyRegexpPattern, sourceDagId, sourceMapIndex, sourceRunId, sourceTaskId, sourceTaskInstanceId, timestampGt, timestampGte, timestampLt, timestampLte, triggerId }), queryFn: () => AssetService.getAssetEvents({ assetId, extra, limit, namePattern, namePrefixPattern, offset, orderBy, partitionKey, partitionKeyRegexpPattern, sourceDagId, sourceMapIndex, sourceRunId, sourceTaskId, sourceTaskInstanceId, timestampGt, timestampGte, timestampLt, timestampLte, triggerId }) });
/**
* Get Asset Queued Events
* Get queued asset events for an asset.
* @param data The data for the request.
* @param data.assetId
* @param data.before
* @returns QueuedEventCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetQueuedEventsData = (queryClient: QueryClient, { assetId, before }: {
  assetId: number;
  before?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetQueuedEventsKeyFn({ assetId, before }), queryFn: () => AssetService.getAssetQueuedEvents({ assetId, before }) });
/**
* Get Asset
* Get an asset.
* @param data The data for the request.
* @param data.assetId
* @returns AssetResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetData = (queryClient: QueryClient, { assetId }: {
  assetId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetKeyFn({ assetId }), queryFn: () => AssetService.getAsset({ assetId }) });
/**
* Get Dag Asset Queued Events
* Get queued asset events for a Dag.
* @param data The data for the request.
* @param data.dagId
* @param data.before
* @returns QueuedEventCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetDagAssetQueuedEventsData = (queryClient: QueryClient, { before, dagId }: {
  before?: string | null | undefined;
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetDagAssetQueuedEventsKeyFn({ before, dagId }), queryFn: () => AssetService.getDagAssetQueuedEvents({ before, dagId }) });
/**
* Get Dag Asset Queued Event
* Get a queued asset event for a Dag.
* @param data The data for the request.
* @param data.dagId
* @param data.assetId
* @param data.before
* @returns QueuedEventResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetDagAssetQueuedEventData = (queryClient: QueryClient, { assetId, before, dagId }: {
  assetId: number;
  before?: string | null | undefined;
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetDagAssetQueuedEventKeyFn({ assetId, before, dagId }), queryFn: () => AssetService.getDagAssetQueuedEvent({ assetId, before, dagId }) });
/**
* Get Assets
* Get assets. Like the public endpoint, but also supports sorting by group and last asset event timestamp.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.namePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.namePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.uri Exact-match filter on the full asset URI. Compiles to an indexed equality comparison (``uri = ...``). Repeat the parameter (``?uri=a&uri=b``) to match multiple assets.
* @param data.uriPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `uri_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.uriPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.groupPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `group_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.groupPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagIds
* @param data.hasEvents Filter assets that have events
* @param data.onlyActive
* @param data.lastAssetEventTimestampGte
* @param data.lastAssetEventTimestampGt
* @param data.lastAssetEventTimestampLte
* @param data.lastAssetEventTimestampLt
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, name, uri, group, created_at, updated_at, last_asset_event_timestamp`
* @returns AssetCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetsUiData = (queryClient: QueryClient, { dagIds, groupPattern, groupPrefixPattern, hasEvents, lastAssetEventTimestampGt, lastAssetEventTimestampGte, lastAssetEventTimestampLt, lastAssetEventTimestampLte, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, uri, uriPattern, uriPrefixPattern }: {
  dagIds?: string[] | undefined;
  groupPattern?: string | null | undefined;
  groupPrefixPattern?: string | null | undefined;
  hasEvents?: boolean | null | undefined;
  lastAssetEventTimestampGt?: string | null | undefined;
  lastAssetEventTimestampGte?: string | null | undefined;
  lastAssetEventTimestampLt?: string | null | undefined;
  lastAssetEventTimestampLte?: string | null | undefined;
  limit?: number | undefined;
  namePattern?: string | null | undefined;
  namePrefixPattern?: string | null | undefined;
  offset?: number | undefined;
  onlyActive?: boolean | undefined;
  orderBy?: string[] | undefined;
  uri?: string[] | undefined;
  uriPattern?: string | null | undefined;
  uriPrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetsUiKeyFn({ dagIds, groupPattern, groupPrefixPattern, hasEvents, lastAssetEventTimestampGt, lastAssetEventTimestampGte, lastAssetEventTimestampLt, lastAssetEventTimestampLte, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, uri, uriPattern, uriPrefixPattern }), queryFn: () => AssetService.getAssetsUi({ dagIds, groupPattern, groupPrefixPattern, hasEvents, lastAssetEventTimestampGt, lastAssetEventTimestampGte, lastAssetEventTimestampLt, lastAssetEventTimestampLte, limit, namePattern, namePrefixPattern, offset, onlyActive, orderBy, uri, uriPattern, uriPrefixPattern }) });
/**
* Next Run Assets
* @param data The data for the request.
* @param data.dagId
* @returns NextRunAssetsResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceNextRunAssetsData = (queryClient: QueryClient, { dagId }: {
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceNextRunAssetsKeyFn({ dagId }), queryFn: () => AssetService.nextRunAssets({ dagId }) });
/**
* Get Asset Partitions
* Return the partition keys of an asset with the status of each.
* @param data The data for the request.
* @param data.assetId
* @param data.status
* @param data.partitionKeyPattern
* @param data.orderBy
* @param data.limit
* @param data.offset
* @returns AssetPartitionCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetServiceGetAssetPartitionsData = (queryClient: QueryClient, { assetId, limit, offset, orderBy, partitionKeyPattern, status }: {
  assetId: number;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string | undefined;
  partitionKeyPattern?: string | null | undefined;
  status?: ("materialized" | "in_progress" | "failed")[] | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetServiceGetAssetPartitionsKeyFn({ assetId, limit, offset, orderBy, partitionKeyPattern, status }), queryFn: () => AssetService.getAssetPartitions({ assetId, limit, offset, orderBy, partitionKeyPattern, status }) });
/**
* List Backfills
* List backfills.
*
* Leave out `dag_id` to list backfills across all Dags the user can read.
* @param data The data for the request.
* @param data.dagId
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id`
* @param data.fromDateGte
* @param data.fromDateGt
* @param data.fromDateLte
* @param data.fromDateLt
* @param data.toDateGte
* @param data.toDateGt
* @param data.toDateLte
* @param data.toDateLt
* @param data.createdAtGte
* @param data.createdAtGt
* @param data.createdAtLte
* @param data.createdAtLt
* @param data.completedAtGte
* @param data.completedAtGt
* @param data.completedAtLte
* @param data.completedAtLt
* @param data.maxActiveRunsGte
* @param data.maxActiveRunsGt
* @param data.maxActiveRunsLte
* @param data.maxActiveRunsLt
* @param data.durationGte Seconds from creation to completion. Backfills that have not completed have no duration and never match.
* @param data.durationGt Seconds from creation to completion. Backfills that have not completed have no duration and never match.
* @param data.durationLte Seconds from creation to completion. Backfills that have not completed have no duration and never match.
* @param data.durationLt Seconds from creation to completion. Backfills that have not completed have no duration and never match.
* @param data.reprocessBehavior
* @param data.active `true` returns backfills that have not completed yet, `false` returns completed or cancelled ones.
* @returns BackfillCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseBackfillServiceListBackfillsData = (queryClient: QueryClient, { active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }: {
  active?: boolean | null | undefined;
  completedAtGt?: string | null | undefined;
  completedAtGte?: string | null | undefined;
  completedAtLt?: string | null | undefined;
  completedAtLte?: string | null | undefined;
  createdAtGt?: string | null | undefined;
  createdAtGte?: string | null | undefined;
  createdAtLt?: string | null | undefined;
  createdAtLte?: string | null | undefined;
  dagId?: string | null | undefined;
  durationGt?: number | null | undefined;
  durationGte?: number | null | undefined;
  durationLt?: number | null | undefined;
  durationLte?: number | null | undefined;
  fromDateGt?: string | null | undefined;
  fromDateGte?: string | null | undefined;
  fromDateLt?: string | null | undefined;
  fromDateLte?: string | null | undefined;
  limit?: number | undefined;
  maxActiveRunsGt?: number | null | undefined;
  maxActiveRunsGte?: number | null | undefined;
  maxActiveRunsLt?: number | null | undefined;
  maxActiveRunsLte?: number | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  reprocessBehavior?: ReprocessBehavior | null | undefined;
  toDateGt?: string | null | undefined;
  toDateGte?: string | null | undefined;
  toDateLt?: string | null | undefined;
  toDateLte?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseBackfillServiceListBackfillsKeyFn({ active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }), queryFn: () => BackfillService.listBackfills({ active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }) });
/**
* Get Backfill
* @param data The data for the request.
* @param data.backfillId
* @returns BackfillResponse Successful Response
* @throws ApiError
*/
export const ensureUseBackfillServiceGetBackfillData = (queryClient: QueryClient, { backfillId }: {
  backfillId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseBackfillServiceGetBackfillKeyFn({ backfillId }), queryFn: () => BackfillService.getBackfill({ backfillId }) });
/**
* List Backfill Dag Runs
* List Dag runs associated with a backfill, including skipped slots.
* @param data The data for the request.
* @param data.backfillId
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, sort_ordinal`
* @returns BackfillDagRunCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseBackfillServiceListBackfillDagRunsData = (queryClient: QueryClient, { backfillId, limit, offset, orderBy }: {
  backfillId: number;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseBackfillServiceListBackfillDagRunsKeyFn({ backfillId, limit, offset, orderBy }), queryFn: () => BackfillService.listBackfillDagRuns({ backfillId, limit, offset, orderBy }) });
/**
* List Backfills Ui
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.fromDateGte
* @param data.fromDateGt
* @param data.fromDateLte
* @param data.fromDateLt
* @param data.toDateGte
* @param data.toDateGt
* @param data.toDateLte
* @param data.toDateLt
* @param data.createdAtGte
* @param data.createdAtGt
* @param data.createdAtLte
* @param data.createdAtLt
* @param data.completedAtGte
* @param data.completedAtGt
* @param data.completedAtLte
* @param data.completedAtLt
* @param data.maxActiveRunsGte
* @param data.maxActiveRunsGt
* @param data.maxActiveRunsLte
* @param data.maxActiveRunsLt
* @param data.durationGte
* @param data.durationGt
* @param data.durationLte
* @param data.durationLt
* @param data.reprocessBehavior
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id`
* @param data.dagId
* @param data.active
* @returns BackfillCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseBackfillServiceListBackfillsUiData = (queryClient: QueryClient, { active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }: {
  active?: boolean | null | undefined;
  completedAtGt?: string | null | undefined;
  completedAtGte?: string | null | undefined;
  completedAtLt?: string | null | undefined;
  completedAtLte?: string | null | undefined;
  createdAtGt?: string | null | undefined;
  createdAtGte?: string | null | undefined;
  createdAtLt?: string | null | undefined;
  createdAtLte?: string | null | undefined;
  dagId?: string | null | undefined;
  durationGt?: number | null | undefined;
  durationGte?: number | null | undefined;
  durationLt?: number | null | undefined;
  durationLte?: number | null | undefined;
  fromDateGt?: string | null | undefined;
  fromDateGte?: string | null | undefined;
  fromDateLt?: string | null | undefined;
  fromDateLte?: string | null | undefined;
  limit?: number | undefined;
  maxActiveRunsGt?: number | null | undefined;
  maxActiveRunsGte?: number | null | undefined;
  maxActiveRunsLt?: number | null | undefined;
  maxActiveRunsLte?: number | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  reprocessBehavior?: ReprocessBehavior | null | undefined;
  toDateGt?: string | null | undefined;
  toDateGte?: string | null | undefined;
  toDateLt?: string | null | undefined;
  toDateLte?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseBackfillServiceListBackfillsUiKeyFn({ active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }), queryFn: () => BackfillService.listBackfillsUi({ active, completedAtGt, completedAtGte, completedAtLt, completedAtLte, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, durationGt, durationGte, durationLt, durationLte, fromDateGt, fromDateGte, fromDateLt, fromDateLte, limit, maxActiveRunsGt, maxActiveRunsGte, maxActiveRunsLt, maxActiveRunsLte, offset, orderBy, reprocessBehavior, toDateGt, toDateGte, toDateLt, toDateLte }) });
/**
* Get Backfill Progress
* Return Dag run progress counts for a backfill, excluding skipped slots.
* @param data The data for the request.
* @param data.backfillId
* @returns BackfillProgressResponse Successful Response
* @throws ApiError
*/
export const ensureUseBackfillServiceGetBackfillProgressData = (queryClient: QueryClient, { backfillId }: {
  backfillId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseBackfillServiceGetBackfillProgressKeyFn({ backfillId }), queryFn: () => BackfillService.getBackfillProgress({ backfillId }) });
/**
* Get Connection
* Get a connection entry.
* @param data The data for the request.
* @param data.connectionId
* @returns ConnectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseConnectionServiceGetConnectionData = (queryClient: QueryClient, { connectionId }: {
  connectionId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseConnectionServiceGetConnectionKeyFn({ connectionId }), queryFn: () => ConnectionService.getConnection({ connectionId }) });
/**
* Get Connection Test
* Poll for the status of an enqueued connection test by its token (passed as a header).
* @param data The data for the request.
* @param data.airflowConnectionTestToken
* @returns AsyncConnectionTestResponse Successful Response
* @throws ApiError
*/
export const ensureUseConnectionServiceGetConnectionTestData = (queryClient: QueryClient, { airflowConnectionTestToken }: {
  airflowConnectionTestToken: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseConnectionServiceGetConnectionTestKeyFn({ airflowConnectionTestToken }), queryFn: () => ConnectionService.getConnectionTest({ airflowConnectionTestToken }) });
/**
* Get Connections
* Get all connection entries.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `conn_id, conn_type, description, host, port, id, team_name, connection_id`
* @param data.connectionIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `connection_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.connectionIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns ConnectionCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseConnectionServiceGetConnectionsData = (queryClient: QueryClient, { connectionIdPattern, connectionIdPrefixPattern, limit, offset, orderBy }: {
  connectionIdPattern?: string | null | undefined;
  connectionIdPrefixPattern?: string | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseConnectionServiceGetConnectionsKeyFn({ connectionIdPattern, connectionIdPrefixPattern, limit, offset, orderBy }), queryFn: () => ConnectionService.getConnections({ connectionIdPattern, connectionIdPrefixPattern, limit, offset, orderBy }) });
/**
* Hook Meta Data
* Retrieve information about available connection types (hook classes) and their parameters.
* @returns ConnectionHookMetaData Successful Response
* @throws ApiError
*/
export const ensureUseConnectionServiceHookMetaDataData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseConnectionServiceHookMetaDataKeyFn(), queryFn: () => ConnectionService.hookMetaData() });
/**
* Get Dag Run
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @returns DAGRunResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceGetDagRunData = (queryClient: QueryClient, { dagId, dagRunId }: {
  dagId: string;
  dagRunId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceGetDagRunKeyFn({ dagId, dagRunId }), queryFn: () => DagRunService.getDagRun({ dagId, dagRunId }) });
/**
* Get Dag Runs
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
* @param data The data for the request.
* @param data.dagId
* @param data.partitionDateGte Inclusive lower bound of the partition_date window, interpreted as a local calendar day in the Dag's timetable timezone. Runs from the start of this day onwards match.
* @param data.partitionDateLte Inclusive upper bound of the partition_date window, interpreted as a local calendar day in the Dag's timetable timezone. The whole day is included: runs up to the end of this day match.
* @param data.cursor Cursor for keyset-based pagination. Pass an empty string for the first page, then use ``next_cursor`` from the response. When ``cursor`` is provided, ``offset`` is ignored.
* @param data.limit
* @param data.offset
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.logicalDateGte
* @param data.logicalDateGt
* @param data.logicalDateLte
* @param data.logicalDateLt
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @param data.startTimeGte
* @param data.startTimeLt
* @param data.startWeekday Match any selected weekday. Sunday=0, Saturday=6.
* @param data.durationGte
* @param data.durationGt
* @param data.durationLte
* @param data.durationLt
* @param data.updatedAtGte
* @param data.updatedAtGt
* @param data.updatedAtLte
* @param data.updatedAtLt
* @param data.confContains
* @param data.runType
* @param data.state
* @param data.dagVersion
* @param data.bundleVersion
* @param data.teams
* @param data.tags
* @param data.tagsMatchMode
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, state, dag_id, run_id, logical_date, partition_date, run_after, start_date, end_date, updated_at, conf, duration, dag_run_id`
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.triggeringUserNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `triggering_user_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.triggeringUserNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.partitionKeyPattern Case-insensitive substring match (SQL `ILIKE`). Here `|` is matched literally, not as OR. Slower than `partition_key_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.partitionKeyPrefixPattern Case-sensitive, index-friendly prefix match. Here `|` is matched literally, not as OR. See "Filtering with pattern parameters".
* @param data.consumingAssetPattern Case-insensitive substring match against the consuming asset name or URI. Unlike the wildcard `*_pattern` parameters, `%` and `_` are matched literally, `|` is not an OR separator, and `~` does not match everything.
* @returns DAGRunCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceGetDagRunsData = (queryClient: QueryClient, { bundleVersion, confContains, consumingAssetPattern, cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagVersion, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, offset, orderBy, partitionDateGte, partitionDateLte, partitionKeyPattern, partitionKeyPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, startDateGt, startDateGte, startDateLt, startDateLte, startTimeGte, startTimeLt, startWeekday, state, tags, tagsMatchMode, teams, triggeringUserNamePattern, triggeringUserNamePrefixPattern, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte }: {
  bundleVersion?: string | null | undefined;
  confContains?: string | undefined;
  consumingAssetPattern?: string | null | undefined;
  cursor?: string | null | undefined;
  dagId: string;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  dagVersion?: number[] | undefined;
  durationGt?: number | null | undefined;
  durationGte?: number | null | undefined;
  durationLt?: number | null | undefined;
  durationLte?: number | null | undefined;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  limit?: number | undefined;
  logicalDateGt?: string | null | undefined;
  logicalDateGte?: string | null | undefined;
  logicalDateLt?: string | null | undefined;
  logicalDateLte?: string | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  partitionDateGte?: string | null | undefined;
  partitionDateLte?: string | null | undefined;
  partitionKeyPattern?: string | null | undefined;
  partitionKeyPrefixPattern?: string | null | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  runType?: string[] | undefined;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
  startTimeGte?: string | null | undefined;
  startTimeLt?: string | null | undefined;
  startWeekday?: number[] | null | undefined;
  state?: string[] | undefined;
  tags?: string[] | undefined;
  tagsMatchMode?: "any" | "all" | null | undefined;
  teams?: string[] | undefined;
  triggeringUserNamePattern?: string | null | undefined;
  triggeringUserNamePrefixPattern?: string | null | undefined;
  updatedAtGt?: string | null | undefined;
  updatedAtGte?: string | null | undefined;
  updatedAtLt?: string | null | undefined;
  updatedAtLte?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceGetDagRunsKeyFn({ bundleVersion, confContains, consumingAssetPattern, cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagVersion, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, offset, orderBy, partitionDateGte, partitionDateLte, partitionKeyPattern, partitionKeyPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, startDateGt, startDateGte, startDateLt, startDateLte, startTimeGte, startTimeLt, startWeekday, state, tags, tagsMatchMode, teams, triggeringUserNamePattern, triggeringUserNamePrefixPattern, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte }), queryFn: () => DagRunService.getDagRuns({ bundleVersion, confContains, consumingAssetPattern, cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagVersion, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, offset, orderBy, partitionDateGte, partitionDateLte, partitionKeyPattern, partitionKeyPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, startDateGt, startDateGte, startDateLt, startDateLte, startTimeGte, startTimeLt, startWeekday, state, tags, tagsMatchMode, teams, triggeringUserNamePattern, triggeringUserNamePrefixPattern, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte }) });
/**
* Get Upstream Asset Events
* If dag run is asset-triggered, return the asset events that triggered it.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @returns AssetEventCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceGetUpstreamAssetEventsData = (queryClient: QueryClient, { dagId, dagRunId }: {
  dagId: string;
  dagRunId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceGetUpstreamAssetEventsKeyFn({ dagId, dagRunId }), queryFn: () => DagRunService.getUpstreamAssetEvents({ dagId, dagRunId }) });
/**
* Experimental: Wait for a dag run to complete, and return task results if requested.
* 🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.interval Seconds to wait between dag run state checks
* @param data.result Collect result XCom from task. Can be set multiple times. If unset, return value of the return task as specified in the dag (in present) is returned by default.
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceWaitDagRunUntilFinishedData = (queryClient: QueryClient, { dagId, dagRunId, interval, result }: {
  dagId: string;
  dagRunId: string;
  interval: number;
  result?: string[] | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceWaitDagRunUntilFinishedKeyFn({ dagId, dagRunId, interval, result }), queryFn: () => DagRunService.waitDagRunUntilFinished({ dagId, dagRunId, interval, result }) });
/**
* Get Dag Run Stats
* Get duration statistics for a DAG based on its historical completed runs.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @returns DagRunStatsResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceGetDagRunStatsData = (queryClient: QueryClient, { dagId, dagRunId }: {
  dagId: string;
  dagRunId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceGetDagRunStatsKeyFn({ dagId, dagRunId }), queryFn: () => DagRunService.getDagRunStats({ dagId, dagRunId }) });
/**
* Get Execution
* List a Dag run's live task instances with the region structure that locates them.
*
* Supplying ``try_number`` selects the tries with that number instead, including archived
* ones. Use ``region_id``, ``region_index`` and ``try_number`` for exact links.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.regionId
* @param data.regionIndex
* @param data.tryNumber
* @param data.limit
* @param data.offset
* @returns ExecutionCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagRunServiceGetExecutionData = (queryClient: QueryClient, { dagId, dagRunId, limit, offset, regionId, regionIndex, taskId, tryNumber }: {
  dagId: string;
  dagRunId: string;
  limit?: number | undefined;
  offset?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId?: string | null | undefined;
  tryNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagRunServiceGetExecutionKeyFn({ dagId, dagRunId, limit, offset, regionId, regionIndex, taskId, tryNumber }), queryFn: () => DagRunService.getExecution({ dagId, dagRunId, limit, offset, regionId, regionIndex, taskId, tryNumber }) });
/**
* Experimental: Wait for a dag run to complete, and return task results if requested.
* 🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.interval Seconds to wait between dag run state checks
* @param data.result Collect result XCom from task. Can be set multiple times. If unset, return value of the return task as specified in the dag (in present) is returned by default.
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseExperimentalServiceWaitDagRunUntilFinishedData = (queryClient: QueryClient, { dagId, dagRunId, interval, result }: {
  dagId: string;
  dagRunId: string;
  interval: number;
  result?: string[] | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseExperimentalServiceWaitDagRunUntilFinishedKeyFn({ dagId, dagRunId, interval, result }), queryFn: () => ExperimentalService.waitDagRunUntilFinished({ dagId, dagRunId, interval, result }) });
/**
* Experimental: Compare what two stored versions of a Dag currently hold.
* 🚧 This is an experimental endpoint and may change or be removed without notice.
*
* Reports observed state — what the two stored versions currently hold — not why a version was created. Version access returns the changed structure with identifying path components masked; the raw values behind those changes, and the paths that name them, are disclosed only to a caller who may also read the Dag's code.
* @param data The data for the request.
* @param data.dagId
* @param data.baseVersionNumber Version to compare from.
* @param data.targetVersionNumber Version to compare to.
* @param data.maxChanges Largest number of records `changes` may hold. A repeat of a path already recorded does not count towards it, and `truncated` says whether the bound dropped anything.
* @returns DagVersionDiffResponse Successful Response
* @throws ApiError
*/
export const ensureUseExperimentalServiceGetDagVersionDiffData = (queryClient: QueryClient, { baseVersionNumber, dagId, maxChanges, targetVersionNumber }: {
  baseVersionNumber: number;
  dagId: string;
  maxChanges?: number | undefined;
  targetVersionNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseExperimentalServiceGetDagVersionDiffKeyFn({ baseVersionNumber, dagId, maxChanges, targetVersionNumber }), queryFn: () => ExperimentalService.getDagVersionDiff({ baseVersionNumber, dagId, maxChanges, targetVersionNumber }) });
/**
* Get Dag Source
* Get source code using file token.
* @param data The data for the request.
* @param data.dagId
* @param data.versionNumber
* @param data.accept
* @returns DAGSourceResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagSourceServiceGetDagSourceData = (queryClient: QueryClient, { accept, dagId, versionNumber }: {
  accept?: "application/json" | "text/plain" | "*/*" | undefined;
  dagId: string;
  versionNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagSourceServiceGetDagSourceKeyFn({ accept, dagId, versionNumber }), queryFn: () => DagSourceService.getDagSource({ accept, dagId, versionNumber }) });
/**
* Get Dag Bundles
* List the Dag bundles Airflow knows about.
*
* Reports the version of each bundle Airflow currently holds and when a Dag processor last
* refreshed it, so whoever deployed the code can tell whether it has been picked up yet.
*
* Needs ``AccessView.DAG_BUNDLES``. In a multi-team deployment it is checked against each
* bundle's team, and bundles of a team the caller cannot see are left out.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `name, version, last_refreshed, active`
* @returns DagBundleCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagBundleServiceGetDagBundlesData = (queryClient: QueryClient, { limit, offset, orderBy }: {
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagBundleServiceGetDagBundlesKeyFn({ limit, offset, orderBy }), queryFn: () => DagBundleService.getDagBundles({ limit, offset, orderBy }) });
/**
* Get Dag Bundle
* Get a Dag bundle.
* @param data The data for the request.
* @param data.bundleName
* @returns DagBundleDetailResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagBundleServiceGetDagBundleData = (queryClient: QueryClient, { bundleName }: {
  bundleName: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagBundleServiceGetDagBundleKeyFn({ bundleName }), queryFn: () => DagBundleService.getDagBundle({ bundleName }) });
/**
* Get Dag Bundle Files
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
* @param data The data for the request.
* @param data.bundleName
* @param data.limit
* @param data.offset
* @returns DagBundleFileCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagBundleServiceGetDagBundleFilesData = (queryClient: QueryClient, { bundleName, limit, offset }: {
  bundleName: string;
  limit?: number | undefined;
  offset?: number | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagBundleServiceGetDagBundleFilesKeyFn({ bundleName, limit, offset }), queryFn: () => DagBundleService.getDagBundleFiles({ bundleName, limit, offset }) });
/**
* Get Dag Bundle Count
* Count the Dag bundles holding a Dag or an import error the caller may read.
*
* Readable by anyone who can read Dags, unlike ``GET /dagBundles``, so the UI can tell whether a
* bundle name is worth showing next to an import error. Stale Dags count, and so do import errors
* in files that never registered a Dag, which ``GET /importErrors`` shows to holders of
* ``AccessView.IMPORT_ERRORS_ALL``: a bundle whose files all fail to import is where the name
* matters most.
* @returns DagBundleCountResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagBundleServiceGetDagBundleCountData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseDagBundleServiceGetDagBundleCountKeyFn(), queryFn: () => DagBundleService.getDagBundleCount() });
/**
* Get Dag Stats
* Get Dag statistics.
* @param data The data for the request.
* @param data.dagIds
* @returns DagStatsCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagStatsServiceGetDagStatsData = (queryClient: QueryClient, { dagIds }: {
  dagIds?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagStatsServiceGetDagStatsKeyFn({ dagIds }), queryFn: () => DagStatsService.getDagStats({ dagIds }) });
/**
* Get Config
* @param data The data for the request.
* @param data.section
* @param data.accept
* @returns Config Successful Response
* @throws ApiError
*/
export const ensureUseConfigServiceGetConfigData = (queryClient: QueryClient, { accept, section }: {
  accept?: "application/json" | "text/plain" | "*/*" | undefined;
  section?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseConfigServiceGetConfigKeyFn({ accept, section }), queryFn: () => ConfigService.getConfig({ accept, section }) });
/**
* Get Config Value
* @param data The data for the request.
* @param data.section
* @param data.option
* @param data.accept
* @returns Config Successful Response
* @throws ApiError
*/
export const ensureUseConfigServiceGetConfigValueData = (queryClient: QueryClient, { accept, option, section }: {
  accept?: "application/json" | "text/plain" | "*/*" | undefined;
  option: string;
  section: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseConfigServiceGetConfigValueKeyFn({ accept, option, section }), queryFn: () => ConfigService.getConfigValue({ accept, option, section }) });
/**
* Get Configs
* Get configs for UI.
* @returns ConfigResponse Successful Response
* @throws ApiError
*/
export const ensureUseConfigServiceGetConfigsData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseConfigServiceGetConfigsKeyFn(), queryFn: () => ConfigService.getConfigs() });
/**
* List Dag Warnings
* Get a list of Dag warnings.
*
* Some warnings are computed for a whole Dag file rather than for a single Dag.
* Their message is replaced with a placeholder when the file also defines Dags the user cannot read.
* @param data The data for the request.
* @param data.dagId
* @param data.warningType
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `dag_id, warning_type, message, timestamp`
* @returns DAGWarningCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagWarningServiceListDagWarningsData = (queryClient: QueryClient, { dagId, limit, offset, orderBy, warningType }: {
  dagId?: string | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  warningType?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagWarningServiceListDagWarningsKeyFn({ dagId, limit, offset, orderBy, warningType }), queryFn: () => DagWarningService.listDagWarnings({ dagId, limit, offset, orderBy, warningType }) });
/**
* Get Dags
* Get all Dags.
* @param data The data for the request.
* @param data.isScheduled Filter Dags by whether their timetable can create scheduled runs.
* @param data.limit
* @param data.offset
* @param data.tags
* @param data.tagsMatchMode
* @param data.owners
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagDisplayNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_display_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagDisplayNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.excludeStale
* @param data.paused
* @param data.hasImportErrors Filter Dags by having import errors. Only Dags that have been successfully loaded before will be returned.
* @param data.lastDagRunState
* @param data.bundleName
* @param data.bundleVersion
* @param data.hasAssetSchedule Filter Dags with asset-based scheduling
* @param data.assetDependency Filter Dags by asset dependency (name or URI)
* @param data.dagRunStartDateGte
* @param data.dagRunStartDateGt
* @param data.dagRunStartDateLte
* @param data.dagRunStartDateLt
* @param data.dagRunEndDateGte
* @param data.dagRunEndDateGt
* @param data.dagRunEndDateLte
* @param data.dagRunEndDateLt
* @param data.dagRunState
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `dag_id, dag_display_name, next_dagrun, last_run_state, last_run_start_date`
* @param data.isFavorite
* @param data.timetableType
* @returns DAGCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagsData = (queryClient: QueryClient, { assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagRunEndDateGt, dagRunEndDateGte, dagRunEndDateLt, dagRunEndDateLte, dagRunStartDateGt, dagRunStartDateGte, dagRunStartDateLt, dagRunStartDateLte, dagRunState, excludeStale, hasAssetSchedule, hasImportErrors, isFavorite, isScheduled, lastDagRunState, limit, offset, orderBy, owners, paused, tags, tagsMatchMode, timetableType }: {
  assetDependency?: string | null | undefined;
  bundleName?: string | null | undefined;
  bundleVersion?: string | null | undefined;
  dagDisplayNamePattern?: string | null | undefined;
  dagDisplayNamePrefixPattern?: string | null | undefined;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  dagRunEndDateGt?: string | null | undefined;
  dagRunEndDateGte?: string | null | undefined;
  dagRunEndDateLt?: string | null | undefined;
  dagRunEndDateLte?: string | null | undefined;
  dagRunStartDateGt?: string | null | undefined;
  dagRunStartDateGte?: string | null | undefined;
  dagRunStartDateLt?: string | null | undefined;
  dagRunStartDateLte?: string | null | undefined;
  dagRunState?: string[] | undefined;
  excludeStale?: boolean | undefined;
  hasAssetSchedule?: boolean | null | undefined;
  hasImportErrors?: boolean | null | undefined;
  isFavorite?: boolean | null | undefined;
  isScheduled?: boolean | null | undefined;
  lastDagRunState?: DagRunState | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  owners?: string[] | undefined;
  paused?: boolean | null | undefined;
  tags?: string[] | undefined;
  tagsMatchMode?: "any" | "all" | null | undefined;
  timetableType?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagsKeyFn({ assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagRunEndDateGt, dagRunEndDateGte, dagRunEndDateLt, dagRunEndDateLte, dagRunStartDateGt, dagRunStartDateGte, dagRunStartDateLt, dagRunStartDateLte, dagRunState, excludeStale, hasAssetSchedule, hasImportErrors, isFavorite, isScheduled, lastDagRunState, limit, offset, orderBy, owners, paused, tags, tagsMatchMode, timetableType }), queryFn: () => DagService.getDags({ assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagRunEndDateGt, dagRunEndDateGte, dagRunEndDateLt, dagRunEndDateLte, dagRunStartDateGt, dagRunStartDateGte, dagRunStartDateLt, dagRunStartDateLte, dagRunState, excludeStale, hasAssetSchedule, hasImportErrors, isFavorite, isScheduled, lastDagRunState, limit, offset, orderBy, owners, paused, tags, tagsMatchMode, timetableType }) });
/**
* Get Dag
* Get basic information about a Dag.
* @param data The data for the request.
* @param data.dagId
* @returns DAGResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagData = (queryClient: QueryClient, { dagId }: {
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagKeyFn({ dagId }), queryFn: () => DagService.getDag({ dagId }) });
/**
* Get Dag Details
* Get details of Dag.
* @param data The data for the request.
* @param data.dagId
* @returns DAGDetailsResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagDetailsData = (queryClient: QueryClient, { dagId }: {
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagDetailsKeyFn({ dagId }), queryFn: () => DagService.getDagDetails({ dagId }) });
/**
* Get Dag Tags
* Get all Dag tags.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `name`
* @param data.tagNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `tag_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.tagNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns DAGTagCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagTagsData = (queryClient: QueryClient, { limit, offset, orderBy, tagNamePattern, tagNamePrefixPattern }: {
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  tagNamePattern?: string | null | undefined;
  tagNamePrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagTagsKeyFn({ limit, offset, orderBy, tagNamePattern, tagNamePrefixPattern }), queryFn: () => DagService.getDagTags({ limit, offset, orderBy, tagNamePattern, tagNamePrefixPattern }) });
/**
* Get Dags
* Get Dags with recent DagRun.
* @param data The data for the request.
* @param data.dagRunsLimit
* @param data.limit
* @param data.offset
* @param data.tags
* @param data.tagsMatchMode
* @param data.owners
* @param data.teams
* @param data.dagIds
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagDisplayNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_display_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagDisplayNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.excludeStale
* @param data.paused
* @param data.schedulingState
* @param data.hasImportErrors Filter Dags by having import errors. Only Dags that have been successfully loaded before will be returned.
* @param data.lastDagRunState
* @param data.dagRunState Filter Dags that have any DagRun in the given state.
* @param data.dagRunStateWithinHours Only match DagRuns whose run_after falls within the last given hours. Ignored unless dag_run_state is set.
* @param data.bundleName
* @param data.bundleVersion
* @param data.relativeFilelocPrefix Filter Dags by the folder (directory of ``relative_fileloc``) they live in. Matches the given folder and all of its subfolders.
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `dag_id, dag_display_name, next_dagrun, last_run_state, last_run_start_date, last_run_run_after`
* @param data.isFavorite
* @param data.hasAssetSchedule Filter Dags with asset-based scheduling
* @param data.assetDependency Filter Dags by asset dependency (name or URI)
* @param data.timetableType
* @param data.hasPendingActions
* @returns DAGWithLatestDagRunsCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagsUiData = (queryClient: QueryClient, { assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagIds, dagRunsLimit, dagRunState, dagRunStateWithinHours, excludeStale, hasAssetSchedule, hasImportErrors, hasPendingActions, isFavorite, lastDagRunState, limit, offset, orderBy, owners, paused, relativeFilelocPrefix, schedulingState, tags, tagsMatchMode, teams, timetableType }: {
  assetDependency?: string | null | undefined;
  bundleName?: string | null | undefined;
  bundleVersion?: string | null | undefined;
  dagDisplayNamePattern?: string | null | undefined;
  dagDisplayNamePrefixPattern?: string | null | undefined;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  dagIds?: string[] | null | undefined;
  dagRunsLimit?: number | undefined;
  dagRunState?: DagRunState | null | undefined;
  dagRunStateWithinHours?: number | null | undefined;
  excludeStale?: boolean | undefined;
  hasAssetSchedule?: boolean | null | undefined;
  hasImportErrors?: boolean | null | undefined;
  hasPendingActions?: boolean | null | undefined;
  isFavorite?: boolean | null | undefined;
  lastDagRunState?: DagRunState | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  owners?: string[] | undefined;
  paused?: boolean | null | undefined;
  relativeFilelocPrefix?: string | null | undefined;
  schedulingState?: DagSchedulingState | null | undefined;
  tags?: string[] | undefined;
  tagsMatchMode?: "any" | "all" | null | undefined;
  teams?: string[] | undefined;
  timetableType?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagsUiKeyFn({ assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagIds, dagRunsLimit, dagRunState, dagRunStateWithinHours, excludeStale, hasAssetSchedule, hasImportErrors, hasPendingActions, isFavorite, lastDagRunState, limit, offset, orderBy, owners, paused, relativeFilelocPrefix, schedulingState, tags, tagsMatchMode, teams, timetableType }), queryFn: () => DagService.getDagsUi({ assetDependency, bundleName, bundleVersion, dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagIdPattern, dagIdPrefixPattern, dagIds, dagRunsLimit, dagRunState, dagRunStateWithinHours, excludeStale, hasAssetSchedule, hasImportErrors, hasPendingActions, isFavorite, lastDagRunState, limit, offset, orderBy, owners, paused, relativeFilelocPrefix, schedulingState, tags, tagsMatchMode, teams, timetableType }) });
/**
* Get Dag Timetable Types
* Get timetable types used by readable Dags.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.timetableTypePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns DagTimetableTypeCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagTimetableTypesUiData = (queryClient: QueryClient, { limit, offset, timetableTypePrefixPattern }: {
  limit?: number | undefined;
  offset?: number | undefined;
  timetableTypePrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagTimetableTypesUiKeyFn({ limit, offset, timetableTypePrefixPattern }), queryFn: () => DagService.getDagTimetableTypesUi({ limit, offset, timetableTypePrefixPattern }) });
/**
* Get Dag Folders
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
* @returns DagFolderCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagFoldersData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagFoldersKeyFn(), queryFn: () => DagService.getDagFolders() });
/**
* Get Latest Run Info
* Get latest run.
* @param data The data for the request.
* @param data.dagId
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetLatestRunInfoData = (queryClient: QueryClient, { dagId }: {
  dagId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetLatestRunInfoKeyFn({ dagId }), queryFn: () => DagService.getLatestRunInfo({ dagId }) });
/**
* Get Dag Run State Counts
* Return per-Dag DagRun state counts (zero-filled) for the Dag list page.
* @param data The data for the request.
* @param data.dagIds
* @returns DAGsRunStateCountsCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetDagRunStateCountsUiData = (queryClient: QueryClient, { dagIds }: {
  dagIds: string[];
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetDagRunStateCountsUiKeyFn({ dagIds }), queryFn: () => DagService.getDagRunStateCountsUi({ dagIds }) });
/**
* Get Recent Task Instance State Counts
* Return recent task-instance state counts for the Dags of the given runs, for the Dag list page.
*
* Like the Airflow 2 "Recent Tasks" column, a Dag's counts cover all of its running Dag
* runs, or its latest run when none is running.
*
* The Dag list response already carries the latest run of each Dag, so the caller passes
* those run ids straight in. Deriving the latest run again here would mean an
* ``ORDER BY run_after DESC LIMIT 1`` per Dag, which has no supporting index and degrades
* badly once a Dag has many runs. Runs the caller may not read are dropped.
* @param data The data for the request.
* @param data.dagRunIds
* @returns DAGsRecentTaskInstanceStateCountsCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagServiceGetRecentTaskInstanceStateCountsUiData = (queryClient: QueryClient, { dagRunIds }: {
  dagRunIds: number[];
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagServiceGetRecentTaskInstanceStateCountsUiKeyFn({ dagRunIds }), queryFn: () => DagService.getRecentTaskInstanceStateCountsUi({ dagRunIds }) });
/**
* Get Event Log
* @param data The data for the request.
* @param data.eventLogId
* @returns EventLogResponse Successful Response
* @throws ApiError
*/
export const ensureUseEventLogServiceGetEventLogData = (queryClient: QueryClient, { eventLogId }: {
  eventLogId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseEventLogServiceGetEventLogKeyFn({ eventLogId }), queryFn: () => EventLogService.getEventLog({ eventLogId }) });
/**
* Get Event Logs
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
* @param data The data for the request.
* @param data.regionId
* @param data.regionIndex
* @param data.cursor Cursor for keyset-based pagination. Pass an empty string for the first page, then use ``next_cursor`` from the response. When ``cursor`` is provided, ``offset`` is ignored.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, dttm, dag_id, task_id, run_id, event, logical_date, owner, owner_display_name, extra, when, event_log_id`
* @param data.dagId
* @param data.taskId
* @param data.taskInstanceId
* @param data.runId
* @param data.mapIndex
* @param data.tryNumber
* @param data.owner
* @param data.event
* @param data.excludedEvents
* @param data.includedEvents
* @param data.before
* @param data.after
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.taskIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `task_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.ownerPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `owner_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.ownerDisplayNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `owner_display_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.eventPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `event_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.taskIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.ownerPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.ownerDisplayNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.eventPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.teams
* @returns EventLogCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseEventLogServiceGetEventLogsData = (queryClient: QueryClient, { after, before, cursor, dagId, dagIdPattern, dagIdPrefixPattern, event, eventPattern, eventPrefixPattern, excludedEvents, includedEvents, limit, mapIndex, offset, orderBy, owner, ownerDisplayNamePattern, ownerDisplayNamePrefixPattern, ownerPattern, ownerPrefixPattern, regionId, regionIndex, runId, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, taskInstanceId, teams, tryNumber }: {
  after?: string | null | undefined;
  before?: string | null | undefined;
  cursor?: string | null | undefined;
  dagId?: string | null | undefined;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  event?: string | null | undefined;
  eventPattern?: string | null | undefined;
  eventPrefixPattern?: string | null | undefined;
  excludedEvents?: string[] | null | undefined;
  includedEvents?: string[] | null | undefined;
  limit?: number | undefined;
  mapIndex?: number | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  owner?: string | null | undefined;
  ownerDisplayNamePattern?: string | null | undefined;
  ownerDisplayNamePrefixPattern?: string | null | undefined;
  ownerPattern?: string | null | undefined;
  ownerPrefixPattern?: string | null | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  runId?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  taskId?: string | null | undefined;
  taskIdPattern?: string | null | undefined;
  taskIdPrefixPattern?: string | null | undefined;
  taskInstanceId?: string | null | undefined;
  teams?: string[] | undefined;
  tryNumber?: number | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseEventLogServiceGetEventLogsKeyFn({ after, before, cursor, dagId, dagIdPattern, dagIdPrefixPattern, event, eventPattern, eventPrefixPattern, excludedEvents, includedEvents, limit, mapIndex, offset, orderBy, owner, ownerDisplayNamePattern, ownerDisplayNamePrefixPattern, ownerPattern, ownerPrefixPattern, regionId, regionIndex, runId, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, taskInstanceId, teams, tryNumber }), queryFn: () => EventLogService.getEventLogs({ after, before, cursor, dagId, dagIdPattern, dagIdPrefixPattern, event, eventPattern, eventPrefixPattern, excludedEvents, includedEvents, limit, mapIndex, offset, orderBy, owner, ownerDisplayNamePattern, ownerDisplayNamePrefixPattern, ownerPattern, ownerPrefixPattern, regionId, regionIndex, runId, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, taskInstanceId, teams, tryNumber }) });
/**
* Get Extra Links
* Get extra links for task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.tryNumber
* @returns ExtraLinkCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseExtraLinksServiceGetExtraLinksData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  tryNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseExtraLinksServiceGetExtraLinksKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }), queryFn: () => ExtraLinksService.getExtraLinks({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }) });
/**
* Get Extra Links
* Get extra links for task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.tryNumber
* @returns ExtraLinkCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetExtraLinksData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  tryNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetExtraLinksKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }), queryFn: () => TaskInstanceService.getExtraLinks({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }) });
/**
* Get Task Instance
* Get task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstanceData = (queryClient: QueryClient, { dagId, dagRunId, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstanceKeyFn({ dagId, dagRunId, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getTaskInstance({ dagId, dagRunId, regionId, regionIndex, taskId }) });
/**
* Get Mapped Task Instances
* Get list of mapped task instances.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.regionId
* @param data.regionIndex
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.logicalDateGte
* @param data.logicalDateGt
* @param data.logicalDateLte
* @param data.logicalDateLt
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @param data.updatedAtGte
* @param data.updatedAtGt
* @param data.updatedAtLte
* @param data.updatedAtLt
* @param data.durationGte
* @param data.durationGt
* @param data.durationLte
* @param data.durationLt
* @param data.state
* @param data.pool
* @param data.poolNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `pool_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.poolNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.queue
* @param data.queueNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `queue_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.queueNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.executor
* @param data.versionNumber
* @param data.tryNumber
* @param data.operator
* @param data.operatorNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `operator_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.operatorNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.mapIndex
* @param data.renderedMapIndexPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `rendered_map_index_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.renderedMapIndexPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, state, duration, start_date, end_date, map_index, try_number, logical_date, run_after, data_interval_start, data_interval_end, rendered_map_index, operator`
* @returns TaskInstanceCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetMappedTaskInstancesData = (queryClient: QueryClient, { dagId, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, startDateGt, startDateGte, startDateLt, startDateLte, state, taskId, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }: {
  dagId: string;
  dagRunId: string;
  durationGt?: number | null | undefined;
  durationGte?: number | null | undefined;
  durationLt?: number | null | undefined;
  durationLte?: number | null | undefined;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  executor?: string[] | undefined;
  limit?: number | undefined;
  logicalDateGt?: string | null | undefined;
  logicalDateGte?: string | null | undefined;
  logicalDateLt?: string | null | undefined;
  logicalDateLte?: string | null | undefined;
  mapIndex?: number[] | undefined;
  offset?: number | undefined;
  operator?: string[] | undefined;
  operatorNamePattern?: string | null | undefined;
  operatorNamePrefixPattern?: string | null | undefined;
  orderBy?: string[] | undefined;
  pool?: string[] | undefined;
  poolNamePattern?: string | null | undefined;
  poolNamePrefixPattern?: string | null | undefined;
  queue?: string[] | undefined;
  queueNamePattern?: string | null | undefined;
  queueNamePrefixPattern?: string | null | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  renderedMapIndexPattern?: string | null | undefined;
  renderedMapIndexPrefixPattern?: string | null | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
  state?: string[] | undefined;
  taskId: string;
  tryNumber?: number[] | undefined;
  updatedAtGt?: string | null | undefined;
  updatedAtGte?: string | null | undefined;
  updatedAtLt?: string | null | undefined;
  updatedAtLte?: string | null | undefined;
  versionNumber?: number[] | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetMappedTaskInstancesKeyFn({ dagId, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, startDateGt, startDateGte, startDateLt, startDateLte, state, taskId, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }), queryFn: () => TaskInstanceService.getMappedTaskInstances({ dagId, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, startDateGt, startDateGte, startDateLt, startDateLte, state, taskId, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }) });
/**
* Get Task Instance Dependencies
* Get dependencies blocking task from getting scheduled.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskDependencyCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstanceDependenciesByMapIndexData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstanceDependenciesByMapIndexKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getTaskInstanceDependenciesByMapIndex({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Task Instance Dependencies
* Get dependencies blocking task from getting scheduled.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskDependencyCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstanceDependenciesData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstanceDependenciesKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getTaskInstanceDependencies({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Task Instance Tries
* Get list of task instances history.
*
* Tries recorded before the task had regions are not included once it has them.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceHistoryCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstanceTriesData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstanceTriesKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getTaskInstanceTries({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Mapped Task Instance Tries
* Get list of task instances history for a mapped task instance.
*
* Tries recorded before the task had regions are not included once it has them.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceHistoryCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetMappedTaskInstanceTriesData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetMappedTaskInstanceTriesKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getMappedTaskInstanceTries({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Mapped Task Instance
* Get task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetMappedTaskInstanceData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetMappedTaskInstanceKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getMappedTaskInstance({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Task Instances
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
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.regionId
* @param data.regionIndex
* @param data.loopId Task group id of a loop; matches every instance it produced.
* @param data.iteration Narrow ``loop_id`` to a single pass of that loop. Iterations count from one.
* @param data.cursor Cursor for keyset-based pagination. Pass an empty string for the first page, then use ``next_cursor`` from the response. When ``cursor`` is provided, ``offset`` is ignored.
* @param data.taskId
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.logicalDateGte
* @param data.logicalDateGt
* @param data.logicalDateLte
* @param data.logicalDateLt
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @param data.updatedAtGte
* @param data.updatedAtGt
* @param data.updatedAtLte
* @param data.updatedAtLt
* @param data.durationGte
* @param data.durationGt
* @param data.durationLte
* @param data.durationLt
* @param data.taskDisplayNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `task_display_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.taskDisplayNamePrefixPattern Case-sensitive prefix match on task display name (`_task_display_property_value` else `task_id`). Index-friendly alternative to `task_display_name_pattern`; on large databases combine with `dag_id_prefix_pattern` (or a specific Dag in the path) so composite indexes apply. See "Filtering with pattern parameters".
* @param data.taskGroupId Filter by exact task group ID. Returns all tasks within the specified task group.
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.state
* @param data.pool
* @param data.poolNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `pool_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.poolNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.queue
* @param data.queueNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `queue_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.queueNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.executor
* @param data.versionNumber
* @param data.teams
* @param data.tryNumber
* @param data.operator
* @param data.operatorNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `operator_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.operatorNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.mapIndex
* @param data.renderedMapIndexPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `rendered_map_index_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.renderedMapIndexPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, state, duration, start_date, end_date, map_index, try_number, logical_date, run_after, data_interval_start, data_interval_end, rendered_map_index, operator`
* @returns TaskInstanceCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstancesData = (queryClient: QueryClient, { cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, iteration, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, loopId, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, startDateGt, startDateGte, startDateLt, startDateLte, state, taskDisplayNamePattern, taskDisplayNamePrefixPattern, taskGroupId, taskId, teams, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }: {
  cursor?: string | null | undefined;
  dagId: string;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  dagRunId: string;
  durationGt?: number | null | undefined;
  durationGte?: number | null | undefined;
  durationLt?: number | null | undefined;
  durationLte?: number | null | undefined;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  executor?: string[] | undefined;
  iteration?: number | null | undefined;
  limit?: number | undefined;
  logicalDateGt?: string | null | undefined;
  logicalDateGte?: string | null | undefined;
  logicalDateLt?: string | null | undefined;
  logicalDateLte?: string | null | undefined;
  loopId?: string | null | undefined;
  mapIndex?: number[] | undefined;
  offset?: number | undefined;
  operator?: string[] | undefined;
  operatorNamePattern?: string | null | undefined;
  operatorNamePrefixPattern?: string | null | undefined;
  orderBy?: string[] | undefined;
  pool?: string[] | undefined;
  poolNamePattern?: string | null | undefined;
  poolNamePrefixPattern?: string | null | undefined;
  queue?: string[] | undefined;
  queueNamePattern?: string | null | undefined;
  queueNamePrefixPattern?: string | null | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  renderedMapIndexPattern?: string | null | undefined;
  renderedMapIndexPrefixPattern?: string | null | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
  state?: string[] | undefined;
  taskDisplayNamePattern?: string | null | undefined;
  taskDisplayNamePrefixPattern?: string | null | undefined;
  taskGroupId?: string | null | undefined;
  taskId?: string | null | undefined;
  teams?: string[] | undefined;
  tryNumber?: number[] | undefined;
  updatedAtGt?: string | null | undefined;
  updatedAtGte?: string | null | undefined;
  updatedAtLt?: string | null | undefined;
  updatedAtLte?: string | null | undefined;
  versionNumber?: number[] | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstancesKeyFn({ cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, iteration, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, loopId, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, startDateGt, startDateGte, startDateLt, startDateLte, state, taskDisplayNamePattern, taskDisplayNamePrefixPattern, taskGroupId, taskId, teams, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }), queryFn: () => TaskInstanceService.getTaskInstances({ cursor, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, durationGt, durationGte, durationLt, durationLte, endDateGt, endDateGte, endDateLt, endDateLte, executor, iteration, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, loopId, mapIndex, offset, operator, operatorNamePattern, operatorNamePrefixPattern, orderBy, pool, poolNamePattern, poolNamePrefixPattern, queue, queueNamePattern, queueNamePrefixPattern, regionId, regionIndex, renderedMapIndexPattern, renderedMapIndexPrefixPattern, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, startDateGt, startDateGte, startDateLt, startDateLte, state, taskDisplayNamePattern, taskDisplayNamePrefixPattern, taskGroupId, taskId, teams, tryNumber, updatedAtGt, updatedAtGte, updatedAtLt, updatedAtLte, versionNumber }) });
/**
* Get Task Instance Try Details
* Get task instance details by try number.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.taskTryNumber
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceHistoryResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetTaskInstanceTryDetailsData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  taskTryNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetTaskInstanceTryDetailsKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }), queryFn: () => TaskInstanceService.getTaskInstanceTryDetails({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }) });
/**
* Get Mapped Task Instance Try Details
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.taskTryNumber
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskInstanceHistoryResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetMappedTaskInstanceTryDetailsData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  taskTryNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetMappedTaskInstanceTryDetailsKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }), queryFn: () => TaskInstanceService.getMappedTaskInstanceTryDetails({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, taskTryNumber }) });
/**
* Get Log
* Get logs for a specific task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.tryNumber
* @param data.fullContent
* @param data.token
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.accept
* @returns TaskInstancesLogResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetLogData = (queryClient: QueryClient, { accept, dagId, dagRunId, fullContent, mapIndex, regionId, regionIndex, taskId, token, tryNumber }: {
  accept?: "application/json" | "*/*" | "application/x-ndjson" | undefined;
  dagId: string;
  dagRunId: string;
  fullContent?: boolean | undefined;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  token?: string | null | undefined;
  tryNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetLogKeyFn({ accept, dagId, dagRunId, fullContent, mapIndex, regionId, regionIndex, taskId, token, tryNumber }), queryFn: () => TaskInstanceService.getLog({ accept, dagId, dagRunId, fullContent, mapIndex, regionId, regionIndex, taskId, token, tryNumber }) });
/**
* Get External Log Url
* Get external log URL for a specific task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.tryNumber
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns ExternalLogUrlResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetExternalLogUrlData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  tryNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetExternalLogUrlKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }), queryFn: () => TaskInstanceService.getExternalLogUrl({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }) });
/**
* Get Hitl Detail
* Get a Human-in-the-loop detail of a specific task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns HITLDetail Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetHitlDetailData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetHitlDetailKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskInstanceService.getHitlDetail({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Hitl Detail Try Detail
* Get a Human-in-the-loop detail of a specific task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.tryNumber
* @param data.regionId
* @param data.regionIndex
* @returns HITLDetailHistory Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetHitlDetailTryDetailData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }: {
  dagId: string;
  dagRunId: string;
  mapIndex: number;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
  tryNumber: number | null;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetHitlDetailTryDetailKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }), queryFn: () => TaskInstanceService.getHitlDetailTryDetail({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId, tryNumber }) });
/**
* Get Hitl Details
* Get Human-in-the-loop details.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.regionId
* @param data.regionIndex
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `ti_id, subject, responded_at, created_at, responded_by_user_id, responded_by_user_name, dag_id, run_id, task_display_name, run_after, rendered_map_index, task_instance_operator, task_instance_state`
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.taskId
* @param data.taskIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `task_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.taskIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.mapIndex
* @param data.state
* @param data.teams
* @param data.responseReceived
* @param data.respondedByUserId
* @param data.respondedByUserName
* @param data.subjectSearch Case-insensitive substring match (SQL `ILIKE`). Slower than `subject_search` on large tables — see "Filtering with pattern parameters".
* @param data.bodySearch Case-insensitive substring match (SQL `ILIKE`). Slower than `body_search` on large tables — see "Filtering with pattern parameters".
* @param data.createdAtGte
* @param data.createdAtGt
* @param data.createdAtLte
* @param data.createdAtLt
* @returns HITLDetailCollection Successful Response
* @throws ApiError
*/
export const ensureUseTaskInstanceServiceGetHitlDetailsData = (queryClient: QueryClient, { bodySearch, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, limit, mapIndex, offset, orderBy, regionId, regionIndex, respondedByUserId, respondedByUserName, responseReceived, state, subjectSearch, taskId, taskIdPattern, taskIdPrefixPattern, teams }: {
  bodySearch?: string | null | undefined;
  createdAtGt?: string | null | undefined;
  createdAtGte?: string | null | undefined;
  createdAtLt?: string | null | undefined;
  createdAtLte?: string | null | undefined;
  dagId: string;
  dagIdPattern?: string | null | undefined;
  dagIdPrefixPattern?: string | null | undefined;
  dagRunId: string;
  limit?: number | undefined;
  mapIndex?: number | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  respondedByUserId?: string[] | undefined;
  respondedByUserName?: string[] | undefined;
  responseReceived?: boolean | null | undefined;
  state?: string[] | undefined;
  subjectSearch?: string | null | undefined;
  taskId?: string | null | undefined;
  taskIdPattern?: string | null | undefined;
  taskIdPrefixPattern?: string | null | undefined;
  teams?: string[] | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskInstanceServiceGetHitlDetailsKeyFn({ bodySearch, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, limit, mapIndex, offset, orderBy, regionId, regionIndex, respondedByUserId, respondedByUserName, responseReceived, state, subjectSearch, taskId, taskIdPattern, taskIdPrefixPattern, teams }), queryFn: () => TaskInstanceService.getHitlDetails({ bodySearch, createdAtGt, createdAtGte, createdAtLt, createdAtLte, dagId, dagIdPattern, dagIdPrefixPattern, dagRunId, limit, mapIndex, offset, orderBy, regionId, regionIndex, respondedByUserId, respondedByUserName, responseReceived, state, subjectSearch, taskId, taskIdPattern, taskIdPrefixPattern, teams }) });
/**
* Get Import Error
* Get an import error.
* @param data The data for the request.
* @param data.importErrorId
* @returns ImportErrorResponse Successful Response
* @throws ApiError
*/
export const ensureUseImportErrorServiceGetImportErrorData = (queryClient: QueryClient, { importErrorId }: {
  importErrorId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseImportErrorServiceGetImportErrorKeyFn({ importErrorId }), queryFn: () => ImportErrorService.getImportError({ importErrorId }) });
/**
* Get Import Errors
* Get all import errors.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, timestamp, filename, source_reference, bundle_name, stacktrace, import_error_id`
* @param data.filenamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `filename_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.filenamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.filename Exact filename match. Returns only the import error for this specific file path.
* @param data.bundleName Exact bundle name match. Returns only import errors from this specific bundle.
* @param data.filenameFolder Filter import errors by the folder (directory of the bundle-relative ``filename``) the file lives in. Matches the given folder and all of its subfolders; files at the bundle root never match. The value is literal (no wildcards or ``|``). The same folder may exist in several bundles, so combine it with ``bundle_name`` to scope to one bundle. Case sensitivity follows the database column collation.
* @returns ImportErrorCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseImportErrorServiceGetImportErrorsData = (queryClient: QueryClient, { bundleName, filename, filenameFolder, filenamePattern, filenamePrefixPattern, limit, offset, orderBy }: {
  bundleName?: string | null | undefined;
  filename?: string | null | undefined;
  filenameFolder?: string | null | undefined;
  filenamePattern?: string | null | undefined;
  filenamePrefixPattern?: string | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseImportErrorServiceGetImportErrorsKeyFn({ bundleName, filename, filenameFolder, filenamePattern, filenamePrefixPattern, limit, offset, orderBy }), queryFn: () => ImportErrorService.getImportErrors({ bundleName, filename, filenameFolder, filenamePattern, filenamePrefixPattern, limit, offset, orderBy }) });
/**
* Get Jobs
* Get all jobs.
* @param data The data for the request.
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, dag_id, state, job_type, start_date, end_date, latest_heartbeat, executor_class, hostname, unixname`
* @param data.jobState
* @param data.dagId
* @param data.jobType
* @param data.hostname
* @param data.executorClass
* @param data.teams
* @param data.isAlive
* @returns JobCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseJobServiceGetJobsData = (queryClient: QueryClient, { dagId, endDateGt, endDateGte, endDateLt, endDateLte, executorClass, hostname, isAlive, jobState, jobType, limit, offset, orderBy, startDateGt, startDateGte, startDateLt, startDateLte, teams }: {
  dagId?: string | null | undefined;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  executorClass?: string | null | undefined;
  hostname?: string | null | undefined;
  isAlive?: boolean | null | undefined;
  jobState?: string | null | undefined;
  jobType?: string | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
  teams?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseJobServiceGetJobsKeyFn({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, executorClass, hostname, isAlive, jobState, jobType, limit, offset, orderBy, startDateGt, startDateGte, startDateLt, startDateLte, teams }), queryFn: () => JobService.getJobs({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, executorClass, hostname, isAlive, jobState, jobType, limit, offset, orderBy, startDateGt, startDateGte, startDateLt, startDateLte, teams }) });
/**
* Get Plugins
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @returns PluginCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUsePluginServiceGetPluginsData = (queryClient: QueryClient, { limit, offset }: {
  limit?: number | undefined;
  offset?: number | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UsePluginServiceGetPluginsKeyFn({ limit, offset }), queryFn: () => PluginService.getPlugins({ limit, offset }) });
/**
* Import Errors
* @returns PluginImportErrorCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUsePluginServiceImportErrorsData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UsePluginServiceImportErrorsKeyFn(), queryFn: () => PluginService.importErrors() });
/**
* Get Pool
* Get a pool.
* @param data The data for the request.
* @param data.poolName
* @returns PoolResponse Successful Response
* @throws ApiError
*/
export const ensureUsePoolServiceGetPoolData = (queryClient: QueryClient, { poolName }: {
  poolName: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UsePoolServiceGetPoolKeyFn({ poolName }), queryFn: () => PoolService.getPool({ poolName }) });
/**
* Get Pools
* Get all pools entries.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, pool, name`
* @param data.poolNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `pool_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.poolNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns PoolCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUsePoolServiceGetPoolsData = (queryClient: QueryClient, { limit, offset, orderBy, poolNamePattern, poolNamePrefixPattern }: {
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  poolNamePattern?: string | null | undefined;
  poolNamePrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UsePoolServiceGetPoolsKeyFn({ limit, offset, orderBy, poolNamePattern, poolNamePrefixPattern }), queryFn: () => PoolService.getPools({ limit, offset, orderBy, poolNamePattern, poolNamePrefixPattern }) });
/**
* Get Providers
* Get providers.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @returns ProviderCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseProviderServiceGetProvidersData = (queryClient: QueryClient, { limit, offset }: {
  limit?: number | undefined;
  offset?: number | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseProviderServiceGetProvidersKeyFn({ limit, offset }), queryFn: () => ProviderService.getProviders({ limit, offset }) });
/**
* Get Provider
* Get detailed information about an installed provider.
* @param data The data for the request.
* @param data.providerName
* @returns ProviderDetailsResponse Successful Response
* @throws ApiError
*/
export const ensureUseProviderServiceGetProviderData = (queryClient: QueryClient, { providerName }: {
  providerName: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseProviderServiceGetProviderKeyFn({ providerName }), queryFn: () => ProviderService.getProvider({ providerName }) });
/**
* List Asset State Store
* List all state store entries for an asset.
* @param data The data for the request.
* @param data.assetId
* @param data.limit
* @param data.offset
* @returns AssetStateStoreCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetStateStoreServiceListAssetStateStoreData = (queryClient: QueryClient, { assetId, limit, offset }: {
  assetId: number;
  limit?: number | undefined;
  offset?: number | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetStateStoreServiceListAssetStateStoreKeyFn({ assetId, limit, offset }), queryFn: () => AssetStateStoreService.listAssetStateStore({ assetId, limit, offset }) });
/**
* Get Asset State Store
* Get a single asset state store entry.
* @param data The data for the request.
* @param data.key
* @param data.assetId
* @returns AssetStateStoreResponse Successful Response
* @throws ApiError
*/
export const ensureUseAssetStateStoreServiceGetAssetStateStoreData = (queryClient: QueryClient, { assetId, key }: {
  assetId: number;
  key: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseAssetStateStoreServiceGetAssetStateStoreKeyFn({ assetId, key }), queryFn: () => AssetStateStoreService.getAssetStateStore({ assetId, key }) });
/**
* List Task State Store
* List all task state store entries for a task instance.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.limit
* @param data.offset
* @param data.includeReserved Include keys starting with ``__airflow_``, which Airflow writes.
* @returns TaskStateStoreCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskStateStoreServiceListTaskStateStoreData = (queryClient: QueryClient, { dagId, dagRunId, includeReserved, limit, mapIndex, offset, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  includeReserved?: boolean | undefined;
  limit?: number | undefined;
  mapIndex?: number | undefined;
  offset?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskStateStoreServiceListTaskStateStoreKeyFn({ dagId, dagRunId, includeReserved, limit, mapIndex, offset, regionId, regionIndex, taskId }), queryFn: () => TaskStateStoreService.listTaskStateStore({ dagId, dagRunId, includeReserved, limit, mapIndex, offset, regionId, regionIndex, taskId }) });
/**
* Get Task State Store
* Get a single task state store entry.
* @param data The data for the request.
* @param data.key
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns TaskStateStoreResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskStateStoreServiceGetTaskStateStoreData = (queryClient: QueryClient, { dagId, dagRunId, key, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  key: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskStateStoreServiceGetTaskStateStoreKeyFn({ dagId, dagRunId, key, mapIndex, regionId, regionIndex, taskId }), queryFn: () => TaskStateStoreService.getTaskStateStore({ dagId, dagRunId, key, mapIndex, regionId, regionIndex, taskId }) });
/**
* Get Xcom Entry
* Get an XCom entry.
* @param data The data for the request.
* @param data.dagId
* @param data.taskId
* @param data.dagRunId
* @param data.xcomKey
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.deserialize
* @param data.stringify
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseXcomServiceGetXcomEntryData = (queryClient: QueryClient, { dagId, dagRunId, deserialize, mapIndex, regionId, regionIndex, stringify, taskId, xcomKey }: {
  dagId: string;
  dagRunId: string;
  deserialize?: boolean | undefined;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  stringify?: boolean | undefined;
  taskId: string;
  xcomKey: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseXcomServiceGetXcomEntryKeyFn({ dagId, dagRunId, deserialize, mapIndex, regionId, regionIndex, stringify, taskId, xcomKey }), queryFn: () => XcomService.getXcomEntry({ dagId, dagRunId, deserialize, mapIndex, regionId, regionIndex, stringify, taskId, xcomKey }) });
/**
* Get Xcom Entries
* Get all XCom entries.
*
* This endpoint allows specifying `~` as the dag_id, dag_run_id, task_id to retrieve XCom entries for all Dags.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.xcomKey
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @param data.excludeInternalKeys Leave out XComs whose keys Airflow reserves for itself, such as loop decision reasons and cross-Dag clear targets.
* @param data.limit
* @param data.offset
* @param data.xcomKeyPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `xcom_key_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.xcomKeyPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.dagDisplayNamePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_display_name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.dagDisplayNamePrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.taskIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `task_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.taskIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.mapIndexFilter
* @param data.logicalDateGte
* @param data.logicalDateGt
* @param data.logicalDateLte
* @param data.logicalDateLt
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.teams
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `key, dag_id, run_id, task_id, map_index, region_id, region_index, timestamp, run_after`
* @returns XComCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseXcomServiceGetXcomEntriesData = (queryClient: QueryClient, { dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagId, dagRunId, excludeInternalKeys, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, mapIndexFilter, offset, orderBy, regionId, regionIndex, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, teams, xcomKey, xcomKeyPattern, xcomKeyPrefixPattern }: {
  dagDisplayNamePattern?: string | null | undefined;
  dagDisplayNamePrefixPattern?: string | null | undefined;
  dagId: string;
  dagRunId: string;
  excludeInternalKeys?: boolean | undefined;
  limit?: number | undefined;
  logicalDateGt?: string | null | undefined;
  logicalDateGte?: string | null | undefined;
  logicalDateLt?: string | null | undefined;
  logicalDateLte?: string | null | undefined;
  mapIndex?: number | null | undefined;
  mapIndexFilter?: number | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  taskId: string;
  taskIdPattern?: string | null | undefined;
  taskIdPrefixPattern?: string | null | undefined;
  teams?: string[] | undefined;
  xcomKey?: string | null | undefined;
  xcomKeyPattern?: string | null | undefined;
  xcomKeyPrefixPattern?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseXcomServiceGetXcomEntriesKeyFn({ dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagId, dagRunId, excludeInternalKeys, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, mapIndexFilter, offset, orderBy, regionId, regionIndex, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, teams, xcomKey, xcomKeyPattern, xcomKeyPrefixPattern }), queryFn: () => XcomService.getXcomEntries({ dagDisplayNamePattern, dagDisplayNamePrefixPattern, dagId, dagRunId, excludeInternalKeys, limit, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, mapIndex, mapIndexFilter, offset, orderBy, regionId, regionIndex, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, taskId, taskIdPattern, taskIdPrefixPattern, teams, xcomKey, xcomKeyPattern, xcomKeyPrefixPattern }) });
/**
* Get Tasks
* Get tasks for Dag.
* @param data The data for the request.
* @param data.dagId
* @param data.orderBy
* @returns TaskCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskServiceGetTasksData = (queryClient: QueryClient, { dagId, orderBy }: {
  dagId: string;
  orderBy?: string | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskServiceGetTasksKeyFn({ dagId, orderBy }), queryFn: () => TaskService.getTasks({ dagId, orderBy }) });
/**
* Get Task
* Get simplified representation of a task.
*
* Pass ``version_number`` (e.g. a task instance's ``dag_version.version_number``) to get the task
* as defined in that Dag version. Without it the latest version is used. Returns 404 if that
* version of the Dag does not exist.
* @param data The data for the request.
* @param data.dagId
* @param data.taskId
* @param data.versionNumber
* @returns TaskResponse Successful Response
* @throws ApiError
*/
export const ensureUseTaskServiceGetTaskData = (queryClient: QueryClient, { dagId, taskId, versionNumber }: {
  dagId: string;
  taskId: unknown;
  versionNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTaskServiceGetTaskKeyFn({ dagId, taskId, versionNumber }), queryFn: () => TaskService.getTask({ dagId, taskId, versionNumber }) });
/**
* Get Triggers
* Get the triggers the caller can see, of every kind, and how each is doing.
*
* A trigger is visible to whoever can see what it is used by: the task instance or Dag run of its Dag, or
* an asset one of its watchers watches.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, created_date, consecutive_failures, last_failed_at, last_event_at`
* @param data.kind Return only triggers of these kinds.
* @param data.status Return only triggers with one of these statuses.
* @param data.triggererHostname Return only the triggers assigned to the triggerer on this host.
* @param data.dagId Return only the triggers of this Dag's task instances and callbacks.
* @param data.assetId Return only the triggers of this asset's watchers.
* @param data.scheduledDagId Return only the triggers of watchers on assets this Dag is scheduled on, directly or by an asset name or URI reference.
* @param data.teams Return only the triggers of these teams.
* @returns TriggerCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTriggerServiceGetTriggersData = (queryClient: QueryClient, { assetId, dagId, kind, limit, offset, orderBy, scheduledDagId, status, teams, triggererHostname }: {
  assetId?: number | null | undefined;
  dagId?: string | null | undefined;
  kind?: TriggerKind[] | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  scheduledDagId?: string | null | undefined;
  status?: TriggerStatus[] | undefined;
  teams?: string[] | undefined;
  triggererHostname?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseTriggerServiceGetTriggersKeyFn({ assetId, dagId, kind, limit, offset, orderBy, scheduledDagId, status, teams, triggererHostname }), queryFn: () => TriggerService.getTriggers({ assetId, dagId, kind, limit, offset, orderBy, scheduledDagId, status, teams, triggererHostname }) });
/**
* Get Trigger
* Get a trigger, who it runs for, and how it is doing.
* @param data The data for the request.
* @param data.triggerId
* @returns TriggerDetailResponse Successful Response
* @throws ApiError
*/
export const ensureUseTriggerServiceGetTriggerData = (queryClient: QueryClient, { triggerId }: {
  triggerId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTriggerServiceGetTriggerKeyFn({ triggerId }), queryFn: () => TriggerService.getTrigger({ triggerId }) });
/**
* Get Trigger Logs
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
* @param data The data for the request.
* @param data.triggerId
* @param data.tailLines Number of most recent log lines to return.
* @param data.token The continuation token of an earlier response, to get only the lines logged since.
* @param data.accept
* @returns TriggerLogsResponse Successful Response
* @throws ApiError
*/
export const ensureUseTriggerServiceGetTriggerLogsData = (queryClient: QueryClient, { accept, tailLines, token, triggerId }: {
  accept?: "application/json" | "*/*" | "application/x-ndjson" | undefined;
  tailLines?: number | undefined;
  token?: string | null | undefined;
  triggerId: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseTriggerServiceGetTriggerLogsKeyFn({ accept, tailLines, token, triggerId }), queryFn: () => TriggerService.getTriggerLogs({ accept, tailLines, token, triggerId }) });
/**
* Get Variable
* Get a variable entry.
* @param data The data for the request.
* @param data.variableKey
* @returns VariableResponse Successful Response
* @throws ApiError
*/
export const ensureUseVariableServiceGetVariableData = (queryClient: QueryClient, { variableKey }: {
  variableKey: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseVariableServiceGetVariableKeyFn({ variableKey }), queryFn: () => VariableService.getVariable({ variableKey }) });
/**
* Get Variables
* Get all Variables entries.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `key, id, _val, description, is_encrypted, team_name`
* @param data.variableKeyPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `variable_key_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.variableKeyPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns VariableCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseVariableServiceGetVariablesData = (queryClient: QueryClient, { limit, offset, orderBy, variableKeyPattern, variableKeyPrefixPattern }: {
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  variableKeyPattern?: string | null | undefined;
  variableKeyPrefixPattern?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseVariableServiceGetVariablesKeyFn({ limit, offset, orderBy, variableKeyPattern, variableKeyPrefixPattern }), queryFn: () => VariableService.getVariables({ limit, offset, orderBy, variableKeyPattern, variableKeyPrefixPattern }) });
/**
* Experimental: Compare what two stored versions of a Dag currently hold.
* 🚧 This is an experimental endpoint and may change or be removed without notice.
*
* Reports observed state — what the two stored versions currently hold — not why a version was created. Version access returns the changed structure with identifying path components masked; the raw values behind those changes, and the paths that name them, are disclosed only to a caller who may also read the Dag's code.
* @param data The data for the request.
* @param data.dagId
* @param data.baseVersionNumber Version to compare from.
* @param data.targetVersionNumber Version to compare to.
* @param data.maxChanges Largest number of records `changes` may hold. A repeat of a path already recorded does not count towards it, and `truncated` says whether the bound dropped anything.
* @returns DagVersionDiffResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagVersionServiceGetDagVersionDiffData = (queryClient: QueryClient, { baseVersionNumber, dagId, maxChanges, targetVersionNumber }: {
  baseVersionNumber: number;
  dagId: string;
  maxChanges?: number | undefined;
  targetVersionNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagVersionServiceGetDagVersionDiffKeyFn({ baseVersionNumber, dagId, maxChanges, targetVersionNumber }), queryFn: () => DagVersionService.getDagVersionDiff({ baseVersionNumber, dagId, maxChanges, targetVersionNumber }) });
/**
* Get Dag Version
* Get one Dag Version.
* @param data The data for the request.
* @param data.dagId
* @param data.versionNumber
* @returns DagVersionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagVersionServiceGetDagVersionData = (queryClient: QueryClient, { dagId, versionNumber }: {
  dagId: string;
  versionNumber: number;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagVersionServiceGetDagVersionKeyFn({ dagId, versionNumber }), queryFn: () => DagVersionService.getDagVersion({ dagId, versionNumber }) });
/**
* Get Dag Versions
* Get all Dag Versions.
*
* This endpoint allows specifying `~` as the dag_id to retrieve Dag Versions for all Dags.
* @param data The data for the request.
* @param data.dagId
* @param data.limit
* @param data.offset
* @param data.versionNumber
* @param data.bundleName
* @param data.bundleVersion
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, version_number, bundle_name, bundle_version`
* @returns DAGVersionCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDagVersionServiceGetDagVersionsData = (queryClient: QueryClient, { bundleName, bundleVersion, dagId, limit, offset, orderBy, versionNumber }: {
  bundleName?: string | undefined;
  bundleVersion?: string | null | undefined;
  dagId: string;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  versionNumber?: number | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDagVersionServiceGetDagVersionsKeyFn({ bundleName, bundleVersion, dagId, limit, offset, orderBy, versionNumber }), queryFn: () => DagVersionService.getDagVersions({ bundleName, bundleVersion, dagId, limit, offset, orderBy, versionNumber }) });
/**
* Get Health
* @returns HealthInfoResponse Successful Response
* @throws ApiError
*/
export const ensureUseMonitorServiceGetHealthData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseMonitorServiceGetHealthKeyFn(), queryFn: () => MonitorService.getHealth() });
/**
* Get Version
* Get version information.
* @returns VersionInfo Successful Response
* @throws ApiError
*/
export const ensureUseVersionServiceGetVersionData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseVersionServiceGetVersionKeyFn(), queryFn: () => VersionService.getVersion() });
/**
* Login
* Redirect to the login URL depending on the AuthManager configured.
* @param data The data for the request.
* @param data.next
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseLoginServiceLoginData = (queryClient: QueryClient, { next }: {
  next?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseLoginServiceLoginKeyFn({ next }), queryFn: () => LoginService.login({ next }) });
/**
* Get Cli Login Metadata
* Return the login methods the AuthManager configured offers to command-line clients.
* @returns CliLoginMetadataResponse Successful Response
* @throws ApiError
*/
export const ensureUseLoginServiceGetCliLoginMetadataData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseLoginServiceGetCliLoginMetadataKeyFn(), queryFn: () => LoginService.getCliLoginMetadata() });
/**
* Logout
* Logout the user.
* @returns unknown Successful Response
* @throws ApiError
*/
export const ensureUseLoginServiceLogoutData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseLoginServiceLogoutKeyFn(), queryFn: () => LoginService.logout() });
/**
* Get Auth Menus
* @returns MenuItemCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseAuthLinksServiceGetAuthMenusData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseAuthLinksServiceGetAuthMenusKeyFn(), queryFn: () => AuthLinksService.getAuthMenus() });
/**
* Get Current User Info
* Convienently get the current authenticated user information.
* @returns AuthenticatedMeResponse Successful Response
* @throws ApiError
*/
export const ensureUseAuthLinksServiceGetCurrentUserInfoData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseAuthLinksServiceGetCurrentUserInfoKeyFn(), queryFn: () => AuthLinksService.getCurrentUserInfo() });
/**
* Get Partitioned Dag Runs
* Return PartitionedDagRuns. Filter by dag_id and/or has_created_dag_run_id.
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.dagId
* @param data.hasCreatedDagRunId
* @returns PartitionedDagRunCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUsePartitionedDagRunServiceGetPartitionedDagRunsData = (queryClient: QueryClient, { dagId, hasCreatedDagRunId, limit, offset }: {
  dagId?: string | null | undefined;
  hasCreatedDagRunId?: boolean | null | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UsePartitionedDagRunServiceGetPartitionedDagRunsKeyFn({ dagId, hasCreatedDagRunId, limit, offset }), queryFn: () => PartitionedDagRunService.getPartitionedDagRuns({ dagId, hasCreatedDagRunId, limit, offset }) });
/**
* Get Pending Partitioned Dag Run
* Return full details for pending PartitionedDagRun.
* @param data The data for the request.
* @param data.dagId
* @param data.partitionKey
* @param data.partitionedDagRunId
* @returns PartitionedDagRunDetailResponse Successful Response
* @throws ApiError
*/
export const ensureUsePartitionedDagRunServiceGetPendingPartitionedDagRunData = (queryClient: QueryClient, { dagId, partitionedDagRunId, partitionKey }: {
  dagId: string;
  partitionedDagRunId?: number | null | undefined;
  partitionKey: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UsePartitionedDagRunServiceGetPendingPartitionedDagRunKeyFn({ dagId, partitionedDagRunId, partitionKey }), queryFn: () => PartitionedDagRunService.getPendingPartitionedDagRun({ dagId, partitionedDagRunId, partitionKey }) });
/**
* Get Dependencies
* Dependencies graph.
* @param data The data for the request.
* @param data.nodeId
* @param data.dependencyType
* @returns BaseGraphResponse Successful Response
* @throws ApiError
*/
export const ensureUseDependenciesServiceGetDependenciesData = (queryClient: QueryClient, { dependencyType, nodeId }: {
  dependencyType?: "scheduling" | "data" | undefined;
  nodeId?: string | null | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseDependenciesServiceGetDependenciesKeyFn({ dependencyType, nodeId }), queryFn: () => DependenciesService.getDependencies({ dependencyType, nodeId }) });
/**
* Historical Metrics
* Return cluster activity historical metrics.
* @param data The data for the request.
* @param data.startDate
* @param data.endDate
* @returns HistoricalMetricDataResponse Successful Response
* @throws ApiError
*/
export const ensureUseDashboardServiceHistoricalMetricsData = (queryClient: QueryClient, { endDate, startDate }: {
  endDate?: string | null | undefined;
  startDate: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDashboardServiceHistoricalMetricsKeyFn({ endDate, startDate }), queryFn: () => DashboardService.historicalMetrics({ endDate, startDate }) });
/**
* Dag Stats
* Return basic Dag stats with counts of Dags in various states.
* @returns DashboardDagStatsResponse Successful Response
* @throws ApiError
*/
export const ensureUseDashboardServiceDagStatsData = (queryClient: QueryClient) => queryClient.ensureQueryData({ queryKey: Common.UseDashboardServiceDagStatsKeyFn(), queryFn: () => DashboardService.dagStats() });
/**
* Get Deadlines
* Get deadlines for a Dag run.
*
* This endpoint allows specifying `~` as the dag_id and dag_run_id to retrieve Deadlines for all
* Dags and Dag runs.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, deadline_time, created_at, last_updated_at, missed, dag_id, dag_run_id, alert_name, callback_state, callback_type`
* @param data.missed
* @param data.deadlineTimeGte
* @param data.deadlineTimeGt
* @param data.deadlineTimeLte
* @param data.deadlineTimeLt
* @param data.lastUpdatedAtGte
* @param data.lastUpdatedAtGt
* @param data.lastUpdatedAtLte
* @param data.lastUpdatedAtLt
* @param data.teams
* @returns DeadlineCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDeadlinesServiceGetDeadlinesData = (queryClient: QueryClient, { dagId, dagRunId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, lastUpdatedAtGt, lastUpdatedAtGte, lastUpdatedAtLt, lastUpdatedAtLte, limit, missed, offset, orderBy, teams }: {
  dagId: string;
  dagRunId: string;
  deadlineTimeGt?: string | null | undefined;
  deadlineTimeGte?: string | null | undefined;
  deadlineTimeLt?: string | null | undefined;
  deadlineTimeLte?: string | null | undefined;
  lastUpdatedAtGt?: string | null | undefined;
  lastUpdatedAtGte?: string | null | undefined;
  lastUpdatedAtLt?: string | null | undefined;
  lastUpdatedAtLte?: string | null | undefined;
  limit?: number | undefined;
  missed?: boolean | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  teams?: string[] | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDeadlinesServiceGetDeadlinesKeyFn({ dagId, dagRunId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, lastUpdatedAtGt, lastUpdatedAtGte, lastUpdatedAtLt, lastUpdatedAtLte, limit, missed, offset, orderBy, teams }), queryFn: () => DeadlinesService.getDeadlines({ dagId, dagRunId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, lastUpdatedAtGt, lastUpdatedAtGte, lastUpdatedAtLt, lastUpdatedAtLte, limit, missed, offset, orderBy, teams }) });
/**
* Get Dag Deadline Alerts
* Get deadline alerts defined on a Dag, optionally filtered by name pattern.
* @param data The data for the request.
* @param data.dagId
* @param data.versionNumber
* @param data.limit
* @param data.namePattern Case-insensitive substring match (SQL `ILIKE`). Slower than `name_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `id, created_at, name`
* @returns DeadlineAlertCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDeadlinesServiceGetDagDeadlineAlertsData = (queryClient: QueryClient, { dagId, limit, namePattern, offset, orderBy, versionNumber }: {
  dagId: string;
  limit?: number | undefined;
  namePattern?: string | null | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  versionNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDeadlinesServiceGetDagDeadlineAlertsKeyFn({ dagId, limit, namePattern, offset, orderBy, versionNumber }), queryFn: () => DeadlinesService.getDagDeadlineAlerts({ dagId, limit, namePattern, offset, orderBy, versionNumber }) });
/**
* Get Callback Logs
* Get the execution logs of a deadline callback.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.callbackId
* @param data.accept
* @returns TaskInstancesLogResponse Successful Response
* @throws ApiError
*/
export const ensureUseDeadlinesServiceGetCallbackLogsData = (queryClient: QueryClient, { accept, callbackId, dagId, dagRunId }: {
  accept?: "application/json" | "*/*" | "application/x-ndjson" | undefined;
  callbackId: string;
  dagId: string;
  dagRunId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDeadlinesServiceGetCallbackLogsKeyFn({ accept, callbackId, dagId, dagRunId }), queryFn: () => DeadlinesService.getCallbackLogs({ accept, callbackId, dagId, dagRunId }) });
/**
* Get Durable Execution
* Get the durable execution history of a task instance; empty when the task is not durable.
* @param data The data for the request.
* @param data.dagId
* @param data.dagRunId
* @param data.taskId
* @param data.mapIndex
* @param data.regionId
* @param data.regionIndex
* @returns DurableExecutionResponse Successful Response
* @throws ApiError
*/
export const ensureUseDurableExecutionServiceGetDurableExecutionData = (queryClient: QueryClient, { dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }: {
  dagId: string;
  dagRunId: string;
  mapIndex?: number | undefined;
  regionId?: string | null | undefined;
  regionIndex?: number | null | undefined;
  taskId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseDurableExecutionServiceGetDurableExecutionKeyFn({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }), queryFn: () => DurableExecutionService.getDurableExecution({ dagId, dagRunId, mapIndex, regionId, regionIndex, taskId }) });
/**
* Structure Data
* Get Structure Data.
* @param data The data for the request.
* @param data.dagId
* @param data.includeUpstream
* @param data.includeDownstream
* @param data.depth
* @param data.root
* @param data.versionNumber
* @returns StructureDataResponse Successful Response
* @throws ApiError
*/
export const ensureUseStructureServiceStructureDataData = (queryClient: QueryClient, { dagId, depth, includeDownstream, includeUpstream, root, versionNumber }: {
  dagId: string;
  depth?: number | null | undefined;
  includeDownstream?: boolean | undefined;
  includeUpstream?: boolean | undefined;
  root?: string | null | undefined;
  versionNumber?: number | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseStructureServiceStructureDataKeyFn({ dagId, depth, includeDownstream, includeUpstream, root, versionNumber }), queryFn: () => StructureService.structureData({ dagId, depth, includeDownstream, includeUpstream, root, versionNumber }) });
/**
* Get Dag Structure
* Return dag structure for grid view.
* @param data The data for the request.
* @param data.dagId
* @param data.includeUpstream
* @param data.includeDownstream
* @param data.depth
* @param data.root
* @param data.offset
* @param data.limit
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `run_after, logical_date, start_date, end_date`
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.runType
* @param data.state
* @param data.triggeringUser Case-insensitive substring match (SQL `ILIKE`). Slower than `triggering_user` on large tables — see "Filtering with pattern parameters".
* @param data.triggeringUserPrefix Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns GridNodeResponse Successful Response
* @throws ApiError
*/
export const ensureUseGridServiceGetDagStructureData = (queryClient: QueryClient, { dagId, depth, includeDownstream, includeUpstream, limit, offset, orderBy, root, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }: {
  dagId: string;
  depth?: number | null | undefined;
  includeDownstream?: boolean | undefined;
  includeUpstream?: boolean | undefined;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  root?: string | null | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  runType?: string[] | undefined;
  state?: string[] | undefined;
  triggeringUser?: string | null | undefined;
  triggeringUserPrefix?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGridServiceGetDagStructureKeyFn({ dagId, depth, includeDownstream, includeUpstream, limit, offset, orderBy, root, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }), queryFn: () => GridService.getDagStructure({ dagId, depth, includeDownstream, includeUpstream, limit, offset, orderBy, root, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }) });
/**
* Get Grid Runs
* Get info about a run for the grid.
* @param data The data for the request.
* @param data.dagId
* @param data.offset
* @param data.limit
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `run_after, logical_date, start_date, end_date`
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.runType
* @param data.state
* @param data.triggeringUser Case-insensitive substring match (SQL `ILIKE`). Slower than `triggering_user` on large tables — see "Filtering with pattern parameters".
* @param data.triggeringUserPrefix Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @param data.runIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `run_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runIdPrefixPattern Case-sensitive, index-friendly prefix match. See "Filtering with pattern parameters".
* @returns GridRunsResponse Successful Response
* @throws ApiError
*/
export const ensureUseGridServiceGetGridRunsData = (queryClient: QueryClient, { dagId, limit, offset, orderBy, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }: {
  dagId: string;
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
  runAfterGt?: string | null | undefined;
  runAfterGte?: string | null | undefined;
  runAfterLt?: string | null | undefined;
  runAfterLte?: string | null | undefined;
  runIdPattern?: string | null | undefined;
  runIdPrefixPattern?: string | null | undefined;
  runType?: string[] | undefined;
  state?: string[] | undefined;
  triggeringUser?: string | null | undefined;
  triggeringUserPrefix?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGridServiceGetGridRunsKeyFn({ dagId, limit, offset, orderBy, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }), queryFn: () => GridService.getGridRuns({ dagId, limit, offset, orderBy, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runIdPattern, runIdPrefixPattern, runType, state, triggeringUser, triggeringUserPrefix }) });
/**
* Get Grid Ti Summaries Stream
* Stream TI summaries for multiple Dag runs as NDJSON (one JSON line per run).
*
* Each line is a serialized ``GridTISummaries`` object emitted as soon as that
* run's task instances have been processed, so the client can render columns
* progressively without waiting for all runs to complete.
*
* The serialized Dag structure is served from the app-wide ``DBDagBag`` cache
* (keyed by ``dag_version_id``), which avoids repeated deserialization across
* runs of the same version *and* across requests.
* @param data The data for the request.
* @param data.dagId
* @param data.runIds
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @returns string NDJSON stream — one ``GridTISummaries`` JSON object per line, one per Dag run
* @throws ApiError
*/
export const ensureUseGridServiceGetGridTiSummariesStreamData = (queryClient: QueryClient, { dagId, endDateGt, endDateGte, endDateLt, endDateLte, runIds, startDateGt, startDateGte, startDateLt, startDateLte }: {
  dagId: string;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  runIds?: string[] | null | undefined;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGridServiceGetGridTiSummariesStreamKeyFn({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, runIds, startDateGt, startDateGte, startDateLt, startDateLte }), queryFn: () => GridService.getGridTiSummariesStream({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, runIds, startDateGt, startDateGte, startDateLt, startDateLte }) });
/**
* Get Loop Summary
* Summarize one loop invocation from the run's live task instances.
* @param data The data for the request.
* @param data.dagId
* @param data.runId
* @param data.groupId
* @param data.loopRegionId
* @returns LoopSummaryResponse Successful Response
* @throws ApiError
*/
export const ensureUseGridServiceGetLoopSummaryData = (queryClient: QueryClient, { dagId, groupId, loopRegionId, runId }: {
  dagId: string;
  groupId: string;
  loopRegionId?: string | null | undefined;
  runId: string;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGridServiceGetLoopSummaryKeyFn({ dagId, groupId, loopRegionId, runId }), queryFn: () => GridService.getLoopSummary({ dagId, groupId, loopRegionId, runId }) });
/**
* Get Loop History
* Show loop invocations from recent runs, oldest first.
* @param data The data for the request.
* @param data.dagId
* @param data.groupId
* @param data.limit
* @returns LoopHistoryResponse Successful Response
* @throws ApiError
*/
export const ensureUseGridServiceGetLoopHistoryData = (queryClient: QueryClient, { dagId, groupId, limit }: {
  dagId: string;
  groupId: string;
  limit?: number | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGridServiceGetLoopHistoryKeyFn({ dagId, groupId, limit }), queryFn: () => GridService.getLoopHistory({ dagId, groupId, limit }) });
/**
* Get Gantt Data
* Get all task instance tries for Gantt chart.
* @param data The data for the request.
* @param data.dagId
* @param data.runId
* @param data.mappedTaskIds Also return every try of these mapped tasks' instances, one row per map index.
* @param data.mapIndexGte Lowest map index returned for `mapped_task_ids`.
* @param data.mapIndexLte Highest map index returned for `mapped_task_ids`.
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.endDateGte
* @param data.endDateGt
* @param data.endDateLte
* @param data.endDateLt
* @returns GanttResponse Successful Response
* @throws ApiError
*/
export const ensureUseGanttServiceGetGanttDataData = (queryClient: QueryClient, { dagId, endDateGt, endDateGte, endDateLt, endDateLte, mapIndexGte, mapIndexLte, mappedTaskIds, runId, startDateGt, startDateGte, startDateLt, startDateLte }: {
  dagId: string;
  endDateGt?: string | null | undefined;
  endDateGte?: string | null | undefined;
  endDateLt?: string | null | undefined;
  endDateLte?: string | null | undefined;
  mapIndexGte?: number | null | undefined;
  mapIndexLte?: number | null | undefined;
  mappedTaskIds?: string[] | null | undefined;
  runId: string;
  startDateGt?: string | null | undefined;
  startDateGte?: string | null | undefined;
  startDateLt?: string | null | undefined;
  startDateLte?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseGanttServiceGetGanttDataKeyFn({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, mapIndexGte, mapIndexLte, mappedTaskIds, runId, startDateGt, startDateGte, startDateLt, startDateLte }), queryFn: () => GanttService.getGanttData({ dagId, endDateGt, endDateGte, endDateLt, endDateLte, mapIndexGte, mapIndexLte, mappedTaskIds, runId, startDateGt, startDateGte, startDateLt, startDateLte }) });
/**
* Get Calendar
* Get calendar data for a Dag including historical and planned Dag runs.
* @param data The data for the request.
* @param data.dagId
* @param data.granularity
* @param data.logicalDateGte
* @param data.logicalDateGt
* @param data.logicalDateLte
* @param data.logicalDateLt
* @param data.partitionDateGte
* @param data.partitionDateGt
* @param data.partitionDateLte
* @param data.partitionDateLt
* @returns CalendarTimeRangeCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseCalendarServiceGetCalendarData = (queryClient: QueryClient, { dagId, granularity, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, partitionDateGt, partitionDateGte, partitionDateLt, partitionDateLte }: {
  dagId: string;
  granularity?: "hourly" | "daily" | undefined;
  logicalDateGt?: string | null | undefined;
  logicalDateGte?: string | null | undefined;
  logicalDateLt?: string | null | undefined;
  logicalDateLte?: string | null | undefined;
  partitionDateGt?: string | null | undefined;
  partitionDateGte?: string | null | undefined;
  partitionDateLt?: string | null | undefined;
  partitionDateLte?: string | null | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseCalendarServiceGetCalendarKeyFn({ dagId, granularity, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, partitionDateGt, partitionDateGte, partitionDateLt, partitionDateLte }), queryFn: () => CalendarService.getCalendar({ dagId, granularity, logicalDateGt, logicalDateGte, logicalDateLt, logicalDateLte, partitionDateGt, partitionDateGte, partitionDateLt, partitionDateLte }) });
/**
* Get Calendar Deadlines
* Get aggregated deadline counts for a Dag, bucketed by deadline_time and missed status.
* @param data The data for the request.
* @param data.dagId
* @param data.granularity
* @param data.deadlineTimeGte
* @param data.deadlineTimeGt
* @param data.deadlineTimeLte
* @param data.deadlineTimeLt
* @returns CalendarDeadlineCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseCalendarServiceGetCalendarDeadlinesData = (queryClient: QueryClient, { dagId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, granularity }: {
  dagId: string;
  deadlineTimeGt?: string | null | undefined;
  deadlineTimeGte?: string | null | undefined;
  deadlineTimeLt?: string | null | undefined;
  deadlineTimeLte?: string | null | undefined;
  granularity?: "hourly" | "daily" | undefined;
}) => queryClient.ensureQueryData({ queryKey: Common.UseCalendarServiceGetCalendarDeadlinesKeyFn({ dagId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, granularity }), queryFn: () => CalendarService.getCalendarDeadlines({ dagId, deadlineTimeGt, deadlineTimeGte, deadlineTimeLt, deadlineTimeLte, granularity }) });
/**
* List Teams
* @param data The data for the request.
* @param data.limit
* @param data.offset
* @param data.orderBy Attributes to order by, multi criteria sort is supported. Prefix with `-` for descending order. Supported attributes: `name`
* @returns TeamCollectionResponse Successful Response
* @throws ApiError
*/
export const ensureUseTeamsServiceListTeamsData = (queryClient: QueryClient, { limit, offset, orderBy }: {
  limit?: number | undefined;
  offset?: number | undefined;
  orderBy?: string[] | undefined;
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseTeamsServiceListTeamsKeyFn({ limit, offset, orderBy }), queryFn: () => TeamsService.listTeams({ limit, offset, orderBy }) });
/**
* Get Time Schedule Stream
* Stream filtered and aggregated Time Schedule data in Dag batches.
* @param data The data for the request.
* @param data.aggregationMode
* @param data.limit
* @param data.showScheduledOnly
* @param data.timeScale
* @param data.timezone
* @param data.viewMode
* @param data.tags
* @param data.tagsMatchMode
* @param data.teams
* @param data.dagIdPattern Case-insensitive substring match (SQL `ILIKE`). Slower than `dag_id_prefix_pattern` on large tables — see "Filtering with pattern parameters".
* @param data.runType
* @param data.state
* @param data.paused
* @param data.runAfterGte
* @param data.runAfterGt
* @param data.runAfterLte
* @param data.runAfterLt
* @param data.startDateGte
* @param data.startDateGt
* @param data.startDateLte
* @param data.startDateLt
* @param data.durationGte
* @param data.durationGt
* @param data.durationLte
* @param data.durationLt
* @param data.timetableType
* @returns string NDJSON stream of aggregated Time Schedule batches
* @throws ApiError
*/
export const ensureUseTimeScheduleServiceGetTimeScheduleStreamData = (queryClient: QueryClient, { aggregationMode, dagIdPattern, durationGt, durationGte, durationLt, durationLte, limit, paused, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runType, showScheduledOnly, startDateGt, startDateGte, startDateLt, startDateLte, state, tags, tagsMatchMode, teams, timeScale, timetableType, timezone, viewMode }: {
  aggregationMode?: "max" | "mean" | "min";
  dagIdPattern?: string;
  durationGt?: number;
  durationGte?: number;
  durationLt?: number;
  durationLte?: number;
  limit?: number;
  paused?: boolean;
  runAfterGt?: string;
  runAfterGte?: string;
  runAfterLt?: string;
  runAfterLte?: string;
  runType?: string[];
  showScheduledOnly?: boolean;
  startDateGt?: string;
  startDateGte?: string;
  startDateLt?: string;
  startDateLte?: string;
  state?: string[];
  tags?: string[];
  tagsMatchMode?: "any" | "all";
  teams?: string[];
  timeScale?: 1 | 5 | 10 | 15 | 20 | 30 | 40 | 50 | 60;
  timetableType?: string[];
  timezone?: string;
  viewMode?: "day" | "week";
} = {}) => queryClient.ensureQueryData({ queryKey: Common.UseTimeScheduleServiceGetTimeScheduleStreamKeyFn({ aggregationMode, dagIdPattern, durationGt, durationGte, durationLt, durationLte, limit, paused, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runType, showScheduledOnly, startDateGt, startDateGte, startDateLt, startDateLte, state, tags, tagsMatchMode, teams, timeScale, timetableType, timezone, viewMode }), queryFn: () => TimeScheduleService.getTimeScheduleStream({ aggregationMode, dagIdPattern, durationGt, durationGte, durationLt, durationLte, limit, paused, runAfterGt, runAfterGte, runAfterLt, runAfterLte, runType, showScheduledOnly, startDateGt, startDateGte, startDateLt, startDateLte, state, tags, tagsMatchMode, teams, timeScale, timetableType, timezone, viewMode }) });
