// Real API client for the CronosDB AdminService JSON proxy.
//
// The TypeScript interfaces below mirror the proto-generated JSON shapes in
// pkg/types/admin.pb.go (snake_case, omitempty). The hooks call the
// /api/admin/* endpoints served by internal/api/web_handler.go.
//
// Auth: in dev mode (--dev) the Go proxy allows anonymous requests. In
// production the user can paste a JWT into the header token input; it is
// stored in localStorage as 'cronos_admin_token' and sent as
// Authorization: Bearer <token> on every request.

import { useCallback, useEffect, useRef, useState } from "react";

const STORAGE_KEY = "cronos_admin_token";

export function getAdminToken(): string | null {
  try {
    return localStorage.getItem(STORAGE_KEY);
  } catch {
    return null;
  }
}

export function setAdminToken(token: string | null): void {
  // What another user was shown must not outlive the change of user.
  clearQueryCache();
  try {
    if (token === null || token === "") {
      localStorage.removeItem(STORAGE_KEY);
    } else {
      localStorage.setItem(STORAGE_KEY, token);
    }
  } catch {
    // Ignore storage errors (e.g. private mode).
  }
}

export async function apiFetch<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getAdminToken();
  const headers: Record<string, string> = {
    Accept: "application/json",
    ...(init.headers as Record<string, string>),
  };
  if (token) {
    headers["Authorization"] = `Bearer ${token}`;
  }

  const resp = await fetch(path, {
    ...init,
    credentials: "include",
    headers,
  });

  if (!resp.ok) {
    let detail = resp.statusText;
    try {
      const body = await resp.json();
      detail = body.error || JSON.stringify(body);
    } catch {
      // Fall back to statusText.
    }
    if (resp.status === 401) {
      throw new AuthError(detail);
    }
    throw new Error(`${resp.status} ${detail}`);
  }

  // Some POST responses may have a body; others may be empty. Treat empty as
  // null and let the caller handle it.
  const text = await resp.text();
  if (text === "") {
    return null as unknown as T;
  }
  return normalizeAdminResponse(path, JSON.parse(text)) as T;
}

// encoding/json on the Go protobuf structs omits zero scalars and empty lists.
// Expand those defaults at the boundary so every view sees the same contract.
export function normalizeAdminResponse(path: string, value: Record<string, unknown>): unknown {
  const endpoint = path.split("?")[0].split("/").slice(3).join("/");
  const defaults: Record<string, Record<string, unknown>> = {
    topology: { local_node_id: "", is_cluster_mode: false, total_nodes: 0, alive_nodes: 0, total_partitions: 0, leader_partitions: 0, nodes: [], partitions: [], captured_at_unix_ms: 0 },
    "partition-health": { partition_id: 0, high_watermark: 0, first_offset: 0, segment_count: 0, disk_usage_bytes: 0, active_timers: 0, ready_events: 0, cold_store_entries: 0, replay_error: false, last_error: "" },
    "replication-lag": { partition_id: 0, leader_high_watermark: 0, followers: [] },
    "consumer-groups": { groups: [] },
    "consumer-group-lag": { group_id: "", partition_id: 0, committed_offset: 0, partition_high_watermark: 0, lag: 0 },
    schemas: { schemas: [] },
    schema: { topic: "", version: 0, schema_type: "", definition: "" },
    "tenant-usage": { tenant_id: "", in_flight: 0, storage_bytes: 0, limits_configured: false, publish_rate_per_sec: 0, max_in_flight: 0 },
    "retention/run": { success: false, error: "", segments_deleted: 0, bytes_freed: 0 },
    "compaction/run": { success: false, error: "", segments_compacted: 0 },
  };
  const result = { ...defaults[endpoint], ...value };
  const nested: Record<string, Record<string, unknown>> = {
    nodes: { address: "", is_local: false, is_alive: false, state: "", rack: "", zone: "", region: "" },
    partitions: { partition_id: 0, replicas: [], isr: [], follower_offsets: {} },
    followers: { follower_id: "", offset: 0, lag_events: 0, lag_seconds: 0, in_sync: false },
    groups: { group_id: "", topic: "", partitions: [], member_count: 0 },
  };
  for (const [key, fallback] of Object.entries(defaults[endpoint] ?? {})) {
    if (result[key] == null) result[key] = fallback;
  }
  for (const [key, fallback] of Object.entries(nested)) {
    if (Array.isArray(result[key])) result[key] = result[key].map((item) => ({ ...fallback, ...item }));
  }
  return result;
}

// AuthError is raised when the server responds with HTTP 401. The UI can
// detect this and prompt the user to log in.
export class AuthError extends Error {
  constructor(message: string) {
    super(`401 ${message}`);
    this.name = "AuthError";
  }
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface AdminNode {
  node_id: string;
  address: string;
  is_local: boolean;
  is_alive: boolean;
  state: string;
  rack: string;
  zone: string;
  region: string;
}

// Empty and zero fields are left out of the server's JSON, so every field of
// a partition may be missing; partition 0 comes without partition_id.
export interface AdminPartition {
  partition_id?: number;
  leader_id?: string;
  replicas?: string[];
  isr?: string[];
  epoch?: number;
  leader_high_watermark?: number;
  follower_offsets?: Record<string, number>;
  in_sync_count?: number;
  // True when the partition's leader reported its in-sync replicas and
  // offsets; otherwise they are not known.
  leader_reported?: boolean;
}

export interface ClusterTopology {
  local_node_id: string;
  is_cluster_mode: boolean;
  total_nodes: number;
  alive_nodes: number;
  total_partitions: number;
  leader_partitions: number;
  nodes: AdminNode[];
  partitions: AdminPartition[];
  captured_at_unix_ms: number;
}

export interface PartitionHealthResponse {
  partition_id: number;
  high_watermark: number;
  first_offset: number;
  segment_count: number;
  disk_usage_bytes: number;
  active_timers: number;
  ready_events: number;
  cold_store_entries: number;
  replay_error: boolean;
  last_error: string;
}

export interface FollowerLag {
  follower_id: string;
  offset: number;
  lag_events: number;
  lag_seconds: number;
  in_sync: boolean;
}

export interface ReplicationLagResponse {
  partition_id: number;
  leader_high_watermark: number;
  followers: FollowerLag[];
}

export interface AdminConsumerGroupSummary {
  group_id: string;
  topic: string;
  partitions: number[];
  member_count: number;
}

export interface AdminListConsumerGroupsResponse {
  groups: AdminConsumerGroupSummary[];
}

export interface AdminConsumerGroupLagResponse {
  group_id: string;
  partition_id: number;
  committed_offset: number;
  partition_high_watermark: number;
  lag: number;
}

export interface RunRetentionResponse {
  success: boolean;
  error: string;
  segments_deleted: number;
  bytes_freed: number;
}

export interface RunCompactionResponse {
  success: boolean;
  error: string;
  segments_compacted: number;
}

export interface RebalanceResponse {
  success: boolean;
  error: string;
  partitions_moved: number;
}

export interface SchemaSummary {
  topic: string;
  latest_version: number;
  compatibility_mode: string;
}

export interface ListSchemasResponse {
  schemas: SchemaSummary[];
}

export interface GetSchemaResponse {
  topic: string;
  version: number;
  schema_type: string;
  definition: string;
}

export interface TenantUsageResponse {
  tenant_id: string;
  in_flight: number;
  storage_bytes: number;
  limits_configured: boolean;
  publish_rate_per_sec: number;
  max_in_flight: number;
}

// ---------------------------------------------------------------------------
// State shape used by all query hooks
// ---------------------------------------------------------------------------

export interface QueryState<T> {
  data: T | null;
  loading: boolean;
  error: string | null;
  refetch: () => void;
  updatedAt: number | null;
}

// The last answer per path. A view that opens again shows it at once and
// refreshes it behind the scenes.
const queryCache = new Map<string, { data: unknown; updatedAt: number }>();
const QUERY_CACHE_LIMIT = 200;
const QUERY_TIMEOUT_MS = 15_000;

export function clearQueryCache(): void {
  queryCache.clear();
}

function remember(path: string, data: unknown): number {
  const updatedAt = Date.now();
  queryCache.delete(path);
  queryCache.set(path, { data, updatedAt });
  if (queryCache.size > QUERY_CACHE_LIMIT) {
    queryCache.delete(queryCache.keys().next().value!);
  }
  return updatedAt;
}

interface QueryResult<T> {
  path: string;
  data: T | null;
  error: string | null;
  updatedAt: number | null;
}

function initialResult<T>(path: string): QueryResult<T> {
  const cached = queryCache.get(path);
  return { path, data: (cached?.data as T) ?? null, error: null, updatedAt: cached?.updatedAt ?? null };
}

// useQuery polls a path. The next request starts one interval after the last
// one ended, so a slow server is never asked twice at once, and nothing is
// asked while the page is hidden. When a refresh fails, the last answer stays
// next to the error, unless the server no longer lets this user see it.
function useQuery<T>(path: string, refetchInterval: number): QueryState<T> {
  const [stored, setStored] = useState<QueryResult<T>>(() => initialResult<T>(path));
  // Until the effect below has run for a new path, the stored result is about
  // another resource and must not be shown as this one's.
  const result = stored.path === path ? stored : initialResult<T>(path);
  const refresh = useRef<() => void>(() => {});
  const refetch = useCallback(() => refresh.current(), []);

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let request: AbortController | null = null;
    setStored((prev) => (prev.path === path ? prev : initialResult<T>(path)));

    const load = async () => {
      if (request) return;
      clearTimeout(timer);
      const current = new AbortController();
      request = current;
      const timeout = setTimeout(() => current.abort(), QUERY_TIMEOUT_MS);
      try {
        const data = await apiFetch<T>(path, { signal: current.signal });
        if (!active) return;
        setStored({ path, data, error: null, updatedAt: remember(path, data) });
      } catch (err) {
        if (!active) return;
        const error = current.signal.aborted
          ? "The server did not answer in time."
          : err instanceof Error ? err.message : String(err);
        const denied = /^40[13] /.test(error);
        if (denied) queryCache.delete(path);
        setStored((prev) => (denied || prev.path !== path
          ? { path, data: null, error, updatedAt: null }
          : { ...prev, error }));
      } finally {
        clearTimeout(timeout);
        request = null;
        if (active && !document.hidden) timer = setTimeout(load, refetchInterval);
      }
    };
    const onVisibility = () => {
      clearTimeout(timer);
      if (!document.hidden) void load();
    };

    refresh.current = () => void load();
    void load();
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      active = false;
      clearTimeout(timer);
      request?.abort();
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [path, refetchInterval]);

  return {
    data: result.data,
    loading: result.data === null && result.error === null,
    error: result.error,
    refetch,
    updatedAt: result.updatedAt,
  };
}

// ---------------------------------------------------------------------------
// Query hooks
// ---------------------------------------------------------------------------

export function useClusterTopology(refetchInterval = 5000): QueryState<ClusterTopology> {
  return useQuery("/api/admin/topology", refetchInterval);
}

export function usePartitionHealth(partitionId: number): QueryState<PartitionHealthResponse> {
  return useQuery(`/api/admin/partition-health?partition_id=${partitionId}`, 10_000);
}

export function useReplicationLag(partitionId?: number): QueryState<ReplicationLagResponse> {
  const qs = partitionId === undefined ? "" : `?partition_id=${partitionId}`;
  return useQuery(`/api/admin/replication-lag${qs}`, 10_000);
}

export function useConsumerGroups(): QueryState<AdminListConsumerGroupsResponse> {
  return useQuery("/api/admin/consumer-groups", 10_000);
}

export function useConsumerGroupLag(
  groupId: string,
  partitionId: number,
): QueryState<AdminConsumerGroupLagResponse> {
  return useQuery(
    `/api/admin/consumer-group-lag?group_id=${encodeURIComponent(groupId)}&partition_id=${partitionId}`,
    10_000,
  );
}

export function useListSchemas(): QueryState<ListSchemasResponse> {
  return useQuery("/api/admin/schemas", 30_000);
}

export function useGetSchema(topic: string, version?: number): QueryState<GetSchemaResponse> {
  const suffix = version === undefined ? "" : `&version=${version}`;
  return useQuery(`/api/admin/schema?topic=${encodeURIComponent(topic)}${suffix}`, 30_000);
}

export function useTenantUsage(tenantId?: string): QueryState<TenantUsageResponse> {
  const qs = tenantId ? `?tenant_id=${encodeURIComponent(tenantId)}` : "";
  return useQuery(`/api/admin/tenant-usage${qs}`, 30_000);
}

// ---------------------------------------------------------------------------
// Mutator hooks
// ---------------------------------------------------------------------------

export interface MutatorState<T, P> {
  data: T | null;
  loading: boolean;
  error: string | null;
  mutate: (params: P) => Promise<void>;
  reset: () => void;
}

function useMutation<T, P>(execute: (params: P) => Promise<T>): MutatorState<T, P> {
  const [data, setData] = useState<T | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const mutate = useCallback(
    async (params: P) => {
      setLoading(true);
      setError(null);
      setData(null);
      try {
        const result = await execute(params);
        setData(result);
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        setLoading(false);
      }
    },
    [execute],
  );

  const reset = useCallback(() => {
    setData(null);
    setError(null);
    setLoading(false);
  }, []);

  return { data, loading, error, mutate, reset };
}

export interface RunRetentionParams {
  partition_id?: number;
  max_age_hours?: number;
  max_size_bytes?: number;
}

export function useRunRetention(): MutatorState<RunRetentionResponse, RunRetentionParams> {
  return useMutation((params) => {
    const qs = new URLSearchParams();
    if (params.partition_id !== undefined) qs.set("partition_id", String(params.partition_id));
    if (params.max_age_hours !== undefined) qs.set("max_age_hours", String(params.max_age_hours));
    if (params.max_size_bytes !== undefined) qs.set("max_size_bytes", String(params.max_size_bytes));
    return apiFetch<RunRetentionResponse>(`/api/admin/retention/run?${qs.toString()}`, { method: "POST" });
  });
}

// Without partition_id the server compacts every partition of the node; 0 is
// partition 0.
export function useRunCompaction(): MutatorState<RunCompactionResponse, { partition_id?: number }> {
  return useMutation((params) => {
    const qs = params.partition_id !== undefined ? `?partition_id=${params.partition_id}` : "";
    return apiFetch<RunCompactionResponse>(`/api/admin/compaction/run${qs}`, { method: "POST" });
  });
}

export function useTriggerRebalance(): MutatorState<RebalanceResponse, void> {
  return useMutation(() => apiFetch<RebalanceResponse>("/api/admin/cluster/rebalance", { method: "POST" }));
}
