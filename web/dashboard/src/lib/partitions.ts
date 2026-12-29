import { useMemo } from "react";
import { useClusterTopology } from "@/lib/api";

// usePartitionIds is for the views that only need to know which partitions
// exist. A node of a cluster asks every other node to answer a topology
// request, and partitions rarely come and go, so this asks rarely.
export function usePartitionIds() {
  const { data, loading, error, refetch } = useClusterTopology(60_000);
  const ids = useMemo(() => data?.partitions.map((p) => p.partition_id ?? 0) ?? null, [data]);
  return { data: ids, loading, error, refetch };
}
