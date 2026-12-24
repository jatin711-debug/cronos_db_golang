import { useEffect, useState } from "react";
import { useClusterTopology, useRunRetention, useRunCompaction } from "@/lib/api";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Loading } from "@/components/Loading";
import { ErrorAlert } from "@/components/ErrorAlert";
import { useToast } from "@/components/ToastProvider";

export function OperationsView() {
  const topology = useClusterTopology();
  const partitionIds = topology.data?.partitions.map((p) => p.partition_id ?? 0) ?? [];

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>Operations</CardTitle>
          <CardDescription>Run administrative actions against the cluster.</CardDescription>
        </CardHeader>
        <CardContent className="space-y-8">
          {topology.loading && <Loading message="Loading partitions..." />}
          {topology.error && <ErrorAlert message={topology.error} onRetry={topology.refetch} isAuth={topology.error.startsWith("401")} />}
          {topology.data && partitionIds.length === 0 && (
            <p className="text-sm text-muted-foreground">No partitions available on this node.</p>
          )}
          {topology.data && partitionIds.length > 0 && (
            <>
              <RetentionPanel partitions={partitionIds} />
              <CompactionPanel partitions={partitionIds} />
              <RebalancePanel />
            </>
          )}
        </CardContent>
      </Card>
    </div>
  );
}

const ALL_PARTITIONS = "all";

// PartitionSelect picks one partition, 0 included, or every partition of the
// node (undefined), which sends no partition_id.
function PartitionSelect({
  partitions,
  value,
  onChange,
}: {
  partitions: number[];
  value: number | undefined;
  onChange: (id: number | undefined) => void;
}) {
  return (
    <select
      className="rounded-md border border-(--color-border) bg-(--color-background) px-3 py-2 text-sm text-(--color-foreground) outline-none focus:ring-1 focus:ring-(--color-ring)"
      value={value === undefined ? ALL_PARTITIONS : String(value)}
      onChange={(e) => onChange(e.target.value === ALL_PARTITIONS ? undefined : parseInt(e.target.value, 10))}
    >
      <option value={ALL_PARTITIONS}>All local partitions</option>
      {partitions.map((id) => (
        <option key={id} value={id}>{id}</option>
      ))}
    </select>
  );
}

function RetentionPanel({ partitions }: { partitions: number[] }) {
  const [partitionId, setPartitionId] = useState<number | undefined>(undefined);
  const [maxAgeHours, setMaxAgeHours] = useState<number>(24);
  const retention = useRunRetention();
  const { addToast } = useToast();

  useEffect(() => {
    if (!retention.data && !retention.error) return;
    if (retention.error) {
      addToast({ title: "Retention failed", description: retention.error, variant: "error" });
      return;
    }
    if (retention.data?.success) {
      addToast({
        title: "Retention completed",
        description: `Deleted ${retention.data.segments_deleted} segments, ${retention.data.bytes_freed} bytes.`,
        variant: "success",
      });
    } else {
      addToast({
        title: "Retention completed with issues",
        description: retention.data?.error || "No segments deleted.",
        variant: "error",
      });
    }
  }, [retention.data, retention.error, addToast]);

  return (
    <div className="rounded-lg border border-(--color-border) p-4">
      <h3 className="mb-3 text-sm font-medium">Run Retention</h3>
      <div className="flex flex-col gap-3 sm:flex-row sm:items-end">
        <label className="flex flex-col gap-1 text-xs text-muted-foreground">
          Partition
          <PartitionSelect partitions={partitions} value={partitionId} onChange={setPartitionId} />
        </label>
        <label className="flex flex-col gap-1 text-xs text-muted-foreground">
          Max age (hours)
          <input
            type="number"
            min={0}
            value={maxAgeHours}
            onChange={(e) => setMaxAgeHours(parseInt(e.target.value, 10) || 0)}
            className="rounded-md border border-(--color-border) bg-(--color-background) px-3 py-2 text-sm text-(--color-foreground) outline-none focus:ring-1 focus:ring-(--color-ring)"
          />
        </label>
        <Button
          onClick={() => retention.mutate({ partition_id: partitionId, max_age_hours: maxAgeHours })}
          disabled={retention.loading}
        >
          {retention.loading ? "Running..." : "Run Retention"}
        </Button>
      </div>
      {retention.error && <ErrorAlert message={retention.error} onRetry={retention.reset} isAuth={retention.error.startsWith("401")} />}
    </div>
  );
}

function CompactionPanel({ partitions }: { partitions: number[] }) {
  const [partitionId, setPartitionId] = useState<number | undefined>(undefined);
  const compaction = useRunCompaction();
  const { addToast } = useToast();

  useEffect(() => {
    if (!compaction.data && !compaction.error) return;
    if (compaction.error) {
      addToast({ title: "Compaction failed", description: compaction.error, variant: "error" });
      return;
    }
    if (compaction.data?.success) {
      addToast({
        title: "Compaction completed",
        description: `Compacted ${compaction.data.segments_compacted} segments.`,
        variant: "success",
      });
    } else {
      addToast({
        title: "Compaction completed with issues",
        description: compaction.data?.error || "No segments compacted.",
        variant: "error",
      });
    }
  }, [compaction.data, compaction.error, addToast]);

  return (
    <div className="rounded-lg border border-(--color-border) p-4">
      <h3 className="mb-3 text-sm font-medium">Run Compaction</h3>
      <div className="flex flex-col gap-3 sm:flex-row sm:items-end">
        <label className="flex flex-col gap-1 text-xs text-muted-foreground">
          Partition
          <PartitionSelect partitions={partitions} value={partitionId} onChange={setPartitionId} />
        </label>
        <Button onClick={() => compaction.mutate({ partition_id: partitionId })} disabled={compaction.loading}>
          {compaction.loading ? "Running..." : "Run Compaction"}
        </Button>
      </div>
      {compaction.error && <ErrorAlert message={compaction.error} onRetry={compaction.reset} isAuth={compaction.error.startsWith("401")} />}
    </div>
  );
}

function RebalancePanel() {
  return (
    <div className="rounded-lg border border-(--color-border) p-4">
      <h3 className="mb-3 text-sm font-medium">Cluster Rebalance</h3>
      <p className="mb-3 text-xs text-muted-foreground">
        Leadership reconciles automatically after membership changes. Manual rebalance is not supported.
      </p>
      <Button disabled>Manual rebalance unavailable</Button>
    </div>
  );
}
