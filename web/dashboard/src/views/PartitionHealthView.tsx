import { useState } from "react";
import { usePartitionHealth } from "@/lib/api";
import { usePartitionIds } from "@/lib/partitions";
import { formatBytes } from "@/lib/utils";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { PartitionPicker } from "@/components/PartitionPicker";
import { QueryView } from "@/components/QueryView";
import { Stat } from "@/components/Stat";
import { UpdatedAgo } from "@/components/UpdatedAgo";

export function PartitionHealthView() {
  const partitions = usePartitionIds();
  const [selectedId, setSelectedId] = useState<number | undefined>(undefined);

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>Partition Health</CardTitle>
          <CardDescription>Select a partition to inspect its local health snapshot.</CardDescription>
        </CardHeader>
        <CardContent>
          <QueryView query={partitions} loading="Loading partitions...">
            {(ids) => <PartitionPicker partitions={ids} selected={selectedId} onSelect={setSelectedId} />}
          </QueryView>
        </CardContent>
      </Card>

      {selectedId !== undefined && <HealthDetail partitionId={selectedId} />}
    </div>
  );
}

function HealthDetail({ partitionId }: { partitionId: number }) {
  const health = usePartitionHealth(partitionId);

  return (
    <QueryView query={health} loading="Loading partition health...">
      {(data) => (
        <Card>
          <CardHeader>
            <CardTitle>Partition {partitionId} Health</CardTitle>
            <CardDescription>
              <UpdatedAgo at={health.updatedAt} label="Updated" />
            </CardDescription>
          </CardHeader>
          <CardContent>
            <div className="grid grid-cols-2 gap-4 sm:grid-cols-3">
              <Stat label="High Watermark" value={data.high_watermark} />
              <Stat label="First Offset" value={data.first_offset} />
              <Stat label="Segments" value={data.segment_count} />
              <Stat label="Log Size" value={formatBytes(data.disk_usage_bytes)} />
              <Stat label="Active Timers" value={data.active_timers} />
              <Stat label="Ready Events" value={data.ready_events} />
              <Stat label="Cold Store Entries" value={data.cold_store_entries} />
            </div>
            {(data.replay_error || data.last_error) && (
              <p className="mt-4 text-sm text-destructive">
                {data.replay_error ? "Replay failed: " : "Last error: "}
                {data.last_error || "the server gave no reason"}
              </p>
            )}
          </CardContent>
        </Card>
      )}
    </QueryView>
  );
}
