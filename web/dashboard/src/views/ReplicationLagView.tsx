import { useState } from "react";
import { useReplicationLag, type FollowerLag } from "@/lib/api";
import { usePartitionIds } from "@/lib/partitions";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { PartitionPicker } from "@/components/PartitionPicker";
import { QueryView } from "@/components/QueryView";

export function ReplicationLagView() {
  const partitions = usePartitionIds();
  const [selectedId, setSelectedId] = useState<number | undefined>(undefined);

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>Replication Lag</CardTitle>
          <CardDescription>Inspect follower lag for a partition.</CardDescription>
        </CardHeader>
        <CardContent>
          <QueryView query={partitions} loading="Loading partitions...">
            {(ids) => (
              <PartitionPicker
                partitions={ids}
                selected={selectedId}
                onSelect={setSelectedId}
                allLabel="All partitions"
              />
            )}
          </QueryView>
        </CardContent>
      </Card>

      <LagDetail partitionId={selectedId} />
    </div>
  );
}

function LagDetail({ partitionId }: { partitionId?: number }) {
  const lag = useReplicationLag(partitionId);

  return (
    <QueryView query={lag} loading="Loading replication lag...">
      {(data) => (
        <Card>
          <CardHeader>
            <CardTitle>
              {partitionId === undefined ? "All Partitions" : `Partition ${partitionId}`}
            </CardTitle>
            <CardDescription>
              Leader HWM: {data.leader_high_watermark}
              {partitionId === undefined && " (summed over the partitions this node leads)"}
            </CardDescription>
          </CardHeader>
          <CardContent>
            {data.followers.length === 0 ? (
              <p className="text-sm text-muted-foreground">
                No follower offsets reported by this node. Only a partition's leader reports them, and a
                partition with a single replica has no followers; the Cluster view shows both.
              </p>
            ) : (
              <FollowerTable followers={data.followers} />
            )}
          </CardContent>
        </Card>
      )}
    </QueryView>
  );
}

function FollowerTable({ followers }: { followers: FollowerLag[] }) {
  const most = Math.max(...followers.map((f) => f.lag_events), 1);
  return (
    <table className="w-full text-sm">
      <thead className="text-left text-muted-foreground">
        <tr>
          <th className="py-2 font-medium">Follower</th>
          <th className="py-2 font-medium">Offset</th>
          <th className="w-2/5 py-2 font-medium">Lag Events</th>
          <th className="py-2 font-medium">In Sync</th>
        </tr>
      </thead>
      <tbody>
        {/* Over all partitions a follower comes once per partition it follows. */}
        {followers.map((f, i) => (
          <tr key={`${f.follower_id}/${i}`} className="border-t border-(--color-border)">
            <td className="py-2 font-mono">{f.follower_id}</td>
            <td className="py-2 font-mono">{f.offset}</td>
            <td className="py-2 pr-6">
              <div className="flex items-center gap-3">
                <span className="w-20 shrink-0 font-mono">{f.lag_events}</span>
                <span className="h-2 flex-1" aria-hidden="true">
                  <span
                    className="block h-full rounded-r bg-(--color-foreground)"
                    style={{ width: `${(Math.max(f.lag_events, 0) / most) * 100}%` }}
                  />
                </span>
              </div>
            </td>
            <td className="py-2">
              <Badge variant={f.in_sync ? "success" : "warning"}>{f.in_sync ? "yes" : "no"}</Badge>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
