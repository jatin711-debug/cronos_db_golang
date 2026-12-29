import { useState } from "react";
import { useConsumerGroups, useConsumerGroupLag, type AdminConsumerGroupLagResponse } from "@/lib/api";
import { usePartitionIds } from "@/lib/partitions";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { QueryView } from "@/components/QueryView";
import { Stat } from "@/components/Stat";
import { UpdatedAgo } from "@/components/UpdatedAgo";

const SELECT =
  "rounded-md border border-(--color-border) bg-(--color-background) px-3 py-2 text-sm outline-none focus:ring-1 focus:ring-(--color-ring)";

export function ConsumerGroupsView() {
  const groups = useConsumerGroups();

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>Consumer Groups</CardTitle>
          <CardDescription>Groups, the partitions they read, and their subscriptions: a consumer has one per partition.</CardDescription>
        </CardHeader>
        <CardContent>
          <QueryView query={groups} loading="Loading consumer groups...">
            {(data) =>
              data.groups.length === 0 ? (
                <p className="text-sm text-muted-foreground">No consumer groups found.</p>
              ) : (
                <table className="w-full text-sm">
                  <thead className="text-left text-muted-foreground">
                    <tr>
                      <th className="py-2 font-medium">Group ID</th>
                      <th className="py-2 font-medium">Topic</th>
                      <th className="py-2 font-medium">Partitions</th>
                      <th className="py-2 font-medium">Open Subscriptions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.groups.map((g) => (
                      <tr key={`${g.group_id}/${g.topic}`} className="border-t border-(--color-border)">
                        <td className="py-2 font-mono">{g.group_id}</td>
                        <td className="py-2 font-mono">{g.topic || "-"}</td>
                        <td className="py-2 font-mono">{g.partitions.join(", ") || "-"}</td>
                        <td className="py-2">{g.member_count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )
            }
          </QueryView>
        </CardContent>
      </Card>

      <LagLookup groupIds={[...new Set(groups.data?.groups.map((g) => g.group_id))]} />
    </div>
  );
}

function LagLookup({ groupIds }: { groupIds: string[] }) {
  const partitions = usePartitionIds();
  const [groupId, setGroupId] = useState("");
  const [chosen, setChosen] = useState<number | null>(null);
  // A group alone is enough to show something: its first partition.
  const partitionId = chosen ?? partitions.data?.[0];

  return (
    <Card>
      <CardHeader>
        <CardTitle>Lag Lookup</CardTitle>
        <CardDescription>Select a group and partition to fetch committed offset lag.</CardDescription>
      </CardHeader>
      <CardContent className="space-y-4">
        <QueryView query={partitions} loading="Loading partitions...">
          {(ids) => (
            <div className="flex flex-col gap-4 sm:flex-row">
              <select
                aria-label="Group"
                className={SELECT}
                value={groupId}
                onChange={(e) => setGroupId(e.target.value)}
              >
                <option value="">Select group...</option>
                {groupIds.map((id) => (
                  <option key={id} value={id}>{id}</option>
                ))}
              </select>
              <select
                aria-label="Partition"
                className={SELECT}
                value={partitionId ?? ""}
                onChange={(e) => setChosen(parseInt(e.target.value, 10))}
              >
                {ids.map((id) => (
                  <option key={id} value={id}>Partition {id}</option>
                ))}
              </select>
            </div>
          )}
        </QueryView>
        {groupId && partitionId !== undefined && <LagResult groupId={groupId} partitionId={partitionId} />}
      </CardContent>
    </Card>
  );
}

function LagResult({ groupId, partitionId }: { groupId: string; partitionId: number }) {
  const lag = useConsumerGroupLag(groupId, partitionId);
  return (
    <QueryView query={lag} loading="Loading lag...">
      {(data) => <LagStats data={data} updatedAt={lag.updatedAt} />}
    </QueryView>
  );
}

function LagStats({ data, updatedAt }: { data: AdminConsumerGroupLagResponse; updatedAt: number | null }) {
  // The server answers -1 for what it does not know.
  if (data.partition_high_watermark < 0) {
    return <p className="text-sm text-muted-foreground">This node does not hold the partition.</p>;
  }
  if (data.committed_offset < 0) {
    return <p className="text-sm text-muted-foreground">The group has committed nothing on this partition.</p>;
  }
  const end = data.committed_offset + data.lag;
  const consumed = end > 0 ? (data.committed_offset / end) * 100 : 100;
  return (
    <div className="space-y-4">
      <div
        role="meter"
        aria-label="Consumed share of the log"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.round(consumed)}
        className="h-2 w-full overflow-hidden rounded bg-(--color-muted)"
      >
        <div className="h-full rounded-r bg-(--color-foreground)" style={{ width: `${consumed}%` }} />
      </div>
      <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
        <Stat label="Committed Offset" value={data.committed_offset} />
        <Stat label="Partition HWM" value={data.partition_high_watermark} />
        <Stat label="Lag" value={data.lag} />
      </div>
      <p className="text-xs text-muted-foreground">
        Lag also counts events that are scheduled for later.{" "}
        <UpdatedAgo at={updatedAt} label="Updated" />
      </p>
    </div>
  );
}
