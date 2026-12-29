import { useClusterTopology, type ClusterTopology } from "@/lib/api";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { QueryView } from "@/components/QueryView";
import { Stat } from "@/components/Stat";
import { UpdatedAgo } from "@/components/UpdatedAgo";

export function ClusterTopologyView() {
  const topology = useClusterTopology();
  return (
    <div className="space-y-6">
      <QueryView query={topology} loading="Loading cluster topology...">
        {(data) => <Topology data={data} updatedAt={topology.updatedAt} />}
      </QueryView>
    </div>
  );
}

function Topology({ data, updatedAt }: { data: ClusterTopology; updatedAt: number | null }) {
  return (
    <>
      <Card>
        <CardHeader>
          <CardTitle>Cluster Topology</CardTitle>
          <CardDescription>
            Snapshot from <span className="font-mono">{data.local_node_id}</span> at{" "}
            <span className="font-mono">
              {new Date(data.captured_at_unix_ms).toISOString()}
            </span>{" "}
            <UpdatedAgo at={updatedAt} label="Refreshed" />
          </CardDescription>
        </CardHeader>
        <CardContent>
          <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
            <Stat label="Total Nodes" value={data.total_nodes} />
            <Stat label="Alive Nodes" value={data.alive_nodes} />
            <Stat label="Total Partitions" value={data.total_partitions} />
            <Stat label="Led by this node" value={data.leader_partitions} />
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Nodes</CardTitle>
        </CardHeader>
        <CardContent>
          {data.nodes.length === 0 ? (
            <p className="text-sm text-muted-foreground">No nodes reported.</p>
          ) : (
            <table className="w-full text-sm">
              <thead className="text-left text-muted-foreground">
                <tr>
                  <th className="py-2 font-medium">Node ID</th>
                  <th className="py-2 font-medium">Address</th>
                  <th className="py-2 font-medium">State</th>
                  <th className="py-2 font-medium">Local</th>
                </tr>
              </thead>
              <tbody>
                {data.nodes.map((n) => (
                  <tr key={n.node_id} className="border-t border-(--color-border)">
                    <td className="py-2 font-mono">{n.node_id}</td>
                    <td className="py-2 font-mono text-muted-foreground">{n.address || "-"}</td>
                    <td className="py-2">
                      <Badge variant={n.is_alive ? "success" : "destructive"}>{n.state}</Badge>
                    </td>
                    <td className="py-2">{n.is_local ? "yes" : "no"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Partitions</CardTitle>
        </CardHeader>
        <CardContent>
          {data.partitions.length === 0 ? (
            <p className="text-sm text-muted-foreground">
              No partitions assigned to this node in the current snapshot.
            </p>
          ) : (
            <table className="w-full text-sm">
              <thead className="text-left text-muted-foreground">
                <tr>
                  <th className="py-2 font-medium">ID</th>
                  <th className="py-2 font-medium">Leader</th>
                  <th className="py-2 font-medium">Replicas</th>
                  <th className="py-2 font-medium">ISR</th>
                  <th className="py-2 font-medium">HWM</th>
                </tr>
              </thead>
              <tbody>
                {data.partitions.map((p) => (
                  <tr key={p.partition_id ?? 0} className="border-t border-(--color-border)">
                    <td className="py-2 font-mono">{p.partition_id ?? 0}</td>
                    <td className="py-2 font-mono">{p.leader_id || "-"}</td>
                    <td className="py-2 font-mono">{(p.replicas ?? []).join(", ") || "-"}</td>
                    {p.leader_reported ? (
                      <>
                        <td className="py-2 font-mono">{(p.isr ?? []).join(", ")}</td>
                        <td className="py-2 font-mono">{p.leader_high_watermark ?? 0}</td>
                      </>
                    ) : (
                      <td className="py-2" colSpan={2}>
                        <Badge variant="warning">not reported by the leader</Badge>
                      </td>
                    )}
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </CardContent>
      </Card>
    </>
  );
}
