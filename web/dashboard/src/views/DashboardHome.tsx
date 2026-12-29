import { useClusterTopology } from "@/lib/api";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { QueryView } from "@/components/QueryView";
import { Stat } from "@/components/Stat";
import { UpdatedAgo } from "@/components/UpdatedAgo";

export function DashboardHome() {
  const topology = useClusterTopology();

  return (
    <div className="space-y-6">
      <QueryView query={topology} loading="Loading cluster snapshot...">
        {(data) => (
          <Card>
            <CardHeader>
              <CardTitle>CronosDB Admin</CardTitle>
              <CardDescription>
                Connected to <span className="font-mono">{data.local_node_id}</span> in{" "}
                <Badge variant={data.is_cluster_mode ? "default" : "secondary"}>
                  {data.is_cluster_mode ? "cluster" : "standalone"}
                </Badge>{" "}
                mode.{" "}
                <UpdatedAgo at={topology.updatedAt} label="Updated" />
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
        )}
      </QueryView>
    </div>
  );
}
