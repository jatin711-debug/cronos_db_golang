import { useEffect, useState } from "react";
import { useTenantUsage } from "@/lib/api";
import { formatBytes } from "@/lib/utils";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { QueryView } from "@/components/QueryView";
import { Stat } from "@/components/Stat";
import { UpdatedAgo } from "@/components/UpdatedAgo";

const TYPING_PAUSE_MS = 300;

export function TenantUsageView() {
  const [input, setInput] = useState("");
  // Asked for once the typing pauses, not for every letter of the name.
  const [tenantId, setTenantId] = useState("");
  useEffect(() => {
    const id = setTimeout(() => setTenantId(input.trim()), TYPING_PAUSE_MS);
    return () => clearTimeout(id);
  }, [input]);
  const usage = useTenantUsage(tenantId || undefined);

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle>Tenant Usage</CardTitle>
          <CardDescription>
            Inspect per-tenant resource usage. Leave empty to aggregate all tenants.{" "}
            <UpdatedAgo at={usage.updatedAt} label="Refreshed" />
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="flex gap-2">
            <input
              type="text"
              aria-label="Tenant"
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="tenant-id"
              className="rounded-md border border-[var(--color-border)] bg-[var(--color-background)] px-3 py-2 text-sm text-[var(--color-foreground)] outline-none focus:ring-1 focus:ring-[var(--color-ring)]"
            />
            <Button onClick={usage.refetch} disabled={usage.loading}>
              {usage.loading ? "Loading..." : "Refresh"}
            </Button>
          </div>

          <QueryView query={usage} loading="Loading tenant usage...">
            {(data) => (
              <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
                <Stat label="Tenant" value={data.tenant_id || "(all)"} />
                <Stat label="In Flight" value={data.in_flight} />
                <Stat label="Storage" value={formatBytes(data.storage_bytes)} />
                <Stat label="Limits Configured" value={data.limits_configured ? "yes" : "no"} />
                {data.limits_configured && (
                  <>
                    <Stat label="Publish Rate / sec" value={data.publish_rate_per_sec} />
                    <Stat label="Max In Flight" value={data.max_in_flight} />
                  </>
                )}
              </div>
            )}
          </QueryView>
        </CardContent>
      </Card>
    </div>
  );
}
