import { Link, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { cn } from "@/lib/utils";
import { ThemeToggle } from "@/components/ThemeToggle";
import { UserMenu } from "@/components/UserMenu";
import { MobileNav } from "@/components/MobileNav";
import { ErrorBoundary } from "@/components/ErrorBoundary";
import { NAV } from "@/lib/nav";
// The views are small: one file with all of them loads faster than a request
// for each, and a tab that is open during an upgrade still finds every view.
import { DashboardHome } from "@/views/DashboardHome";
import { ClusterTopologyView } from "@/views/ClusterTopologyView";
import { PartitionHealthView } from "@/views/PartitionHealthView";
import { ReplicationLagView } from "@/views/ReplicationLagView";
import { ConsumerGroupsView } from "@/views/ConsumerGroupsView";
import { OperationsView } from "@/views/OperationsView";
import { SchemasView } from "@/views/SchemasView";
import { TenantUsageView } from "@/views/TenantUsageView";
import { LoginView } from "@/views/LoginView";

function Layout({ children }: { children: React.ReactNode }) {
  const location = useLocation();
  return (
    <div className="min-h-screen bg-(--color-background) text-(--color-foreground)">
      <header className="border-b border-(--color-border)">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-6 py-4">
          <span className="text-xl font-semibold whitespace-nowrap">⏰ CronosDB Admin</span>
          <nav className="hidden items-center lg:flex">
            {NAV.map((item) => {
              const active = location.pathname === item.path;
              return (
                <Link
                  key={item.path}
                  to={item.path}
                  className={cn(
                    "rounded-md px-2 py-1.5 text-sm transition-colors",
                    active
                      ? "bg-(--color-primary) text-(--color-primary-foreground)"
                      : "text-muted-foreground hover:bg-(--color-accent)",
                  )}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>
          <div className="flex items-center gap-2">
            <ThemeToggle />
            <UserMenu />
            <MobileNav />
          </div>
        </div>
      </header>
      <main className="mx-auto max-w-7xl px-6 py-8">
        {/* Keyed, so that leaving a view that failed also leaves its error. */}
        <ErrorBoundary key={location.pathname}>{children}</ErrorBoundary>
      </main>
    </div>
  );
}

export default function App() {
  return (
    <Routes>
      <Route path="/login" element={<LoginView />} />
      <Route
        path="/*"
        element={
          <Layout>
            <Routes>
              <Route path="/dashboard" element={<DashboardHome />} />
              <Route path="/cluster" element={<ClusterTopologyView />} />
              <Route path="/partitions" element={<PartitionHealthView />} />
              <Route path="/replication" element={<ReplicationLagView />} />
              <Route path="/consumers" element={<ConsumerGroupsView />} />
              <Route path="/schemas" element={<SchemasView />} />
              <Route path="/tenants" element={<TenantUsageView />} />
              <Route path="/operations" element={<OperationsView />} />
              <Route path="/" element={<Navigate to="/dashboard" replace />} />
              <Route path="*" element={<Navigate to="/dashboard" replace />} />
            </Routes>
          </Layout>
        }
      />
    </Routes>
  );
}
