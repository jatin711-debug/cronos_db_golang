import { describe, it, expect, vi, afterEach } from "vitest";
import { render, screen, fireEvent } from "@testing-library/react";
import { OperationsView } from "@/views/OperationsView";
import { ToastProvider } from "@/components/ToastProvider";
import { Toaster } from "@/components/Toaster";

afterEach(() => vi.restoreAllMocks());

// serve answers the requests of the view with the JSON that the server sends:
// its fields are named as in proto/admin.proto, and zero values are left out.
function serve(responses: Record<string, unknown>) {
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const path = String(input).split("?")[0].replace("/api/admin/", "");
    return new Response(JSON.stringify(responses[path] ?? {}), { status: 200 });
  });
}

async function run(button: string) {
  render(
    <ToastProvider>
      <OperationsView />
      <Toaster />
    </ToastProvider>,
  );
  fireEvent.click(await screen.findByRole("button", { name: button }));
}

describe("OperationsView", () => {
  it("says how much retention deleted", async () => {
    serve({
      topology: { partitions: [{}] },
      "retention/run": { success: true, segments_deleted: 3, bytes_freed: 4096 },
    });
    await run("Run Retention");
    expect(await screen.findByText("Deleted 3 segments, 4096 bytes.")).toBeInTheDocument();
  });

  it("says that retention had nothing to delete", async () => {
    serve({ topology: { partitions: [{}] }, "retention/run": { success: true } });
    await run("Run Retention");
    expect(await screen.findByText("Deleted 0 segments, 0 bytes.")).toBeInTheDocument();
  });

  it("says why retention failed", async () => {
    serve({ topology: { partitions: [{}] }, "retention/run": { error: "partition 0 not found" } });
    await run("Run Retention");
    expect(await screen.findByText("partition 0 not found")).toBeInTheDocument();
  });

  it("says how much compaction removed", async () => {
    serve({ topology: { partitions: [{}] }, "compaction/run": { success: true, segments_compacted: 2 } });
    await run("Run Compaction");
    expect(await screen.findByText("Compacted 2 segments.")).toBeInTheDocument();
  });
});
