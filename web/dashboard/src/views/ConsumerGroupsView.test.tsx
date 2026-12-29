import { it, expect, vi, beforeEach, afterEach } from "vitest";
import { render, screen, fireEvent } from "@testing-library/react";
import { ConsumerGroupsView } from "@/views/ConsumerGroupsView";
import { clearQueryCache } from "@/lib/api";

let lag: object;
beforeEach(() => {
  clearQueryCache();
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const path = String(input);
    const body = path.includes("/topology")
      ? { partitions: [{}, { partition_id: 1 }] }
      : path.includes("/consumer-groups")
        ? { groups: [{ group_id: "billing", topic: "orders", partitions: [0, 1], member_count: 1 }] }
        : lag;
    return new Response(JSON.stringify(body), { status: 200 });
  });
});
afterEach(() => vi.restoreAllMocks());

it("lists every partition of a group and looks up its lag", async () => {
  lag = { group_id: "billing", partition_id: 1, committed_offset: 75, partition_high_watermark: 99, lag: 25 };
  render(<ConsumerGroupsView />);
  expect(await screen.findByText("0, 1")).toBeInTheDocument();
  fireEvent.change(await screen.findByLabelText("Partition"), { target: { value: "1" } });
  fireEvent.change(screen.getByLabelText("Group"), { target: { value: "billing" } });
  expect(await screen.findByRole("meter")).toHaveAttribute("aria-valuenow", "75");
  expect(fetch).toHaveBeenCalledWith("/api/admin/consumer-group-lag?group_id=billing&partition_id=1", expect.anything());
});

it("says that nothing was committed instead of showing -1", async () => {
  lag = { group_id: "billing", committed_offset: -1, partition_high_watermark: 9, lag: -1 };
  render(<ConsumerGroupsView />);
  await screen.findByText("0, 1");
  await screen.findByLabelText("Partition");
  fireEvent.change(screen.getByLabelText("Group"), { target: { value: "billing" } });
  expect(await screen.findByText(/committed nothing/)).toBeInTheDocument();
});
