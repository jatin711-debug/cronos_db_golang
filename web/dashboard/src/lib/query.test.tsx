import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { act, renderHook } from "@testing-library/react";
import { clearQueryCache, setAdminToken, useClusterTopology, usePartitionHealth } from "@/lib/api";

const answer = (body: object, status = 200) => new Response(JSON.stringify(body), { status });
const settle = () => act(() => vi.advanceTimersByTimeAsync(0));
let hidden = false;

beforeEach(() => {
  vi.useFakeTimers();
  clearQueryCache();
  hidden = false;
  vi.spyOn(document, "hidden", "get").mockImplementation(() => hidden);
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("polling", () => {
  it("never shows one partition's numbers as another's", async () => {
    const pending: ((r: Response) => void)[] = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(() => new Promise((resolve) => pending.push(resolve)));
    const { result, rerender } = renderHook(({ id }) => usePartitionHealth(id), { initialProps: { id: 1 } });
    pending[0](answer({ partition_id: 1, high_watermark: 111 }));
    await settle();
    expect(result.current.data?.high_watermark).toBe(111);

    rerender({ id: 2 });
    expect(result.current).toMatchObject({ data: null, loading: true });
    pending[1](answer({ partition_id: 2, high_watermark: 222 }));
    await settle();
    expect(result.current.data?.high_watermark).toBe(222);
  });

  it("keeps the last answer when a refresh fails, and recovers", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(answer({ total_nodes: 3 }))
      .mockResolvedValueOnce(answer({ error: "busy" }, 503))
      .mockResolvedValueOnce(answer({ total_nodes: 4 }));
    const { result } = renderHook(() => useClusterTopology());
    await settle();
    await act(() => vi.advanceTimersByTimeAsync(5000));
    expect(result.current).toMatchObject({ data: { total_nodes: 3 }, error: "503 busy", loading: false });
    await act(() => vi.advanceTimersByTimeAsync(5000));
    expect(result.current).toMatchObject({ data: { total_nodes: 4 }, error: null });
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it.each([401, 403])("drops what it showed after a %i", async (status) => {
    vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(answer({ total_nodes: 3 }))
      .mockResolvedValue(answer({ error: "no" }, status));
    const { result } = renderHook(() => useClusterTopology());
    await settle();
    await act(() => vi.advanceTimersByTimeAsync(5000));
    expect(result.current).toMatchObject({ data: null, error: `${status} no` });
  });

  it("waits for a slow answer instead of asking again, and gives up in the end", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation((_, init) => new Promise((_resolve, reject) => {
      init!.signal!.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")));
    }));
    const { result } = renderHook(() => useClusterTopology());
    await act(() => vi.advanceTimersByTimeAsync(14_000));
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await act(() => vi.advanceTimersByTimeAsync(1000));
    expect(result.current.error).toMatch(/did not answer in time/);
    await act(() => vi.advanceTimersByTimeAsync(5000));
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("stops while the page is hidden and catches up when it is shown", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () => answer({}));
    renderHook(() => useClusterTopology());
    await settle();
    hidden = true;
    document.dispatchEvent(new Event("visibilitychange"));
    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(fetchMock).toHaveBeenCalledTimes(1);
    hidden = false;
    document.dispatchEvent(new Event("visibilitychange"));
    await settle();
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("shows the last answer at once when a view opens again, but not to another user", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async () => answer({ total_nodes: 3 }));
    const first = renderHook(() => useClusterTopology());
    await settle();
    first.unmount();
    const again = renderHook(() => useClusterTopology());
    expect(again.result.current).toMatchObject({ data: { total_nodes: 3 }, loading: false });
    again.unmount();
    setAdminToken("someone-else");
    expect(renderHook(() => useClusterTopology()).result.current).toMatchObject({ data: null, loading: true });
    localStorage.clear();
  });
});
