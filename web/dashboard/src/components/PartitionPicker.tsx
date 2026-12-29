import { memo } from "react";
import { cn } from "@/lib/utils";

// PartitionPicker offers one button per partition, and one for all of them
// (undefined) when allLabel names it.
export const PartitionPicker = memo(function PartitionPicker({
  partitions,
  selected,
  onSelect,
  allLabel,
}: {
  partitions: number[];
  selected: number | null | undefined;
  onSelect: (id: number | undefined) => void;
  allLabel?: string;
}) {
  if (partitions.length === 0) {
    return <p className="text-sm text-muted-foreground">No partitions available on this node.</p>;
  }
  const choices: (number | undefined)[] = allLabel ? [undefined, ...partitions] : partitions;
  return (
    <div className="flex flex-wrap gap-2">
      {choices.map((id) => (
        <button
          key={id ?? "all"}
          onClick={() => onSelect(id)}
          aria-pressed={selected === id}
          className={cn(
            "rounded-md border px-3 py-1.5 text-sm transition-colors",
            selected === id
              ? "border-(--color-primary) bg-(--color-primary) text-(--color-primary-foreground)"
              : "border-(--color-border) hover:bg-(--color-accent)",
          )}
        >
          {id === undefined ? allLabel : `Partition ${id}`}
        </button>
      ))}
    </div>
  );
});
