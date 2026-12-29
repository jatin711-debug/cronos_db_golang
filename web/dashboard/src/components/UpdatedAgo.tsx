import { useEffect, useState } from "react";

// UpdatedAgo counts up on its own, so that the rest of the view does not have
// to render every second.
export function UpdatedAgo({ at, label }: { at: number | null; label: string }) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    setNow(Date.now());
    const id = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(id);
  }, [at]);

  if (at === null) return null;
  return (
    <span className="text-muted-foreground">
      {label} {Math.max(0, Math.round((now - at) / 1000))}s ago
    </span>
  );
}
