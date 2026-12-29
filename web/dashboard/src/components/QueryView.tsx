import type { ReactNode } from "react";
import type { QueryState } from "@/lib/api";
import { ErrorAlert } from "@/components/ErrorAlert";
import { Loading } from "@/components/Loading";

// QueryView shows what a query has: its data, or why there is none yet. When
// only a refresh failed, the last data stays below the error.
export function QueryView<T>({
  query,
  loading,
  children,
}: {
  query: Pick<QueryState<T>, "data" | "error" | "refetch">;
  loading: string;
  children: (data: T) => ReactNode;
}) {
  if (query.data === null) {
    return query.error ? <ErrorAlert message={query.error} onRetry={query.refetch} /> : <Loading message={loading} />;
  }
  return (
    <>
      {query.error && <ErrorAlert message={`Showing the last answer: ${query.error}`} onRetry={query.refetch} />}
      {children(query.data)}
    </>
  );
}
