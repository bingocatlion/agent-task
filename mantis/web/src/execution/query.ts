// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useState } from "react";

export function useQuery<T>(load: (signal: AbortSignal) => Promise<T>, poll = 0) {
  const [refresh, setRefresh] = useState(0);
  const reload = useCallback(() => setRefresh(value => value + 1), []);
  const [current, setCurrent] = useState<{ load: typeof load; value?: T; error?: unknown }>();
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    const execute = async () => {
      try {
        const value = await load(controller.signal);
        if (!controller.signal.aborted) setCurrent({ load, value });
      } catch (error) {
        if (!controller.signal.aborted) setCurrent({ load, error });
      } finally {
        if (poll && !controller.signal.aborted) timer = window.setTimeout(execute, poll);
      }
    };
    void execute();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [load, refresh, poll]);
  const result = current?.load === load ? current : undefined;
  return { value: result?.value, error: result?.error, loading: !result, refresh: reload };
}

export function errorText(error: unknown) {
  return error instanceof Error ? error.message : error ? String(error) : undefined;
}
