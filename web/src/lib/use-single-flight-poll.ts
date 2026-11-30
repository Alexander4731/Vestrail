"use client";

import { useEffect } from "react";

export function useSingleFlightPoll(poll: (signal: AbortSignal) => Promise<void>, delay: number, restartKey?: number) {
  // biome-ignore lint/correctness/useExhaustiveDependencies: An explicit refresh restarts the polling cycle.
  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let current: AbortController | undefined;
    let pending = false;
    let stopped = false;
    async function run() {
      if (stopped || document.hidden) return;
      if (current) {
        pending = true;
        return;
      }
      const controller = new AbortController();
      current = controller;
      const timeout = setTimeout(() => controller.abort(new DOMException("Polling timed out", "TimeoutError")), 15_000);
      try {
        await poll(controller.signal);
      } catch {
        // Keep the last successful state and retry at the next interval.
      } finally {
        clearTimeout(timeout);
        current = undefined;
        if (!stopped && !document.hidden) timer = setTimeout(run, pending ? 0 : delay);
        pending = false;
      }
    }
    function onVisibility() {
      clearTimeout(timer);
      if (!document.hidden) void run();
    }
    document.addEventListener("visibilitychange", onVisibility);
    void run();
    return () => {
      stopped = true;
      clearTimeout(timer);
      current?.abort();
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [poll, delay, restartKey]);
}
