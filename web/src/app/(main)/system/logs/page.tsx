"use client";

import * as React from "react";

import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { sseUrl } from "@/lib/api";
import { MOCK } from "@/lib/mock/enabled";
import type { LogLine } from "@/lib/types";
import { cn } from "@/lib/utils";

// Mock demo：无后端 SSE，塞几行示例日志。
const MOCK_LOGS: LogLine[] = [
  {
    seq: 1,
    ts: "2026-07-26T03:55:00Z",
    level: "info",
    tag: "engine",
    text: "Vestrail v0.1.0 backend listening on :8787 (workers=3)",
  },
  {
    seq: 2,
    ts: "2026-07-26T03:55:01Z",
    level: "info",
    tag: "config",
    text: "LLM configured from DB: anthropic / claude-opus-4-8",
  },
  {
    seq: 3,
    ts: "2026-07-26T03:56:10Z",
    level: "info",
    tag: "planner",
    text: "task t-acme-web: 第 3 轮规划，生成意图 i-4",
  },
  {
    seq: 4,
    ts: "2026-07-26T03:57:00Z",
    level: "warn",
    tag: "guard",
    text: "block bash: 目标越界 out.evil.example 不在 scope 内",
  },
  {
    seq: 5,
    ts: "2026-07-26T03:57:30Z",
    level: "info",
    tag: "work#1",
    text: "report_finding: Default Credentials (high) 已落库",
  },
  {
    seq: 6,
    ts: "2026-07-26T03:58:20Z",
    level: "error",
    tag: "work#3",
    text: "intercept: mysqldump 命中破坏性规则，等待人工审批",
  },
];

const levelTone: Record<LogLine["level"], string> = {
  info: "text-foreground/80",
  warn: "text-amber-600 dark:text-amber-400",
  error: "text-red-600 dark:text-red-400",
};
const levelDot: Record<LogLine["level"], string> = {
  info: "bg-muted-foreground/40",
  warn: "bg-amber-500",
  error: "bg-red-500",
};

function fmtTime(ts: string) {
  const d = new Date(ts);
  if (isNaN(d.getTime())) return "";
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function logKey(line: LogLine) {
  return line.boot_id ? `${line.boot_id}:${line.seq}` : line.db_id ? `db:${line.db_id}` : `legacy:${line.seq}`;
}

function compareLogs(left: LogLine, right: LogLine) {
  if (left.boot_id && left.boot_id === right.boot_id) return left.seq - right.seq;
  if (left.db_id && right.db_id) return left.db_id - right.db_id;
  return Date.parse(left.ts) - Date.parse(right.ts);
}

function mergeLogs(lines: LogLine[], sort = false, limit = 5000) {
  const keys = new Set<string>();
  const dbIds = new Set<number>();
  const merged = lines.filter((line) => {
    const key = logKey(line);
    if (keys.has(key) || (line.db_id && dbIds.has(line.db_id))) return false;
    keys.add(key);
    if (line.db_id) dbIds.add(line.db_id);
    return true;
  });
  if (sort) merged.sort(compareLogs);
  return merged.slice(-limit);
}

export default function LogsPage() {
  const [lines, setLines] = React.useState<LogLine[]>([]);
  const [q, setQ] = React.useState("");
  const [level, setLevel] = React.useState<"all" | LogLine["level"]>("all");
  const [paused, setPaused] = React.useState(false);
  const [loadingHistory, setLoadingHistory] = React.useState(false);
  const [hasMore, setHasMore] = React.useState(false);
  const bottom = React.useRef<HTMLDivElement>(null);
  const stick = React.useRef(true);
  const pausedRef = React.useRef(false);
  const pausedBuffer = React.useRef<LogLine[]>([]);

  function togglePaused() {
    const next = !pausedRef.current;
    pausedRef.current = next;
    if (!next) {
      const buffered = pausedBuffer.current;
      pausedBuffer.current = [];
      setLines((prev) => mergeLogs([...buffered, ...prev], true));
    }
    setPaused(next);
  }

  // Minimum db_id seen — used as the cursor for loading older history.
  const minDbId = React.useMemo(() => {
    let min = 0;
    for (const l of lines) {
      if (l.db_id && (min === 0 || l.db_id < min)) min = l.db_id;
    }
    return min;
  }, [lines]);

  // Live tail via SSE. on connect, replays whatever is in the ring (includes
  // DB-restored history from the last 100 rows written before restart).
  React.useEffect(() => {
    if (MOCK) {
      setLines(MOCK_LOGS);
      return;
    }
    const es = new EventSource(sseUrl("/api/logs/stream?since=0"), { withCredentials: true });
    let gapFrom: number | undefined;
    let fillingGap = false;
    let retry: ReturnType<typeof setTimeout> | undefined;
    const controller = new AbortController();

    async function fillGap() {
      if (fillingGap || gapFrom === undefined) return;
      fillingGap = true;
      clearTimeout(retry);
      const after = gapFrom;
      gapFrom = undefined;
      let cursor = after;
      try {
        for (;;) {
          const response = await fetch(sseUrl(`/api/logs/history?after=${cursor}&limit=500`), {
            credentials: "include",
            signal: controller.signal,
          });
          if (!response.ok) throw new Error("log history unavailable");
          const data = (await response.json()) as { items: LogLine[]; has_more: boolean };
          if (!data.items.length) break;
          if (pausedRef.current) {
            pausedBuffer.current = mergeLogs([...data.items, ...pausedBuffer.current], true, 3000);
          } else {
            setLines((prev) => mergeLogs([...data.items, ...prev], true));
          }
          const next = data.items.at(-1)?.db_id ?? cursor;
          if (!data.has_more || next <= cursor) break;
          cursor = next;
        }
      } catch {
        if (!controller.signal.aborted) gapFrom = Math.min(gapFrom ?? cursor, cursor);
      } finally {
        fillingGap = false;
        if (gapFrom !== undefined && !controller.signal.aborted) retry = setTimeout(() => void fillGap(), 5000);
      }
    }
    es.addEventListener("gap", (event: MessageEvent<string>) => {
      const after = Number(event.data);
      if (!Number.isSafeInteger(after) || after < 0) return;
      gapFrom = Math.min(gapFrom ?? after, after);
      void fillGap();
    });
    es.addEventListener("cursor", () => void fillGap());
    es.onopen = () => void fillGap();
    es.onmessage = (e) => {
      try {
        const l = JSON.parse(e.data) as LogLine;
        if (pausedRef.current) {
          pausedBuffer.current.push(l);
          if (pausedBuffer.current.length > 3000) {
            pausedBuffer.current.shift();
          }
          return;
        }
        setLines((prev) => mergeLogs([...prev, l]));
      } catch {
        /* ignore malformed frame */
      }
    };
    return () => {
      controller.abort();
      clearTimeout(retry);
      es.close();
    };
  }, []);

  // Mark "has more" once we have any db_id in view.
  React.useEffect(() => {
    if (minDbId > 1) setHasMore(true);
  }, [minDbId]);

  async function loadOlderHistory() {
    if (loadingHistory) return;
    setLoadingHistory(true);
    try {
      const params = minDbId > 0 ? `?before=${minDbId}&limit=200` : `?limit=200`;
      const res = await fetch(`/api/logs/history${params}`);
      if (!res.ok) return;
      const data = (await res.json()) as { items: LogLine[]; has_more: boolean };
      if (data.items?.length) {
        setLines((prev) => mergeLogs([...data.items, ...prev]));
      }
      setHasMore(data.has_more ?? false);
    } finally {
      setLoadingHistory(false);
    }
  }

  const filtered = React.useMemo(() => {
    const needle = q.trim().toLowerCase();
    return lines.filter(
      (l) =>
        (level === "all" || l.level === level) &&
        (!needle || l.text.toLowerCase().includes(needle) || l.tag.toLowerCase().includes(needle)),
    );
  }, [lines, q, level]);

  // biome-ignore lint/correctness/useExhaustiveDependencies: Newly filtered log entries trigger scrolling even when the count is unchanged.
  React.useEffect(() => {
    if (stick.current && !paused) bottom.current?.scrollIntoView();
  }, [filtered, paused]);

  const counts = React.useMemo(() => {
    let warn = 0,
      error = 0;
    for (const l of lines) {
      if (l.level === "warn") warn++;
      else if (l.level === "error") error++;
    }
    return { warn, error, total: lines.length };
  }, [lines]);

  return (
    <div className="flex flex-1 flex-col gap-3">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">系统日志</h1>
        <p className="text-muted-foreground text-sm">后端实时日志流(planner / worker / 数据库 / 流量 …)</p>
      </div>
      <div className="flex flex-1 flex-col gap-3">
        <div className="flex flex-wrap items-center gap-2">
          <Input
            placeholder="过滤(文本 / tag)…"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            className="h-8 max-w-xs"
          />
          <div className="flex gap-1">
            {(["all", "info", "warn", "error"] as const).map((lv) => (
              <Button
                key={lv}
                size="sm"
                variant={level === lv ? "default" : "outline"}
                className="h-8"
                onClick={() => setLevel(lv)}
              >
                {lv === "all" ? "全部" : lv}
              </Button>
            ))}
          </div>
          <Button
            size="sm"
            variant={paused ? "default" : "outline"}
            className="h-8"
            onClick={togglePaused}
          >
            {paused ? "已暂停" : "暂停"}
          </Button>
          <Button size="sm" variant="outline" className="h-8" onClick={() => {
            pausedBuffer.current = [];
            setLines([]);
          }}>
            清空
          </Button>
          <span className="ml-auto text-xs text-muted-foreground">
            {counts.total} 行 · <span className="text-amber-600 dark:text-amber-400">{counts.warn} 警告</span> ·{" "}
            <span className="text-red-600 dark:text-red-400">{counts.error} 错误</span>
          </span>
        </div>

        <div
          onScroll={(e) => {
            const el = e.currentTarget;
            stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
          }}
          className="h-[calc(100vh-14rem)] overflow-auto rounded-lg border bg-card p-2 font-mono text-xs leading-relaxed"
        >
          {hasMore && (
            <div className="flex justify-center py-2">
              <Button
                size="sm"
                variant="outline"
                className="h-7 text-xs"
                disabled={loadingHistory}
                onClick={loadOlderHistory}
              >
                {loadingHistory ? "加载中…" : "加载更早日志"}
              </Button>
            </div>
          )}
          {filtered.length === 0 ? (
            <p className="py-10 text-center text-muted-foreground">暂无日志。</p>
          ) : (
            filtered.map((l) => {
              const body =
                l.tag && l.text.startsWith("[" + l.tag + "]") ? l.text.slice(l.tag.length + 2).trimStart() : l.text;
              return (
                <div key={logKey(l)} className="flex items-start gap-2 px-1 py-0.5 hover:bg-muted/40">
                  <span className={cn("mt-1.5 size-1.5 shrink-0 rounded-full", levelDot[l.level])} />
                  <span className="shrink-0 tabular-nums text-muted-foreground">{fmtTime(l.ts)}</span>
                  {l.tag && (
                    <span className="shrink-0 rounded bg-muted px-1 text-[10px] text-foreground/70">{l.tag}</span>
                  )}
                  <span className={cn("min-w-0 whitespace-pre-wrap break-words", levelTone[l.level])}>{body}</span>
                </div>
              );
            })
          )}
          <div ref={bottom} />
        </div>
      </div>
    </div>
  );
}
