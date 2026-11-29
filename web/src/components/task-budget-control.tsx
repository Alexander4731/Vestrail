"use client";

import * as React from "react";

import { GaugeIcon, RotateCcwIcon } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Popover,
  PopoverContent,
  PopoverDescription,
  PopoverHeader,
  PopoverTitle,
  PopoverTrigger,
} from "@/components/ui/popover";
import { Spinner } from "@/components/ui/spinner";
import { api } from "@/lib/api";
import type { Task, TaskBudgetOverrides } from "@/lib/types";

function fmtCompactTokens(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
  return String(n);
}

function draftFromOverride(v?: number | null): string {
  return v === null || v === undefined ? "" : String(v);
}

function parseTriStateInt(raw: string, minVal = 0): number | null {
  const s = raw.trim();
  if (s === "") return null; // 继承全局
  const n = Number(s);
  if (!Number.isSafeInteger(n) || n < minVal) {
    throw new Error(`请输入留空（继承全局）或 >= ${minVal} 的整数`);
  }
  return n;
}

export function TaskBudgetControl({ task, onUpdated }: { task: Task; onUpdated: () => void }) {
  const [open, setOpen] = React.useState(false);
  const [saving, setSaving] = React.useState(false);

  const eff = task.effective_budget;
  const ov = eff?.overrides ?? task.budget_overrides ?? {};

  const [maxWorkers, setMaxWorkers] = React.useState("");
  const [taskTokenBudget, setTaskTokenBudget] = React.useState("");
  const [workerToolCap, setWorkerToolCap] = React.useState("");
  const [workerTurns, setWorkerTurns] = React.useState("");
  const [workerSecs, setWorkerSecs] = React.useState("");
  const [workerTokens, setWorkerTokens] = React.useState("");
  const [plannerTurns, setPlannerTurns] = React.useState("");
  const [plannerSecs, setPlannerSecs] = React.useState("");
  const [goalsTurns, setGoalsTurns] = React.useState("");
  const [timeoutSeconds, setTimeoutSeconds] = React.useState("");

  const syncDraft = React.useCallback(() => {
    const cur = task.effective_budget?.overrides ?? task.budget_overrides ?? {};
    setMaxWorkers(draftFromOverride(cur.max_workers));
    setTaskTokenBudget(draftFromOverride(cur.task_token_budget));
    setWorkerToolCap(draftFromOverride(cur.worker_max_tool_calls));
    setWorkerTurns(draftFromOverride(cur.worker_max_turns));
    setWorkerSecs(draftFromOverride(cur.worker_run_seconds));
    setWorkerTokens(draftFromOverride(cur.worker_token_budget));
    setPlannerTurns(draftFromOverride(cur.planner_max_turns));
    setPlannerSecs(draftFromOverride(cur.planner_run_seconds));
    setGoalsTurns(draftFromOverride(cur.goals_max_turns));
    setTimeoutSeconds(draftFromOverride(cur.timeout_seconds));
  }, [task]);

  const handleOpenChange = (next: boolean) => {
    setOpen(next);
    if (next) syncDraft();
  };

  async function savePatch(patch: TaskBudgetOverrides, msg = "任务预算与并发已实时生效") {
    setSaving(true);
    try {
      await api.patchTaskBudget(task.id, patch);
      toast.success(msg);
      setOpen(false);
      onUpdated();
    } catch (e) {
      toast.error(`更新预算失败：${(e as Error).message}`);
    } finally {
      setSaving(false);
    }
  }

  async function handleSave() {
    try {
      const mw = parseTriStateInt(maxWorkers, 1);
      const tTok = parseTriStateInt(taskTokenBudget, 0);
      const wTool = parseTriStateInt(workerToolCap, 0);
      const wTurn = parseTriStateInt(workerTurns, 0);
      const wSec = parseTriStateInt(workerSecs, 0);
      const wTok = parseTriStateInt(workerTokens, 0);
      const pTurn = parseTriStateInt(plannerTurns, 0);
      const pSec = parseTriStateInt(plannerSecs, 0);
      const tSec = parseTriStateInt(timeoutSeconds, 0);
      const gTurn = parseTriStateInt(goalsTurns, 0);
      const values: TaskBudgetOverrides = {
        max_workers: mw,
        task_token_budget: tTok,
        worker_max_tool_calls: wTool,
        worker_max_turns: wTurn,
        worker_run_seconds: wSec,
        worker_token_budget: wTok,
        planner_max_turns: pTurn,
        planner_run_seconds: pSec,
        timeout_seconds: tSec,
        goals_max_turns: gTurn,
      };
      const patch = Object.fromEntries(
        Object.entries(values).filter(([key, value]) => value !== (ov[key as keyof TaskBudgetOverrides] ?? null)),
      ) as TaskBudgetOverrides;
      await savePatch(patch);
    } catch (e) {
      toast.error((e as Error).message);
    }
  }

  async function handleResetAll() {
    const patch: TaskBudgetOverrides = {
      max_workers: null,
      task_token_budget: null,
      worker_max_tool_calls: null,
      worker_max_turns: null,
      worker_run_seconds: null,
      worker_token_budget: null,
      planner_max_turns: null,
      planner_run_seconds: null,
      goals_max_turns: null,
    };
    if (ov.timeout_seconds !== null && ov.timeout_seconds !== undefined) {
      patch.timeout_seconds = null;
    }
    if (ov.ignore_intent_tool_cap !== null && ov.ignore_intent_tool_cap !== undefined) {
      patch.ignore_intent_tool_cap = null;
    }
    await savePatch(patch, "已恢复继承全局预算与并发配置");
  }

  const freshUsed = eff?.task_fresh_tokens_used ?? 0;
  const freshCap = eff?.task_token_budget ?? 0;
  const waitingBudget = task.planner_health === "waiting_budget";
  const hasCustom = Object.values(ov).some((v) => v !== null && v !== undefined);

  const label =
    freshCap > 0
      ? `预算 ${fmtCompactTokens(freshUsed)} / ${fmtCompactTokens(freshCap)}`
      : `预算占用 ${fmtCompactTokens(freshUsed)}`;

  return (
    <Popover open={open} onOpenChange={handleOpenChange}>
      <PopoverTrigger asChild>
        <Button
          size="sm"
          variant={waitingBudget ? "destructive" : "outline"}
          title="实时调整本任务并发 Worker 数、轮次、工具调用上限与实际消耗 Token 预算（无需重启即时生效）"
        >
          <GaugeIcon data-icon="inline-start" />
          <span className="hidden truncate lg:inline">{label}</span>
          {hasCustom && (
            <Badge variant="secondary" className="ml-1 hidden px-1 py-0 text-[10px] xl:inline-flex">
              自定义
            </Badge>
          )}
        </Button>
      </PopoverTrigger>
      <PopoverContent
        align="end"
        collisionPadding={16}
        className="max-h-[min(calc(100dvh-2rem),var(--radix-popover-content-available-height))] w-[min(32rem,calc(100vw-2rem))] gap-3 overflow-y-auto p-4"
      >
        <PopoverHeader>
          <PopoverTitle className="flex items-center justify-between gap-2">
            <span>任务实时预算与弹性并发</span>
            {hasCustom && (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-xs"
                disabled={saving}
                onClick={() => void handleResetAll()}
              >
                <RotateCcwIcon className="size-3" /> 恢复继承全局
              </Button>
            )}
          </PopoverTitle>
          <PopoverDescription>
            修改后对运行中任务<b>实时热生效</b>（无需暂停或重启）。<b>留空 = 继承全局</b>，<b>0 = 不限制</b>
            （并发数须 ≥1）。Token 按<b>实际消耗口径</b>计量（自动扣除缓存命中读取 Token）。
          </PopoverDescription>
        </PopoverHeader>

        {eff && (
          <div className="rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
            预算已占用：<b className="font-mono text-foreground">{eff.task_fresh_tokens_used.toLocaleString()}</b>
            {(eff.task_estimated_tokens ?? 0) > 0 && (
              <span>（含未知用量估算 {eff.task_estimated_tokens?.toLocaleString()}）</span>
            )}
            {eff.usage_error && <span className="text-destructive"> · {eff.usage_error}</span>}
            {eff.task_reserved_tokens > 0 && <span>（在途预留 {eff.task_reserved_tokens.toLocaleString()}）</span>}
            {" · "}当前生效并发：<b className="font-mono text-foreground">{eff.workers}</b>（
            {eff.workers_source === "task" ? "任务自定义" : "全局默认"}）
          </div>
        )}

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="grid gap-1">
            <Label className="text-xs">
              Work Agent 并发数 <span className="text-muted-foreground font-normal">（当前 {eff?.workers ?? 3}）</span>
            </Label>
            <Input
              type="number"
              min={1}
              placeholder="留空 = 继承全局"
              value={maxWorkers}
              onChange={(e) => setMaxWorkers(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              任务总新鲜 Token 预算{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.task_token_budget ? fmtCompactTokens(eff.task_token_budget) : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={taskTokenBudget}
              onChange={(e) => setTaskTokenBudget(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              单意图探测工具上限{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.worker_max_tool_calls ? eff.worker_max_tool_calls : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={workerToolCap}
              onChange={(e) => setWorkerToolCap(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              单意图最大轮次{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.worker_max_turns ? eff.worker_max_turns : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={workerTurns}
              onChange={(e) => setWorkerTurns(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              单意图探索时长（秒）{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.worker_run_seconds ? `${eff.worker_run_seconds}s` : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={workerSecs}
              onChange={(e) => setWorkerSecs(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              单意图新鲜 Token 上限{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.worker_token_budget ? fmtCompactTokens(eff.worker_token_budget) : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={workerTokens}
              onChange={(e) => setWorkerTokens(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              规划器单轮最大轮次{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.planner_max_turns ? eff.planner_max_turns : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={plannerTurns}
              onChange={(e) => setPlannerTurns(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              规划器单轮时长（秒）{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.planner_run_seconds ? `${eff.planner_run_seconds}s` : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={plannerSecs}
              onChange={(e) => setPlannerSecs(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">目标拆解最大轮次</Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=继承 · 0=不限"
              value={goalsTurns}
              onChange={(e) => setGoalsTurns(e.target.value)}
            />
          </div>
          <div className="grid gap-1">
            <Label className="text-xs">
              任务总超时（秒）{" "}
              <span className="text-muted-foreground font-normal">
                （当前 {eff?.timeout_seconds ? `${eff.timeout_seconds}s` : "不限"}）
              </span>
            </Label>
            <Input
              type="number"
              min={0}
              placeholder="留空=不改 · 0=不限"
              value={timeoutSeconds}
              onChange={(e) => setTimeoutSeconds(e.target.value)}
            />
          </div>
        </div>

        <div className="flex justify-end gap-2 pt-1">
          <Button type="button" variant="outline" size="sm" onClick={() => setOpen(false)}>
            取消
          </Button>
          <Button type="button" size="sm" disabled={saving} onClick={() => void handleSave()}>
            {saving && <Spinner data-icon="inline-start" />}
            {saving ? "生效中…" : "立即应用"}
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}
