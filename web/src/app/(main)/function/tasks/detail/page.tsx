"use client";

import * as React from "react";

import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";

import { ArchiveIcon, ArrowLeftIcon, BrainIcon, CircleAlertIcon, PauseIcon, PlayIcon } from "lucide-react";
import { toast } from "sonner";

import { StatusBadge } from "@/components/status-badge";
import { TaskBudgetControl } from "@/components/task-budget-control";
import { TaskEditButton } from "@/components/task-edit-button";
import { TaskLLMProfileChain } from "@/components/task-llm-profile-chain";
import { TaskRestartButton } from "@/components/task-restart-button";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from "@/components/ui/alert-dialog";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Popover,
  PopoverContent,
  PopoverDescription,
  PopoverHeader,
  PopoverTitle,
  PopoverTrigger,
} from "@/components/ui/popover";
import { Separator } from "@/components/ui/separator";
import { SidebarTrigger } from "@/components/ui/sidebar";
import { Spinner } from "@/components/ui/spinner";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { api, ApiError } from "@/lib/api";
import { useSingleFlightPoll } from "@/lib/use-single-flight-poll";
import type { InterceptApprovalRow, LLMProfile, Task } from "@/lib/types";

import { AssetsTab } from "./_tabs/assets-tab";
import { BroadcastTab } from "./_tabs/broadcast-tab";
import { CoverageGraphTab } from "./_tabs/coverage-graph-tab";
import { FindingsTab } from "./_tabs/findings-tab";
import { GraphTab } from "./_tabs/graph-tab";
import { InterceptTab } from "./_tabs/intercept-tab";
import { OverviewTab } from "./_tabs/overview-tab";
import { ReportTab } from "./_tabs/report-tab";
import { RetestsTab } from "./_tabs/retests-tab";
import { SessionsTab } from "./_tabs/sessions-tab";

const TABS = [
  { value: "sessions", label: "会话" },
  { value: "overview", label: "总览" },
  { value: "graph", label: "探索链路" },
  { value: "broadcast", label: "播报板" },
  { value: "findings", label: "发现" },
  { value: "retests", label: "复测" },
  { value: "assets", label: "测试资产" },
  { value: "coverage", label: "资产覆盖图" },
  { value: "intercept", label: "拦截审批" },
  { value: "report", label: "报告" },
];

function taskProfileIDs(task: Task): string[] {
  if (task.llm_profile_ids && task.llm_profile_ids.length > 0) {
    return task.llm_profile_ids.map(String);
  }
  return task.llm_profile_id ? [String(task.llm_profile_id)] : [];
}

function TaskLLMControl({ task, profiles, onUpdated }: { task: Task; profiles: LLMProfile[]; onUpdated: () => void }) {
  const [open, setOpen] = React.useState(false);
  const [profileIDs, setProfileIDs] = React.useState<string[]>(() => taskProfileIDs(task));
  const [activeProfileID, setActiveProfileID] = React.useState(
    task.active_llm_profile_id ? String(task.active_llm_profile_id) : (taskProfileIDs(task)[0] ?? ""),
  );
  const [saving, setSaving] = React.useState(false);
  const popoverContentRef = React.useRef<HTMLDivElement>(null);

  const chain = taskProfileIDs(task);
  const exhausted = task.llm_failover_state === "chain_exhausted";
  // 任何状态都可以改链,终态也不例外:任务结束后主 Agent 对话仍走这条链,
  // 链上模型出问题时必须能换掉,否则已完成任务就没法继续交互。
  const terminal = ["done", "failed", "timeout"].includes(task.status);
  // A null active profile on an exhausted, non-empty chain is a persisted end
  // cursor. Keep the status display honest; choosing the first profile is only
  // the editor's reset draft and does not mean it is currently active.
  let activeID = chain[0] ?? "";
  if (exhausted) activeID = "";
  if (task.active_llm_profile_id) activeID = String(task.active_llm_profile_id);
  const activeProfile = profiles.find((profile) => profile.id === activeID);
  const currentLabel = exhausted
    ? "配置链已耗尽"
    : (activeProfile?.name ?? (activeID ? `配置 #${activeID}` : "跟随默认配置"));
  const activeIndex = chain.indexOf(activeID);
  const backupCount = activeIndex >= 0 ? Math.max(0, chain.length - activeIndex - 1) : 0;
  const currentTitle = [currentLabel, activeProfile?.model, backupCount > 0 ? `${backupCount} 个备用` : ""]
    .filter(Boolean)
    .join(" · ");
  let editorDescription = "调整顺序或当前配置后，将从下一次 LLM 调用开始生效。";
  if (terminal) editorDescription = "任务已结束，改动只影响后续的主 Agent 对话。";
  let saveLabel = "保存";
  if (exhausted) saveLabel = "保存并重置";
  if (saving) saveLabel = "保存中";

  const syncDraft = React.useCallback(() => {
    const next = taskProfileIDs(task);
    setProfileIDs(next);
    setActiveProfileID(task.active_llm_profile_id ? String(task.active_llm_profile_id) : (next[0] ?? ""));
  }, [task]);

  const handleOpenChange = (next: boolean) => {
    setOpen(next);
    if (next) syncDraft();
  };

  const handleProfileIDsChange = (next: string[]) => {
    setProfileIDs(next);
    setActiveProfileID((current) => (next.includes(current) ? current : (next[0] ?? "")));
  };

  const save = async () => {
    setSaving(true);
    try {
      const result = await api.updateTaskLLMProfiles(
        task.id,
        profileIDs.map(Number),
        activeProfileID ? Number(activeProfileID) : undefined,
      );
      if (result.switch_event) {
        toast.info(result.switch_event.summary, { id: `task-${task.id}-llm-${result.switch_event.seq}` });
      } else {
        toast.success(
          result.reopened_intents > 0
            ? `LLM 配置已更新，并恢复 ${result.reopened_intents} 条额度阻塞意图`
            : "LLM 配置已更新",
        );
      }
      setOpen(false);
      onUpdated();
    } catch (error) {
      toast.error("更新失败：" + (error as Error).message);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Popover open={open} onOpenChange={handleOpenChange}>
      <PopoverTrigger asChild>
        <Button
          size="sm"
          variant={exhausted ? "destructive" : "outline"}
          aria-label="查看或切换任务 LLM 配置"
          title={currentTitle}
        >
          <BrainIcon data-icon="inline-start" />
          <span className="hidden max-w-36 truncate lg:inline">{currentLabel}</span>
          {backupCount > 0 && <span className="hidden text-muted-foreground xl:inline">+{backupCount}</span>}
        </Button>
      </PopoverTrigger>
      <PopoverContent ref={popoverContentRef} align="start" className="w-[min(28rem,calc(100vw-2rem))] gap-4 p-4">
        <PopoverHeader>
          <PopoverTitle>任务 LLM 配置链</PopoverTitle>
          <PopoverDescription>{editorDescription}</PopoverDescription>
        </PopoverHeader>

        {exhausted && (
          <Alert variant="destructive">
            <CircleAlertIcon />
            <AlertTitle>配置链额度已耗尽</AlertTitle>
            <AlertDescription>
              {task.llm_failover_reason ?? "所有已选配置均被判定为额度不足。保存配置链可重置故障状态。"}
            </AlertDescription>
          </Alert>
        )}

        <TaskLLMProfileChain
          profiles={profiles}
          value={profileIDs}
          onValueChange={handleProfileIDsChange}
          activeProfileId={activeProfileID}
          onActiveProfileChange={setActiveProfileID}
          inputId="task-llm-profiles"
          disabled={saving}
          portalContainer={popoverContentRef}
        />

        <div className="flex justify-end gap-2">
          <Button type="button" variant="outline" size="sm" onClick={() => setOpen(false)}>
            关闭
          </Button>
          <Button type="button" size="sm" onClick={save} disabled={saving}>
            {saving && <Spinner data-icon="inline-start" />}
            {saveLabel}
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}

function TaskDetailInner() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const id = searchParams.get("id") ?? "";
  const [task, setTask] = React.useState<Task | null>(null);
  const [paused, setPaused] = React.useState(false);
  const [loaded, setLoaded] = React.useState(false);
  const [tab, setTab] = React.useState("sessions");
  const [approvals, setApprovals] = React.useState<{ taskId: string; rows: InterceptApprovalRow[] }>();
  const pendingIntercepts = approvals?.taskId === id ? approvals.rows : [];
  const interceptPendingCount = pendingIntercepts.length;
  const [readError, setReadError] = React.useState<string | null>(null);
  const [lastLoaded, setLastLoaded] = React.useState<number>();
  const [profiles, setProfiles] = React.useState<LLMProfile[]>([]);
  const [archiving, setArchiving] = React.useState(false);

  React.useEffect(() => {
    api
      .llmProfiles()
      .then(setProfiles)
      .catch(() => setProfiles([]));
  }, []);

  const pollApprovals = React.useCallback(async (signal: AbortSignal) => {
    if (!id) return;
    const rows = await api.interceptActionable(id, signal);
    if (!signal.aborted) setApprovals({ taskId: id, rows: rows.filter((row) => row.status === "pending") });
  }, [id]);
  useSingleFlightPoll(pollApprovals, 5000);

  // biome-ignore lint/correctness/useExhaustiveDependencies: A route change must clear the previous task before its replacement loads.
  React.useEffect(() => {
    setTask(null);
    setLoaded(false);
    setReadError(null);
    setLastLoaded(undefined);
  }, [id]);

  const taskRevision = React.useRef(0);
  const controlPending = React.useRef(false);
  const [controlling, setControlling] = React.useState(false);
  const [refresh, setRefresh] = React.useState(0);

  // biome-ignore lint/correctness/useExhaustiveDependencies: The refresh counter intentionally restarts polling after a successful task update.
  React.useEffect(() => {
    let alive = true;
    let request: AbortController | null = null;
    ++taskRevision.current;
    const load = async () => {
      if (request || controlPending.current) return;
      const revision = taskRevision.current;
      const controller = new AbortController();
      request = controller;
      // A hung request must not permanently occupy the single polling slot.
      const timeout = setTimeout(() => controller.abort(), 15000);
      try {
        const [task, stats] = await Promise.all([
          api.task(id, controller.signal),
          api.stats(id, controller.signal).catch(() => null),
        ]);
        if (!alive || revision !== taskRevision.current) return;
        const base = { ...task };
        const active = stats?.active_task;
        if (active) {
          base.in_flight = active.in_flight;
          base.goals_total = active.goals_total;
          base.goals_met = active.goals_met;
          base.engine_mode = stats?.engine_mode ?? active.engine_mode;
          base.execution_phase = active.execution_phase;
          base.paused = active.paused;
        }
        setTask(base);
        setReadError(null);
        setLastLoaded(Date.now());
        setPaused(active?.paused ?? base.paused ?? false);
      } catch (error) {
        if (!alive || revision !== taskRevision.current) return;
        if (error instanceof ApiError && error.status === 404) {
          setTask(null);
          setReadError(null);
        } else {
          setReadError("暂时无法读取任务数据");
        }
      } finally {
        clearTimeout(timeout);
        request = null;
        if (alive && revision === taskRevision.current) setLoaded(true);
      }
    };
    void load();
    const timer = setInterval(load, 5000);
    return () => {
      alive = false;
      ++taskRevision.current;
      clearInterval(timer);
      request?.abort();
    };
  }, [id, refresh]);

  const reloadTask = React.useCallback(() => {
    ++taskRevision.current;
    setRefresh((value) => value + 1);
  }, []);

  async function controlTask(action: "pause" | "resume" | "restart") {
    if (controlPending.current || archiving || !task || task.id !== id) return;
    controlPending.current = true;
    setControlling(true);
    const revision = ++taskRevision.current;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 15000);
    try {
      const result = await api.controlTask(id, action, controller.signal);
      if (revision !== taskRevision.current) return;
      setPaused(result.paused);
      const label = { pause: "已暂停探索", resume: "已恢复探索", restart: "已重新启动任务" }[action];
      toast.success(label + (result.queued ? "，已进入队列" : ""));
    } catch (error) {
      if (revision === taskRevision.current) toast.error("操作失败：" + (error as Error).message);
    } finally {
      clearTimeout(timeout);
      controlPending.current = false;
      setControlling(false);
      setRefresh((value) => value + 1);
    }
  }

  async function archiveTask() {
    if (!task || archiving || controlPending.current) return;
    setArchiving(true);
    try {
      await api.archiveTask(task.id);
      toast.success("任务已加入归档队列");
      router.push("/function/tasks");
    } catch (error) {
      toast.error(`归档失败：${(error as Error).message}`);
      setArchiving(false);
    }
  }

  if (!task) {
    return (
      <div className="flex flex-1 flex-col items-center justify-center gap-3 p-10 text-center">
        <p className="text-muted-foreground">{readError ?? (loaded ? `任务 ${id} 已被删除、归档或不存在` : "加载中…")}</p>
        {readError && <Button onClick={reloadTask}>重试</Button>}
        {loaded && (
          <Button asChild variant="outline">
            <Link href="/function/tasks">
              <ArrowLeftIcon /> 返回任务列表
            </Link>
          </Button>
        )}
      </div>
    );
  }

  const terminal = ["done", "failed", "timeout"].includes(task.status);
  const archiveLifecycleEligible = terminal || paused || task.status === "paused";
  const canArchive = archiveLifecycleEligible && !task.archive_blocked_by_task_id;
  let archiveDisabledReason = task.queued ? "排队中的任务必须先暂停" : "运行中的任务必须先暂停";
  if (archiveLifecycleEligible && task.archive_blocked_by_task_id) {
    archiveDisabledReason = `任务被未归档任务 #${task.archive_blocked_by_task_id} 直接继承，请先归档依赖任务`;
  }
  const engineMode = paused ? "paused" : (task.engine_mode ?? "idle");
  let controlVariant: "default" | "secondary" | "outline" = "outline";
  let controlIcon = <PauseIcon data-icon="inline-start" />;
  let controlLabel = "暂停";
  if (paused) {
    controlVariant = "default";
    controlIcon = <PlayIcon data-icon="inline-start" />;
    controlLabel = "恢复";
  }
  const archiveTrigger = (
    <Button
      size="icon-sm"
      variant="ghost"
      disabled={!canArchive || archiving || controlling}
      aria-label={canArchive ? "归档任务" : archiveDisabledReason}
    >
      {archiving ? <Spinner /> : <ArchiveIcon />}
    </Button>
  );

  return (
    <Tabs value={tab} onValueChange={setTab} className="flex flex-1 flex-col gap-0">
      {/* Top fixed area */}
      <header className="sticky top-0 z-10 flex flex-col gap-2 border-b bg-background/95 px-4 py-2.5 backdrop-blur lg:px-6">
        <div className="flex items-center gap-2">
          <SidebarTrigger className="-ml-1" />
          <Button asChild variant="ghost" size="icon" className="size-7">
            <Link href="/function/tasks">
              <ArrowLeftIcon />
            </Link>
          </Button>
          <h1 className="min-w-0 flex-1 truncate text-sm font-semibold" title={task.name || task.description}>
            {task.name || task.description}
          </h1>
          <code className="hidden rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground sm:inline">
            {task.id}
          </code>
          <Separator orientation="vertical" className="mx-1 hidden h-4 sm:block" />
          <TaskEditButton task={task} onUpdated={reloadTask} />
          <TaskLLMControl task={task} profiles={profiles} onUpdated={reloadTask} />
          <TaskBudgetControl task={task} onUpdated={reloadTask} />
          {!terminal && task.worker_pool && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Badge variant="outline" className="hidden cursor-default font-mono text-xs md:inline-flex">
                  Worker {task.worker_pool.running_workers}/{task.worker_pool.desired_workers}
                </Badge>
              </TooltipTrigger>
              <TooltipContent className="max-w-xs text-xs leading-relaxed">
                <div>
                  运行中 {task.worker_pool.running_workers} / 目标并发 {task.worker_pool.desired_workers} · 就绪待领{" "}
                  {task.worker_pool.claimable_ready}
                </div>
                {task.worker_pool.draining_loops > 0 && (
                  <div>缩容收尾中 {task.worker_pool.draining_loops} 个 Worker，当前工具完成后退出</div>
                )}
                {(task.worker_pool.waiting_deps > 0 ||
                  task.worker_pool.waiting_lane_or_lock > 0 ||
                  task.worker_pool.approval_paused > 0) && (
                  <div>
                    等依赖 {task.worker_pool.waiting_deps} · 等执行线/锁 {task.worker_pool.waiting_lane_or_lock} ·
                    审批挂起 {task.worker_pool.approval_paused}
                  </div>
                )}
                {task.worker_pool.idle_reason && <div className="mt-1 opacity-90">{task.worker_pool.idle_reason}</div>}
              </TooltipContent>
            </Tooltip>
          )}
          <StatusBadge domain={terminal ? "task" : "engine"} value={terminal ? task.status : engineMode} dot />
          {!terminal &&
            !paused &&
            task.planner_health &&
            task.planner_health !== "ready" &&
            task.planner_health !== "planning" && (
              <Tooltip>
                <TooltipTrigger asChild>
                  <Badge variant="outline" className="border-amber-500/50 text-amber-600 dark:text-amber-400">
                    {{
                      waiting_model: "规划模型退避重试中",
                      needs_configuration: "规划等待可用模型（Worker 继续运行）",
                      waiting_budget: "等待调高 Token 预算",
                      waiting_input: "等待人工补充输入",
                    }[task.planner_health] ?? task.planner_health}
                  </Badge>
                </TooltipTrigger>
                {task.planner_health_reason && (
                  <TooltipContent className="max-w-sm text-xs">{task.planner_health_reason}</TooltipContent>
                )}
              </Tooltip>
            )}
          {!terminal && !paused && task.execution_phase && task.execution_phase !== "idle" ? (
            <span className="text-muted-foreground text-xs">
              {
                {
                  model: "模型请求处理中",
                  tool: "工具执行中",
                  approval: "等待审批",
                  backoff: "等待重试",
                  settling: "正在收尾",
                }[task.execution_phase]
              }
            </span>
          ) : null}
          {canArchive ? (
            <AlertDialog>
              <AlertDialogTrigger asChild>{archiveTrigger}</AlertDialogTrigger>
              <AlertDialogContent>
                <AlertDialogHeader>
                  <AlertDialogTitle>归档任务 #{task.id}？</AlertDialogTitle>
                  <AlertDialogDescription>
                    任务图谱、关联记录、独占资产与流量、工作文件和 LLM
                    历史将压缩到冷存储。归档完成后可在任务列表的“已归档”页还原。
                  </AlertDialogDescription>
                </AlertDialogHeader>
                <AlertDialogFooter>
                  <AlertDialogCancel>取消</AlertDialogCancel>
                  <AlertDialogAction onClick={() => void archiveTask()}>确认归档</AlertDialogAction>
                </AlertDialogFooter>
              </AlertDialogContent>
            </AlertDialog>
          ) : (
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="inline-flex">{archiveTrigger}</span>
              </TooltipTrigger>
              <TooltipContent>{archiveDisabledReason}</TooltipContent>
            </Tooltip>
          )}
          {terminal ? (
            <TaskRestartButton
              taskId={task.id}
              onRestart={() => controlTask("restart")}
              disabled={controlling || archiving || task.id !== id}
            />
          ) : (
            <Button
              size="sm"
              variant={controlVariant}
              onClick={() => void controlTask(paused ? "resume" : "pause")}
              disabled={controlling || archiving || task.id !== id}
            >
              {controlIcon}
              {controlLabel}
            </Button>
          )}
        </div>
        <p className="truncate text-xs text-muted-foreground">
          {paused && task.pause_reason ? `暂停原因：${task.pause_reason} · 目标：${task.goal}` : task.goal}
        </p>
        {/* Tabs */}
        <div className="no-scrollbar min-w-0 overflow-x-auto">
          <TabsList variant="default" className="min-w-max">
            {TABS.map((t) => (
              <TabsTrigger key={t.value} value={t.value}>
                {t.label}
                {t.value === "intercept" && interceptPendingCount > 0 && (
                  <span className="ml-1.5 inline-flex h-4 min-w-[16px] items-center justify-center rounded-full bg-amber-500 px-1 text-[10px] font-semibold leading-none text-white">
                    {interceptPendingCount > 99 ? "99+" : interceptPendingCount}
                  </span>
                )}
              </TabsTrigger>
            ))}
          </TabsList>
        </div>
      </header>

      {/* Tab content */}
      <div className="flex-1 p-4 lg:p-6">
        <TabsContent value="sessions" className="mt-0">
          {readError && (
            <div role="status" className="text-muted-foreground flex items-center gap-2 text-sm">
              {readError}{lastLoaded && " · 上次更新 " + new Date(lastLoaded).toLocaleTimeString()}
              <Button size="sm" variant="outline" onClick={reloadTask}>重试</Button>
            </div>
          )}
          <SessionsTab key={id} taskId={id} pendingIntercepts={pendingIntercepts} />
        </TabsContent>
        <TabsContent value="overview" className="mt-0">
          <OverviewTab taskId={id} />
        </TabsContent>
        <TabsContent value="graph" className="mt-0">
          <GraphTab taskId={id} />
        </TabsContent>
        <TabsContent value="broadcast" className="mt-0">
          <BroadcastTab taskId={id} />
        </TabsContent>
        <TabsContent value="findings" className="mt-0">
          <FindingsTab taskId={id} />
        </TabsContent>
        <TabsContent value="retests" className="mt-0">
          <RetestsTab key={id} taskId={id} />
        </TabsContent>
        <TabsContent value="assets" className="mt-0">
          <AssetsTab taskId={id} />
        </TabsContent>
        <TabsContent value="coverage" className="mt-0">
          <CoverageGraphTab taskId={id} coverageEnabled={task?.coverage_enabled !== false} />
        </TabsContent>
        <TabsContent value="intercept" className="mt-0">
          <InterceptTab taskId={id} />
        </TabsContent>
        <TabsContent value="report" className="mt-0">
          <ReportTab taskId={id} revision={JSON.stringify([task?.last_activity, task?.findings, task?.goals_met])} />
        </TabsContent>
      </div>
    </Tabs>
  );
}

// useSearchParams must sit under a Suspense boundary for static export.
export default function TaskDetailPage() {
  return (
    <React.Suspense fallback={null}>
      <TaskDetailInner />
    </React.Suspense>
  );
}
