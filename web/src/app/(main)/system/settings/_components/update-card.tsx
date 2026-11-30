"use client";

import * as React from "react";

import {
  CheckCircle2Icon,
  DownloadIcon,
  ExternalLinkIcon,
  RefreshCwIcon,
  RotateCcwIcon,
  TriangleAlertIcon,
} from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Progress } from "@/components/ui/progress";
import { api, sseUrl } from "@/lib/api";
import type { UpdateCheck, UpdateProgress } from "@/lib/types";

/** 等待新版本上线的最长时间。一次升级要经过三次进程启动（暂存 → 换装 → 新版），
 *  每次都是秒级，三分钟足够覆盖慢磁盘和 Docker 容器重建。 */
const RESTART_TIMEOUT_MS = 180_000;

function humanSize(n?: number): string {
  if (!n || n <= 0) return "";
  const units = ["B", "KB", "MB", "GB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

const normalizeVersion = (version: string) => version.trim().replace(/^v/, "");

function wait(ms: number, signal: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
}

function requestSignal(signal: AbortSignal) {
  return AbortSignal.any([signal, AbortSignal.timeout(8000)]);
}

async function healthVersion(signal: AbortSignal) {
  const response = await fetch("/api/health", { cache: "no-store", signal: requestSignal(signal) });
  if (!response.ok) throw new Error("健康检查暂不可用");
  return ((await response.json()) as { version?: string }).version;
}

function readUpdateStream(target: string, signal: AbortSignal, onProgress: (progress: UpdateProgress) => void) {
  return new Promise<UpdateProgress | undefined>((resolve) => {
    if (signal.aborted) return resolve(undefined);
    const stream = new EventSource(sseUrl("/api/update/stream"), { withCredentials: true });
    const finish = (progress?: UpdateProgress) => {
      clearTimeout(timeout);
      signal.removeEventListener("abort", abort);
      stream.close();
      resolve(progress);
    };
    const abort = () => finish();
    const timeout = setTimeout(abort, 6000);
    signal.addEventListener("abort", abort, { once: true });
    stream.onerror = abort;
    stream.onmessage = (event) => {
      let progress: UpdateProgress;
      try {
        progress = JSON.parse(event.data);
      } catch {
        return;
      }
      const observed = progress.target ?? progress.version;
      if (!observed || normalizeVersion(observed) !== normalizeVersion(target)) return;
      onProgress(progress);
      if (progress.phase === "failed" || progress.phase === "staged") finish(progress);
    };
  });
}

export function UpdateCard() {
  const [info, setInfo] = React.useState<UpdateCheck | null>(null);
  const [checking, setChecking] = React.useState(true);
  const [progress, setProgress] = React.useState<UpdateProgress | null>(null);
  // 与 progress 分开：暂存完成后进程就没了，SSE 会断，此时要切到轮询 /api/health。
  const [restarting, setRestarting] = React.useState(false);
  const [busy, setBusy] = React.useState(false);
  const operation = React.useRef<AbortController | null>(null);

  // quiet 同时决定要不要绕过后端缓存：进页面时的自动检查用缓存（顶栏刚查过），
  // 用户手动点「检查更新」则强制回源，否则刚发布的版本要等缓存过期才看得到。
  const check = React.useCallback((quiet = false) => {
    setChecking(true);
    api
      .checkUpdate(!quiet)
      .then((r) => {
        setInfo(r);
        if (!quiet) {
          if (r.error) toast.error("检查更新失败：" + r.error);
          else if (r.has_update) toast.success(`发现新版本 ${r.latest}`);
          else if (r.comparable) toast.success("当前已是最新版本");
        }
      })
      .catch((e) => {
        if (!quiet) toast.error("检查更新失败：" + (e as Error).message);
      })
      .finally(() => setChecking(false));
  }, []);

  React.useEffect(() => {
    check(true);
    return () => operation.current?.abort();
  }, [check]);

  async function waitForNewVersion(from: string, target: string | undefined, signal: AbortSignal) {
    setRestarting(true);
    const deadline = Date.now() + RESTART_TIMEOUT_MS;
    const previous = normalizeVersion(from);
    const expected = target && normalizeVersion(target);
    let oldReads = 0;
    while (Date.now() < deadline) {
      await wait(2000, signal);
      const version = await healthVersion(signal).catch(() => undefined);
      signal.throwIfAborted();
      if (!version) continue;
      const actual = normalizeVersion(version);
      if (expected ? actual === expected : actual !== previous) {
        toast.success("已切换到 " + version + "，正在重新加载页面");
        await wait(800, signal);
        window.location.reload();
        return;
      }
      if (actual !== previous) throw new Error("服务报告版本 " + version + "，目标是 " + target);
      if (++oldReads >= 2) {
        const status = await api.updateStatus(requestSignal(signal)).catch(() => undefined);
        let boot = status?.boot_state;
        if (!boot && oldReads === 2) {
          const check = await api.checkUpdate(false, requestSignal(signal)).catch(() => undefined);
          boot = check?.boot_state;
          if (!boot && check?.rolled_back) throw new Error(check.boot_notice || "已回滚到旧版本");
        }
        if ((boot?.rolled_back || boot?.failed_stage) &&
            (!boot.target || !expected || normalizeVersion(boot.target) === expected)) {
          throw new Error(boot.detail || "新版本启动失败，服务已恢复");
        }
      }
    }
    throw new Error("等待服务切换版本超时，请检查后端日志");
  }

  async function trackUpdate(from: string, target: string, signal: AbortSignal) {
    const deadline = Date.now() + 33 * 60_000;
    for (let attempt = 0; Date.now() < deadline; attempt++) {
      const frame = attempt < 5 ? await readUpdateStream(target, signal, setProgress) : undefined;
      signal.throwIfAborted();
      const status = frame ? undefined : await api.updateStatus(requestSignal(signal)).catch(() => undefined);
      signal.throwIfAborted();
      if (!frame && !status) return waitForNewVersion(from, target, signal);
      const progress = frame ?? status!;
      if (progress.phase === "idle") {
        const boot = status?.boot_state;
        if (boot?.rolled_back || boot?.failed_stage) throw new Error(boot.detail || "新版本启动失败");
        const version = await healthVersion(signal).catch(() => undefined);
        if (version && normalizeVersion(version) === normalizeVersion(target)) {
          return waitForNewVersion(from, target, signal);
        }
        throw new Error("服务未报告进行中的更新，请重新检查版本");
      }
      const observed = progress.target ?? progress.version;
      if (observed && normalizeVersion(observed) !== normalizeVersion(target)) {
        throw new Error("服务正在处理另一个版本，请重新检查更新");
      }
      setProgress(progress);
      if (progress.phase === "failed") throw new Error(progress.error || progress.message);
      if (progress.phase === "staged") return waitForNewVersion(from, target, signal);
      if (!status?.running) throw new Error("更新已停止，请重新检查版本");
      await wait(1500, signal);
    }
    throw new Error("等待更新进度超时，请检查后端日志");
  }

  async function runOperation(work: (signal: AbortSignal) => Promise<void>) {
    if (operation.current) return;
    const controller = new AbortController();
    operation.current = controller;
    setBusy(true);
    setProgress({ phase: "downloading", percent: 0, message: "准备中…" });
    try {
      await work(controller.signal);
    } catch (error) {
      if (!controller.signal.aborted) toast.error((error as Error).message);
    } finally {
      operation.current = null;
      if (!controller.signal.aborted) {
        setBusy(false);
        setRestarting(false);
        setProgress(null);
      }
    }
  }

  const supported = info?.self_update_supported !== false;
  const doUpdate = () => {
    const target = info?.latest;
    if (!info || !target || !supported) return;
    if (!window.confirm("确定更新到 " + target + "？更新会重启程序，正在运行的任务会被中断。")) return;
    void runOperation(async (signal) => {
      await api.applyUpdate({ target }, requestSignal(signal));
      await trackUpdate(info.current, target, signal);
    });
  };

  const doRollback = () => {
    if (!info || !supported) return;
    if (!window.confirm("回滚到上一版本？程序会重启。数据库结构会保持当前版本。")) return;
    void runOperation(async (signal) => {
      const response = await api.rollbackUpdate(requestSignal(signal));
      await waitForNewVersion(info.current, response.target, signal);
    });
  };

  const phase = progress?.phase;
  const showProgress = busy || restarting;
  // 只有下载阶段拿得到真实百分比（按 Content-Length 算）。校验/解压/等待重启都是
  // 时长不可知的阶段，进度条填满并加个脉冲动画表示"在忙但说不准还要多久"。
  const downloading = !restarting && phase === "downloading";
  const pct = downloading ? Math.max(progress?.percent ?? 0, 0) : 100;

  return (
    // 设置页是多列瀑布流布局，卡片自己负责行间距并禁止跨列断开（见 page.tsx 的注释）。
    <Card className="mb-4 break-inside-avoid md:mb-6">
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-base">
          <DownloadIcon className="size-4" />
          版本与更新
        </CardTitle>
        <CardDescription>从 GitHub 检查并安装新版本。更新会重启程序，正在运行的任务会被中断。</CardDescription>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex flex-wrap items-center gap-2 text-sm">
          <span className="text-muted-foreground">当前版本</span>
          <Badge variant="secondary" className="font-mono">
            {info?.current ?? "…"}
          </Badge>
          {info && (
            <>
              <Badge variant="outline" className="font-mono">
                {info.os}/{info.arch}
              </Badge>
              <Badge variant="outline">{info.mode === "docker" ? "Docker" : "独立程序"}</Badge>
            </>
          )}
          {info?.latest && (
            <>
              <span className="text-muted-foreground">最新版本</span>
              <Badge variant={info.has_update ? "default" : "secondary"} className="font-mono">
                {info.latest}
              </Badge>
            </>
          )}
          {info?.html_url && (
            <a
              href={info.html_url}
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1 text-xs text-muted-foreground underline-offset-4 hover:underline"
            >
              更新日志 <ExternalLinkIcon className="size-3" />
            </a>
          )}
        </div>

        {info?.boot_notice && (
          <p className="flex items-start gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 p-2 text-xs text-amber-700 dark:text-amber-400">
            <TriangleAlertIcon className="mt-0.5 size-3.5 shrink-0" />
            {info.boot_notice}
          </p>
        )}

        {info?.error && (
          <p className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-2 text-xs text-destructive">
            <TriangleAlertIcon className="mt-0.5 size-3.5 shrink-0" />
            无法连接 GitHub：{info.error}
            {"　"}可在上方配置全局代理后重试。
          </p>
        )}

        {info && !info.comparable && info.reason && <p className="text-xs text-muted-foreground">{info.reason}</p>}

        {info?.has_update && info.asset_available === false && (
          <p className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-2 text-xs text-destructive">
            <TriangleAlertIcon className="mt-0.5 size-3.5 shrink-0" />
            {info.latest} 没有提供 {info.os}/{info.arch} 的发布包（缺少 {info.asset}），无法自动更新。
          </p>
        )}

        {supported && info?.has_update && info.asset_available !== false && (
          <p className="text-xs text-muted-foreground">
            将下载 <span className="font-mono">{info.asset}</span>
            {info.size ? `（${humanSize(info.size)}）` : ""}，校验 SHA256 并冒烟测试后才会替换，失败自动保留当前版本。
          </p>
        )}

        {info && !info.has_update && info.comparable && !info.error && (
          <p className="flex items-center gap-2 text-xs text-muted-foreground">
            <CheckCircle2Icon className="size-3.5 text-emerald-600" />
            当前已是最新版本。
          </p>
        )}

        {!supported && (
          <p className="text-xs text-muted-foreground">
            {info?.self_update_reason || "当前安装不支持原地更新。"}
            {info?.mode === "docker" && (
              <> 使用 <code>docker compose pull vestrail</code> 和 <code>docker compose up -d vestrail</code> 更新。</>
            )}
          </p>
        )}

        {showProgress && (
          <div className="space-y-1.5">
            <Progress value={pct} className={downloading ? undefined : "animate-pulse"} />
            <p className="text-xs text-muted-foreground">
              {restarting ? "正在重启并应用新版本，请稍候（页面会自动刷新）…" : progress?.message}
            </p>
          </div>
        )}

        <div className="flex flex-wrap gap-2">
          <Button variant="outline" size="sm" onClick={() => check(false)} disabled={checking || busy || restarting}>
            <RefreshCwIcon className={checking ? "size-4 animate-spin" : "size-4"} />
            检查更新
          </Button>
          <Button
            size="sm"
            onClick={doUpdate}
            disabled={!supported || busy || restarting || !info?.has_update || info?.asset_available === false}
          >
            <DownloadIcon className="size-4" />
            {info?.has_update ? `更新到 ${info.latest}` : "立即更新"}
          </Button>
          {supported && info?.has_backup && (
            <Button variant="ghost" size="sm" onClick={doRollback} disabled={busy || restarting}>
              <RotateCcwIcon className="size-4" />
              回滚到上一版本
            </Button>
          )}
        </div>

        <p className="text-xs text-muted-foreground">
          一键更新依赖守护脚本重启程序。请通过 <span className="font-mono">start.sh</span>（Windows 为
          <span className="font-mono"> start.bat</span>）启动 Vestrail；直接运行 vestrail
          本体时，程序退出后不会被自动拉起。
        </p>
      </CardContent>
    </Card>
  );
}
