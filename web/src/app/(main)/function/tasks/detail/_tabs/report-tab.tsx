"use client";

import * as React from "react";

import { CheckIcon, CopyIcon, FileTextIcon } from "lucide-react";
import { toast } from "sonner";

import { CoverageMatrix } from "@/components/coverage-matrix";
import { Markdown } from "@/components/markdown";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { api } from "@/lib/api";
import { copyText } from "@/lib/utils";

export function ReportTab({ taskId, revision }: { taskId: string; revision?: string }) {
  const [report, setReport] = React.useState<string>("");
  const [loading, setLoading] = React.useState(true);
  const [copied, setCopied] = React.useState(false);
  const [error, setError] = React.useState<string>("");
  const [snapshotAt, setSnapshotAt] = React.useState("");
  const requestSeq = React.useRef(0);

  const load = React.useCallback(async () => {
    const request = ++requestSeq.current;
    setLoading(true);
    setError("");
    try {
      const text = await api.report(taskId);
      if (request === requestSeq.current) {
        setReport(text);
        setSnapshotAt(new Date().toLocaleString());
      }
    } catch (cause) {
      if (request === requestSeq.current) setError(cause instanceof Error ? cause.message : "报告读取失败，请重试");
    } finally {
      if (request === requestSeq.current) setLoading(false);
    }
  }, [taskId]);
  React.useEffect(() => {
    setReport("");
    setSnapshotAt("");
    void load();
    return () => {
      requestSeq.current++;
    };
  }, [load]);

  const [seenRevision, setSeenRevision] = React.useState(revision);
  React.useEffect(() => {
    setSeenRevision(revision);
  }, [snapshotAt, taskId]);
  async function copy() {
    if (!report) return;
    const ok = await copyText(report);
    if (ok) {
      setCopied(true);
      toast.success("已复制 Markdown");
      setTimeout(() => setCopied(false), 1500);
    } else {
      toast.error("复制失败，请手动选择文本复制");
    }
  }

  let content: React.ReactNode;
  if (loading && !report) {
    content = (
      <div className="flex flex-col items-center justify-center gap-2 rounded-md border border-dashed py-16 text-muted-foreground text-sm">
        <FileTextIcon className="size-8 opacity-40" />
        加载中…
      </div>
    );
  } else if (error && !report) {
    content = (
      <div className="flex flex-col items-center gap-3 rounded-md border border-destructive/30 p-8" role="alert">
        <p className="text-destructive text-sm">{error}</p>
        <Button size="sm" variant="outline" onClick={() => void load()}>
          重试
        </Button>
      </div>
    );
  } else if (report) {
    content = (
      <div className="max-h-[60vh] overflow-auto rounded-md border bg-muted/20 p-4">
        <Markdown text={report} />
      </div>
    );
  } else {
    content = (
      <div className="flex flex-col items-center justify-center gap-2 rounded-md border border-dashed py-16 text-muted-foreground text-sm">
        <FileTextIcon className="size-8 opacity-40" />
        暂无报告
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      {revision !== seenRevision && (
        <p className="text-sm text-muted-foreground">任务已有更新，点击刷新以查看最新报告与检查结果。</p>
      )}
      <CoverageMatrix key={taskId} taskId={taskId} />
      <Card>
        <CardHeader className="flex-row items-center justify-between">
          <CardTitle className="flex items-center gap-2 text-sm">
            <FileTextIcon className="size-4" /> 渗透测试报告（Markdown）
          </CardTitle>
          <div className="flex flex-wrap items-center gap-2">
            {snapshotAt && <span className="text-xs text-muted-foreground">快照 {snapshotAt}</span>}
            <Button size="sm" variant="outline" disabled={loading} onClick={() => void load()}>
              {loading ? "刷新中…" : "刷新报告"}
            </Button>
            {report && (
              <Button size="sm" variant="outline" onClick={copy}>
                {copied ? <CheckIcon /> : <CopyIcon />} 复制
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent>
          {error && report && (
            <p role="alert" className="text-destructive">
              刷新失败：{error}，当前显示上次快照。
            </p>
          )}
          {content}
        </CardContent>
      </Card>
    </div>
  );
}
