"use client";

import * as React from "react";
import { toast } from "sonner";
import { api } from "@/lib/api";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export interface OperatorRequest {
  id: number;
  title: string;
  detail: string;
  severity: "blocking_intent" | "blocking_task" | "advisory";
  status: "open" | "resolved" | "dismissed";
  intent_id?: number;
  required_fields: { name: string; label: string; type: string; required: boolean }[];
}

function RequestCard({ taskId, request, onResolved }: { taskId: string; request: OperatorRequest; onResolved: () => void }) {
  const [values, setValues] = React.useState<Record<string, string>>({});
  const [busy, setBusy] = React.useState(false);
  async function resolve(dismiss: boolean) {
    if (busy) return;
    setBusy(true);
    try {
      const result = await api.resolveOperatorRequest(taskId, request.id, dismiss ? {} : values, dismiss);
      setValues({});
      onResolved();
      if (result.resume_warning) toast.warning(result.resume_warning);
      else toast.success(result.queued ? "输入已保存，任务已排队" : dismiss ? "已忽略求助" : "已处理，将继续执行");
    } catch (error) {
      toast.error((error as Error).message || "保存失败");
    } finally {
      setBusy(false);
    }
  }
  return (
    <form className="min-w-0 space-y-3 rounded-md border border-amber-500/40 bg-amber-500/5 p-3" onSubmit={(event) => { event.preventDefault(); void resolve(false); }}>
      <div className="font-medium break-words">{request.title}</div>
      <p className="text-sm text-muted-foreground whitespace-pre-wrap break-words">{request.detail}</p>
      <p className="text-xs text-muted-foreground">
        {request.severity === "blocking_task" ? "任务等待输入" : request.severity === "blocking_intent" ? "相关意图等待输入，其他 Worker 继续运行" : "提示，不影响执行"}
      </p>
      <div className="grid gap-3 sm:grid-cols-2">
        {request.required_fields.map((field) => (
          <label key={field.name} className="min-w-0 space-y-1 text-sm">
            <span>{field.label}{field.required ? " *" : ""}</span>
            <Input
              type={["password", "cookie", "token"].includes(field.type) ? "password" : "text"}
              autoComplete="off"
              required={field.required}
              disabled={busy}
              value={values[field.name] ?? ""}
              onChange={(event) => setValues((previous) => ({ ...previous, [field.name]: event.target.value }))}
            />
          </label>
        ))}
      </div>
      <div className="flex flex-wrap gap-2">
        <Button size="sm" disabled={busy} type="submit">{busy ? "保存中…" : "提交并继续"}</Button>
        <Button size="sm" variant="outline" disabled={busy} type="button" onClick={() => void resolve(true)}>忽略</Button>
      </div>
    </form>
  );
}

export function OperatorRequests({ taskId }: { taskId: string }) {
  const [items, setItems] = React.useState<OperatorRequest[]>([]);
  const [error, setError] = React.useState("");
  const [revision, reload] = React.useReducer((value: number) => value + 1, 0);
  React.useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    setItems([]);
    async function load() {
      try {
        const result = await api.operatorRequests(taskId, controller.signal);
        if (!controller.signal.aborted) { setItems(result.items.filter((item) => item.status === "open")); setError(""); }
      } catch (failure) {
        if (!controller.signal.aborted) setError((failure as Error).message || "求助列表读取失败");
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(load, 3000);
      }
    }
    void load();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [taskId, revision]);
  if (!items.length && !error) return null;
  return <section aria-label="操作员求助" className="mb-4 space-y-3">
    {error && <p role="status" className="text-sm text-destructive">{error}</p>}
    {items.map((request) => <RequestCard key={`${taskId}:${request.id}`} taskId={taskId} request={request} onResolved={reload} />)}
  </section>;
}
