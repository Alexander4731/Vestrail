"use client";

import * as React from "react";

import { RefreshCwIcon } from "lucide-react";
import { toast } from "sonner";

import { DEFAULT_MODEL_RETRY, ModelRetrySettings } from "@/components/model-retry-settings";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Popover, PopoverContent, PopoverHeader, PopoverTitle, PopoverTrigger } from "@/components/ui/popover";
import { Spinner } from "@/components/ui/spinner";
import { Switch } from "@/components/ui/switch";
import { api } from "@/lib/api";
import type { AutomaticRetryPolicy } from "@/lib/types";

export function TaskRetryControl({ taskId }: { taskId: string }) {
  const [open, setOpen] = React.useState(false);
  const [loading, setLoading] = React.useState(false);
  const [saving, setSaving] = React.useState(false);
  const [loadError, setLoadError] = React.useState(false);
  const [override, setOverride] = React.useState(false);
  const [policy, setPolicy] = React.useState<AutomaticRetryPolicy>(DEFAULT_MODEL_RETRY);
  async function load(next: boolean) {
    setOpen(next);
    if (!next) return;
    setLoading(true);
    setLoadError(false);
    try {
      const result = await api.taskRetryPolicy(taskId);
      setOverride(result.policy !== null);
      setPolicy(result.policy ?? result.effective ?? DEFAULT_MODEL_RETRY);
    } catch (error) {
      setLoadError(true);
      toast.error(`读取任务重试配置失败：${(error as Error).message}`);
    } finally {
      setLoading(false);
    }
  }
  async function save() {
    if (saving || loading || loadError) return;
    setSaving(true);
    try {
      await api.saveTaskRetryPolicy(taskId, override ? policy : null);
      toast.success(override ? "任务重试配置已生效" : "任务已继承全局重试配置");
      setOpen(false);
    } catch (error) {
      toast.error(`保存任务重试配置失败：${(error as Error).message}`);
    } finally {
      setSaving(false);
    }
  }
  return (
    <Popover
      open={open}
      onOpenChange={(next) => {
        void load(next);
      }}
    >
      <PopoverTrigger asChild>
        <Button variant="outline" size="sm">
          <RefreshCwIcon /> 重试
        </Button>
      </PopoverTrigger>
      <PopoverContent align="end" className="grid w-[min(30rem,calc(100vw-2rem))] gap-4">
        <PopoverHeader>
          <PopoverTitle>任务模型重试</PopoverTitle>
        </PopoverHeader>
        {loading ? (
          <Spinner />
        ) : (
          <>
            <div className="flex items-center justify-between gap-3">
              <Label htmlFor={`task-${taskId}-retry-override`}>为此任务单独设置</Label>
              <Switch
                id={`task-${taskId}-retry-override`}
                checked={override}
                disabled={saving || loadError}
                onCheckedChange={setOverride}
              />
            </div>
            <ModelRetrySettings
              value={policy}
              onChange={setPolicy}
              idPrefix={`task-${taskId}-retry`}
              disabled={!override || saving || loadError}
            />
            <Button onClick={save} disabled={saving || loadError}>
              {saving && <Spinner />}保存
            </Button>
          </>
        )}
      </PopoverContent>
    </Popover>
  );
}
