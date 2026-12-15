"use client";

import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import type { AutomaticRetryPolicy } from "@/lib/types";

export const DEFAULT_MODEL_RETRY: AutomaticRetryPolicy = {
  enabled: false,
  attempts: 20,
  interval_ms: 5000,
  request_timeout_ms: 60000,
  notify: true,
  notify_interval_ms: 300000,
};

export function ModelRetrySettings({
  value,
  onChange,
  idPrefix,
  disabled = false,
}: {
  value: AutomaticRetryPolicy;
  onChange: (value: AutomaticRetryPolicy) => void;
  idPrefix: string;
  disabled?: boolean;
}) {
  const fields = [
    { key: "attempts", label: "自动重试次数", unit: 1, min: 0, max: 10000 },
    { key: "interval_ms", label: "重试间隔（秒）", unit: 1000, min: 1, max: 3600 },
    { key: "request_timeout_ms", label: "每次尝试超时（秒）", unit: 1000, min: 1, max: 300 },
    { key: "notify_interval_ms", label: "重复提醒间隔（秒）", unit: 1000, min: 1, max: 3600 },
  ] as const;
  function fieldDisabled(key: string) {
    if (disabled) return true;
    return key === "notify_interval_ms" ? !value.notify : !value.enabled;
  }
  return (
    <div className="grid gap-4">
      <div className="flex items-center justify-between gap-4">
        <Label htmlFor={`${idPrefix}-enabled`}>模型失败自动续跑</Label>
        <Switch
          id={`${idPrefix}-enabled`}
          checked={value.enabled}
          disabled={disabled}
          onCheckedChange={(enabled) => onChange({ ...value, enabled })}
        />
      </div>
      <p className="text-muted-foreground text-xs leading-relaxed">
        覆盖全部模型错误类型，包括 HTTP 4xx/5xx、超时、断流、空响应及协议错误。每次尝试独立计时，
        已交付的输出由会话检查点续跑。次数为 0 时持续重试；人工暂停、取消和已有执行预算仍生效。
      </p>
      <div className="grid grid-cols-2 gap-3">
        {fields.map((field) => (
          <div key={field.key} className="grid gap-2">
            <Label htmlFor={`${idPrefix}-${field.key}`} className="text-xs">
              {field.label}
            </Label>
            <Input
              id={`${idPrefix}-${field.key}`}
              type="number"
              min={field.min}
              max={field.max}
              step={1}
              value={value[field.key] / field.unit}
              disabled={fieldDisabled(field.key)}
              onChange={(event) => {
                const number = Number(event.target.value);
                if (Number.isFinite(number)) onChange({ ...value, [field.key]: Math.trunc(number) * field.unit });
              }}
            />
          </div>
        ))}
      </div>
      <div className="flex items-center justify-between gap-4">
        <Label htmlFor={`${idPrefix}-notify`}>失败、恢复和重试用尽时提醒用户</Label>
        <Switch
          id={`${idPrefix}-notify`}
          checked={value.notify}
          disabled={disabled}
          onCheckedChange={(notify) => onChange({ ...value, notify })}
        />
      </div>
      <p className="text-muted-foreground text-xs">
        提醒显示在站内；浏览器允许通知时也显示桌面提醒。仅包含任务编号、角色和重试状态。
      </p>
    </div>
  );
}
