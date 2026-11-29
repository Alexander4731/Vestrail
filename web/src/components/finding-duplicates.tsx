"use client";

import * as React from "react";
import Link from "next/link";
import { api } from "@/lib/api";
import type { Finding } from "@/lib/types";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export function FindingDuplicates({ finding, onSaved }: { finding: Finding; onSaved: () => void }) {
  const [items, setItems] = React.useState<{ id: string; summary: string; reason: string }[]>([]);
  const [target, setTarget] = React.useState("");
  const [error, setError] = React.useState("");
  const [busy, setBusy] = React.useState(false);
  const seq = React.useRef(0);
  React.useEffect(() => {
    setItems([]);
    setTarget("");
    setError("");
    return () => {
      seq.current++;
    };
  }, [finding.id]);
  async function candidates() {
    const request = ++seq.current;
    setBusy(true);
    try {
      const result = await api.findingDuplicateCandidates(finding.finding_id || finding.id);
      if (request === seq.current) {
        setItems(result);
        setError("");
      }
    } catch (e) {
      if (request === seq.current) setError((e as Error).message);
    } finally {
      if (request === seq.current) setBusy(false);
    }
  }
  async function save(value: string) {
    const request = ++seq.current;
    setBusy(true);
    try {
      await api.setFindingDuplicate(finding.finding_id || finding.id, value);
      if (request === seq.current) {
        setError("");
        onSaved();
      }
    } catch (e) {
      if (request === seq.current) setError((e as Error).message);
    } finally {
      if (request === seq.current) setBusy(false);
    }
  }
  return (
    <div className="space-y-2 rounded-md border p-3 text-sm">
      {finding.duplicate_of ? (
        <p>
          重复关联：
          <Link className="underline" href={`/function/findings/detail?id=${finding.duplicate_of}`}>
            发现 #{finding.duplicate_of}
          </Link>
        </p>
      ) : (
        <p>可查看相似发现，再确认重复关联。</p>
      )}
      {!finding.inherited && (
        <>
          <div className="flex flex-wrap gap-2">
            <Button variant="outline" disabled={busy} onClick={() => void candidates()}>
              查找相似发现
            </Button>
            {finding.duplicate_of && (
              <Button variant="outline" disabled={busy} onClick={() => void save("")}>
                解除关联
              </Button>
            )}
          </div>
          {items.map((item) => (
            <div key={item.id} className="border-l pl-2">
              <Link className="underline" href={`/function/findings/detail?id=${item.id}`}>
                #{item.id} {item.summary}
              </Link>
              <p className="text-muted-foreground">{item.reason}</p>
              <Button size="sm" variant="ghost" onClick={() => setTarget(item.id)}>
                选择此发现
              </Button>
            </div>
          ))}
          <div className="flex gap-2">
            <Input
              aria-label="重复发现 ID"
              placeholder="同任务的原始发现 ID"
              value={target}
              onChange={(e) => setTarget(e.target.value)}
            />
            <Button disabled={busy || !/^\d+$/.test(target)} onClick={() => void save(target)}>
              确认关联
            </Button>
          </div>
        </>
      )}
      {error && (
        <p role="alert" className="text-destructive">
          {error}
        </p>
      )}
    </div>
  );
}
