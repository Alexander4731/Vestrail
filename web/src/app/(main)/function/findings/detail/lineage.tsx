"use client";

import * as React from "react";

import { ExplorationGraph } from "@/components/exploration-graph";
import { Button } from "@/components/ui/button";
import { api } from "@/lib/api";
import type { Edge, TaskNode } from "@/lib/types";

// FindingLineageView renders the exploration sub-graph from the task's initial
// node down to this finding's node — the same 攻击链路图 canvas as the task graph,
// scoped to just this finding's lineage.
export function FindingLineageView({ findingId }: { findingId: string }) {
  const [result, setResult] = React.useState<{
    findingId: string;
    status: "loading" | "loaded" | "error";
    nodes: TaskNode[];
    edges: Edge[];
  }>({ findingId, status: "loading", nodes: [], edges: [] });
  const [attempt, setAttempt] = React.useState(0);

  React.useEffect(() => {
    let alive = true;
    setResult({ findingId, status: "loading", nodes: [], edges: [] });
    api
      .findingLineage(findingId)
      .then((g) => {
        if (!alive) return;
        setResult({ findingId, status: "loaded", nodes: g.nodes ?? [], edges: g.edges ?? [] });
      })
      .catch(() => {
        if (alive) setResult({ findingId, status: "error", nodes: [], edges: [] });
      });
    return () => {
      alive = false;
    };
  }, [findingId, attempt]);

  // Hide the previous finding before the new effect runs as well.
  if (result.findingId !== findingId || result.status === "loading") {
    return <p role="status" className="text-muted-foreground p-6 text-sm">链路加载中…</p>;
  }

  if (result.status === "error") {
    return (
      <div role="status" className="flex items-center gap-3 p-6 text-sm">
        <p className="text-muted-foreground">暂时无法加载链路，发现详情仍可查看。</p>
        <Button variant="outline" size="sm" onClick={() => setAttempt((current) => current + 1)}>重试</Button>
      </div>
    );
  }

  if (result.nodes.length === 0) {
    return (
      <p className="text-muted-foreground p-6 text-sm">
        无链路可展示（该漏洞未关联探索节点，或所属任务已删除）。
      </p>
    );
  }

  return (
    <ExplorationGraph
      nodes={result.nodes}
      edges={result.edges}
      className="h-[68vh]"
      emptyHint="无链路"
    />
  );
}
