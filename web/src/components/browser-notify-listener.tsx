"use client";

import * as React from "react";
import { toast } from "sonner";

import { api } from "@/lib/api";
import { advanceNotifyCursor, notifyLogoutEvent, notifyStorage, readNotifyCursor, saveNotifyCursor } from "@/lib/browser-notify-cursor";
import type { BrowserNotifyEvent } from "@/lib/types";

function playChime() {
  try {
    const AudioCtx = window.AudioContext || (window as unknown as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext;
    if (!AudioCtx) return;
    const ctx = new AudioCtx();
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = "sine";
    osc.frequency.setValueAtTime(880, ctx.currentTime);
    gain.gain.setValueAtTime(0.06, ctx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + 0.22);
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start();
    osc.stop(ctx.currentTime + 0.24);
    setTimeout(() => { void ctx.close(); }, 300);
  } catch {
    // 浏览器未解锁音频上下文时静默忽略
  }
}

function showBrowserNotification(ev: BrowserNotifyEvent) {
  const isApproval = ev.kind === "approval_pending";
  const isModelFailure = ev.kind === "model_retry_retrying" || ev.kind === "model_retry_exhausted";
  const navigate = () => {
    if (!ev.url) return;
    window.focus();
    window.location.assign(ev.url);
  };

  if (typeof window !== "undefined" && "Notification" in window && Notification.permission === "granted") {
    try {
      const n = new Notification(ev.title, {
        body: ev.body,
        tag: ev.tag || `vestrail-${ev.seq}`,
        icon: "/icon.png",
        requireInteraction: ev.require_interaction || isApproval,
      });
      n.onclick = () => {
        n.close();
        navigate();
      };
    } catch {
      // 某些受限环境无法构造 Notification 时回退到页内 toast
    }
  }

  if (ev.sound) {
    playChime();
  }

  const toastOpts = {
    description: ev.body,
    duration: isApproval ? 12000 : 6000,
    action: ev.url
      ? {
          label: isApproval ? "去审批" : "查看",
          onClick: navigate,
        }
      : undefined,
  };
  if (isApproval || isModelFailure) {
    toast.warning(ev.title, toastOpts);
  } else {
    toast.info(ev.title, toastOpts);
  }
}

export function BrowserNotifyListener() {
  React.useEffect(() => {
    if (typeof window === "undefined") return;
    const storage = notifyStorage(window);
    let cursor = readNotifyCursor(storage);

    let stopped = false;
    let inFlight = false;
    let pendingResync = false;
    let timer: number | undefined;

    const poll = async () => {
      if (stopped) return;
      if (inFlight) {
        pendingResync = true;
        return;
      }
      inFlight = true;
      let nextDelay = 3000;
      try {
        const res = await api.notifyBrowserEvents(cursor?.seq);
        if (stopped) return;
        const result = advanceNotifyCursor(cursor, res);
        cursor = result.cursor;
        saveNotifyCursor(storage, cursor);
        if (result.warning) {
          toast.warning("部分浏览器通知可能未显示", {
            description: "请核对待审批列表与发现记录。",
            action: { label: "查看待审批", onClick: () => window.location.assign("/system/intercept/approvals") },
          });
        }
        for (const item of result.items) showBrowserNotification(item);
        if (!res.enabled) {
          nextDelay = 15000;
        }
      } catch {
        nextDelay = 10000;
      } finally {
        inFlight = false;
        if (!stopped) {
          timer = window.setTimeout(() => { void poll(); }, pendingResync ? 0 : nextDelay);
        }
        pendingResync = false;
      }
    };

    void poll();
    const onVisible = () => {
      if (document.visibilityState === "visible" && !stopped) {
        if (timer !== undefined) window.clearTimeout(timer);
        void poll();
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    const stop = () => {
      stopped = true;
      if (timer !== undefined) window.clearTimeout(timer);
    };
    window.addEventListener(notifyLogoutEvent, stop);
    return () => {
      stop();
      window.removeEventListener(notifyLogoutEvent, stop);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, []);

  return null;
}
