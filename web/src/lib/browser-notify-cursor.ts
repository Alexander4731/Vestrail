import type { BrowserNotifyEventsResp } from "./types";

const key = "vestrail.browser_notify.cursor.v2";
const legacyKey = "vestrail.browser_notify.last_seq";
export const notifyLogoutEvent = "vestrail:notify-logout";
type Cursor = { boot: string | null; seq: number };

// Some privacy settings reject even accessing the sessionStorage property.
export function notifyStorage(host: Pick<Window, "sessionStorage">): Storage | undefined {
  try { return host.sessionStorage; } catch { return undefined; }
}

export function readNotifyCursor(storage: Storage | undefined): Cursor | undefined {
  if (!storage) return;
  try {
    const value = JSON.parse(storage.getItem(key) ?? "null");
    if (value && (value.boot === null || typeof value.boot === "string") && Number.isSafeInteger(value.seq) && value.seq >= 0) return value;
  } catch { /* An invalid checkpoint is equivalent to an initial handshake. */ }
  try {
    const legacy = storage.getItem(legacyKey);
    if (legacy && /^\d+$/.test(legacy) && Number.isSafeInteger(Number(legacy))) return { boot: null, seq: Number(legacy) };
  } catch { /* Storage can be disabled; delivery stays in memory. */ }
}

export function saveNotifyCursor(storage: Storage | undefined, cursor: Cursor) {
  if (!storage) return;
  try {
    storage.setItem(key, JSON.stringify(cursor));
    storage.removeItem(legacyKey);
  } catch { /* Quota/private mode must not suppress notifications. */ }
}

export function clearNotifyCursor(storage: Storage | undefined) {
  if (!storage) return;
  try {
    storage.removeItem(key);
    storage.removeItem(legacyKey);
  } catch { /* best effort cleanup */ }
}

export function advanceNotifyCursor(prior: Cursor | undefined, res: BrowserNotifyEventsResp) {
  const boot = res.boot_id || null;
  const same = prior !== undefined && prior.boot === boot;
  const reset = Boolean(boot && prior?.boot && !same);
  const gap = Boolean(boot && same && res.oldest_seq && prior.seq < res.oldest_seq - 1);
  const show = same && !gap && res.enabled;
  // Without an instance ID an old server supports monotonic best-effort delivery only.
  const seq = same && !boot ? Math.max(prior.seq, res.latest_seq) : res.latest_seq;
  const items = show ? res.items.filter(item => item.seq > prior.seq) : [];
  return { cursor: { boot, seq }, items, warning: res.enabled && (reset || gap) };
}
