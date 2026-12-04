import assert from "node:assert/strict";
import test from "node:test";
import { advanceNotifyCursor as advance, clearNotifyCursor, notifyStorage, readNotifyCursor, saveNotifyCursor } from "./browser-notify-cursor.ts";

const page = (boot_id, latest_seq, oldest_seq=1, enabled=true) => ({
  boot_id, latest_seq, oldest_seq, enabled, items: [{seq: latest_seq}],
});
const storage = () => {
  const data = new Map();
  return { getItem: k => data.get(k) ?? null, setItem: (k,v) => data.set(k,v), removeItem: k => data.delete(k) };
};

test("first handshake is silent; old instance 80 -> 3 warns once, 4 is delivered", () => {
  const first = advance(undefined,page("old",80));
  assert.deepEqual(first.items,[]);
  assert.equal(first.warning,false);
  const reset = advance(first.cursor,page("new",3));
  assert.deepEqual(reset.items,[]);
  assert.equal(reset.warning,true);
  const s = storage();
  saveNotifyCursor(s,reset.cursor);
  assert.equal(advance(readNotifyCursor(s),page("new",3)).warning,false);
  assert.deepEqual(advance(readNotifyCursor(s),page("new",4)).items,[{seq:4}]);
});

test("retention gap warns without replay; uninterrupted and disabled windows are silent", () => {
  const lost = advance({boot:"a",seq:3},page("a",210,11));
  assert.equal(lost.warning,true);
  assert.deepEqual(lost.items,[]);
  assert.equal(advance(lost.cursor,page("a",210,11)).warning,false);
  assert.equal(advance({boot:"a",seq:10},page("a",210,11)).warning,false);
  const off = advance({boot:"a",seq:3},page("b",210,11,false));
  assert.equal(off.warning,false);
  assert.deepEqual(off.items,[]);
});

test("unversioned integer is never assigned to a new instance; old server still delivers increments; logout clears both", () => {
  const s = storage();
  s.setItem("vestrail.browser_notify.last_seq","80");
  const old = readNotifyCursor(s);
  assert.deepEqual(advance(old,page(undefined,81)).items,[{seq:81}]);
  const migrated = advance(old,page("new",3));
  assert.deepEqual(migrated.items,[]);
  assert.equal(migrated.warning,false);
  assert.equal(migrated.cursor.seq,3);
  saveNotifyCursor(s,migrated.cursor);
  assert.equal(s.getItem("vestrail.browser_notify.last_seq"),null);
  s.setItem("vestrail.browser_notify.last_seq","99");
  clearNotifyCursor(s);
  assert.equal(readNotifyCursor(s),undefined);
});

test("disabled storage does not suppress the in-memory delivery decision", () => {
  const absent = notifyStorage({ get sessionStorage() { throw new Error("SecurityError"); } });
  assert.equal(readNotifyCursor(absent), undefined);
  clearNotifyCursor(absent);
  const denied = { getItem: () => { throw new Error("denied"); }, setItem: () => { throw new Error("denied"); }, removeItem: () => { throw new Error("denied"); } };
  assert.equal(readNotifyCursor(denied), undefined);
  const result = advance(undefined, page("a", 3));
  assert.deepEqual(result.items, []);
  saveNotifyCursor(denied, result.cursor);
  assert.deepEqual(advance(result.cursor, page("a",4)).items, [{seq:4}]);
  clearNotifyCursor(denied);
});
