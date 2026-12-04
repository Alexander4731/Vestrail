import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import test from "node:test";
import ts from "typescript";
import * as cursor from "./browser-notify-cursor.ts";

// Execute the component's actual effect and callbacks with delayed synthetic I/O.
const source = readFileSync(new URL("../app/(main)/function/tasks/detail/_tabs/sessions-tab.tsx", import.meta.url), "utf8");
const ast = ts.createSourceFile("sessions.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
function find(node, pred) {
  if (pred(node)) return node;
  return ts.forEachChild(node, child => find(child,pred));
}
const boot = find(ast, n => ts.isCallExpression(n) && n.expression.getText(ast) === "React.useEffect" && n.arguments[0].getText(ast).includes("reqTokenRef.current.mainboot"));
const loadLatest = find(ast,n=>ts.isVariableDeclaration(n) && n.name.getText(ast)==="loadSession").initializer.arguments[0];
const helpers = ["sessionKeyOf","mergeBySeq","emptyState"].map(name=>find(ast,n=>ts.isFunctionDeclaration(n) && n.name?.getText(ast)===name).getText(ast));
function js(s) { return ts.transpileModule(s,{ compilerOptions:{target:ts.ScriptTarget.ES2022} }).outputText; }
function harness(mock=false) {
  const c={MOCK:mock,taskId:"A",api:{},MAIN_ID:"main",PAGE:200,MAX_KEEP:1000, mainSessionKey:n=>"main:"+n,mainSessionId:n=>"m"+n,sseUrl:u=>u,encodeURIComponent,stream:null,store:{},live:[],EventSource:class {
    constructor(){c.stream=this} close(){}
  }};
  for(const k of ["snapshot","llmToastSeq","reqToken","loadingKeys","es","activeKey","atBottom"]) c[k+"Ref"]={current:undefined};
  for(const k of ["Intents","IntentAssets","OlderIntents","FirstIntentsHasMore","OlderIntentsHasMore","HasLoadedOlderIntentsPage","TaskTokens","SessionTokens","LLMResolutions","ActiveId","MainSegs","CurrentSeg"]) c["set"+k]=()=>{};
  c.setStore=fn=>{ c.store=typeof fn==="function"?fn(c.store):fn; };
  c.setSseLive=v=>c.live.push(v);
  runInNewContext(js(helpers.join("\n")+"\nthis.boot=("+boot.arguments[0].getText(ast)+");this.loadLatest=("+loadLatest.getText(ast)+");"), c);
  c.patchStore=(k,fn)=>{c.store[k]=fn(c.store[k]??c.emptyState())};
  return c;
}
const flush=()=>new Promise(resolve=>setImmediate(resolve));
const pending=()=>Promise.withResolvers();
const segment={sessions:[{seq:0}],current:0};
const event=seq=>({seq,worker:"system",kind:"text",ts:"fixture"});
test("listener shows an event with denied storage, drops a response arriving after logout", async()=>{
  const src = readFileSync(new URL("../components/browser-notify-listener.tsx",import.meta.url),"utf8");
  const file = ts.createSourceFile("listener.tsx",src,ts.ScriptTarget.Latest,true,ts.ScriptKind.TSX);
  const fn = find(file,n=>ts.isFunctionDeclaration(n) && n.name?.getText(file)==="BrowserNotifyListener");
  const timers=[], shown=[], events=new EventTarget();
  const win=Object.assign(events, {
    sessionStorage:{getItem(){throw Error("denied");},setItem(){throw Error("quota");}},
    setTimeout:cb=>timers.push(cb),clearTimeout:()=>{},
  });
  let seq=3;
  const api={notifyBrowserEvents:async()=>({boot_id:"A",oldest_seq:1,latest_seq:seq,enabled:true,items:[{seq}]})};
  const ctx={...cursor,window:win,document:new EventTarget(),api,React:{useEffect:effect=>effect()},showBrowserNotification:item=>shown.push(item.seq)};
  runInNewContext(js(fn.getText(file).replace(/^export\s+/,"")+"\nBrowserNotifyListener();"),ctx);
  await flush(); seq=4; timers.shift()(); await flush();
  assert.deepEqual(shown,[4]);
  const late=pending();
  api.notifyBrowserEvents=()=>late.promise;
  timers.shift()(); win.dispatchEvent(new Event(cursor.notifyLogoutEvent));
  late.resolve({boot_id:"A",oldest_seq:1,latest_seq:5,enabled:true,items:[{seq:5}]});
  await flush();
  assert.deepEqual(shown,[4]);assert.equal(timers.length,0);
});
test("old bootstrap finalizer cannot erase B's reservation; closing A ignores late mock errors",async()=>{
  const a=pending(), b=pending(), c=harness();
  c.api.mainSessions=()=>a.promise;
  c.boot()();
  c.taskId="B"; c.api.mainSessions=()=>b.promise;
  const close=c.boot();
  a.resolve(segment); await flush();
  assert.ok(c.loadingKeysRef.current.has("main:0"));
  close(); b.reject(Error("done")); await flush();
  const mock=harness(true), late=pending(), next=pending();
  mock.api.activity=()=>late.promise; mock.boot()();
  mock.api.activity=()=>next.promise; const stop=mock.boot();
  late.reject(Error("old mock failed")); await flush();
  assert.equal(Object.keys(mock.store).length,0);
  stop();next.resolve({items:[]});await flush();
});
test("one audit page overlaps live frames without duplication; disposed SSE callbacks are inert",async()=>{
  const c=harness(), audit=pending(), calls=[];
  c.api.mainSessions=async()=>segment;
  c.api.activityHistory=async(task,key,before,limit)=>{
    calls.push([task,key,before,limit]);
    return key==="system"?audit.promise:{items:[],snapshotCursor:50,hasMore:false};
  };
  const close=c.boot(); await flush();
  c.activeKeyRef.current="system"; c.loadLatest("system");
  const old=c.stream;
  old.onmessage({data:JSON.stringify(event(51))});
  audit.resolve({items:[event(51)],snapshotCursor:51,hasMore:false});await flush();
  assert.equal(c.store.system.items.length,1);
  assert.deepEqual(calls.filter(row=>row[1]==="system"),[["A","system",0,200]]);
  close(); const before=JSON.stringify(c.store), n=c.live.length;
  old.onmessage({data:JSON.stringify(event(52))}); old.onopen();old.onerror();
  assert.equal(JSON.stringify(c.store),before);
  assert.equal(c.live.length,n);
});
