import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import test from "node:test";
import ts from "typescript";

const source = readFileSync(new URL("../components/finding-verification.tsx", import.meta.url), "utf8");
const ast = ts.createSourceFile("verification.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
const component = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === "FindingVerificationPanel");
const code = ts.transpileModule(component.getText(ast).replace(/^export\s+/, ""), {
  compilerOptions: { target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.React },
}).outputText;
const flush = () => new Promise(resolve => setImmediate(resolve));
const pending = () => Promise.withResolvers();

function harness(api, initialItems = []) {
  const effects = [], cleanups = [], timers = [];
  let writes = 0, stateCount = 0, changed = 0;
  const context = {
    api, crypto: { randomUUID: () => "test-request" },
    setTimeout: callback => { timers.push(callback); return timers.length; }, clearTimeout() {},
    React: {
      createElement: (type, props, ...children) => ({ type, props: props ?? {}, children }),
      useState(initial) { const value = stateCount++ === 0 ? initialItems : initial; return [value, () => { writes++; }]; },
      useRef: initial => ({ current: initial }), useCallback: callback => callback,
      useEffect: effect => effects.push(effect),
    },
  };
  for (const name of ["Card", "CardHeader", "CardTitle", "CardDescription", "CardContent", "Button", "VerificationBadge"]) context[name] = name;
  runInNewContext(code + "\nthis.component = FindingVerificationPanel;", context);
  const tree = context.component({ finding: { id: "A", evidence_version: 1 }, onChanged: () => { changed++; } });
  function findButton(node) {
    if (node?.type === "Button" && node.props.onClick) return node;
    for (const child of node?.children ?? []) { const found = findButton(child); if (found) return found; }
  }
  return {
    commit: () => { for (const effect of effects) cleanups.push(effect()); },
    unmount: () => { for (const cleanup of cleanups) cleanup?.(); },
    run: () => findButton(tree).props.onClick(), timers,
    get writes() { return writes; }, get changed() { return changed; },
  };
}

test("successful verification refreshes the current finding", async () => {
  const c = harness({ findingVerifications: async () => ({ attempts: [] }), verifyFinding: async () => ({}) });
  c.commit(); await flush(); c.run(); await flush();
  assert.equal(c.changed, 1);
});

test("late successful verification cannot refresh a different finding after unmount", async () => {
  const response = pending(); let reads = 0;
  const c = harness({ findingVerifications: async () => { reads++; return { attempts: [] }; }, verifyFinding: () => response.promise });
  c.commit(); await flush(); c.run(); c.unmount();
  const writes = c.writes;
  response.resolve({}); await flush();
  assert.equal(c.changed, 0); assert.equal(c.writes, writes); assert.equal(reads, 1);
});

test("late verification errors do not write to a disposed component", async () => {
  const response = pending();
  const c = harness({ findingVerifications: async () => ({ attempts: [] }), verifyFinding: () => response.promise });
  c.commit(); await flush(); c.run(); c.unmount();
  const writes = c.writes;
  response.reject(Error("old finding failed")); await flush();
  assert.equal(c.changed, 0); assert.equal(c.writes, writes);
});

test("an in-flight poll cannot call the disposed finding's refresh callback", async () => {
  const response = pending();
  const c = harness({ findingVerifications: () => response.promise }, [{ id: "1", state: "running", assurance: "none" }]);
  c.commit(); c.timers[0](); c.unmount();
  const writes = c.writes;
  response.resolve({ attempts: [] }); await flush();
  assert.equal(c.changed, 0); assert.equal(c.writes, writes);
});
