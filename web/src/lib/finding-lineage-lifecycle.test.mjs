import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import test from "node:test";
import ts from "typescript";

// Run the actual component with controlled effects and delayed API responses.
const source = readFileSync(new URL("../app/(main)/function/findings/detail/lineage.tsx", import.meta.url), "utf8");
const ast = ts.createSourceFile("lineage.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
const component = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === "FindingLineageView");
const compiled = ts.transpileModule(component.getText(ast).replace(/^export\s+/, ""), {
  compilerOptions: { target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.React },
}).outputText;
const flush = () => new Promise(resolve => setImmediate(resolve));
const pending = () => Promise.withResolvers();

function harness(api) {
  const states = [];
  let nextState = 0;
  let previousDependencies;
  let queuedEffect;
  let cleanup;
  let writes = 0;
  const context = {
    api,
    ExplorationGraph: "ExplorationGraph",
    Button: "Button",
    React: {
      createElement: (type, props, ...children) => ({ type, props: props ?? {}, children }),
      useState(initial) {
        const index = nextState++;
        if (!(index in states)) states[index] = initial;
        return [states[index], value => {
          writes++;
          states[index] = typeof value === "function" ? value(states[index]) : value;
        }];
      },
      useEffect(effect, dependencies) {
        if (!previousDependencies || dependencies.some((value, index) => value !== previousDependencies[index])) {
          queuedEffect = effect;
          previousDependencies = dependencies;
        }
      },
    },
  };
  runInNewContext(compiled + "\nthis.component = FindingLineageView;", context);
  return {
    render(findingId = "A") {
      nextState = 0;
      return context.component({ findingId });
    },
    commit() {
      if (!queuedEffect) return;
      cleanup?.();
      cleanup = queuedEffect();
      queuedEffect = undefined;
    },
    unmount() { cleanup?.(); },
    get writes() { return writes; },
  };
}

function textOf(tree) {
  if (typeof tree === "string") return tree;
  if (tree?.type === "ExplorationGraph" && tree.props.nodes.length === 0) return tree.props.emptyHint;
  return tree?.children.map(textOf).join("") ?? "";
}

test("only a successful empty response reports no lineage", async () => {
  const c = harness({ findingLineage: async () => ({ nodes: [], edges: [] }) });
  assert.match(textOf(c.render()), /加载中/);
  c.commit();
  await flush();
  assert.match(textOf(c.render()), /无链路可展示/);
});

test("a nonempty response renders the original graph component", async () => {
  const nodes = [{ id: 1 }], edges = [{ from: 1, to: 2 }];
  const c = harness({ findingLineage: async () => ({ nodes, edges }) });
  c.render(); c.commit(); await flush();
  const graph = c.render();
  assert.equal(graph.type, "ExplorationGraph");
  assert.equal(graph.props.nodes, nodes);
  assert.equal(graph.props.edges, edges);
});

test("a failed request displays a retry that can recover without showing an empty graph", async () => {
  let requests = 0;
  const c = harness({ findingLineage: async () => {
    if (++requests === 1) throw Error("untrusted diagnostic");
    return { nodes: [{ id: 3 }], edges: [] };
  } });
  c.render(); c.commit(); await flush();
  const error = c.render();
  assert.match(textOf(error), /暂时无法加载链路/);
  assert.doesNotMatch(textOf(error), /无链路|untrusted diagnostic/);
  const button = error.children.find(child => child.type === "Button");
  assert.equal(textOf(button), "重试");
  button.props.onClick();
  c.render(); c.commit();
  assert.match(textOf(c.render()), /加载中/);
  await flush();
  assert.equal(c.render().type, "ExplorationGraph");
  assert.equal(requests, 2);
});

test("switching a finding hides its previous graph before effects run", async () => {
  const next = pending();
  const c = harness({ findingLineage: id => id === "A" ? Promise.resolve({ nodes: [{ id: 1 }], edges: [] }) : next.promise });
  c.render("A"); c.commit(); await flush();
  assert.equal(c.render("A").type, "ExplorationGraph");
  assert.match(textOf(c.render("B")), /加载中/);
  c.commit();
  next.resolve({ nodes: [], edges: [] }); await flush();
  assert.match(textOf(c.render("B")), /无链路可展示/);
});

test("superseded and unmounted responses never write into the new finding", async () => {
  const old = pending(), next = pending();
  const c = harness({ findingLineage: id => id === "A" ? old.promise : next.promise });
  c.render("A"); c.commit();
  c.render("B"); c.commit();
  const before = c.writes;
  old.resolve({ nodes: [{ id: 1 }], edges: [] }); await flush();
  assert.equal(c.writes, before);
  assert.match(textOf(c.render("B")), /加载中/);
  c.unmount();
  next.reject(Error("late failure")); await flush();
  assert.equal(c.writes, before);
});
