import { describe, it, expect } from 'vitest';
import type { ProjectDefinition, NodeInstance } from '../types';
import { runPreflight } from './preflight';
import { isLogicLocked, lockReasonText, type LockState } from './types';
import type { ProjectionCatalog } from './apply';
import type { EditOp } from '../../../protocol';

const catalog: ProjectionCatalog = {
  Text: { defaultInputs: [], defaultOutputs: [{ name: 'value', portType: 'String', required: true }] },
  Debug: { defaultInputs: [{ name: 'data', portType: 'T', required: true }], defaultOutputs: [] },
};

function node(partial: Partial<NodeInstance> & { id: string; nodeType: string }): NodeInstance {
  return {
    label: null, config: {}, position: { x: 0, y: 0 },
    inputs: [], outputs: [], features: {}, scope: [],
    ...partial,
  };
}

function fixture(): ProjectDefinition {
  return {
    id: 'p1',
    nodes: [
      node({ id: 'G', nodeType: 'Group', label: 'G' }),
      node({ id: 'G.a', nodeType: 'Text', parentId: 'G', config: { parentId: 'G' } }),
      node({ id: 'a', nodeType: 'Text' }),
      node({ id: 'b', nodeType: 'Debug' }),
      node({ id: 'c', nodeType: 'Debug' }),
    ],
    edges: [
      { id: 'e1', source: 'a', target: 'b', sourceHandle: 'value', targetHandle: 'data' },
    ],
  };
}

const unlocked: LockState = { codeEditLockUntil: null, lockGraphLogic: false };
const NOW = 1_000_000;

const addEdge = (source: string, target: string, scopeGroup: string | null = null): EditOp =>
  ({ op: 'add_edge', source, sourcePort: 'value', target, targetPort: 'data', scopeGroup });

describe('lock state', () => {
  it('auto-lock engages until the deadline and expires on its own', () => {
    const lock: LockState = { codeEditLockUntil: NOW + 1000, lockGraphLogic: false };
    expect(isLogicLocked(lock, NOW)).toBe(true);
    expect(isLogicLocked(lock, NOW + 1001)).toBe(false);
    expect(lockReasonText(lock, NOW)).toMatch(/Weft code is being edited/);
  });

  it('explicit lock carries its reason', () => {
    const lock: LockState = { codeEditLockUntil: null, lockGraphLogic: true, lockReason: 'AI is editing' };
    expect(isLogicLocked(lock, NOW)).toBe(true);
    expect(lockReasonText(lock, NOW)).toBe('Graph logic locked (AI is editing)');
  });

  it('rejects any source op while locked, with the lock reason', () => {
    const lock: LockState = { codeEditLockUntil: NOW + 1000, lockGraphLogic: false };
    const r = runPreflight([{ op: 'remove_node', node: 'a' }], fixture(), lock, catalog, NOW);
    expect(r).toEqual({ ok: false, reason: 'Graph logic locked (Weft code is being edited)' });
  });

  it("another install's program refuses every source op, whatever else is released", () => {
    const lock: LockState = { codeEditLockUntil: null, lockGraphLogic: false, installReadOnly: 'prod' };
    expect(isLogicLocked(lock, NOW)).toBe(true);
    const r = runPreflight([{ op: 'remove_node', node: 'a' }], fixture(), lock, catalog, NOW);
    expect(r).toEqual({ ok: false, reason: expect.stringMatching(/what prod runs, read-only; switch to local/) });
  });

  it('an empty batch (layout-only gesture) bypasses the lock', () => {
    const lock: LockState = { codeEditLockUntil: NOW + 1000, lockGraphLogic: false };
    expect(runPreflight([], fixture(), lock, catalog, NOW).ok).toBe(true);
  });
});

describe('cycle rule', () => {
  it('rejects a connection that closes a cycle', () => {
    const p = fixture();
    p.nodes.push(node({ id: 'd', nodeType: 'Text' }));
    p.edges.push({ id: 'e2', source: 'b', target: 'c', sourceHandle: 'x', targetHandle: 'data' });
    const r = runPreflight([addEdge('c', 'a')], p, unlocked, catalog, NOW);
    // c -> a would close a (a -> b -> c -> a) cycle... only if a feeds the
    // chain; a -> b exists, b -> c exists, so c -> a closes it.
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/cycle/);
  });

  it('accepts a straight-line connection', () => {
    expect(runPreflight([addEdge('a', 'c')], fixture(), unlocked, catalog, NOW).ok).toBe(true);
  });

  it('ignores __inner pass-through edges when hunting cycles', () => {
    const p = fixture();
    p.edges.push({ id: 'e3', source: 'G', target: 'G.a', sourceHandle: 'in__inner', targetHandle: 'data' });
    expect(runPreflight([addEdge('a', 'c')], p, unlocked, catalog, NOW).ok).toBe(true);
  });

  it('rejects a cyclic BATCH where each edge alone is acyclic', () => {
    // a->b and b->a: neither edge alone closes a cycle against the original
    // graph, but together they do. The batch must be folded op-by-op so the
    // second edge is checked against the first already applied.
    const p = fixture();
    p.edges = []; // start clean so only the batch's edges matter
    const r = runPreflight([addEdge('a', 'b'), addEdge('b', 'a')], p, unlocked, catalog, NOW);
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/cycle/);
  });
});

// Each program below was checked against the compiler (`weft validate`):
// it reports `graph-cycle` for exactly the ones refused here.
describe('cycle rule through a group, a loop and an include', () => {
  const wire = (source: string, sourcePort: string, target: string, targetPort: string, scopeGroup: string | null = null): EditOp =>
    ({ op: 'add_edge', source, sourcePort, target, targetPort, scopeGroup });
  const leg = (source: string, sourceHandle: string, target: string, targetHandle: string) =>
    ({ id: `e-${source}-${sourceHandle}-${target}-${targetHandle}`, source, target, sourceHandle, targetHandle });

  /** `a` beside a box `g` (a group unless told otherwise) holding `m` and `n`. */
  function boxed(nodeType = 'Group', edges: ReturnType<typeof leg>[] = []): ProjectDefinition {
    return {
      id: 'p1',
      nodes: [
        node({ id: 'g', nodeType }),
        node({ id: 'g.m', nodeType: 'Not', parentId: 'g' }),
        node({ id: 'g.n', nodeType: 'Not', parentId: 'g' }),
        node({ id: 'a', nodeType: 'Not' }),
      ],
      edges,
    };
  }
  const check = (ops: EditOp[], p: ProjectDefinition) => runPreflight(ops, p, unlocked, catalog, NOW);

  it('accepts a wire out of a group whose other chain the same node feeds', () => {
    // a -> g.x -> m, and n -> g.y: reading g.y back into a runs n, a, m.
    const p = boxed('Group', [
      leg('a', 'value', 'g', 'x'),
      leg('g', 'x__inner', 'g.m', 'value'),
      leg('g.n', 'value', 'g', 'y__inner'),
    ]);
    expect(check([wire('g', 'y', 'a', 'value')], p)).toEqual({ ok: true });
  });

  it('refuses a wire that closes a cycle through a group', () => {
    // a -> g.x -> m -> g.y -> a
    const p = boxed('Group', [
      leg('a', 'value', 'g', 'x'),
      leg('g', 'x__inner', 'g.m', 'value'),
      leg('g.m', 'value', 'g', 'y__inner'),
    ]);
    expect(check([wire('g', 'y', 'a', 'value')], p)).toEqual({ ok: false, reason: 'This connection would create a cycle' });
  });

  it('refuses the leg inside a group that closes a cycle around it', () => {
    // a -> g.x, m -> g.y -> a: `m.value = self.x` is the missing leg.
    const p = boxed('Group', [
      leg('a', 'value', 'g', 'x'),
      leg('g.m', 'value', 'g', 'y__inner'),
      leg('g', 'y', 'a', 'value'),
    ]);
    expect(check([wire('self', 'x', 'm', 'value', 'g')], p).ok).toBe(false);
    expect(check([wire('self', 'x', 'n', 'value', 'g')], p).ok).toBe(true);
  });

  it('refuses a cycle through a port a group only passes on', () => {
    // self.y = self.x, a -> g.x, g.y -> a
    const p = boxed('Group', [
      leg('a', 'value', 'g', 'x'),
      leg('g', 'x__inner', 'g', 'y__inner'),
    ]);
    expect(check([wire('g', 'y', 'a', 'value')], p).ok).toBe(false);
  });

  it('refuses a member feeding the gate of its own group, however deep it sits', () => {
    // n -> g.y -> a -> g._should_flow: a closed gate skips n, which a waits for.
    const p = boxed('Group', [
      leg('g.n', 'value', 'g', 'y__inner'),
      leg('g', 'y', 'a', 'value'),
    ]);
    expect(check([wire('a', 'value', 'g', '_should_flow')], p).ok).toBe(false);
    // The same with n one group deeper.
    const deep = boxed('Group', [
      leg('g.h.n', 'value', 'g.h', 'w__inner'),
      leg('g.h', 'w', 'g', 'y__inner'),
      leg('g', 'y', 'a', 'value'),
    ]);
    deep.nodes.push(node({ id: 'g.h', nodeType: 'Group', parentId: 'g' }), node({ id: 'g.h.n', nodeType: 'Not', parentId: 'g.h' }));
    expect(check([wire('a', 'value', 'g', '_should_flow')], deep).ok).toBe(false);
  });

  it('accepts a gate on a group none of whose members lead back to it', () => {
    const p = boxed('Group', [leg('g.n', 'value', 'g', 'y__inner')]);
    p.nodes.push(node({ id: 'z', nodeType: 'Not' }));
    p.edges.push(leg('g', 'y', 'z', 'value'));
    expect(check([wire('a', 'value', 'g', '_should_flow')], p)).toEqual({ ok: true });
  });

  it('ties a loop\'s way in to its way out, and not the other way round', () => {
    // Every loop body reads self.x and writes self.y: that alone is no cycle.
    const p = boxed('Loop', [
      leg('a', 'value', 'g', 'x'),
      leg('g', 'x__inner', 'g.m', 'value'),
    ]);
    expect(check([wire('m', 'value', 'self', 'y', 'g')], p)).toEqual({ ok: true });
    // The iterations run between the two, so what the loop gives waits on what it takes.
    p.edges.push(leg('g.n', 'value', 'g', 'y__inner'));
    expect(check([wire('g', 'y', 'a', 'value')], p).ok).toBe(false);
  });

  it('leaves a cycle through an include to the compiler: its body is out of sight', () => {
    const p = boxed('IncludedGroup', [leg('a', 'value', 'g', 'x')]);
    expect(check([wire('g', 'y', 'a', 'value')], p)).toEqual({ ok: true });
  });

  it('accepts a wire onto the gate of an include from what one of its outputs feeds', () => {
    // inc.y -> a -> inc._should_flow: legal when y only passes a value through,
    // which the editor cannot see, so it does not refuse.
    const p = boxed('IncludedGroup', [leg('g', 'y', 'a', 'value')]);
    p.nodes[0] = { ...p.nodes[0], outputs: [{ name: 'y', portType: 'Boolean', required: false }] };
    expect(check([wire('a', 'value', 'g', '_should_flow')], p)).toEqual({ ok: true });
    // The same include inside a gated group: still nothing tied to its outputs.
    p.nodes.push(node({ id: 'outer', nodeType: 'Group' }));
    p.nodes[0] = { ...p.nodes[0], parentId: 'outer' };
    p.edges = [leg('g', 'y', 'outer', 'out__inner'), leg('outer', 'out', 'a', 'value')];
    expect(check([wire('a', 'value', 'outer', '_should_flow')], p)).toEqual({ ok: true });
  });
});

describe('scope rule', () => {
  it('rejects a connection across scopes', () => {
    const r = runPreflight(
      [{ op: 'add_edge', source: 'G.a', sourcePort: 'value', target: 'b', targetPort: 'data', scopeGroup: null }],
      fixture(), unlocked, catalog, NOW,
    );
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/scope/);
  });

  it('accepts self wiring from a child inside the scope group, rejects it from outside', () => {
    const inside = runPreflight(
      [{ op: 'add_edge', source: 'a', sourcePort: 'value', target: 'self', targetPort: 'out', scopeGroup: 'G' }],
      fixture(), unlocked, catalog, NOW,
    );
    // `a` resolves to G.a inside scopeGroup G; self is G's body: same scope.
    expect(inside.ok).toBe(true);
    const outside = runPreflight(
      [{ op: 'add_edge', source: 'b', sourcePort: 'value', target: 'self', targetPort: 'out', scopeGroup: 'G' }],
      fixture(), unlocked, catalog, NOW,
    );
    // `b` only exists at top level: inside G it resolves through the outer-ref
    // probe, and the scope rule refuses wiring it across into G's body.
    expect(outside.ok).toBe(false);
    if (!outside.ok) expect(outside.reason).toMatch(/scope/);
  });
});

describe('dry-run apply (the semantic backstop)', () => {
  it('rejects a move that would orphan connections, with the server wording', () => {
    const r = runPreflight([{ op: 'move_node_scope', node: 'a', targetGroup: 'G' }], fixture(), unlocked, catalog, NOW);
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/connections/);
  });

  it('rejects a duplicate id before the round-trip', () => {
    const r = runPreflight([{ op: 'add_node', id: 'a', nodeType: 'Text', parentGroup: null }], fixture(), unlocked, catalog, NOW);
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/already exists/);
  });

  it('passes a clean batch through', () => {
    const r = runPreflight([
      { op: 'add_node', id: 'd', nodeType: 'Text', parentGroup: null },
      addEdge('d', 'c'),
    ], fixture(), unlocked, catalog, NOW);
    expect(r.ok).toBe(true);
  });
});
