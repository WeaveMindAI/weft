// Preflight: reject a gesture's op batch BEFORE it enters the pending queue,
// producing the same `{ok:false, reason}` shape a server rejection does so
// both flow through one rollback path. Three webview-only rules (lock, cycle,
// scope) plus a dry-run apply against the current visible project, which
// catches everything the server would reject semantically (missing refs,
// duplicate ids, kind mismatches, orphaning moves) without a round-trip.
// The server stays the authority: anything preflight misses comes back as an
// `editApplied {ok:false}` and rolls back through the same handler.

import type { ProjectDefinition } from '../types';
import type { EditOp } from '../../../protocol';
import { applyOpsToProject, resolveEndpointId, resolveScopeGroup, type ProjectionCatalog } from './apply';
import { isLogicLocked, lockReasonText, type LockState } from './types';
import { isLoopNodeType, isScopeBoxNodeType } from '../types';
import { isGatePort } from '../../../protocol';

export type PreflightResult = { ok: true } | { ok: false; reason: string };

/** Check one gesture's op batch against the current visible project. The
 *  batch is atomic (the server applies it as one transaction), so any failing
 *  op rejects the whole batch. */
export function runPreflight(
  ops: EditOp[],
  visible: ProjectDefinition,
  lock: LockState,
  catalog: ProjectionCatalog,
  now: number,
): PreflightResult {
  if (ops.length === 0) return { ok: true };
  if (isLogicLocked(lock, now)) {
    return { ok: false, reason: lockReasonText(lock, now) };
  }
  // Fold the batch op-by-op: each scope/cycle check runs against the state the
  // op will ACTUALLY apply to (the prior ops already applied), and the fold
  // doubles as the dry-run apply (a semantic failure reads exactly like the
  // server rejection it predicts). Checking every add_edge against the original
  // `visible` instead missed cyclic batches like `[A->B, B->A]` (each edge
  // alone is acyclic) and skipped checks on an edge to a node added earlier in
  // the same batch.
  let working = visible;
  for (const op of ops) {
    if (op.op === 'add_edge') {
      const scopeCheck = checkSameScope(op, working);
      if (scopeCheck) return { ok: false, reason: scopeCheck };
      if (createsCycle(op, working)) {
        return { ok: false, reason: 'This connection would create a cycle' };
      }
    }
    try {
      working = applyOpsToProject(working, [op], catalog);
    } catch (err) {
      return { ok: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }
  return { ok: true };
}

/** The endpoint's (scoped node id, isInner), or null when the ref or its
 *  scope group doesn't resolve; the dry-run apply reports that case with the
 *  server's wording, so scope/cycle checks just skip it. */
function endpointId(
  ref: string,
  visible: ProjectDefinition,
  scopeGroup: string | null,
): { id: string; inner: boolean } | null {
  let scope;
  try {
    scope = resolveScopeGroup(visible, scopeGroup);
  } catch {
    return null;
  }
  return resolveEndpointId(visible, ref, scope);
}

/** Both endpoints of a connection must live in the same scope: a node's scope
 *  is its parent container; a container's `self` (inner) side IS the
 *  container's body scope. */
function checkSameScope(
  op: Extract<EditOp, { op: 'add_edge' }>,
  visible: ProjectDefinition,
): string | null {
  const src = endpointId(op.source, visible, op.scopeGroup);
  const tgt = endpointId(op.target, visible, op.scopeGroup);
  if (!src || !tgt) return null; // unresolvable ref: the dry-run apply reports it
  const scopeOf = (ep: { id: string; inner: boolean }): string => {
    if (ep.inner) return ep.id; // the container's own body
    const node = visible.nodes.find((n) => n.id === ep.id);
    return node?.parentId ?? '__root__';
  };
  const a = scopeOf(src);
  const b = scopeOf(tgt);
  return a === b ? null : 'Cannot connect across scopes: both ends must live in the same group';
}

const INNER = '__inner';
const loopStop = (id: string, face: 'in' | 'out'): string => `${id}\u0000loop-${face}`;
const gateStop = (id: string): string => `${id}\u0000gate`;

/** One end of a drawn leg, as the compiler's cycle walk sees it
 *  (`check_graph_shape`). The compiler's wires run from the node that makes a
 *  value to the node that reads it, so a group is no stop of its own: each of
 *  its ports is one (`g.x` and `self.x` are the two faces of the same port),
 *  and two chains that only share a group stay apart. A loop is its `LoopIn`
 *  and its `LoopOut`. An `@include` block hides its body, so neither its
 *  inputs nor its gate are tied to its outputs: a cycle through one is the
 *  compiler's to report. */
// SYNC: wireStop <-> crates/weft-compiler/src/validate.rs check_graph_shape,
// crates/weft-core/src/project/places.rs outgoing
function wireStop(
  kinds: Map<string, string>,
  id: string,
  handle: string | null,
  side: 'source' | 'target',
): string {
  const kind = kinds.get(id);
  if (!isScopeBoxNodeType(kind)) return id;
  const inner = handle?.endsWith(INNER) ?? false;
  const port = (inner ? handle!.slice(0, -INNER.length) : handle) ?? 'default';
  // Arriving from outside and leaving on the inside are an input's two faces;
  // the other two are an output's.
  const face = (side === 'target') !== inner ? 'in' : 'out';
  if (isLoopNodeType(kind)) return loopStop(id, face);
  if (face === 'in' && !inner && isGatePort(port)) return gateStop(id);
  return `${id}\u0000${face}\u0000${port}`;
}

/** Whether the new wire closes a cycle: whether its source is reached from
 *  its target over the wires already there. Beside the legs, a loop's way in
 *  leads to its way out (the iterations run between them), and a gate leads
 *  to everything inside what it gates, however deep (a closed gate skips it
 *  all), so a member feeding its own group's gate waits on itself. */
function createsCycle(
  op: Extract<EditOp, { op: 'add_edge' }>,
  visible: ProjectDefinition,
): boolean {
  const src = endpointId(op.source, visible, op.scopeGroup);
  const tgt = endpointId(op.target, visible, op.scopeGroup);
  if (!src || !tgt) return false;
  const byId = new Map(visible.nodes.map((n) => [n.id, n]));
  const kinds = new Map(visible.nodes.map((n) => [n.id, n.nodeType]));
  const adjacency = new Map<string, string[]>();
  const push = (from: string, to: string) => {
    const list = adjacency.get(from);
    if (list) list.push(to);
    else adjacency.set(from, [to]);
  };
  for (const e of visible.edges) {
    push(wireStop(kinds, e.source, e.sourceHandle, 'source'), wireStop(kinds, e.target, e.targetHandle, 'target'));
  }
  for (const n of visible.nodes) {
    if (isLoopNodeType(n.nodeType)) push(loopStop(n.id, 'in'), loopStop(n.id, 'out'));
    // A group's own ports are reached by their wires, its members by its
    // gate. An include's gate leads only to the nodes of its body, which
    // are out of sight here, so it leads nowhere: tying it to the include's
    // outputs would refuse one that only passes a value through.
    if (isScopeBoxNodeType(n.nodeType) && !isLoopNodeType(n.nodeType)) continue;
    const inside = isLoopNodeType(n.nodeType) ? loopStop(n.id, 'in') : n.id;
    for (let around = n.parentId; around; around = byId.get(around)?.parentId) {
      if (!isLoopNodeType(kinds.get(around))) push(gateStop(around), inside);
    }
  }
  const from = wireStop(kinds, src.id, src.inner ? `${op.sourcePort}${INNER}` : op.sourcePort, 'source');
  const to = wireStop(kinds, tgt.id, tgt.inner ? `${op.targetPort}${INNER}` : op.targetPort, 'target');
  const seen = new Set<string>();
  const pending = [to];
  while (pending.length > 0) {
    const at = pending.pop()!;
    if (at === from) return true;
    if (seen.has(at)) continue;
    seen.add(at);
    pending.push(...(adjacency.get(at) ?? []));
  }
  return false;
}
