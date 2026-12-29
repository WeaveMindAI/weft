// The optimistic-projection model. The visible graph is a pure function of
// (truth, pendingOps, layoutCode): truth is the last parse the host confirmed,
// pendingOps is the FIFO queue of edits not yet confirmed, and the projection
// re-derives whenever either changes. One queue, one rollback path: a rejected
// or invalidated op leaves the queue and the projection snaps back on its own.

import type { ProjectDefinition } from '../types';
import type { EditOp, TextEdit } from '../../../protocol';
import type { LayoutOp } from '../layout';

/** The last host-confirmed parse: the structural source of truth the
 *  projection layers pending ops onto. Replaced wholesale on every
 *  `editApplied`, `sourceResynced`, and external `parseResult`. */
export interface Truth {
  project: ProjectDefinition;
  weftCode: string;
}

/** One optimistic edit: the op batch of a single gesture, applied to the
 *  visible projection immediately and sent to the host in the background.
 *  The batch is the unit (not the single op) because the host applies an
 *  `applyEdits` batch atomically: one request, one inverse, one rejection. */
export interface PendingOp {
  /** Local id correlating the queue entry with its undo-stack entry. */
  id: string;
  ops: EditOp[];
  /** The INVERSE of this gesture's layout change, captured once at record time
   *  (`diffLayoutOps(after, before)`). The FORWARD ops live in the engine's
   *  layout log (keyed by this op's id), which owns the visible fold and the
   *  reject-drop; this inverse is only for the confirmed UNDO entry, so undoing
   *  a confirmed edit reverts its layout regardless of later rebases. */
  layoutUndo?: LayoutOp[];
  /** `pending` = not yet sent (debounced config typing); `sending` = the
   *  applyEdits RPC is in flight. Confirmation removes the op entirely. */
  state: 'pending' | 'sending';
  /** Set on config-typing ops: `${opKind}:${nodeId}:${key}`. Each keystroke
   *  replaces the value of the existing typing op for the same field instead
   *  of appending a new queue entry, so the queue stays one-op-per-field. */
  typingKey?: string;
  /** The redo stack snapshot to restore if THIS op is REFUSED (a refused edit
   *  branched nothing, so the redo branch its record cleared must come back).
   *  Stored on the op (not threaded as a send param) so a TYPING op flushed
   *  later by `flushTypingOps` also restores correctly. Epoch-guarded at use. */
  redoRestore?: { saved: HistoryEntry[]; epoch: number };
}

/** One undo (or redo) step. Three shapes:
 *  - `pending`: the action is still an unconfirmed PendingOp; undo peels it
 *    from the queue locally (no host round-trip).
 *  - `confirmed`: the host applied it; undo replays the inverse TextEdit
 *    through the edit-server and the layout ops locally.
 *  - `reapply`: a previously-undone pending op; redo re-records its forward
 *    ops + layout as a fresh gesture. */
/** `seq` is the entry's STABLE IDENTITY, minted once when the entry is first
 *  created and inherited by every transformation of it (the
 *  pending->confirmed swap, a rollback's layout scrub). An undo press
 *  captures its target by seq, so the press still finds the entry after any
 *  such rewrite; matching on object identity broke the moment a rewrite
 *  cloned the entry. */
export type HistoryEntry = { seq: number; pressStamp?: number } & (
  | { kind: 'pending'; opId: string }
  // `burst` names a layout-only gesture that comes in a row (one arrow-key
  // press of a box): the next one with the same name, recorded while this
  // entry is still the last, is undone together with it.
  | { kind: 'confirmed'; source?: TextEdit; layout?: LayoutOp[]; burst?: string }
  | { kind: 'reapply'; ops: EditOp[]; layout?: LayoutOp[] }
);
// `pressStamp` (redo-stack entries only): the global press number of the UNDO
// press that produced the entry. A queued redo press only consumes entries
// whose stamp precedes its own, so a redo pressed EARLIER can never redo the
// product of an undo pressed LATER (queued tasks would otherwise let the
// stack repopulate under an old press).

/** What a successful edit RPC resolves with: the inverse text edit (this
 *  action's undo) and, normally, the post-edit truth (already translated to
 *  the editor's project shape). `project` is null when the host applied the
 *  edit but has no truth for THIS view to adopt: a mid-edit `.weft` doc switch
 *  (truth belongs to a graph no longer shown) or a translation failure on the
 *  reply (the edit is on disk but the webview can't render it). The engine
 *  then records the undo entry WITHOUT advancing truth. */
export interface EditRpcResult {
  inverse: TextEdit | null;
  project: ProjectDefinition | null;
  weftCode: string;
  /** The reply will never come: the view switched away mid-round-trip and
   *  the request was swept. NOT a confirmation and NOT a refusal: the engine
   *  stands down quietly (drops the op and its layout layers without
   *  confirming, persisting, or toasting). Nothing a dying view holds may
   *  reach disk; its layout would land on the file the host now watches. */
  cancelled?: true;
}

/** Result of folding pendingOps over a truth project: the projected visible
 *  project plus the partition of ops that applied vs failed. A `dropped`
 *  entry's reason is the apply error verbatim (the same wording a server
 *  rejection would produce), shown to the user as the rollback toast. */
export interface FoldResult {
  project: ProjectDefinition;
  kept: PendingOp[];
  dropped: Array<{ op: PendingOp; reason: string }>;
}

/** Lock state gating source-mutating graph edits while the `.weft` code is
 *  being edited (by the user in the text tab, or by an AI streaming edits).
 *  Two gates feed one effective state; layout-only gestures bypass it. */
export interface LockState {
  /** Auto-lock: engaged until this epoch-ms deadline. Every external code
   *  keystroke pushes it 1s forward; it expires on its own. Null = never
   *  engaged. */
  codeEditLockUntil: number | null;
  /** Explicit lock set via the `setGraphLogicLock` message (AI assistant)
   *  or a UI toggle. */
  lockGraphLogic: boolean;
  lockReason?: string;
  /** The install whose program the graph shows, when not the local one:
   *  that source is a copy, so nothing unlocks it but switching back. */
  installReadOnly?: string;
}

export function isLogicLocked(lock: LockState, now: number): boolean {
  return (lock.codeEditLockUntil !== null && now < lock.codeEditLockUntil) || lock.lockGraphLogic || lock.installReadOnly !== undefined;
}

/** The user-facing reason for a lock rejection. */
export function lockReasonText(lock: LockState, now: number): string {
  if (lock.installReadOnly !== undefined) {
    return `This is what ${lock.installReadOnly} runs, read-only; switch to local (top right) to edit`;
  }
  if (lock.lockGraphLogic) {
    return lock.lockReason
      ? `Graph logic locked (${lock.lockReason})`
      : 'Graph logic locked';
  }
  if (lock.codeEditLockUntil !== null && now < lock.codeEditLockUntil) {
    return 'Graph logic locked (Weft code is being edited)';
  }
  return 'Graph logic locked';
}
