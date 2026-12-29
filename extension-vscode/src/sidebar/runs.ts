// Runs sidebar, two modes on one provider. Flat: the open project's
// runs, newest first ("I just ran something, show me the latest run");
// with no project open there is nothing to list. By version: the
// pinned project's version tree (`weft tree --json`), root versions,
// child versions, each expanding to its runs with status, seed, scope
// and example, under a row for this folder (where its head is, whether
// its files changed since, and its conflict copies); this folder's head,
// every other working copy's head and the version on disk are marked.
// The view-in-graph and delete actions hang off the individual items;
// load, checkpoint, prune, diff and freeze hang off the version-mode
// items.

import * as nodePath from 'path';

import * as vscode from 'vscode';

import { runWeftJson } from '../cli';
import { RefreshPacer } from './refreshPacer';
import type { DispatcherClient } from '../dispatcher';
import type { WeftProject } from './projects';
import {
  buildVersionTree,
  folderDescription,
  runDescription,
  thisCopy,
  runScopedTo,
  versionLabel,
  versionMarks,
  type VersionRun,
  type TreeJson,
  type VersionTreeNode,
  type WorkingCopy,
} from './version-tree';
import { describeOutcome, statusThemeIcon } from './outcome';
import type { CancelCause, RunPhase } from '../../../packages/weft-graph/src/protocol';

export type RunsMode = 'flat' | 'byVersion';

/** Where a run stands. */
// SYNC: RunStatus <-> crates/weft-core/src/program.rs RunStatus
export type RunStatus = 'running' | 'waiting_for_input' | 'completed' | 'failed' | 'cancelled';

// SYNC: RunSummary <-> crates/weft-core/src/program.rs (RunSummary), weavemind/website/src/routes/(app)/executions/+page.ts (Execution)
export interface RunSummary {
  runId: string;
  projectId: string;
  entryNode: string;
  status: RunStatus;
  /** A trigger fire or manual run (`fire`), or one of the two setup
   *  runs an activate / resync / infra start makes. */
  phase: RunPhase;
  startedAt: number;
  completedAt?: number | null;
  /** The tags the run put on itself (`ctx.tag_run`), in claim
   *  order; the handle a sibling's `ctx.stop_tagged` selects on. */
  tags: string[];
  /** For a cancelled run: who or what stopped it. Decides the row's
   *  icon (a person stopping it is not the runtime cutting it). */
  cancelCause?: CancelCause | null;
  /** For a failed run: what failed it. */
  error?: string;
  /** Node firings the run skipped; said beside `completed`, never
   *  drawn as a different icon (a skipped branch is a normal run). */
  skippedNodes?: number;
}

export class RunsProvider implements vscode.TreeDataProvider<vscode.TreeItem> {
  private _onDidChange = new vscode.EventEmitter<void>();
  readonly onDidChangeTreeData = this._onDidChange.event;

  static readonly PAGE_SIZE = 50;
  private cache: RunSummary[] = [];
  private total = 0;
  // How many rows the tree currently requests. A "Load more" node bumps this by
  // a page; a refresh keeps the expanded count so live updates do not collapse
  // the list the user grew.
  private loaded = RunsProvider.PAGE_SIZE;
  private pinnedProject: WeftProject | undefined;
  // Tight refresh burst after an event: avoids piling a second
  // refresh when multiple events land within milliseconds of each
  // other (RunStarted + NodeStarted arrive back-to-back).
  private refreshDebounceTimer: NodeJS.Timeout | undefined;
  // Three independent callers can refresh (pin change, debounced
  // event, reconnect resync); concurrent multi-page rebuilds racing
  // to assign `cache` could settle on the older snapshot, so callers
  // arriving mid-refresh share the in-flight one. Keyed by the pin it
  // was started under: a pin CHANGE must start a fresh fetch, not
  // join the old pin's.
  private inFlightRefresh:
    | {
        projectId: string | undefined;
        mode: RunsMode;
        installGeneration: number;
        promise: Promise<string | undefined>;
      }
    | undefined;
  // Monotonic rebuild ordering: only a rebuild at least as new as the
  // last committed one may write, so an older same-pin rebuild
  // resolving late can never clobber a newer snapshot.
  private refreshSeq = 0;
  private settledSeq = 0;
  private disposed = false;
  // Last list-fetch failure, shown as a tree row. The cache keeps the
  // last successful list: blanking it would render "no runs"
  // for what is actually "could not reach the dispatcher".
  private lastError: string | undefined;
  /// Flat newest-first, or the pinned project's version tree.
  private mode: RunsMode = 'flat';
  /// The last tree fetched for the pinned project (by-version mode).
  private tree: TreeJson | undefined;
  /// Which project `tree` belongs to. A tree is only ever reused for the
  /// project it was read in: reusing it across a pin change drew one
  /// project's version tree under another project's name, and handed that
  /// project's version ids to load, diff-with-head and the graph
  /// banner.
  private treeProjectId: string | undefined;
  /// Which install `tree` was read on (an `installGeneration`).
  private treeInstallGeneration = 0;
  /// Bumped each time the client moves to another install. A rebuild
  /// started on the previous install answers for the wrong one: it is
  /// never joined, never committed, and its tree never reused.
  private installGeneration = 0;
  /// The group the editor is focused inside (an include's alias chain),
  /// so the runs scoped to it are marked. Set by the graph view.
  private focusedGroup: string | null = null;
  /// What the person searched for (`runSearch`), as typed and as the
  /// listing's filters; the flat list shows only the runs it finds.
  private search: { text: string; params: Record<string, string> } | undefined;

  /// `installArgs` answers the `--on` the tree's CLI call carries: the
  /// install the graph shows the pinned project on.
  constructor(
    private readonly client: DispatcherClient,
    private readonly installArgs: () => string[] = () => [],
  ) {
    client.onInstallChange(() => {
      this.installGeneration++;
    });
  }

  currentMode(): RunsMode {
    return this.mode;
  }

  /** Switch modes; the loaded flat page is kept for the way back. */
  toggleMode(): void {
    this.mode = this.mode === 'flat' ? 'byVersion' : 'flat';
    // Switching INTO the version view reads the tree now, whatever the
    // floor says: the person just asked to see it.
    this.treeFetchedAt = 0;
    // Redrawn immediately, before the read. The person pressed a button,
    // so the view has to answer; waiting for the refresh to commit meant
    // that with the dispatcher down (where the refresh changes nothing)
    // the button did nothing at all and said nothing either.
    this._onDidChange.fire();
    void this.refresh();
  }

  /** The search the flat list shows the runs of, as typed. */
  currentSearch(): string | undefined {
    return this.search?.text;
  }

  /** Show only the runs `search` finds (its filters already read by
   *  `parseRunSearch`), or every run again with `undefined`. */
  setSearch(search: { text: string; params: Record<string, string> } | undefined): void {
    this.search = search;
    this.mode = 'flat';
    this.cache = [];
    this.total = 0;
    this.loaded = RunsProvider.PAGE_SIZE;
    this._onDidChange.fire();
    void this.startRefresh(this.pinnedProject?.id);
  }

  setFocusedGroup(group: string | null): void {
    if (this.focusedGroup === group) return;
    this.focusedGroup = group;
    this._onDidChange.fire();
  }

  /** The tree last fetched, for the commands that need head or a
   *  run's version (load, diff with head, the graph banner). */
  currentTree(): TreeJson | undefined {
    return this.tree;
  }

  setPinnedProject(project: WeftProject | undefined): void {
    if (this.pinnedProject?.id === project?.id) return;
    this.pinnedProject = project;
    this.tree = undefined;
    this.treeProjectId = undefined;
    this.treeFetchedAt = 0;
    this.cache = [];
    this.total = 0;
    this.lastError = undefined;
    this._onDidChange.fire();
    // Always refresh on pin changes so the tree shows the new
    // project's runs immediately instead of waiting for the first
    // event to arrive (which might never if the project is idle).
    void this.refresh();
  }

  /** Fed by the shared project event stream (extension.ts), once per
   *  event of any kind. A run's node events come many to the second, so
   *  the list is read again at most once a second while they last, and
   *  once after the last (`RefreshPacer`). */
  noteEvent(): void {
    this.eventRefresh.note();
  }

  private readonly eventRefresh = new RefreshPacer(() => void this.refresh());

  /** The newest run of `projectId` currently in the RUNNING
   *  state, from the last successfully fetched newest-first list.
   *  What the reconnect resync uses to catch the auto-follow up on a
   *  run that started while the project event stream was down. The
   *  explicit project filter keeps the answer scoped even if the
   *  cached list ever holds other projects' rows. */
  newestRunningFor(projectId: string): string | undefined {
    return this.cache.find((e) => e.status === 'running' && e.projectId === projectId)?.runId;
  }

  /** How often the version tree may be re-read from the CLI. */
  private static readonly TREE_MIN_INTERVAL_MS = 2000;
  private treeFetchedAt = 0;

  private scheduleRefresh(delayMs = 250): void {
    if (this.refreshDebounceTimer) clearTimeout(this.refreshDebounceTimer);
    this.refreshDebounceTimer = setTimeout(() => {
      this.refreshDebounceTimer = undefined;
      void this.refresh();
    }, delayMs);
  }

  /** Called by extension.ts when the panel is disposed. In-flight
   *  rebuilds check the flag at their commit point, so nothing writes
   *  or fires after teardown. */
  dispose(): void {
    this.disposed = true;
    this.eventRefresh.dispose();
    if (this.refreshDebounceTimer) clearTimeout(this.refreshDebounceTimer);
    this._onDidChange.dispose();
  }

  /** Fetch ONE page (`PAGE_SIZE` rows, newest first, filtered to the
   *  pinned project and the search), the one after `after` (the last run
   *  of the page before): each page picks up exactly where the last left
   *  off, whatever runs start or end meanwhile. Kept to PAGE_SIZE so a
   *  single request never exceeds the dispatcher's per-request page cap. */
  private async fetchPage(after: RunSummary | undefined, projectId: string | undefined): Promise<RunPage> {
    const params = new URLSearchParams({ limit: String(RunsProvider.PAGE_SIZE), ...this.search?.params });
    if (projectId) params.set('project_id', projectId);
    if (after) {
      params.set('before_started', String(after.startedAt));
      params.set('before_run', after.runId);
    }
    return this.client.get<RunPage>(`/runs?${params}`);
  }

  /** Re-fetch the whole currently-loaded span, page by page (so no single
   *  request exceeds the server cap), rebuilding the cache newest-first with no
   *  duplicate runs (a live insert can shift the window between pages).
   *  Never rejects: a fetch failure keeps the last successful list and
   *  surfaces as an error row in the tree. Concurrent callers share the
   *  in-flight refresh instead of racing their rebuilds. Resolves the
   *  pin the rebuild SETTLED under (undefined when it was discarded
   *  because the pin moved mid-flight), so an awaiting caller can tell
   *  "the cache now reflects this pin" from "my awaited refresh was
   *  obsoleted by a pin change". */
  refresh(): Promise<string | undefined> {
    const target = this.pinnedProject?.id;
    const inFlight = this.inFlightRefresh;
    // The MODE is part of what a rebuild answers, so joining one that
    // started in the other mode is not the same question. Toggling to
    // "by version" used to join a flat rebuild already in flight, which
    // fetched no tree and committed `tree: undefined`, and the view then
    // drew "no versions yet" for a project that has them until some
    // unrelated refresh happened along.
    if (
      inFlight &&
      inFlight.projectId === target &&
      inFlight.mode === this.mode &&
      inFlight.installGeneration === this.installGeneration
    ) {
      return inFlight.promise;
    }
    return this.startRefresh(target);
  }

  /** Always start a fresh rebuild, never join (loadMore must see its
   *  just-grown window; an in-flight rebuild may already be past it). */
  private startRefresh(target: string | undefined): Promise<string | undefined> {
    const seq = ++this.refreshSeq;
    const installGeneration = this.installGeneration;
    const promise = this.doRefresh(target, installGeneration, seq).finally(() => {
      if (this.inFlightRefresh?.promise === promise) this.inFlightRefresh = undefined;
    });
    this.inFlightRefresh = { projectId: target, mode: this.mode, installGeneration, promise };
    return promise;
  }

  /** Rebuild against the pin SNAPSHOTTED at start: a pin change
   *  mid-rebuild must not stitch two projects' pages into one list,
   *  so every page uses the snapshot, and the commit point discards a
   *  result whose pin moved (the pin change already started its own
   *  refresh) or that an even newer rebuild already superseded. */
  private async doRefresh(
    projectId: string | undefined,
    installGeneration: number,
    seq: number,
  ): Promise<string | undefined> {
    let rebuilt: RunSummary[] | undefined;
    let total = 0;
    let error: string | undefined;
    let tree: TreeJson | undefined;
    let treeFetchedAt = this.treeFetchedAt;
    try {
      // The version tree is the pinned project's alone (it needs the
      // files on disk to say which version they are), read through the
      // CLI in that folder.
      if (this.mode === 'byVersion' && this.pinnedProject) {
        // The tree comes from a CLI PROCESS, so it gets a floor of its
        // own, above the one second between two reads of the list
        // (`noteEvent`): a running run's node events would otherwise
        // spawn `weft tree --json` every second. Inside the floor the last answer
        // is reused and one more refresh is booked for when the floor
        // lifts, so the view still ends up current.
        const age = Date.now() - this.treeFetchedAt;
        const reusable =
          this.tree && this.treeProjectId === projectId && this.treeInstallGeneration === installGeneration;
        if (reusable && age < RunsProvider.TREE_MIN_INTERVAL_MS) {
          tree = this.tree;
          this.scheduleRefresh(RunsProvider.TREE_MIN_INTERVAL_MS - age);
        } else {
          tree = await runWeftJson<TreeJson>([...this.installArgs(), 'tree', '--json'], this.pinnedProject.rootPath);
          // Read here, so a tree that names no copy for this folder is
          // the error row rather than a view drawn without a head.
          thisCopy(tree);
          treeFetchedAt = Date.now();
        }
      }
      rebuilt = [];
      const seen = new Set<string>();
      // The list is the open project's runs and nothing else. With no
      // project open there is nothing to list, so nothing is fetched:
      // an unscoped read returned every project's history, and that is
      // what the view showed until the graph opened and pinned one.
      for (let fetched = 0; projectId && fetched < this.loaded; fetched += RunsProvider.PAGE_SIZE) {
        const page = await this.fetchPage(rebuilt[rebuilt.length - 1], projectId);
        // The first page's count is the whole listing's: a later page's
        // counts only what is past its cursor.
        if (fetched === 0) total = page.total;
        for (const e of page.runs) {
          if (!seen.has(e.runId)) {
            seen.add(e.runId);
            rebuilt.push(e);
          }
        }
        // Fewer rows than requested => we reached the end; stop early.
        if (page.runs.length < RunsProvider.PAGE_SIZE) break;
      }
    } catch (err) {
      rebuilt = undefined;
      error = err instanceof Error ? err.message : String(err);
    }
    if (
      this.disposed ||
      this.pinnedProject?.id !== projectId ||
      this.installGeneration !== installGeneration ||
      seq < this.settledSeq
    ) {
      return undefined;
    }
    this.settledSeq = seq;
    const before = this.drawnState();
    if (rebuilt) {
      this.cache = rebuilt;
      this.total = total;
      this.tree = tree;
      // Set with the tree and only here, where the sequence guard has
      // already agreed this answer is the current one: marking it at
      // fetch time would label a DISCARDED refresh's project onto the
      // tree still in hand, and the next refresh would reuse it.
      this.treeProjectId = tree ? projectId : undefined;
      this.treeInstallGeneration = installGeneration;
      this.treeFetchedAt = treeFetchedAt;
      this.lastError = undefined;
    } else {
      this.lastError = error;
    }
    // Fire only when what is DRAWN changed.
    //
    // `getChildren` re-reads whenever the list is empty, because
    // expanding is the natural retry, so an answer that changes nothing
    // and still fires puts the view in a loop: fetch, same answer, fire,
    // expand, fetch. That bit both an empty project (a successful answer
    // with no runs, for ever) and a repeated failure.
    if (this.drawnState() === before) return projectId;
    this._onDidChange.fire();
    return projectId;
  }

  /// Everything the view draws, as one string, for deciding whether a
  /// refresh actually changed anything.
  private drawnState(): string {
    const runs = this.tree?.runs.map((r) => `${r.runId}:${r.listing?.status}:${r.example ?? ''}`).join(',') ?? '';
    const versions = this.tree?.versions.map((v) => `${v.id}:${v.parentId ?? ''}:${v.label ?? ''}`).join(',') ?? '';
    const copies =
      this.tree?.workingCopies
        .map((c) => `${c.id}:${c.headVersion ?? ''}:${c.headRun ?? ''}:${c.workingVersion}:${(c.conflicts ?? []).join(';')}`)
        .join(',') ?? '';
    return [
      this.mode,
      this.pinnedProject?.id ?? '',
      this.focusedGroup ?? '',
      this.total,
      this.loaded,
      this.lastError ?? '',
      this.search?.text ?? '',
      this.cache.map((e) => `${e.runId}:${e.status}`).join(','),
      versions,
      runs,
      this.tree?.workingCopy ?? '',
      copies,
      (this.tree?.activatedVersions ?? []).join(','),
    ].join('|');
  }

  /** Grow the window by one page and rebuild through the ONE rebuild
   *  path (each page picks up after the last, so there is no ceiling). Bound to
   *  the "Load more" node's command. Delegating instead of appending
   *  in place keeps a concurrent event-driven refresh from undoing
   *  the growth (both paths share the same sequence-guarded commit). */
  async loadMore(): Promise<void> {
    this.loaded += RunsProvider.PAGE_SIZE;
    await this.startRefresh(this.pinnedProject?.id);
  }

  summaries(): RunSummary[] {
    return this.cache;
  }

  getTreeItem(n: vscode.TreeItem): vscode.TreeItem {
    return n;
  }

  async getChildren(element?: vscode.TreeItem): Promise<vscode.TreeItem[]> {
    if (element instanceof VersionNode) {
      const tree = this.tree;
      return [
        ...element.node.runs.map(
          (r) =>
            new VersionRunNode(
              r,
              element.node.version.id,
              this.pinnedProject?.id ?? '',
              tree ? runDescription(r, tree) : '',
              runScopedTo(r, this.focusedGroup),
            ),
        ),
        ...element.node.children.map((c) => new VersionNode(c)),
      ];
    }
    if (element instanceof FolderCopyNode) {
      return (element.copy.conflicts ?? []).map((p) => new ConflictCopyNode(p, element.root));
    }
    if (element) return [];
    // Re-fetch on expand whenever the list is empty, error row
    // included: expanding IS the natural retry, and the in-flight
    // collapse in refresh() prevents a fetch storm.
    if (this.cache.length === 0) await this.refresh();
    if (this.mode === 'byVersion') {
      const nodes: vscode.TreeItem[] = [];
      if (this.lastError) nodes.push(new ListErrorNode(this.lastError));
      if (!this.pinnedProject) {
        nodes.push(new HintNode('Pin a project to see its version tree'));
        return nodes;
      }
      if (this.tree) nodes.push(new FolderCopyNode(thisCopy(this.tree), this.pinnedProject.rootPath));
      const roots = this.tree ? buildVersionTree(this.tree) : [];
      if (roots.length === 0) nodes.push(new HintNode('No versions yet: `weft run` or `weft checkpoint` records one'));
      for (const root of roots) nodes.push(new VersionNode(root));
      return nodes;
    }
    const nodes: vscode.TreeItem[] = [];
    // A failed fetch is on screen, not just in the console: the rows
    // below it are the last successful list, not the current truth.
    if (this.lastError) nodes.push(new ListErrorNode(this.lastError));
    if (!this.pinnedProject) {
      nodes.push(new HintNode('Open a project to see its runs'));
      return nodes;
    }
    if (this.search) nodes.push(new SearchNode(this.search.text, this.total));
    // The server already ordered newest-first; no client sort.
    for (const s of this.cache) nodes.push(new RunNode(s));
    if (this.cache.length < this.total) nodes.push(new LoadMoreNode(this.total - this.cache.length));
    return nodes;
  }
}

/** Shown as the first row when the runs list could not be
 *  fetched. The refresh button is the recovery action. */
class ListErrorNode extends vscode.TreeItem {
  constructor(message: string) {
    super('Runs list unavailable', vscode.TreeItemCollapsibleState.None);
    this.description = 'refresh to retry';
    this.iconPath = new vscode.ThemeIcon('warning', new vscode.ThemeColor('errorForeground'));
    this.tooltip = message;
    this.contextValue = 'weftRunListError';
  }
}

/** The search the list shows the runs of, first; clicking it searches
 *  again, and its inline action shows every run. */
class SearchNode extends vscode.TreeItem {
  constructor(text: string, found: number) {
    super(`Search: ${text}`, vscode.TreeItemCollapsibleState.None);
    this.description = `${found} run${found === 1 ? '' : 's'} found`;
    this.iconPath = new vscode.ThemeIcon('search');
    this.tooltip = 'Runs that finished carrying these words, narrowed by any name:value filter. Click to search again.';
    this.contextValue = 'weftRunSearch';
    this.command = { command: 'weft.searchRuns', title: 'Search runs' };
  }
}

/** A one-line hint row (no project pinned, no versions yet). */
class HintNode extends vscode.TreeItem {
  constructor(message: string) {
    super(message, vscode.TreeItemCollapsibleState.None);
    this.iconPath = new vscode.ThemeIcon('info');
    this.contextValue = 'weftRunHint';
  }
}

/** This folder's working copy: where its head is, whether its files
 *  changed since, and the conflict copies a sync left in it (the
 *  install's bytes of a file both sides changed, written beside the
 *  folder's own). */
export class FolderCopyNode extends vscode.TreeItem {
  constructor(
    public readonly copy: WorkingCopy,
    /// The folder, which the conflict copies are relative to.
    public readonly root: string,
  ) {
    const conflicts = copy.conflicts ?? [];
    super(
      'This folder',
      conflicts.length > 0 ? vscode.TreeItemCollapsibleState.Expanded : vscode.TreeItemCollapsibleState.None,
    );
    this.id = `copy:${copy.id}`;
    this.description = `${folderDescription(copy)}${
      conflicts.length > 0 ? `  ·  ${conflicts.length} conflict cop${conflicts.length === 1 ? 'y' : 'ies'}` : ''
    }`;
    this.iconPath = new vscode.ThemeIcon(
      'folder',
      conflicts.length > 0 ? new vscode.ThemeColor('list.warningForeground') : undefined,
    );
    this.tooltip = new vscode.MarkdownString(
      [
        `**this folder** ${root}`,
        `**head** ${copy.headVersion ?? 'none'}${copy.headRun ? `, run ${copy.headRun}` : ''}`,
        `**files** ${copy.workingVersion}${copy.headVersion === copy.workingVersion ? ' (the head)' : ' (changed since the head)'}`,
        ...(conflicts.length > 0
          ? ['A file changed here and in the install at once: yours is kept, and the install\'s is beside it as a conflict copy.']
          : []),
      ].join('\n\n'),
    );
    this.contextValue = 'weftFolderCopy';
  }
}

/** One conflict copy in this folder; clicking opens it. */
class ConflictCopyNode extends vscode.TreeItem {
  constructor(relative: string, root: string) {
    super(relative, vscode.TreeItemCollapsibleState.None);
    const uri = vscode.Uri.file(nodePath.join(root, relative));
    this.resourceUri = uri;
    this.iconPath = new vscode.ThemeIcon('warning', new vscode.ThemeColor('list.warningForeground'));
    this.tooltip = `The install's copy of a file that also changed here: ${relative}`;
    this.contextValue = 'weftConflictCopy';
    this.command = { command: 'vscode.open', title: 'Open', arguments: [uri] };
  }
}

/** One version of the pinned project, expanding to its runs and the
 *  versions edited from it. */
export class VersionNode extends vscode.TreeItem {
  constructor(public readonly node: VersionTreeNode) {
    super(versionLabel(node), vscode.TreeItemCollapsibleState.Expanded);
    this.id = `version:${node.version.id}`;
    const marks = versionMarks(node);
    this.description = marks.join('  ·  ');
    this.iconPath = new vscode.ThemeIcon(
      node.isHead ? 'git-commit' : 'circle-outline',
      node.isDisk ? new vscode.ThemeColor('charts.green') : undefined,
    );
    this.tooltip = new vscode.MarkdownString(
      [
        `**version** ${node.version.id}`,
        ...(node.version.label ? [`**label** ${node.version.label}`] : []),
        ...(node.version.parentId ? [`**parent** ${node.version.parentId}`] : ['**root**']),
        `**created** ${new Date(node.version.createdAt * 1000).toLocaleString()}`,
        ...(marks.length > 0 ? [`**marks** ${marks.join(', ')}`] : []),
      ].join('\n\n'),
    );
    this.contextValue = 'weftVersion';
  }
}

/** One run under a version. Opens in the graph like a flat row; carries
 *  its version so the graph can say when the code on disk differs. */
export class VersionRunNode extends vscode.TreeItem {
  /** What opening this run needs: its project and its id. */
  readonly summary: Pick<RunSummary, 'projectId' | 'runId'>;
  constructor(
    public readonly run: VersionRun,
    public readonly versionId: string,
    /// The project whose tree this run hangs in. Carried because
    /// "view in graph" needs a project to switch to, and a run row on
    /// its own does not name one.
    projectId: string,
    /// Its line: status, seed, scope, example, whose head run it is.
    description: string,
    scopedToFocus: boolean,
  ) {
    super(`${scopedToFocus ? '◉ ' : ''}${run.runId.slice(0, 8)}`, vscode.TreeItemCollapsibleState.None);
    this.id = `run:${run.runId}`;
    this.summary = { runId: run.runId, projectId: projectId };
    this.description = description;
    this.tooltip = new vscode.MarkdownString(
      [
        `**run** ${run.runId}`,
        `**version** ${versionId}`,
        `**status** ${run.listing?.status ?? 'unknown'}`,
        ...(run.seedRunId ? [`**seed** ${run.seedRunId} (stale: ${run.stale.join(', ') || 'none'})`] : []),
        ...(run.spec ? [`**spec** ${run.spec.name}`] : []),
        ...(run.example ? [`**example** ${run.example}`] : []),
        `**started** ${new Date(run.startedAt * 1000).toLocaleString()}`,
      ].join('\n\n'),
    );
    this.contextValue = `weftVersionRun-${run.listing?.status ?? 'unknown'}`;
    this.iconPath = statusThemeIcon(run.listing?.status ?? 'unknown', run.listing?.cancelCause);
    this.command = { command: 'weft.viewRun', title: 'View', arguments: [this] };
  }
}

/** A trailing "Load more" tree item, shown when the server has more runs
 *  than the currently loaded window. Its command grows the window. */
export class LoadMoreNode extends vscode.TreeItem {
  constructor(remaining: number) {
    super(`Load more (${remaining} more)`, vscode.TreeItemCollapsibleState.None);
    this.iconPath = new vscode.ThemeIcon('ellipsis');
    this.contextValue = 'weftRunLoadMore';
    this.command = { command: 'weft.loadMoreRuns', title: 'Load more' };
  }
}

/** The `/runs` response: a page plus the total matching count. */
// SYNC: RunPage <-> crates/weft-core/src/program.rs (RunPage), weavemind/website/src/routes/(app)/executions/+page.ts (ExecutionPage, in the weavemind repo)
interface RunPage {
  runs: RunSummary[];
  total: number;
}

export class RunNode extends vscode.TreeItem {
  constructor(public readonly summary: RunSummary) {
    const started = new Date(summary.startedAt * 1000).toLocaleString();
    // The icon is `iconPath` below, never text in the label (a codicon
    // reference in a label renders as its literal `$(name)`).
    super(`${summary.entryNode} (${started})`, vscode.TreeItemCollapsibleState.None);
    this.id = summary.runId;
    const tags = summary.tags;
    const tagged = tags.length > 0 ? `  ·  ${tags.join(', ')}` : '';
    this.description = `${describeOutcome(summary.status, summary.cancelCause, summary.skippedNodes)}${tagged}`;
    this.tooltip = new vscode.MarkdownString(
      [
        `**run** ${summary.runId}`,
        `**project** ${summary.projectId}`,
        `**entry** ${summary.entryNode}`,
        `**status** ${summary.status}`,
        ...(summary.error ? [`**error** ${summary.error}`] : []),
        ...(tags.length > 0 ? [`**tags** ${tags.join(', ')}`] : []),
        `**started** ${started}`,
      ].join('\n\n'),
    );
    this.contextValue = `weftRun-${summary.status.toLowerCase()}`;
    this.iconPath = statusThemeIcon(summary.status, summary.cancelCause);
    this.command = {
      command: 'weft.viewRun',
      title: 'View',
      arguments: [summary],
    };
  }
}

