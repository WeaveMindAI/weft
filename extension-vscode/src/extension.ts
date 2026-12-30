// Weft VS Code extension entrypoint.
//
// Wires together:
//   - the dispatcher HTTP client (one per extension instance)
//   - the graph webview that opens when a .weft file is viewed
//   - the Weft activity-bar sidebar (Projects, Runs)
//   - the run follower that bridges dispatcher SSE events
//     into graph updates
//   - the VS Code commands that the sidebar, context menus, and
//     keybindings trigger
//
// One commandCenter owns the "what am I currently looking at" state:
// a pinned project (derived from the active .weft file) and an
// optional selected run. The sidebar items and graph view
// talk to the center through shared callbacks.

import * as vscode from 'vscode';
import * as nodePath from 'node:path';
import type { ChildProcess } from 'node:child_process';

import { DispatcherClient, HttpError } from './dispatcher';
import { GraphViewController } from './graphView';
import { attachDiagnostics } from './diagnostics';
import { ParseServer } from './parseServer';
import { runPreflight, PREFLIGHT_VERBS, type PreflightBlock } from './preflight';
import { registerStreamingEditApi } from './streamingEdits';
import { canonicalPath, weftPositionToVsCode } from './locations';
import { afterTabModelSettles, isReviewDoc, textTabsForPath } from './tabs';
import { ActionBarStore } from './actionBarState';
import { fetchRunningSource, installAccess, listTargets, localAccess, onArgs, type InstallTarget } from './installs';

import { ProjectsProvider, ProjectNode, type WeftProject } from './sidebar/projects';
import { RunsProvider, RunNode, VersionRunNode, VersionNode, type RunSummary } from './sidebar/runs';
import { parseRunSearch } from './sidebar/runSearch';
import { headPlace, thisCopy, type Switched, type TreeJson } from './sidebar/version-tree';
import { chooseCli, runWeftJson, spawnWeft, WeftCliError } from './cli';
import { RunFollower } from './runFollower';
import { AutoFollowController } from './autoFollow';
import { ProjectEventStream } from './projectEvents';
import { Presence } from './presence';
import type { ActionVerb, ActionErrorDetails, CliEvent, RunCheck, SourceLocation } from '../../packages/weft-graph/src/protocol';
import { LOCAL_INSTALL } from '../../packages/weft-graph/src/protocol';
import { installDir, RETIRED_DEFAULT_URL, settingAddress, unreachableHint, whichCli, type WhichCli } from './localInstall';
import {
  emptyActionAvailability,
  parseRunning,
  parseStatusPayload,
  PROJECT_BEING_REMOVED,
} from '../../packages/weft-graph/src/status';
import type { GoingRun } from '../../packages/weft-graph/src/status';
import { shortRunId } from '../../packages/weft-graph/src/run-id';

export async function activate(context: vscode.ExtensionContext): Promise<void> {
  // Which `weft` this window runs, and so which install it talks to:
  // settled before anything spawns the CLI or reads the address.
  const cli = whichCli(context.extensionMode === vscode.ExtensionMode.Development, context.extensionPath);
  chooseCli(cli);

  const dispatcher = new DispatcherClient();
  // Before any provider asks it anything. With no address (no CLI, a
  // named install never started) the extension still activates: requests
  // fail with the reason, which is shown, and the ports.json watcher
  // below points it again once the install starts.
  await readLocal(cli);
  pointAtLocal(dispatcher);

  // One warm `weft parse-server` for the whole extension. Both the graph
  // view (live graph) and diagnostics (Problems panel) parse/validate
  // through it, so the catalog is loaded once and held in memory instead of
  // re-walked on every edit. Spawned lazily on first request, killed on
  // deactivate. cwd is the first workspace folder (the server resolves each
  // request's project from the request file, so cwd only matters for a
  // detached buffer with no file).
  const parseServerCwd = vscode.workspace.workspaceFolders?.[0]?.uri.fsPath ?? process.cwd();
  const parseServer = new ParseServer(parseServerCwd);
  context.subscriptions.push({ dispose: () => parseServer.dispose() });

  const projectsProvider = new ProjectsProvider();
  // Its file watcher dies with the extension rather than outliving it.
  context.subscriptions.push(projectsProvider);
  const runsProvider = new RunsProvider(dispatcher, () =>
    pinnedProject ? onArgs(installOf(pinnedProject.id)) : [],
  );

  // Single source of truth for which project the UI is "looking at".
  // Sidebar and graph view both read/write through this so they stay
  // in sync. Which RUN is on screen lives in AutoFollowController
  // (autoFollow.currentRunId()): every follow path updates it there,
  // so nothing shadows it here.
  let pinnedProject: WeftProject | undefined;

  // Whether the live streams to the install are held open: closed once
  // the person has been away from a remote install for a while, so the
  // cloud install can scale to zero, and reopened when they come back.
  const presence = new Presence(
    dispatcher,
    {
      current: () => vscode.window.state,
      onDidChange: (listener) => vscode.window.onDidChangeWindowState(listener),
    },
    { set: (fn, ms) => setTimeout(fn, ms), clear: (handle) => clearTimeout(handle as NodeJS.Timeout) },
  );
  context.subscriptions.push(presence);

  const graphView = new GraphViewController(context, dispatcher, parseServer, presence);

  // Action-bar state machine: combines `weft status --json`
  // snapshots (the backend's view) with CLI NDJSON events (the
  // in-flight verb's view) and the auto-follow controller's
  // followStatus into a single derived state per pinned project.
  // The webview is a pure renderer of whatever the store emits.
  const actionBar = new ActionBarStore();
  /// Last status snapshot pushed to the bar for the pinned
  /// project. Cached here so the webview's `ready` handler can
  /// re-receive it after iframe (re)mount; without the cache the
  /// only path is the next status fetch's roundtrip.
  let lastStatusSnapshot: import('../../packages/weft-graph/src/protocol').ActionAvailability | undefined;
  actionBar.subscribe((state) => {
    graphView.post({ kind: 'actionBarState', state });
  });

  graphView.setReadyHandler(() => {
    // Webview just (re)mounted. Push the bar's current derived
    // state and the latest status snapshot directly. Without
    // this, posts that fired before the webview's message
    // listener was up get silently dropped (VS Code restarts
    // with a .weft already open hit this consistently).
    graphView.post({ kind: 'actionBarState', state: actionBar.current() });
    if (lastStatusSnapshot) {
      graphView.post({ kind: 'statusSnapshot', snapshot: lastStatusSnapshot });
    }
    // The follow itself lives extension-side and survives the
    // remount; the webview's copy of its status does not. Re-seed it
    // so the follow toggle and the new-runs chip render the real state.
    autoFollow.emitStatus();
    // And which version the followed run ran, for the same reason. A
    // click on "view in graph" for a project that was not open creates
    // this panel and posts that message before the webview is listening.
    graphView.resendRunVersion();
  });

  const follower = new RunFollower(
    dispatcher,
    (msg) => graphView.postRunEvent(msg),
    presence,
  );
  // While the followed run has not ended, the graph shows what each of
  // its waits says (a polled job's last answer) on the waiting node.
  follower.onLiveRun((run) => graphView.setLiveRun(run));

  const autoFollow = new AutoFollowController(
    follower,
    (msg) => {
      // Mirror autoFollow's followStatus into the action-bar
      // store so the reducer can compute the watched-live run.
      // Stop button shows iff the user is actually watching a
      // running run (pinned run among the running runs, or
      // latest mode + something running).
      if (msg.kind === 'followStatus' && pinnedProject) {
        actionBar.setFollow(pinnedProject.id, msg.status.mode, msg.status.runId);
      }
      graphView.post(msg);
    },
    context.workspaceState,
    (ev) => {
      if (ev.kind === 'run_started') {
        actionBar.markRunStarted(ev.projectId, ev.runId, ev.phase);
      } else if (
        ev.kind === 'run_completed' ||
        ev.kind === 'run_failed' ||
        ev.kind === 'run_cancelled'
      ) {
        actionBar.markRunFinished(ev.projectId, ev.runId);
      } else if (ev.kind === 'run_deleted') {
        // Another window (or the CLI) erased a run. If it is the one on
        // screen, stop showing it; a run that no longer exists cannot
        // be followed. The local delete already did this before its
        // request went out, so this is a no-op for it.
        actionBar.markRunFinished(ev.projectId, ev.runId);
        if (autoFollow.currentRunId() === ev.runId) stopShowingRun();
      } else if (ev.kind === 'project_transition_changed') {
        // The event carries the transition; apply it directly so the
        // bar flips without waiting for the status round-trip.
        actionBar.markTransition(ev.projectId, ev.transition);
      }
      scheduleStatusRefresh('sse');
    },
  );

  // The ONE persistent project SSE stream. It reconnects with backoff
  // for as long as asking again can change the answer (the dispatcher
  // may not be up yet when the graph opens: the first Run boots it; and
  // it can restart mid-session), so a failed first connection never
  // permanently silences auto-follow, the runs tree, or the action bar.
  // A refusal that stays (a refused key) stops it and is shown. Events missed while the
  // stream was down are unrecoverable, so every (re)connect resyncs
  // from authoritative state: refetch status, refetch the runs
  // list, and hand auto-follow the newest still-running run.
  const projectStream = new ProjectEventStream(dispatcher, presence);
  projectStream.onEvent((ev) => {
    autoFollow.handleEvent(ev);
    runsProvider.noteEvent();
    // On another install, which version the files on disk are is read
    // from that install's copy of this folder, which just moved.
    if (ev.kind === 'working_copy_changed' && pinnedProject && installOf(pinnedProject.id) !== LOCAL_INSTALL) {
      void refreshDiskVersion(pinnedProject);
    }
  });
  projectStream.onRefused(({ status, said }) => {
    if (!pinnedProject) return;
    const name = installOf(pinnedProject.id);
    void vscode.window.showWarningMessage(
      `Weft: live updates stopped. The ${name} install refused this project's events (${status}${said ? `: ${said}` : ''}), ` +
        'so the graph, the runs list and the action bar no longer follow what happens there. ' +
        'They start again when you refresh the runs list, or switch install or project.',
    );
  });
  projectStream.onConnect(() => {
    // The install answers for this project now: its displays may too.
    graphView.retryDisplays();
    void (async () => {
      // Neither call rejects: the status fetch degrades to an empty
      // snapshot and refresh() surfaces failures as a tree row while
      // keeping its last successful list (so newestRunningFor still
      // answers from the best-known state).
      void refreshActionBarFromStatus();
      // `settled` is the pin the refresh actually rebuilt under
      // (undefined if a pin change mid-flight obsoleted it). Catch up
      // only when it matches the CURRENT pin: on a mismatch the pin
      // change re-pointed the stream, and the new project's own
      // connect will run this resync correctly.
      const settled = await runsProvider.refresh();
      if (settled && settled === pinnedProject?.id) {
        autoFollow.handleReconnect(runsProvider.newestRunningFor(settled));
      }
    })();
  });

  /// Debounce window for SSE-triggered status refetches. Bursts of
  /// node-start / node-complete events during a run shouldn't
  /// hammer `weft status --json`; we coalesce into one fetch
  /// 500ms after the last event. CLI completion + user-clicked
  /// Refresh fire immediate fetches via direct calls and bypass
  /// this scheduler.
  let sseRefreshTimer: NodeJS.Timeout | undefined;
  function scheduleStatusRefresh(_reason: string): void {
    if (sseRefreshTimer) clearTimeout(sseRefreshTimer);
    sseRefreshTimer = setTimeout(() => {
      sseRefreshTimer = undefined;
      void refreshActionBarFromStatus();
    }, 500);
  }

  /// The pinned project's folder, watched while the graph shows it on
  /// another install. On the local install nothing here watches it: the
  /// runtime keeps the folder and its working copy the same as files
  /// change, and its `working_copy_changed` event is what refreshes the
  /// status and the tree. Nothing keeps the folder in sync with a remote
  /// install, and its event stream never hears of a save here, so a
  /// write inside the folder (an editor save, the graph rewriting a file,
  /// a layout write) is what says its status and the version the files
  /// are may have moved. A short debounce folds a burst into one read.
  /// Build output churn (`.weft/`, `target/`) is ignored: it moves no
  /// source hash.
  let remoteFolderTimer: NodeJS.Timeout | undefined;
  let remoteFolderWatcher: vscode.FileSystemWatcher | undefined;
  function stopWatchingFolder(): void {
    remoteFolderWatcher?.dispose();
    remoteFolderWatcher = undefined;
    if (remoteFolderTimer) clearTimeout(remoteFolderTimer);
    remoteFolderTimer = undefined;
  }
  function watchFolderOnRemote(project: WeftProject): void {
    stopWatchingFolder();
    const ignored = ['.weft', 'target', 'node_modules', '.git'].map(
      (d) => `${nodePath.sep}${d}${nodePath.sep}`,
    );
    const bump = (uri: vscode.Uri) => {
      if (ignored.some((i) => uri.fsPath.includes(i))) return;
      if (remoteFolderTimer) clearTimeout(remoteFolderTimer);
      remoteFolderTimer = setTimeout(() => {
        remoteFolderTimer = undefined;
        void refreshActionBarFromStatus();
        if (pinnedProject?.id === project.id) void refreshDiskVersion(project);
      }, 1_000);
    };
    remoteFolderWatcher = vscode.workspace.createFileSystemWatcher(
      new vscode.RelativePattern(project.rootPath, '**'),
    );
    remoteFolderWatcher.onDidChange(bump);
    remoteFolderWatcher.onDidCreate(bump);
    remoteFolderWatcher.onDidDelete(bump);
  }
  context.subscriptions.push({ dispose: () => stopWatchingFolder() });

  graphView.setRunHandler((targets) => runPinned(targets));
  graphView.setRunCheckHandler((targets) => checkRun(targets));
  graphView.setNavHandler((group) => runsProvider.setFocusedGroup(group));
  graphView.setFollowModeHandler((mode) => {
    autoFollow.setMode(mode);
    // Off takes the run off the canvas, and its version banner with it.
    if (mode === 'off') graphView.forgetRunVersion();
  });

  /// The run on screen was deleted (here or in another window): take
  /// it off the canvas. The version banner is remembered by the view
  /// itself, so it is forgotten here too, or a remount would bring it
  /// back over an empty canvas.
  function stopShowingRun(): void {
    autoFollow.stopShowing();
    graphView.forgetRunVersion();
  }
  graphView.setCliVerbHandler((verb, args) => runCliVerb(verb, args));
  graphView.setLoadVersionHandler((reference) => loadVersion(reference));
  graphView.setSwitchInstallHandler((name) => void switchInstall(name));
  graphView.setInstallLeftHandler(() => {
    if (!pinnedProject) return;
    // The run on screen was the other install's: forget it before the
    // client moves, so the reconnect's resync lands on a clean follow.
    autoFollow.setProject(pinnedProject.id);
    graphView.forgetRunVersion();
    backToLocal(pinnedProject.id);
    void refreshActionBarFromStatus();
    void runsProvider.refresh();
    postInstallView();
  });
  graphView.setCliStatusHandler(() => refreshActionBarFromStatus());
  graphView.setStopActionHandler(() => stopAction());
  graphView.setDismissErrorHandler(() => {
    if (pinnedProject) actionBar.clearError(pinnedProject.id);
  });
  graphView.setReportErrorHandler((verb, message, details) => {
    if (!pinnedProject) return;
    actionBar.setError(pinnedProject.id, verb, message, details);
  });
  graphView.setResolveErrorHandler((verb) => {
    if (!pinnedProject) return;
    actionBar.clearErrorIfVerb(pinnedProject.id, verb);
  });

  async function pinProject(project: WeftProject): Promise<void> {
    // Drop the cached snapshot from whatever was previously
    // pinned. The fresh status fetch below repopulates it.
    lastStatusSnapshot = undefined;
    // Another project is looked at on the local install until its own
    // switch says otherwise: the targets are each project's own.
    if (install.projectId !== project.id) {
      backToLocal(project.id);
      graphView.leaveInstall();
    }
    pinnedProject = project;
    void loadInstallTargets(project);
    runsProvider.setPinnedProject(project);
    projectStream.setProject(project.id);
    autoFollow.setProject(project.id);
    // Tell the action-bar store which slot drives webview
    // emissions now. The store keeps every project's slot alive
    // (so an in-flight verb's events keep accumulating in the
    // background); listeners only see the pinned project's view.
    actionBar.setPinnedProject(project.id);
    void graphView.refreshActionAvailability();
  }

  /// The install the graph shows the pinned project on (`installs.ts`):
  /// the local one, or a target of the project, with the version of the
  /// program that target holds and the version the files on disk are.
  /// `root` is where that program was downloaded (null on the local
  /// install, whose program is the project's own files).
  let install: {
    projectId: string;
    name: string;
    version: string | null;
    diskVersion: string | null;
    root: string | null;
  } = {
    projectId: '',
    name: LOCAL_INSTALL,
    version: null,
    diskVersion: null,
    root: null,
  };
  let installTargets: InstallTarget[] = [];
  let installSwitching: string | null = null;
  let installError: string | null = null;

  /// Look at `projectId` on the local install again, with no graph change
  /// of its own (the caller's is under way, or there is no graph).
  function backToLocal(projectId: string): void {
    install = { projectId, name: LOCAL_INSTALL, version: null, diskVersion: null, root: null };
    installError = null;
    stopWatchingFolder();
    pointAtLocal(dispatcher);
  }

  /// The install `projectId` is looked at on: every read and verb for it
  /// goes there.
  function installOf(projectId: string): string {
    return install.projectId === projectId ? install.name : LOCAL_INSTALL;
  }

  function postInstallView(): void {
    graphView.setInstallView({
      installs: installTargets.map((t) => ({ name: t.name, loggedIn: t.loggedIn })),
      active: pinnedProject ? installOf(pinnedProject.id) : LOCAL_INSTALL,
      version: install.version,
      diskVersion: install.diskVersion,
      switching: installSwitching,
      error: installError,
    });
  }

  /// Read the pinned project's targets for the switch. A project with no
  /// target but the local one gets no switch at all.
  async function loadInstallTargets(project: WeftProject): Promise<void> {
    let targets: InstallTarget[];
    try {
      targets = await listTargets(project.rootPath);
    } catch (err) {
      getWeftOutputChannel().append(`weft target list: ${err instanceof Error ? err.message : String(err)}\n`);
      targets = [];
    }
    if (pinnedProject?.id !== project.id) return;
    installTargets = targets.some((t) => t.name !== LOCAL_INSTALL) ? targets : [];
    postInstallView();
  }

  /// Show the pinned project on `name`. Another install than the local
  /// one shows the program it holds (downloaded into the extension's
  /// storage), read-only except its connections, and from then on every
  /// read, stream and verb of the project goes there.
  async function switchInstall(name: string): Promise<void> {
    const project = pinnedProject;
    if (!project || installSwitching || name === installOf(project.id)) return;
    // A verb still running is bound to the install it started on: its
    // run would be followed against the other one.
    if (verbsInFlight.has(project.id)) {
      installError = `an action is still running on ${installOf(project.id)}; switch once it finishes`;
      postInstallView();
      return;
    }
    installSwitching = name;
    installError = null;
    postInstallView();
    // The pin can move during any await below; the switch then belongs
    // to a project no longer shown and stops without touching anything.
    const stillPinned = () => pinnedProject?.id === project.id;
    try {
      if (name === LOCAL_INSTALL) {
        const doc = await vscode.workspace.openTextDocument(project.entryPath);
        if (!stillPinned()) return;
        // The run on screen was the other install's: forget it before
        // the client moves, so the reconnect's resync lands on a clean
        // follow.
        autoFollow.setProject(project.id);
        graphView.forgetRunVersion();
        backToLocal(project.id);
        await graphView.showInstall(doc, project.id, undefined);
      } else {
        const access = await installAccess(project.rootPath, name);
        if (!stillPinned()) return;
        if (!access.operatorKey) {
          throw new Error(`you hold no key for ${name}; run \`weft login ${name}\` in the project, then switch again`);
        }
        const running = await fetchRunningSource(project.rootPath, project.id, name, context.globalStorageUri.fsPath);
        if (!stillPinned()) return;
        const entry = nodePath.join(running.dir, nodePath.relative(project.rootPath, project.entryPath));
        const doc = await vscode.workspace.openTextDocument(entry);
        if (!stillPinned()) return;
        autoFollow.setProject(project.id);
        graphView.forgetRunVersion();
        dispatcher.setInstall({ url: access.url, operatorKey: access.operatorKey, remote: true });
        install = { projectId: project.id, name, version: running.version, diskVersion: null, root: running.dir };
        await graphView.showInstall(doc, project.id, { name, root: running.dir });
        watchFolderOnRemote(project);
        void refreshDiskVersion(project);
      }
      void refreshActionBarFromStatus();
      void runsProvider.refresh();
    } catch (err) {
      installError = err instanceof Error ? err.message : String(err);
    } finally {
      installSwitching = null;
      postInstallView();
    }
  }

  /// Ask what to search the runs for, and show the runs it finds (see
  /// `sidebar/runSearch` for what it reads). An empty answer shows every
  /// run again; one that does not read is said, and asked again.
  async function searchRuns(): Promise<void> {
    let value = runsProvider.currentSearch() ?? '';
    for (;;) {
      const text = await vscode.window.showInputBox({
        title: `Search the runs on ${pinnedProject ? installOf(pinnedProject.id) : LOCAL_INSTALL}`,
        value,
        prompt: 'Words a run carried (an email, an id, "a phrase"), and filters: status:failed route:<trigger> node:<node> instance:<id> tag:<tag> since:2h',
      });
      if (text === undefined) return;
      if (!text.trim()) {
        runsProvider.setSearch(undefined);
        return;
      }
      const read = parseRunSearch(text, Math.floor(Date.now() / 1000));
      if ('error' in read) {
        void vscode.window.showWarningMessage(read.error);
        value = text;
        continue;
      }
      runsProvider.setSearch({ text: text.trim(), params: read.params });
      return;
    }
  }

  /// Pick the install whose runs the list shows (and the graph follows
  /// them on): the local one, or a target the project's `weft.toml` names.
  async function showRunsOn(): Promise<void> {
    const project = pinnedProject;
    if (!project) {
      void vscode.window.showInformationMessage('Open a project to see its runs.');
      return;
    }
    let targets: InstallTarget[];
    try {
      targets = await listTargets(project.rootPath);
    } catch (err) {
      void vscode.window.showErrorMessage(`could not list the project's installs: ${err instanceof Error ? err.message : String(err)}`);
      return;
    }
    const current = installOf(project.id);
    const names = [LOCAL_INSTALL, ...targets.map((t) => t.name).filter((n) => n !== LOCAL_INSTALL)];
    const picked = await vscode.window.showQuickPick(
      names.map((name) => ({ label: name, description: name === current ? 'shown now' : undefined })),
      { title: 'Show the runs on' },
    );
    if (picked && picked.label !== current) await switchInstall(picked.label);
  }

  /// Which version the files on disk are, beside the one the install
  /// holds, so the graph can say when they differ.
  async function refreshDiskVersion(project: WeftProject): Promise<void> {
    const name = installOf(project.id);
    if (name === LOCAL_INSTALL) return;
    try {
      const tree = await runWeftJson<TreeJson>([...onArgs(name), 'tree', '--json'], project.rootPath);
      if (installOf(project.id) !== name) return;
      install = { ...install, diskVersion: thisCopy(tree).workingVersion };
      postInstallView();
    } catch (err) {
      getWeftOutputChannel().append(`weft tree: ${err instanceof Error ? err.message : String(err)}\n`);
    }
  }

  /// The registered project whose ENTRY file is `doc`, if any. Canonical on
  /// both sides: the editor may hold the symlinked workspace spelling while
  /// the project registry holds another.
  function entryProjectOf(doc: vscode.TextDocument): WeftProject | undefined {
    const docPath = canonicalPath(doc.uri.fsPath);
    return projectsProvider.projects().find((p) => canonicalPath(p.entryPath) === docPath);
  }

  /// Pin the project `doc` is the entry of, when that actually CHANGES the
  /// pin. Re-focusing the already-pinned entry must not re-pin: that would
  /// tear down the live follow and drop the working event stream just
  /// because the user clicked the tab.
  async function pinIfEntry(doc: vscode.TextDocument): Promise<void> {
    const found = entryProjectOf(doc);
    if (found && pinnedProject?.id !== found.id) await pinProject(found);
  }

  /// Bring a project on screen from outside its file (a sidebar row, a
  /// run row): its entry as a text tab in the first group and the
  /// graph beside it, the same layout opening the file by hand gives.
  async function showProject(project: WeftProject): Promise<void> {
    if (pinnedProject?.id !== project.id) await pinProject(project);
    // On another install the graph is that install's program, and the
    // files on disk are not it: bring the graph forward as it is.
    if (installOf(project.id) !== LOCAL_INSTALL) {
      graphView.reveal();
      return;
    }
    const doc = await vscode.workspace.openTextDocument(project.entryPath);
    await vscode.window.showTextDocument(doc, { preview: false, viewColumn: vscode.ViewColumn.One });
    await graphView.open(doc, project.id, vscode.ViewColumn.Beside);
  }

  /// Run the pinned project. Run is just a CLI verb like the others;
  /// runPinned exists separately so the sidebar's Run Project and the
  /// graph's Run share one name. `targets` narrows the run to those nodes
  /// and what they need (the graph always names some, its selection);
  /// empty kicks every root, which only the sidebar's Run Project does.
  async function runPinned(targets: string[] = []): Promise<void> {
    await runCliVerb('run', targets.flatMap((t) => ['--target', t]));
  }

  /// Whether a run of `targets` would start, without starting it
  /// (`weft run --check`): its refusal, or the infra it reads. The graph
  /// disables its Run with the refusal, or with the infra it reads that
  /// is not running. It reads the files on disk, so the graph's last
  /// edit is saved first.
  async function checkRun(targets: [string, ...string[]]): Promise<RunCheck> {
    if (!pinnedProject) return { ok: false, refusal: 'no project is pinned, so there is nothing to run' };
    const project = pinnedProject;
    await graphView.waitForPendingSave();
    return runWeftJson<RunCheck>(
      [...onArgs(installOf(project.id)), 'run', '--check', ...targets.flatMap((t) => ['--target', t]), '--json'],
      project.rootPath,
    );
  }

  /// Spawn a CLI verb and pump its NDJSON event stream into the
  /// action-bar store. Caller passes the verb name + extra args
  /// (e.g. `runCliVerb('infra', ['start'])`). The verb tag drives
  /// store transitions; the extension never re-derives "what verb
  /// is this" from args.
  ///
  /// The store wraps the CLI lifecycle:
  ///   cliStart(verb)       on spawn
  ///   cliEvent(ev)         on each NDJSON line
  ///   complete event       transitions to idle, status refetched
  ///   error event          transitions to error (sticky)
  ///   crash with no event  transitions to error (best-effort msg)
  ///
  /// On success we fire a status refetch to reconcile the bar with
  /// backend ground truth (run started → run_running).
  async function runCliVerb(verb: string, args: string[]): Promise<void> {
    if (!pinnedProject) {
      void vscode.window.showInformationMessage('Pin a Weft project first.');
      return;
    }
    // Bind the WHOLE verb to the project pinned at click time. Every
    // await below (pending save, pre-flight) is a
    // window where the user can switch pins, and this verb's gate
    // results, errors, and CLI events all belong to the project they
    // clicked on, never the new pin.
    const project = pinnedProject;
    const projectId = project.id;
    // One verb at a time per project, held from the click until the CLI
    // child exits: the awaits before the child exists would otherwise
    // let a second click race the first (two children fighting over one
    // tracking slot).
    if (verbsInFlight.has(projectId)) {
      void vscode.window.showInformationMessage('Weft: an action is already running for this project.');
      return;
    }
    verbsInFlight.add(projectId);
    try {
      await runCliVerbForProject(project, verb, args);
    } finally {
      verbsInFlight.delete(projectId);
    }
  }

  /// The verb, with its project already bound at click time (it will
  /// not be re-read across the awaits below).
  async function runCliVerbForProject(
    project: WeftProject,
    verb: string,
    args: string[],
  ): Promise<void> {
    const projectId = project.id;
    const projectRoot = project.rootPath;
    // The install the graph showed at the click, bound like the project.
    const on = onArgs(installOf(projectId));
    const verbTag = verbTagFor(verb, args);
    // A resync taken up again (`--resume`) ships nothing: it brings back
    // the build it began with.
    const gated = PREFLIGHT_VERBS.has(verb) && !args.includes('--resume');
    // The click registered: show the pre-CLI window (save flush + the
    // pre-flight check) on the bar instead of an idle bar that jumps,
    // with a working Stop (the abort handle) for its whole duration.
    // The store keeps each project's slot independent: if the user
    // switches pins mid-verb, this project's slot still receives all
    // events and the new pin's slot is unaffected.
    const abort = new AbortController();
    if (gated) {
      preflightAborts.set(projectId, abort);
      actionBar.cliStart(projectId, verbTag, 'preflight');
    }
    try {
      // True when Stop was pressed during the pre-CLI window, AND the
      // bar has then been cleared to killed: the caller's only job on
      // true is to return. Named for the side effect on purpose; a
      // pure-sounding name here once hid where the bar gets cleared.
      const stopHandled = (): boolean => {
        if (!abort.signal.aborted) return false;
        actionBar.cliKilled(projectId, verbTag);
        return true;
      };
      try {
        await graphView.waitForPendingSave();
      } catch (err) {
        // The user's last edit never reached disk: refuse the verb loudly
        // instead of silently building the pre-edit source.
        actionBar.cliCrashed(projectId, verbTag, err instanceof Error ? err.message : String(err));
        return;
      }
      if (stopHandled()) return;
      // Pre-flight gate (PREFLIGHT_VERBS, the verbs that ship the project
      // somewhere): a runtime-mode validation of the saved entry file
      // catches "not ready to run" findings (a provider with no model named,
      // and the like) in seconds, before any build. Findings land on the action
      // bar's error banner and the verb is never sent. A gate that cannot
      // run refuses the verb too: running unchecked would hide the very
      // failures the gate exists to catch.
      if (gated) {
        let block: PreflightBlock | null;
        try {
          // Stop during the check aborts the request itself (the promise
          // rejects at the click, not at the server's eventual reply),
          // landing in this catch where stopHandled() clears the bar.
          block = await runPreflight(parseServer, project.entryPath, abort.signal);
        } catch (err) {
          if (stopHandled()) return;
          const msg = err instanceof Error ? err.message : String(err);
          actionBar.cliCrashed(projectId, verbTag, `pre-flight check failed: ${msg}`);
          return;
        }
        if (stopHandled()) return;
        if (block) {
          actionBar.cliCrashed(projectId, verbTag, block.message, block.details);
          return;
        }
      }
    } finally {
      // The pre-CLI window is over (spawned, refused, or stopped);
      // Stop now targets the CLI child, not this handle.
      preflightAborts.delete(projectId);
    }
    // Arm follow-latest for the verbs that start a lifecycle, HERE, past
    // every refusal above: an aborted click must not throw away the
    // run view the user had pinned.
    if (
      verb === 'activate'
      || verb === 'resync'
      || (verb === 'infra' && (args[0] === 'start' || args[0] === 'upgrade'))
    ) {
      autoFollow.followStartedByUser(undefined);
    }
    actionBar.cliStart(projectId, verbTag);
    try {
      await runWeftCliJson(projectId, [...on, verb, ...args], projectRoot, (ev) => {
        // Stamp the verb this child was spawned for onto an event that
        // carries none (a failure that reached the CLI's main
        // unreported). This closure is the only place that knows which
        // child wrote the line, so the bar can tell a late word from a
        // previous verb apart from the running one's.
        actionBar.cliEvent(projectId, ev.verb === undefined ? { ...ev, verb: verbTag } : ev);
        // A run's dispatcher reply carries the fresh run's
        // run: follow it from HERE, the run's own reply channel,
        // never from the project SSE alone. On a brand-new project
        // registration lands milliseconds before the run
        // starts (the image builds first), so a subscriber that can
        // only attach after registration structurally misses the
        // first run's run_started event.
        if (
          verb === 'run' &&
          ev.phase === 'dispatcher_call_done' &&
          typeof ev.detail?.runId === 'string' &&
          ev.detail?.projectId === projectId &&
          pinnedProject?.id === projectId
        ) {
          autoFollow.followStartedByUser(ev.detail.runId);
        }
      }, (text) => actionBar.cliLog(projectId, verbTag, text));
    } catch (err) {
      const tracking = cliTracking.get(projectId);
      if (tracking?.userKilled) {
        actionBar.cliKilled(projectId, verbTag);
      } else {
        const message = err instanceof Error ? err.message : String(err);
        const details = (err as { details?: ActionErrorDetails } | undefined)?.details;
        actionBar.cliCrashed(projectId, verbTag, message, details);
      }
    } finally {
      cliTracking.delete(projectId);
      // Sync the verb's project slot to backend ground truth.
      // Refresh runs against the verb's project even if the user
      // has since switched pins; their slot stays accurate for
      // when they pin back.
      void refreshActionBarFromStatus(projectId, projectRoot);
      if (pinnedProject?.id === projectId) {
        void runsProvider.refresh();
      }
    }
  }

  /// Map (verb, args) onto the CLI's ActionVerb tag. Compound
  /// commands (`infra start`) get folded into a single tag. Unknown
  /// verbs throw: silently mapping a new verb to `run` would leave
  /// the action bar stuck in cli_running for that verb's session.
  function verbTagFor(verb: string, args: string[]): ActionVerb {
    if (verb === 'infra') {
      const sub = args[0] ?? '';
      switch (sub) {
        case 'start': return 'infra_start';
        case 'stop': return 'infra_stop';
        case 'terminate': return 'infra_terminate';
        case 'upgrade': return 'infra_upgrade';
        case 'cancel': return 'infra_cancel';
        default:
          throw new Error(`verbTagFor: unknown infra subverb '${sub}'`);
      }
    }
    switch (verb) {
      case 'run': return 'run';
      case 'activate': return 'activate';
      case 'cancel-activate': return 'cancel_activate';
      case 'cancel-build': return 'cancel_build';
      case 'deactivate': return 'deactivate';
      case 'resync': return 'resync';
      default:
        throw new Error(`verbTagFor: unknown CLI verb '${verb}'`);
    }
  }

  /// Stop button pressed on the pinned project's action bar.
  /// "Stop" is a single user intent: halt whatever the user
  /// thinks is happening. That can be more than one thing at the
  /// same time:
  ///
  ///   - A `weft <verb>` CLI is in flight (cli_running). Kill the
  ///     spawned CLI process group. cargo / docker / kind
  ///     grandchildren die with it.
  ///   - A live run exists on the project the user is
  ///     watching (watched-live runId). POST cancel for that
  ///     run. The dispatcher tears down the worker, journals
  ///     RunFailed { error: "cancelled" }, broadcasts on SSE.
  ///
  /// Both can be true simultaneously: `weft run` spawns a worker
  /// then keeps streaming logs. Stopping the CLI alone leaves the
  /// worker running. So we always check both, and fire both.
  function stopAction(): void {
    if (!pinnedProject) return;
    const projectId = pinnedProject.id;
    const channel = getWeftOutputChannel();
    let actedOn = false;
    if (cliTracking.has(projectId)) {
      // CLI verb: SIGKILL is synchronous from the user's POV
      // (process group dies, runWeftCliJson rejects, store
      // transitions on cliKilled). No HTTP round trip; no
      // pending state needed.
      killCliFor(projectId);
      actedOn = true;
    } else {
      // No CLI child yet: the verb may still be in its pre-CLI window
      // (the "Checking..." phase); aborting it exits at the next await.
      const preflight = preflightAborts.get(projectId);
      if (preflight) {
        channel.appendLine('> stop pressed during pre-flight; aborting the verb');
        preflight.abort();
        actedOn = true;
      }
    }
    const liveRunId = actionBar.watchedRunningRunId(projectId);
    if (liveRunId) {
      // HTTP cancel: lock the bar into "Cancelling..." until SSE
      // confirms. The dispatcher enqueues a cancel_run task;
      // the worker fires its per-run Notify; the loop driver
      // exits Failed { error: "cancelled" }; the journal bridge
      // publishes RunFailed to SSE; the store's
      // markRunFinished clears pendingAction.
      actionBar.setPending(projectId, 'run', 'Cancelling...', liveRunId);
      channel.appendLine(`> cancel run ${liveRunId}`);
      dispatcher.post(`/runs/${liveRunId}/cancel`, {}).catch((err) => {
        channel.appendLine(`! cancel failed: ${err}`);
        if (err instanceof HttpError && err.status === 409) {
          // The run had already ended (its terminal event never
          // reached us): it is finished, and the bar says so.
          actionBar.markRunFinished(projectId, liveRunId);
          return;
        }
        // Network failure: revert the pending state so the user
        // can try again. The bar falls back to whatever it would
        // have shown without the cancel intent.
        actionBar.clearPending(projectId);
      });
      actedOn = true;
    }
    if (!actedOn) {
      channel.appendLine('> stop pressed but nothing to stop');
    }
  }

  /// Per-project CLI tracking. Keyed by project id so concurrent
  /// verbs on different projects don't race each other's
  /// userKilled flag or process handle.
  /// Projects with a verb anywhere between the click and the CLI
  /// child's exit; see runCliVerb's guard.
  const verbsInFlight = new Set<string>();

  /// Per-project abort handle for the pre-CLI window (save flush + the
  /// pre-flight check): the bar shows "Checking..." with a Stop button
  /// there, and a button that silently does nothing is worse than no
  /// button. Present only while that window is open.
  const preflightAborts = new Map<string, AbortController>();

  const cliTracking = new Map<
    string,
    { child: ChildProcess; userKilled: boolean }
  >();

  function killCliFor(projectId: string): void {
    const entry = cliTracking.get(projectId);
    if (!entry || entry.child.pid === undefined) return;
    entry.userKilled = true;
    const channel = getWeftOutputChannel();
    channel.appendLine(`> cli cancelled by user (project ${projectId})`);
    try {
      if (process.platform === 'win32') {
        entry.child.kill('SIGKILL');
      } else {
        process.kill(-entry.child.pid, 'SIGKILL');
      }
    } catch (err) {
      console.warn('[weft] killCliFor failed:', err);
      try { entry.child.kill('SIGKILL'); } catch { /* nothing else to try */ }
    }
  }

  /// Did this failure mean "nothing answered", rather than "the answer
  /// was no"? The CLI says so as a flag on its own error event, which
  /// the runner carries through; reading it beats matching on wording.
  function isDaemonUnreachable(err: unknown): boolean {
    return err instanceof WeftCliError && err.daemonUnreachable;
  }

  /// A remote install (`--on <target>`) did not answer: nothing here
  /// starts it, so it gets its own banner, never the daemon's.
  function isRemoteUnreachable(err: unknown): err is WeftCliError {
    return err instanceof WeftCliError && err.installUnreachable && !err.daemonUnreachable;
  }

  interface StatusResult {
    snapshot: import('../../packages/weft-graph/src/protocol').ActionAvailability;
    /// Every run running right now, per the dispatcher. The
    /// bar's running set is REPLACED with this: SSE drives the same
    /// transitions during a live session, the fetch is the truth
    /// that catches whatever the stream lost.
    running: GoingRun[];
  }

  /// Run `weft status --json` for a specific project root and
  /// shape the result for the action bar. Returns undefined on any
  /// failure so the bar keeps its last-known state instead of
  /// flickering.
  async function fetchActionAvailability(
    projectId: string,
    projectRoot: string,
  ): Promise<StatusResult | undefined> {
    let out: string;
    try {
      out = await runWeftCliCapture(['--json', ...onArgs(installOf(projectId)), 'status'], projectRoot);
    } catch (err) {
      // Two different failures used to read as one here, and the one
      // that got swallowed is the one the person can act on.
      //
      // The ordinary one: the project is not registered with the daemon
      // yet (first graph open, after a wipe, after a rename), so `weft
      // status` has nothing to report. That is not an error and gets no
      // banner. It is NOT special-cased into a faked action list: the
      // shared ActionBar makes the STARTER verbs (run / activate /
      // infra_start) clickable from the parsed graph shape whatever the
      // backend says, and each verb's CLI path builds and registers on
      // demand. So the snapshot is honest and EMPTY: the starter verbs
      // light up from shape, and the state-dependent ones (deactivate,
      // cancel_*, infra_stop/terminate/upgrade, resync) stay hidden
      // until a real status reports a live lifecycle.
      //
      // The other one: nothing answered at all, because the daemon is
      // not running or was never installed on this machine. Every verb
      // will fail the same way, so the bar keeps its buttons and says
      // what is wrong above them instead of quietly looking like a
      // project nobody has registered. A remote install that does not
      // answer is said the same way, without the daemon's advice.
      if (isDaemonUnreachable(err)) {
        actionBar.setError(
          projectId,
          'status',
          'The weft daemon is not answering, so nothing here can run.',
          {
            what: 'Reading the project status',
            stage: 'dispatch',
            diagnostics: [
              {
                severity: 'error',
                message: 'Nothing answered at the daemon. It is not running, or not installed.',
                hint:
                  'Start it with `weft daemon start`. If this machine only has the editor ' +
                  'extension, install the daemon first: the install guide in the weft docs ' +
                  'walks through it.',
              },
            ],
          },
        );
      } else if (isRemoteUnreachable(err)) {
        actionBar.setError(
          projectId,
          'status',
          'The install this project targets is not answering, so nothing here can run.',
          {
            what: 'Reading the project status',
            stage: 'dispatch',
            diagnostics: [
              {
                severity: 'error',
                message: err.stderr.trim() || 'Nothing answered at the install.',
                hint: 'Check the network, then try again.',
              },
            ],
          },
        );
      } else {
        console.warn('[weft] status fetch failed; project not registered yet', err);
        actionBar.clearErrorIfVerb(projectId, 'status');
      }
      return {
        snapshot: emptyActionAvailability(),
        running: [],
      };
    }
    try {
      // The parse lives in the weft-graph package (`parseStatusPayload`),
      // the one place the payload is read.
      const json = JSON.parse(out) as import('../../packages/weft-graph/src/status').RawStatusPayload;
      const result = {
        snapshot: parseStatusPayload(json),
        running: parseRunning(json),
      };
      // A project `weft rm` stopped partway through removing is said
      // above the bar for as long as it stays so, and the bar offers no
      // verb (`removing` in the snapshot). Otherwise a status banner
      // lasts exactly as long as the status cannot be read: the next
      // good read takes it down, and only its own.
      if (result.snapshot.removing) {
        actionBar.setError(projectId, 'status', 'This project is being removed, so nothing here can run.', {
          what: 'Reading the project status',
          stage: 'dispatch',
          diagnostics: [
            {
              severity: 'error',
              message: PROJECT_BEING_REMOVED,
              hint: 'Run `weft rm` again in a terminal in the project folder to finish removing it.',
            },
          ],
        });
      } else {
        actionBar.clearErrorIfVerb(projectId, 'status');
      }
      return result;
    } catch (err) {
      // The daemon answered with something this editor cannot read: a
      // version apart, most likely. Said above the bar, never quietly
      // kept as a stale state.
      console.warn('[weft] fetchActionAvailability failed', err);
      actionBar.setError(
        projectId,
        'status',
        'The weft daemon answered with a status this editor cannot read.',
        {
          what: 'Reading the project status',
          stage: 'dispatch',
          diagnostics: [
            {
              severity: 'error',
              message: err instanceof Error ? err.message : String(err),
              hint: 'The editor and the daemon are probably different versions. Update both to the same release.',
            },
          ],
        },
      );
      return undefined;
    }
  }

  /// Refresh the action bar's view of backend ground truth for a
  /// specific project. One `weft status --json` call yields both
  /// the snapshot (drift + availableActions + infra rollup) and
  /// the active run, so the bar can enter
  /// run_running on graph open / project pin without waiting
  /// for an SSE event.
  ///
  /// Defaults to the pinned project. Pass an explicit (id, root)
  /// when refreshing a non-pinned project's slot (e.g. after the
  /// CLI verb finished on a project the user has since switched
  /// away from).
  async function refreshActionBarFromStatus(
    projectId?: string,
    projectRoot?: string,
  ): Promise<void> {
    const id = projectId ?? pinnedProject?.id;
    const root = projectRoot ?? pinnedProject?.rootPath;
    if (!id || !root) return;
    const result = await fetchActionAvailability(id, root);
    if (!result) return;
    // The snapshot and the running set land together; the set is the
    // reconciliation for any SSE event a dropped stream lost.
    actionBar.pushStatus(id, result.snapshot, result.running);
    // Webview only renders the pinned project's snapshot. Older
    // slots get refreshed silently for when the user pins back.
    if (pinnedProject?.id === id) {
      lastStatusSnapshot = result.snapshot;
      graphView.post({ kind: 'statusSnapshot', snapshot: result.snapshot });
    }
  }

  /// Capture stdout from a one-shot CLI invocation. For commands
  /// that emit a single JSON object (status). NDJSON streams use
  /// runWeftCliJson instead.
  async function runWeftCliCapture(args: string[], cwd: string): Promise<string> {
    return new Promise((resolve, reject) => {
      const child = spawnWeft(args, { cwd });
      let stdout = '';
      const channel = getWeftOutputChannel();
      child.stdout?.on('data', (b: Buffer) => { stdout += b.toString(); });
      child.stderr?.on('data', (b: Buffer) => channel.append(b.toString()));
      child.on('error', reject);
      child.on('close', (code) => {
        if (code === 0) resolve(stdout);
        else reject(new Error(`weft ${args.join(' ')} exited ${code}`));
      });
    });
  }

  /// Shell `weft --json <args>` in `cwd` and parse stdout as NDJSON,
  /// dispatching each event to `onEvent`. Stderr streams to the
  /// Weft output channel (compile / docker progress the user can
  /// follow independently).
  ///
  /// Detached spawn so the child leads its own process group;
  /// killCliFor kills the group so cargo / docker / kind
  /// grandchildren die with the parent instead of leaking.
  ///
  /// Per-project tracking: registers `(child, userKilled)` in
  /// cliTracking[projectId] so the Stop button can find the right
  /// child even if the user has multiple verbs in flight on
  /// different projects. Cleared by runCliVerb's finally block.
  async function runWeftCliJson(
    projectId: string,
    args: string[],
    cwd: string,
    onEvent: (ev: CliEvent) => void,
    onLog: (text: string) => void,
  ): Promise<void> {
    const channel = getWeftOutputChannel();
    const fullArgs = ['--json', ...args];
    const command = `weft ${fullArgs.join(' ')}`;
    // Everything the verb prints goes through here, so the output
    // channel and the graph's activity log can never show different
    // things. The NDJSON event stream is NOT output: it is the verb's
    // state, and the bar already renders it as the spinner's label.
    const say = (text: string): void => {
      channel.append(text);
      onLog(text);
    };
    say(`> ${command}  (${cwd})\n`);
    return new Promise((resolve, reject) => {
      const child = spawnWeft(fullArgs, {
        cwd,
        detached: process.platform !== 'win32',
      });
      cliTracking.set(projectId, { child, userKilled: false });

      // Capture stderr so a non-zero exit can include the failure
      // explanation in the rejection, not just "exit code N".
      let stderrBuf = '';
      // Capture stdout text that didn't parse as a JSON CliEvent: still
      // useful for the modal when the CLI fell back to plain text.
      let nonJsonStdout = '';
      let buffer = '';
      // Long-running CLIs (cargo --verbose, docker build with many
      // layers) can spew megabytes of stderr; the only consumer is
      // the modal showing the last few lines on failure. Cap both
      // accumulators at 64 KB and keep the TAIL (where the cause
      // lives), not the head.
      const STREAM_BUF_CAP = 64 * 1024;
      const appendCapped = (buf: string, text: string): string => {
        const combined = buf + text;
        if (combined.length <= STREAM_BUF_CAP) return combined;
        return combined.slice(combined.length - STREAM_BUF_CAP);
      };
      const handleLine = (line: string) => {
        const trimmed = line.trim();
        if (!trimmed) return;
        try {
          const ev = JSON.parse(trimmed) as CliEvent;
          onEvent(ev);
        } catch {
          say(`[non-json stdout] ${trimmed}\n`);
          nonJsonStdout = appendCapped(nonJsonStdout, trimmed + '\n');
        }
      };
      child.stdout?.on('data', (chunk: Buffer) => {
        buffer += chunk.toString();
        let nl;
        while ((nl = buffer.indexOf('\n')) !== -1) {
          const line = buffer.slice(0, nl);
          buffer = buffer.slice(nl + 1);
          handleLine(line);
        }
      });
      child.stderr?.on('data', (chunk: Buffer) => {
        const text = chunk.toString();
        stderrBuf = appendCapped(stderrBuf, text);
        say(text);
      });
      child.on('error', (err) => reject(err));
      child.on('close', (code, signal) => {
        if (buffer.length > 0) handleLine(buffer);
        if (code === 0) {
          resolve();
          return;
        }
        const raw = [stderrBuf.trim(), nonJsonStdout.trim()]
          .filter(Boolean)
          .join('\n\n');
        const head = extractErrorHeadline(stderrBuf)
          ?? extractErrorHeadline(nonJsonStdout);
        const message = head
          ? truncate(head, 200)
          : (signal
              ? `weft ${args.join(' ')} terminated by ${signal}`
              : `weft ${args.join(' ')} exited ${code}`);
        const details: ActionErrorDetails = {
          what: `Running '${args.join(' ')}'`,
          stage: 'cli',
          diagnostics: head
            ? [{ severity: 'error', message: head }]
            : [],
          ...(raw ? { raw } : {}),
          ...(typeof code === 'number' ? { exitCode: code } : {}),
          command,
        };
        const err = new Error(message) as Error & { details?: ActionErrorDetails };
        err.details = details;
        reject(err);
      });
    });
  }

  /// Pick a one-line headline from a stderr/stdout dump. CLI tools
  /// that drive docker/buildkit/cargo flood stderr with progress
  /// (`#0 building...`, `Compiling foo`, `[2/8] downloading`) and
  /// emit the real failure as a final summary line. Strategy:
  ///   1. Prefer the LAST line matching `error:` / `Error:` /
  ///      `ERROR:` / `Caused by:` patterns. That's almost always the
  ///      root cause in chained anyhow / cargo / docker output.
  ///   2. Otherwise, prefer the LAST non-progress non-empty line.
  ///      A progress line is one starting with `#`, `[`, or any of
  ///      the docker buildkit step markers.
  ///   3. Fall back to the first non-empty line so we always show
  ///      SOMETHING.
  function extractErrorHeadline(s: string): string | undefined {
    if (!s) return undefined;
    // Keep RAW lines (untrimmed) for the anyhow scan below: indentation
    // is what distinguishes a cause's continuation from the end of the
    // chain. The trimmed/filtered view is used by the later passes.
    const rawLines = s.split('\n');
    const lines = rawLines.map(l => l.trim()).filter(l => l.length > 0);
    if (lines.length === 0) return undefined;

    // Pass 1: a numbered anyhow chain. anyhow prints a multi-cause
    // chain as `Caused by:` then INDENTED `    0: ...`, `    1: ...`,
    // ... where the HIGHEST number is the ROOT cause. The scan is GATED
    // to the indented block right after `Caused by:`: bare `N: ...`
    // lines elsewhere (docker `2: Pulling fs layer`, a port
    // `8080: bind failed`, a `Stack backtrace:` block's own numbered
    // frames) are NOT anyhow causes and must not hijack the headline.
    //
    // Continuation handling: a cause whose Display wraps prints its
    // extra lines INDENTED (deeper than the `N:` entries), so within
    // the region an indented non-`N:` line is a continuation (ignore,
    // keep scanning) while a line at COLUMN 0 (not indented) ENDS the
    // region (it's the blank/next section after the chain). This keeps
    // wrapped causes inside the block AND closes it before trailing
    // numbered noise, which a "never reset" scan would wrongly capture.
    let inCausedBy = false;
    let deepestNum = -1;
    let deepestLine: string | undefined;
    for (const raw of rawLines) {
      const line = raw.trim();
      if (/^caused by:/i.test(line)) {
        // A fresh `Caused by:` opens a new chain. Reset the
        // accumulator so that among MULTIPLE anyhow chains in one
        // buffer (a retried op that failed twice) the LAST chain's
        // root wins, not the first. (Edge: if the final error is plain
        // non-anyhow with no `Caused by:`, an earlier chain still wins
        // here; the user sees a real cause either way, just possibly
        // the earlier one.)
        inCausedBy = true;
        deepestNum = -1;
        deepestLine = undefined;
        continue;
      }
      if (!inCausedBy) continue;
      const indented = /^\s/.test(raw);
      const m = /^(\d+):\s*(.+)$/.exec(line);
      if (m && indented) {
        const n = Number(m[1]);
        if (n >= deepestNum) {
          deepestNum = n;
          deepestLine = m[2];
        }
      } else if (line.length > 0 && !indented) {
        // A COLUMN-0 non-empty line ends the indented Caused-by block
        // (the next section: `Stack backtrace:`, more tool output,
        // etc). Close the region so its numbered frames can't leak in.
        // A BLANK line does NOT close: anyhow can emit blank lines
        // inside a multi-paragraph cause Display, and closing on those
        // would cut the chain short and return a shallower cause.
        inCausedBy = false;
      }
      // else: a blank line, or an indented non-`N:` line (continuation
      // of the current cause) inside the chain; ignore and keep
      // scanning within the region.
    }
    if (deepestLine !== undefined) return deepestLine;
    // Single-cause chain (a `Caused by:` followed by a plain, non-
    // numbered line): the root is the line right after `Caused by:`.
    for (let i = lines.length - 1; i >= 0; i--) {
      if (/^caused by:/i.test(lines[i]) && i + 1 < lines.length) {
        return lines[i + 1];
      }
    }
    // Pass 2: last explicit error-prefixed line. Require the colon
    // (cargo emits `error:` and `error[E0277]:`; buildkit's
    // `ERROR: cancelled` shutdown banner also lands here, but it
    // SHOULD: it's a real signal and the user can see the cause
    // underneath in the modal's raw section. The earlier shape
    // also matched bare `ERROR` (no colon), which picked up
    // unrelated lines like `error count: 3` from test runners.
    for (let i = lines.length - 1; i >= 0; i--) {
      if (/^(error(\[[a-z0-9]+\])?|err|fatal):\s/i.test(lines[i])) {
        return lines[i];
      }
    }
    // Pass 3: last non-progress line. Progress lines start with `#`
    // (docker buildkit), `[`, or are pure numeric "step n/m" markers.
    for (let i = lines.length - 1; i >= 0; i--) {
      if (isProgressLine(lines[i])) continue;
      return lines[i];
    }
    // Pass 4: total fallback. Even progress is better than nothing.
    return lines[0];
  }

  function isProgressLine(line: string): boolean {
    if (line.startsWith('#')) return true;        // buildkit step header
    if (line.startsWith('[')) return true;        // cargo / many tools
    if (/^\s*\d+\.\d+s/.test(line)) return true;  // buildkit timing
    return false;
  }

  function truncate(s: string, max: number): string {
    return s.length <= max ? s : s.slice(0, max - 1) + '…';
  }

  let weftOutputChannel: vscode.OutputChannel | undefined;
  function getWeftOutputChannel(): vscode.OutputChannel {
    if (!weftOutputChannel) {
      weftOutputChannel = vscode.window.createOutputChannel('Weft');
      context.subscriptions.push(weftOutputChannel);
    }
    return weftOutputChannel;
  }

  async function viewRun(summary: Pick<RunSummary, 'projectId' | 'runId'>, version?: string): Promise<void> {
    // Find (or hint) the project that produced this run and
    // switch the graph to it, then pin auto-follow on it. The
    // controller handles the replay itself.
    const match = projectsProvider.projects().find((p) => p.id === summary.projectId);
    if (!match) {
      void vscode.window.showErrorMessage(
        `Weft: the project this run belongs to (${summary.projectId || 'unknown'}) is not one of the ` +
          'Weft projects open here, so there is no graph to show it on. Open its folder first.',
      );
      return;
    }
    // Clicking a run is a request to LOOK at it: showProject pins when
    // the pin changes, and puts the entry file and its graph in front
    // either way, so a closed or buried panel comes back.
    await showProject(match);
    autoFollow.lockTo(summary.runId);
    // A run opened from the version tree tells the graph which version
    // it ran and which one the disk is, so it can say when they differ.
    if (version !== undefined) {
      const tree = runsProvider.currentTree();
      graphView.setRunVersion(summary.runId, version, tree ? thisCopy(tree).workingVersion : null);
    }
  }

  /// A version-tree verb through the CLI in the pinned project's folder:
  /// the readers and the tree verbs print one JSON line under `--json`,
  /// so they run outside the action-bar pump. The list refreshes after.
  async function treeVerb(args: string[]): Promise<unknown> {
    if (!pinnedProject) {
      void vscode.window.showInformationMessage('Pin a Weft project first.');
      return undefined;
    }
    try {
      const out = await runWeftJson<unknown>(
        [...onArgs(installOf(pinnedProject.id)), ...args, '--json'],
        pinnedProject.rootPath,
      );
      await runsProvider.refresh();
      return out;
    } catch (err) {
      // A CLI failure's message already names the command it ran.
      void vscode.window.showErrorMessage(err instanceof Error ? err.message : `weft ${args.join(' ')}: ${String(err)}`);
      return undefined;
    }
  }

  /// The version or run a tree item names (a version by id, a run by runId).
  function treeReference(n: VersionNode | VersionRunNode): string {
    return n instanceof VersionNode ? n.node.version.id : n.run.runId;
  }

  /// Move this folder onto a version, or onto a run (its version, with
  /// that run as head): `weft branch` keeps what the folder held as a
  /// version first, then writes the target's files here. Its answer
  /// names that kept version, which is where "Switch back" goes (none
  /// when the folder held no file, so there is nothing to go back to).
  async function loadVersion(reference: string): Promise<void> {
    const out = (await treeVerb(['branch', reference])) as Switched | undefined;
    if (!out) return;
    void refreshActionBarFromStatus();
    const conflicts = out.copy.conflicts ?? [];
    const message =
      `Weft: this folder is at ${headPlace(out.copy)} now.` +
      (conflicts.length > 0 ? ` Conflict copies to look at: ${conflicts.join(', ')}.` : '');
    const saved = out.saved;
    if (typeof saved !== 'string') {
      void vscode.window.showInformationMessage(message);
      return;
    }
    const picked = await vscode.window.showInformationMessage(message, 'Switch back');
    if (picked === 'Switch back') await loadVersion(saved);
  }

  async function checkpointLabel(): Promise<void> {
    const label = await vscode.window.showInputBox({ prompt: 'Checkpoint label (the files on disk become a version under head)' });
    if (label === undefined) return;
    const out = (await treeVerb(['checkpoint', ...(label ? [label] : [])])) as { version?: string; created?: boolean } | undefined;
    if (out?.version) {
      void vscode.window.showInformationMessage(out.created ? `Weft: checkpoint ${out.version.slice(0, 8)}` : `Weft: already at ${out.version.slice(0, 8)}`);
    }
  }

  async function pruneVersion(n: VersionNode): Promise<void> {
    const id = n.node.version.id;
    const confirm = await vscode.window.showWarningMessage(
      `Delete version ${id.slice(0, 8)}, every version under it, and all their runs?`,
      { modal: true },
      'Prune',
    );
    if (confirm !== 'Prune') return;
    await treeVerb(['prune', id, '--yes']);
  }

  async function diffWithHead(n: VersionRunNode): Promise<void> {
    const tree = runsProvider.currentTree();
    const head = tree ? thisCopy(tree).headRun : null;
    if (!head) {
      void vscode.window.showInformationMessage('Weft: head has no run to diff against.');
      return;
    }
    const out = await treeVerb(['diff', n.run.runId, head, '--full']);
    if (!out) return;
    const channel = getWeftOutputChannel();
    channel.appendLine(`weft diff ${shortRunId(n.run.runId)} ${shortRunId(head)}`);
    channel.appendLine(JSON.stringify(out, null, 2));
    channel.show(true);
  }

  async function freezeRun(n: VersionRunNode): Promise<void> {
    const name = await vscode.window.showInputBox({ prompt: 'Example name (writes examples/<name>.json from this run)' });
    if (!name) return;
    const out = await treeVerb(['freeze', name, n.run.runId]);
    if (out) void vscode.window.showInformationMessage(`Weft: froze examples/${name}.json from ${shortRunId(n.run.runId)}.`);
  }

  /** Returns true when the row is gone. False = the delete was
   *  blocked or failed and an error was already shown (clearAll uses
   *  this to stop instead of stacking one dialog per row). */
  async function deleteRun(summary: RunSummary): Promise<boolean> {
    if (summary.status.toLowerCase() === 'running') {
      // Cancel first so the runtime stops emitting new events and
      // drops pulses, then delete the journal. The cancel is the
      // delete's precondition: if it fails, deleting anyway would
      // leave the worker streaming into an erased journal, so abort
      // loudly instead. (A stale 'running' label on a run that has
      // ended answers 409: nothing to cancel, so the delete goes on.)
      try {
        await dispatcher.post(`/runs/${summary.runId}/cancel`, {});
      } catch (err) {
        if (!(err instanceof HttpError && err.status === 409)) {
          void vscode.window.showErrorMessage(
            `Could not cancel ${summary.runId}, so it was not deleted (it is still running): ${err}`,
          );
          return false;
        }
      }
    }
    // If the graph is streaming exactly this run, drop the
    // follow through the controller (which owns the followed runId)
    // so its state and the webview's pill stay consistent.
    if (autoFollow.currentRunId() === summary.runId) {
      stopShowingRun();
    }
    let deleted = true;
    try {
      await dispatcher.del(`/runs/${summary.runId}`);
    } catch (err) {
      void vscode.window.showErrorMessage(`Delete failed: ${err}`);
      deleted = false;
    }
    // The dispatcher's run_deleted event reaches every window,
    // this one included; the direct re-reads are for this window to
    // see the result at once rather than after the stream's debounce.
    // The bar is part of it: a run parked on a question was preserved
    // state, and its Run button was hidden behind that until now.
    await Promise.all([runsProvider.refresh(), refreshActionBarFromStatus()]);
    return deleted;
  }

  async function clearAllRuns(): Promise<void> {
    const confirm = await vscode.window.showWarningMessage(
      'Delete all runs? Running ones will be cancelled first.',
      { modal: true },
      'Delete all',
    );
    if (confirm !== 'Delete all') return;
    const all = runsProvider.summaries();
    for (const s of all) {
      // Stop on the first failure: its dialog is already up, and
      // marching on would stack one more per remaining row.
      if (!(await deleteRun(s))) return;
    }
  }

  // Register sidebar views + commands.
  context.subscriptions.push(
    vscode.window.registerTreeDataProvider('weft.projects', projectsProvider),
    vscode.window.registerTreeDataProvider('weft.runs', runsProvider),
    // Close the runs tree's SSE subscription on extension
    // shutdown so reloading VS Code doesn't pile up stale streams
    // against the dispatcher.
    { dispose: () => runsProvider.dispose() },
    { dispose: () => projectStream.dispose() },

    vscode.commands.registerCommand('weft.refreshProjects', () => projectsProvider.refresh()),
    vscode.commands.registerCommand('weft.refreshRuns', () => {
      // A person asking to see what is there is the moment to ask a
      // refused stream again.
      projectStream.retryRefused();
      graphView.retryDisplays();
      return runsProvider.refresh();
    }),
    vscode.commands.registerCommand('weft.openInEditor', (p: ProjectNode | WeftProject) => {
      const project = 'project' in p ? p.project : p;
      return showProject(project);
    }),
    vscode.commands.registerCommand('weft.runProject', (p?: ProjectNode | WeftProject) => {
      if (p) {
        const project = 'project' in p ? p.project : p;
        return showProject(project).then(() => runPinned());
      }
      return runPinned();
    }),
    vscode.commands.registerCommand('weft.stopProject', () => stopAction()),

    vscode.commands.registerCommand('weft.viewRun', (n: RunNode | VersionRunNode | RunSummary) =>
      n instanceof VersionRunNode ? viewRun(n.summary, n.versionId) : viewRun('summary' in n ? n.summary : n),
    ),
    vscode.commands.registerCommand('weft.toggleRunsMode', () => runsProvider.toggleMode()),
    vscode.commands.registerCommand('weft.searchRuns', () => searchRuns()),
    vscode.commands.registerCommand('weft.clearRunSearch', () => runsProvider.setSearch(undefined)),
    vscode.commands.registerCommand('weft.showRunsOn', () => showRunsOn()),
    vscode.commands.registerCommand('weft.loadVersion', (n: VersionNode | VersionRunNode) => loadVersion(treeReference(n))),
    vscode.commands.registerCommand('weft.checkpointLabel', () => checkpointLabel()),
    vscode.commands.registerCommand('weft.pruneVersion', (n: VersionNode) => pruneVersion(n)),
    vscode.commands.registerCommand('weft.diffWithHead', (n: VersionRunNode) => diffWithHead(n)),
    vscode.commands.registerCommand('weft.freezeRun', (n: VersionRunNode) => freezeRun(n)),
    vscode.commands.registerCommand('weft.deleteRun', (n: RunNode | RunSummary) =>
      deleteRun('summary' in n ? n.summary : n),
    ),
    vscode.commands.registerCommand('weft.clearRuns', () => clearAllRuns()),
    vscode.commands.registerCommand('weft.loadMoreRuns', () =>
      runsProvider.loadMore(),
    ),

    // The two title-bar buttons on a `.weft` text editor (package.json
    // `editor/title`), the markdown-preview pair: graph in this group, or
    // graph beside. Also the only way a closed graph comes back.
    vscode.commands.registerCommand('weft.openGraph', () => openGraphOfActiveEditor(vscode.ViewColumn.Active)),
    vscode.commands.registerCommand('weft.openGraphToSide', () => openGraphOfActiveEditor(vscode.ViewColumn.Beside)),
    // The two title-bar buttons on the graph panel (package.json
    // `editor/title`, keyed on the panel id): code in this group, or code
    // beside.
    vscode.commands.registerCommand('weft.openSource', () => openSource('active')),
    vscode.commands.registerCommand('weft.openSourceToSide', () => openSource('beside')),
  );

  async function openGraphOfActiveEditor(column: vscode.ViewColumn): Promise<void> {
    const editor = vscode.window.activeTextEditor;
    if (!editor || editor.document.languageId !== 'weft') {
      void vscode.window.showInformationMessage('Open a .weft file first.');
      return;
    }
    await pinIfEntry(editor.document);
    // Asking for the graph of a file on disk is asking for the local
    // install's.
    if (pinnedProject && installOf(pinnedProject.id) !== LOCAL_INSTALL) await switchInstall(LOCAL_INSTALL);
    await graphView.open(editor.document, entryProjectOf(editor.document)?.id, column);
  }

  // A diagnostic's file:line click in the graph opens that file beside it.
  graphView.setOpenSourceHandler((location) => openSource('beside', location));

  /// Open the `.weft` the graph is showing as a plain text tab: in the
  /// graph's own group ('active') or the group beside it ('beside'). A tab
  /// already showing the file is revealed wherever it is, so repeated
  /// clicks never pile up tabs. The text tab is an ordinary editor from
  /// then on: nothing here closes it or watches it.
  async function openSource(placement: 'active' | 'beside', location?: SourceLocation): Promise<void> {
    // With a location (a diagnostic click in the error modal), open THAT
    // file at the position. Otherwise open the source of the file the graph
    // is CURRENTLY showing, which tracks include navigation (greeter.weft
    // when navigated in), falling back to the pinned entry.
    const rawTarget = location?.file ?? graphView.currentFilePath() ?? pinnedProject?.entryPath;
    if (!rawTarget) return;
    // Canonicalized ONCE, used everywhere below (the tab lookup, the
    // open): the compiler emits resolved paths while the workspace may be
    // reached through a symlink, and mixing spellings would open a second
    // tab of an already-open file.
    const target = canonicalPath(rawTarget);
    // The webview names the file; the host only ever opens files of the
    // pinned project. Anything else is a message this handler was never
    // meant to serve, refused loudly.
    if (location) {
      if (!pinnedProject) {
        void vscode.window.showErrorMessage('Weft: pin a project before opening a diagnostic location.');
        return;
      }
      // On another install the graph shows the downloaded copy, and its
      // diagnostics name the copy's files.
      const root = installOf(pinnedProject.id) === LOCAL_INSTALL ? pinnedProject.rootPath : install.root;
      if (!root) {
        void vscode.window.showErrorMessage(`Weft: the program ${install.name} runs has no downloaded copy.`);
        return;
      }
      const rel = nodePath.relative(canonicalPath(root), target);
      if (rel.startsWith('..') || nodePath.isAbsolute(rel)) {
        void vscode.window.showErrorMessage(`Weft: ${rawTarget} is outside the pinned project.`);
        return;
      }
    }
    try {
      const position = location
        ? weftPositionToVsCode(location.line, location.column)
        : undefined;
      const selection = position ? new vscode.Range(position, position) : undefined;
      const existing = textTabsForPath(target)[0];
      // Open the URI an existing tab actually holds (possibly the
      // symlinked workspace spelling), never the canonical one: a
      // different URI would open a SECOND tab of the same file beside it.
      const doc = await vscode.workspace.openTextDocument(existing?.uri ?? target);
      await vscode.window.showTextDocument(doc, {
        preview: false,
        viewColumn: existing
          ? existing.group.viewColumn
          : placement === 'beside' ? vscode.ViewColumn.Beside : vscode.ViewColumn.Active,
        ...(selection ? { selection } : {}),
      });
    } catch (err) {
      // A diagnostic can outlive its file (deleted, renamed): the click
      // must say so, not silently do nothing.
      void vscode.window.showErrorMessage(`Weft: cannot open ${target}: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  // A `.weft` opened as text gets its graph beside it, the way a markdown
  // preview does, and only ONCE: on the tab being created, never on it
  // becoming active. So a graph the user closed stays closed while they go
  // on editing; only the title-bar buttons bring it back. With a graph
  // already up there is nothing to create: its own active-editor listener
  // repoints it at whichever `.weft` the user focuses. A tab restored at
  // startup fires no open event, so it too waits for the button.
  context.subscriptions.push(
    vscode.window.tabGroups.onDidChangeTabs(async (e) => {
      for (const tab of e.opened) {
        if (!(tab.input instanceof vscode.TabInputText)) continue;
        if (graphView.isOpen()) return;
        const doc = await vscode.workspace.openTextDocument(tab.input.uri);
        // A revision from source control is read, never edited; no graph.
        if (doc.languageId !== 'weft' || isReviewDoc(doc, tab)) continue;
        await graphView.open(doc, entryProjectOf(doc)?.id, vscode.ViewColumn.Beside);
      }
    }),
  );

  // Focusing a project's entry file pins that project (event stream,
  // follow, action bar). Only the pin: the graph is the listener above's
  // business, and the text tab is left exactly as the user has it.
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor(async (ed) => {
      if (!ed || ed.document.languageId !== 'weft') return;
      // Reading a diff is reviewing, not editing. Wait a tick so the tab
      // model reflects this focus change, then make sure the editor is
      // still the active one.
      await afterTabModelSettles();
      if (vscode.window.activeTextEditor !== ed) return;
      if (isReviewDoc(ed.document)) return;
      await pinIfEntry(ed.document);
    }),
  );

  attachDiagnostics(context, parseServer);

  // Only the local install's address is a setting or a saved port; a
  // target's is its project's. Asked again whichever install the window
  // looks at, and put on the client only while that is the local one.
  const followLocalAddress = async () => {
    await readLocal(cli);
    if (pinnedProject && installOf(pinnedProject.id) !== LOCAL_INSTALL) return;
    pointAtLocal(dispatcher);
  };

  context.subscriptions.push(
    registerStreamingEditApi(),
    follower,
    vscode.workspace.onDidChangeConfiguration((e) => {
      // Only the local install's address is a setting; a target's is
      // its project's.
      if (e.affectsConfiguration('weft.dispatcherUrl')) void followLocalAddress();
    }),
  );
  // A `./setup.sh` on another port while VS Code is open moves
  // the local install; follow it without a reload. With no CLI there is
  // no install to follow (the reason was shown).
  if (!('error' in cli)) {
    const watcher = vscode.workspace.createFileSystemWatcher(
      new vscode.RelativePattern(vscode.Uri.file(installDir(cli.env)), 'ports.json'),
    );
    watcher.onDidCreate(() => void followLocalAddress());
    watcher.onDidChange(() => void followLocalAddress());
    context.subscriptions.push(watcher);
  }

  // Kick off first refreshes in the background.
  void projectsProvider.refresh();
  void runsProvider.refresh();
}

export function deactivate() {}

let retiredSettingNoticed = false;
// The last "no local address" reason shown, so the same one is shown once.
let lastUnavailableShown: string | undefined;

/// The local install as the CLI last answered (`localAccess`): where it
/// answers, the key a request there carries and where that address came
/// from, or why there is none.
type LocalAnswer = { url: string; operatorKey: string | undefined; unreachableHint: string } | { error: string };

let localAnswer: LocalAnswer = { error: 'weft: no install to talk to yet' };
// How many times the local install was asked about, so an answer that
// arrives after a later question's is dropped.
let localAsked = 0;

// Ask the CLI where the local install answers: the setting when somebody
// set it, else the port the install saved. The setting has no default in
// package.json so that an unset one reads as undefined here. The install
// is the one this window's `weft` acts on (`cli.env`); with no CLI there
// is none.
async function readLocal(cli: WhichCli): Promise<void> {
  const asked = ++localAsked;
  if ('error' in cli) {
    localAnswer = { error: `weft: ${cli.error}` };
    return;
  }
  const setting = vscode.workspace.getConfiguration('weft').get<string>('dispatcherUrl');
  if (setting === RETIRED_DEFAULT_URL && !retiredSettingNoticed) {
    retiredSettingNoticed = true;
    void noticeRetiredSetting();
  }
  const access = await localAccess(settingAddress(setting), cli.env);
  if (asked !== localAsked) return;
  localAnswer = 'error' in access
    ? { error: `weft: ${access.error}` }
    : { url: access.url, operatorKey: access.operatorKey ?? undefined, unreachableHint: unreachableHint(setting, cli.env) };
}

// Point `dispatcher` at the local install, as last read (`readLocal`).
// With no address, the client is left unavailable with the reason and
// the person is told, never pointed somewhere else.
function pointAtLocal(dispatcher: DispatcherClient): void {
  if ('error' in localAnswer) {
    const reason = localAnswer.error;
    dispatcher.setUnavailable(reason);
    // Said once per reason: switching back to local again with the same
    // missing address must not pop the same error each time.
    if (reason !== lastUnavailableShown) {
      lastUnavailableShown = reason;
      void vscode.window.showErrorMessage(reason);
    }
    return;
  }
  lastUnavailableShown = undefined;
  dispatcher.setInstall({ ...localAnswer, remote: false });
}

// The setting holds the old default, which no install answers on: it is
// passed over, and the person may remove it (never rewritten behind them).
async function noticeRetiredSetting(): Promise<void> {
  const remove = 'Remove the setting';
  const pick = await vscode.window.showWarningMessage(
    `weft: the \`weft.dispatcherUrl\` setting holds ${RETIRED_DEFAULT_URL}, the old default, which no install answers on. It is ignored; the local install's address now comes from its ports.json.`,
    remove,
  );
  if (pick !== remove) return;
  const config = vscode.workspace.getConfiguration('weft');
  const found = config.inspect<string>('dispatcherUrl');
  const scopes: Array<[string | undefined, vscode.ConfigurationTarget]> = [
    [found?.globalValue, vscode.ConfigurationTarget.Global],
    [found?.workspaceValue, vscode.ConfigurationTarget.Workspace],
  ];
  for (const [value, target] of scopes) {
    if (value === RETIRED_DEFAULT_URL) await config.update('dispatcherUrl', undefined, target);
  }
}
