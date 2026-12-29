// A persistent, self-reconnecting SSE subscription, and the two the
// editor holds: the project-level stream (`/events/project/{id}`) that
// every consumer (auto-follow, runs sidebar, action bar) listens
// on, and the display stream a graph view opens for the nodes it draws.
// A single dropped connection must never silence the editor for the
// rest of the session: the dispatcher may not be up yet when the graph
// opens (the first Run boots it), and it can restart under us, so the
// stream retries with backoff for as long as asking again can change the
// answer. An answer that stays the same however often it is asked (the key
// is refused, what the stream names is gone) stops it: refusal listeners
// hear why, and it opens again when it is pointed somewhere, the install
// changes, the person comes back, or `retryRefused` is called.
//
// Consumers register two kinds of listeners:
//   - message listeners: every parsed message, live.
//   - connect listeners: fired on EVERY successful (re)connection.
//     Messages sent while the stream was down are gone, so a connect is
//     the signal to resync from authoritative state (refetch status,
//     refetch the runs list, catch up to a run that started
//     meanwhile).
//
// While the person is away from a remote install (see `presence.ts`)
// the stream is closed and does not retry; coming back connects it
// again, and that connect resyncs like any other.

import { SseRefused, worthTryingAgain, type DispatcherClient, type SseSubscription } from './dispatcher';
import type { DispatcherEvent } from './runFollower';
import type { LivePause } from './presence';

const INITIAL_BACKOFF_MS = 500;
const MAX_BACKOFF_MS = 5000;

export class ReconnectingStream<T> {
  // Bumped on every setPath/dispose; callbacks from a previous path's
  // connection compare against it and go inert, so a slow failing
  // connect can never revive after the stream moved on.
  private generation = 0;
  private path: string | undefined;
  private subscription: SseSubscription | undefined;
  private retryTimer: NodeJS.Timeout | undefined;
  private backoffMs = INITIAL_BACKOFF_MS;

  // The install refused the current path for good: nothing is open and
  // nothing retries until something points the stream again.
  private refused = false;

  private readonly messageListeners: Array<(msg: T) => void> = [];
  private readonly connectListeners: Array<() => void> = [];
  private readonly refusalListeners: Array<(refusal: StreamRefusal) => void> = [];

  /** `name` labels this stream's log lines. */
  constructor(
    private readonly client: DispatcherClient,
    private readonly name: string,
    private readonly pause: LivePause,
  ) {
    // Another install answers now: the same path, asked there.
    client.onInstallChange(() => this.setPath(this.path));
    pause.onChange((paused) => {
      if (paused) {
        // Bumped so a callback from the closed connection goes inert.
        this.generation += 1;
        this.stopCurrent();
      } else if (!this.subscription && !this.retryTimer) {
        // An install switch may already have reconnected it.
        this.setPath(this.path);
      }
    });
  }

  onMessage(listener: (msg: T) => void): void {
    this.messageListeners.push(listener);
  }

  onConnect(listener: () => void): void {
    this.connectListeners.push(listener);
  }

  /** Hear each time the install refuses the stream for good: it stays
   *  closed from then on (see the top of this file for what opens it). */
  onRefused(listener: (refusal: StreamRefusal) => void): void {
    this.refusalListeners.push(listener);
  }

  /** Ask again for a stream the install refused, when something may have
   *  changed its answer (the person asked for a refresh). Does nothing to
   *  a stream that is open or already retrying. */
  retryRefused(): void {
    if (this.refused) this.setPath(this.path);
  }

  /** Whether a refusal that `worthTryingAgain` calls final is one this
   *  stream's path can get past without anything here changing. */
  protected changesOnItsOwn(_err: unknown): boolean {
    return false;
  }

  /** Point the stream at a path (or nothing). Closes the previous
   *  connection and, for a path, starts the persistent connect loop
   *  immediately. */
  setPath(path: string | undefined): void {
    this.generation += 1;
    this.stopCurrent();
    this.path = path;
    this.backoffMs = INITIAL_BACKOFF_MS;
    if (path) this.connect(this.generation);
  }

  dispose(): void {
    this.generation += 1;
    this.stopCurrent();
  }

  private stopCurrent(): void {
    this.refused = false;
    this.subscription?.close();
    this.subscription = undefined;
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }

  private connect(generation: number): void {
    if (generation !== this.generation || !this.path) return;
    if (this.pause.paused()) return;
    // Own exactly one live subscription: close whatever is there
    // before opening the next, so a reconnect can never stack a
    // still-running reader under the new one.
    this.subscription?.close();
    console.log(`[weft/${this.name}] connecting (gen ${generation}) ${this.path}`);
    this.subscription = this.client.subscribe(
      this.path,
      (ev) => {
        if (generation !== this.generation) return;
        let parsed: T;
        try {
          parsed = JSON.parse(ev.data) as T;
        } catch (err) {
          console.warn(`[weft/${this.name}] bad SSE payload`, err);
          return;
        }
        for (const listener of this.messageListeners) listener(parsed);
      },
      {
        onOpen: () => {
          if (generation !== this.generation) return;
          console.log(`[weft/${this.name}] connected (gen ${generation})`);
          this.backoffMs = INITIAL_BACKOFF_MS;
          for (const listener of this.connectListeners) listener();
        },
        onError: (err) => {
          if (generation !== this.generation) return;
          if (err instanceof SseRefused && !worthTryingAgain(err) && !this.changesOnItsOwn(err)) {
            this.subscription = undefined;
            this.refused = true;
            console.warn(`[weft/${this.name}] refused for good (gen ${generation}): ${err.message}`);
            for (const listener of this.refusalListeners) listener({ status: err.status, said: err.said });
            return;
          }
          this.scheduleReconnect(generation, `stream failed: ${err}`);
        },
        onClosed: () => {
          this.scheduleReconnect(generation, 'stream ended by server');
        },
      },
    );
  }

  /** Logged here, after both guards, so the message reports the delay
   *  actually scheduled (a stale generation or an already-pending
   *  timer schedules nothing and stays silent). */
  private scheduleReconnect(generation: number, why: string): void {
    if (generation !== this.generation) return;
    if (this.retryTimer) return;
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, MAX_BACKOFF_MS);
    console.warn(`[weft/${this.name}] ${why} (gen ${generation}), retry in ${delay}ms`);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      this.connect(generation);
    }, delay);
  }
}

/** What an install said when it refused a stream for good. */
export interface StreamRefusal {
  status: number;
  /** The answer's own words, `''` when it had none. */
  said: string;
}

/** The ONE project-level stream every consumer listens on. */
export class ProjectEventStream extends ReconnectingStream<DispatcherEvent> {
  constructor(client: DispatcherClient, pause: LivePause) {
    super(client, 'projectEvents', pause);
  }

  /** An install answers 404 for a project it has not built yet, and the
   *  project's first build, from the editor or a terminal, is what changes
   *  that: nothing here would hear of it, so this stream keeps being
   *  asked, at the same pace as any retry. Its connecting is what every
   *  other stream about the project waits on. */
  protected override changesOnItsOwn(err: unknown): boolean {
    return err instanceof SseRefused && err.status === 404;
  }

  /** Point the stream at a project (or nothing). */
  setProject(projectId: string | undefined): void {
    this.setPath(projectId ? `/events/project/${projectId}` : undefined);
  }

  onEvent(listener: (ev: DispatcherEvent) => void): void {
    this.onMessage(listener);
  }
}
