import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DispatcherClient, SseRefused } from './dispatcher';
import { ProjectEventStream, ReconnectingStream, type StreamRefusal } from './projectEvents';
import type { DispatcherEvent } from './runFollower';
import type { LivePause } from './presence';

type Handlers = NonNullable<Parameters<DispatcherClient['subscribe']>[2]>;

class FakeDispatcher extends DispatcherClient {
  subscriptions: Array<{ path: string; onEvent: (ev: { data: string }) => void; handlers: Handlers; closed: boolean }> = [];
  constructor() { super(); }
  override subscribe(path: string, onEvent: (ev: { data: string }) => void, handlers: Handlers = {}) {
    const entry = { path, onEvent, handlers, closed: false };
    this.subscriptions.push(entry);
    return { close: () => { entry.closed = true; } };
  }
}

class ManualPause implements LivePause {
  private value = false;
  private readonly listeners: Array<(paused: boolean) => void> = [];
  paused(): boolean { return this.value; }
  onChange(listener: (paused: boolean) => void): void { this.listeners.push(listener); }
  set(value: boolean): void {
    this.value = value;
    for (const listener of this.listeners) listener(value);
  }
}

function rig() {
  const client = new FakeDispatcher();
  const pause = new ManualPause();
  const stream = new ReconnectingStream<unknown>(client, 'test', pause);
  let connects = 0;
  stream.onConnect(() => connects++);
  return { client, pause, stream, connects: () => connects };
}

describe('a reconnecting stream while the person is away', () => {
  it('closes without retrying on pause, and reconnects and resyncs on resume', () => {
    const { client, pause, stream, connects } = rig();
    stream.setPath('/events/project/p');
    client.subscriptions[0].handlers.onOpen?.();
    expect(connects()).toBe(1);

    pause.set(true);
    expect(client.subscriptions[0].closed).toBe(true);
    // The closed connection's late failure must not schedule a retry.
    client.subscriptions[0].handlers.onError?.(new Error('aborted'));
    expect(client.subscriptions).toHaveLength(1);

    pause.set(false);
    expect(client.subscriptions).toHaveLength(2);
    client.subscriptions[1].handlers.onOpen?.();
    expect(connects()).toBe(2);
    stream.dispose();
  });

  it('opens nothing for a path set while paused until the person is back', () => {
    const { client, pause, stream } = rig();
    pause.set(true);
    stream.setPath('/events/project/p');
    client.setInstall({ url: 'https://elsewhere.example.com', operatorKey: 'key', remote: true });
    expect(client.subscriptions).toHaveLength(0);
    pause.set(false);
    expect(client.subscriptions.map((s) => s.path)).toEqual(['/events/project/p']);
    stream.dispose();
  });

  it('opens nothing on resume when it points at nothing', () => {
    const { client, pause } = rig();
    pause.set(true);
    pause.set(false);
    expect(client.subscriptions).toHaveLength(0);
  });
});

describe('the project stream', () => {
  it('hands on a working copy moving as the dispatcher spells it', () => {
    const client = new FakeDispatcher();
    const stream = new ProjectEventStream(client, new ManualPause());
    const seen: DispatcherEvent[] = [];
    stream.onEvent((ev) => seen.push(ev));
    stream.setProject('p1');
    expect(client.subscriptions.map((s) => s.path)).toEqual(['/events/project/p1']);
    // `DispatcherEvent::WorkingCopyChanged` on the wire: the kind in
    // snake_case, its fields in camelCase.
    client.subscriptions[0].onEvent({ data: JSON.stringify({ eventId: 'e1', kind: 'working_copy_changed', projectId: 'p1', workingCopy: 'wc1' }) });
    expect(seen).toEqual([{ eventId: 'e1', kind: 'working_copy_changed', projectId: 'p1', workingCopy: 'wc1' }]);
    const ev = seen[0];
    expect(ev.kind === 'working_copy_changed' && ev.workingCopy).toBe('wc1');
    stream.dispose();
  });
});

describe('a stream the install refuses', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());
  const fromInstall = (status: number, said = '') => new SseRefused('http://d/x', status, true, said);

  it('stops asking after an answer that will not change, and says what the install said', () => {
    for (const status of [401, 403, 404]) {
      const { client, stream } = rig();
      const refusals: StreamRefusal[] = [];
      stream.onRefused((refusal) => refusals.push(refusal));
      stream.setPath('/display/p');
      client.subscriptions[0].handlers.onError?.(fromInstall(status, 'the key is refused'));
      expect(refusals).toEqual([{ status, said: 'the key is refused' }]);
      // Long past the longest wait between retries: nothing asked again.
      vi.advanceTimersByTime(60_000);
      expect(client.subscriptions).toHaveLength(1);
      stream.dispose();
    }
  });

  it('keeps asking when nothing answered, or the install said to ask again', () => {
    const { client, stream } = rig();
    const refusals: StreamRefusal[] = [];
    stream.onRefused((refusal) => refusals.push(refusal));
    stream.setPath('/display/p');
    client.subscriptions[0].handlers.onError?.(new Error('connect ECONNREFUSED'));
    vi.advanceTimersByTime(500);
    expect(client.subscriptions).toHaveLength(2);
    client.subscriptions[1].handlers.onError?.(fromInstall(503));
    vi.advanceTimersByTime(1000);
    expect(client.subscriptions).toHaveLength(3);
    expect(refusals).toEqual([]);
    stream.dispose();
  });

  it('opens again once asked to, pointed again, on another install, or when the person is back', () => {
    const refuse = (client: FakeDispatcher) => client.subscriptions[client.subscriptions.length - 1].handlers.onError?.(fromInstall(401));
    const { client, pause, stream } = rig();
    stream.setPath('/display/p');
    // Asked while it is open: nothing to do.
    stream.retryRefused();
    expect(client.subscriptions).toHaveLength(1);
    refuse(client);
    stream.retryRefused();
    expect(client.subscriptions).toHaveLength(2);
    refuse(client);
    stream.setPath('/display/p');
    expect(client.subscriptions).toHaveLength(3);
    refuse(client);
    client.setInstall({ url: 'https://elsewhere.example.com', operatorKey: 'key', remote: true });
    expect(client.subscriptions).toHaveLength(4);
    refuse(client);
    pause.set(true);
    pause.set(false);
    expect(client.subscriptions).toHaveLength(5);
    stream.dispose();
  });

  it("stops asking for the displays of a project the install has not built yet, until it is told to ask again", () => {
    const client = new FakeDispatcher();
    const stream = new ReconnectingStream<unknown>(client, 'displays', new ManualPause());
    const refusals: StreamRefusal[] = [];
    stream.onRefused((refusal) => refusals.push(refusal));
    stream.setPath('/events/project/p1/displays?infra=db');
    client.subscriptions[0].handlers.onError?.(fromInstall(404));
    // Nothing more is sent while the project is not there.
    vi.advanceTimersByTime(60_000);
    expect(client.subscriptions).toHaveLength(1);
    expect(refusals).toEqual([{ status: 404, said: '' }]);
    // The project's events connected (its first build), or a refresh.
    stream.retryRefused();
    expect(client.subscriptions).toHaveLength(2);
    expect(client.subscriptions[1].path).toBe('/events/project/p1/displays?infra=db');
    stream.dispose();
  });

  it("keeps asking for a project the install has not built yet: its first build is what changes the answer", () => {
    const client = new FakeDispatcher();
    const stream = new ProjectEventStream(client, new ManualPause());
    const refusals: StreamRefusal[] = [];
    stream.onRefused((refusal) => refusals.push(refusal));
    stream.setProject('p1');
    client.subscriptions[0].handlers.onError?.(fromInstall(404));
    vi.advanceTimersByTime(500);
    expect(client.subscriptions).toHaveLength(2);
    expect(refusals).toEqual([]);
    // A refused key is as final for it as for any stream.
    client.subscriptions[1].handlers.onError?.(fromInstall(401));
    vi.advanceTimersByTime(60_000);
    expect(client.subscriptions).toHaveLength(2);
    expect(refusals).toEqual([{ status: 401, said: '' }]);
    stream.dispose();
  });
});
