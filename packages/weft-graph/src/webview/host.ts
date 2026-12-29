// The graph's host bridge: how the editor sends messages to its host and
// receives messages back. Lives in the shared package so any host can reuse one
// graph renderer; the editor talks to whatever host is injected.
//
// Components import `send` / `onMessage` / `resolveStoredFileUrl` from here and
// know nothing about who is on the other end. Everything routes through an
// injectable `HostTransport`. Adding a host means writing one transport and
// calling `setHostTransport(...)` once before mount: nothing else in the editor
// changes. Two exist today, a VS Code webview and the website's dispatcher HTTP
// client, and VS Code's is the default only because `acquireVsCodeApi` being
// present is a reliable way to detect it.

import type { HostMessage, StoredFileDownload, ValuesAnswer, ValuesRequest, WebviewMessage } from '../protocol';

/// The seam each consumer implements: deliver a `WebviewMessage` to the host,
/// and call `receive` for every `HostMessage` the host emits. `dispose` tears
/// down any listeners.
export interface HostTransport {
  post(msg: WebviewMessage): void;
  subscribe(receive: (msg: HostMessage) => void): () => void;
}

let transport: HostTransport | null = null;
// Teardown for the current transport's fan-out subscription, so a transport
// swap can unbind the old one before binding the new.
let transportUnsub: (() => void) | null = null;

/// Inject the host transport. A host outside VS Code calls this once before the
/// editor mounts. Inside VS Code the default is used.
///
/// A single-page web host remounts the editor (and injects a fresh
/// dispatcher-backed transport) every time the user opens a different project,
/// WITHOUT a full page reload. The `send`/`onMessage` fan-out below is module
/// global, so swapping the transport must re-point that fan-out at the new
/// transport: unbind the old subscription and, if the fan-out is already live,
/// rebind it to `t`. Otherwise the editor's listeners stay wired to the previous
/// (now-dead) transport and never see the new project's `parseResult` / action
/// bar / source-toggle echoes (the graph hangs on "loading..." until a reload).
export function setHostTransport(t: HostTransport): void {
  if (transportUnsub) {
    transportUnsub();
    transportUnsub = null;
  }
  transport = t;
  if (subscribed) {
    transportUnsub = t.subscribe(fanOut);
  }
}

interface VsCodeApi {
  postMessage(msg: WebviewMessage): void;
  getState<T = unknown>(): T | undefined;
  setState<T>(state: T): void;
}

declare function acquireVsCodeApi(): VsCodeApi;

/// Lazily build the default VS Code transport. Only acquired when no transport
/// was injected AND `acquireVsCodeApi` exists (the extension webview). The
/// `getState`/`setState` halves are unused by the editor today; only messaging
/// is needed.
function vscodeTransport(): HostTransport {
  const api = acquireVsCodeApi();
  const listeners = new Set<(msg: HostMessage) => void>();
  window.addEventListener('message', (event: MessageEvent) => {
    const msg = event.data as HostMessage;
    for (const l of listeners) l(msg);
  });
  return {
    post(msg) {
      // Svelte 5 $state values are Proxies; structured-clone (the algorithm VS
      // Code's MessagePort uses) can't cross-boundary those, so deep-clone via
      // JSON round-trip. All messages are plain data, so this is safe + cheap.
      api.postMessage(JSON.parse(JSON.stringify(msg)) as WebviewMessage);
    },
    subscribe(receive) {
      listeners.add(receive);
      return () => listeners.delete(receive);
    },
  };
}

function host(): HostTransport {
  if (!transport) {
    transport = vscodeTransport();
  }
  return transport;
}

export function send(msg: WebviewMessage): void {
  host().post(msg);
}

type Listener = (msg: HostMessage) => void;
const listeners = new Set<Listener>();
let subscribed = false;

// The single subscription the fan-out registers on the current transport: it
// dispatches each host message to every `onMessage` listener. Named (not an
// inline closure) so `setHostTransport` can rebind it to a new transport.
function fanOut(msg: HostMessage): void {
  // Several messages sent as one: each is delivered as if it came alone,
  // all within this task, so what they change together is drawn once.
  if (msg.kind === 'batch') {
    for (const one of msg.messages) fanOut(one);
    return;
  }
  for (const l of listeners) l(msg);
}

function ensureSubscribed(): void {
  if (subscribed) return;
  subscribed = true;
  transportUnsub = host().subscribe(fanOut);
}

export function onMessage(l: Listener): () => void {
  ensureSubscribed();
  listeners.add(l);
  return () => listeners.delete(l);
}

/// Detach the fan-out from the current transport, driving its receiver count to
/// zero so a host that tears down on "no receivers" (the dispatcher HTTP host
/// closes its SSE + pull timer) actually does. The editor App calls this on
/// unmount when no `onMessage` listeners remain: without it the module-global
/// `fanOut` stays subscribed forever, pinning the last-opened project's live
/// connection open after the user navigates away. A later `onMessage`
/// re-subscribes cleanly (`ensureSubscribed` re-arms).
export function teardownTransport(): void {
  if (transportUnsub) {
    transportUnsub();
    transportUnsub = null;
  }
  subscribed = false;
}

// ---- host request/reply calls ----
//
// Several webview features ask the host something and await a correlated
// reply (graph edits, post-rejection resyncs, the stored-file link, the
// asset picker, the project-file listing). ONE registry correlates them all:
// a reply is matched by (kind, requestId), riding the same fan-out as every
// other host message so it rebinds on a transport swap like everything else.

// Correlation ids are OPAQUE to the host (echoed back verbatim), so they are
// minted from a per-module-load random base: a torn-down webview instance (a
// VS Code column move destroys and rebuilds the iframe, resetting this
// module) restarts its counter, and without the random base a LATE reply to
// the old instance's request could collide with a fresh request that reused
// the same small number, resolving it with another gesture's result.
let nextRequestId = Math.floor(Math.random() * 0x4000_0000);

/// The rejection every swept host request settles with (see
/// `cancelPendingHostRequests`). Callers that treat cancellation as a benign
/// outcome (a view switch mid-round-trip) match on this class.
export class HostRequestCancelled extends Error {}

const pendingReplies = new Map<string, { resolve: (msg: HostMessage) => void; reject: (err: Error) => void }>();
let repliesSubscribed = false;

function ensureRepliesSubscribed(): void {
  if (repliesSubscribed) return;
  repliesSubscribed = true;
  onMessage((msg) => {
    const requestId = (msg as { requestId?: number }).requestId;
    if (requestId === undefined) return;
    const key = `${msg.kind}:${requestId}`;
    const pending = pendingReplies.get(key);
    if (pending) {
      pendingReplies.delete(key);
      pending.resolve(msg);
    }
  });
}

/// Send one request-shaped message and await its correlated reply of
/// `replyKind`. The single primitive every host request/reply pair builds
/// on; rejects with `HostRequestCancelled` if the request is swept before
/// its reply arrives.
export function hostRequest<K extends HostMessage['kind']>(
  replyKind: K,
  build: (requestId: number) => WebviewMessage,
): Promise<Extract<HostMessage, { kind: K }>> {
  ensureRepliesSubscribed();
  const requestId = nextRequestId++;
  return new Promise((resolve, reject) => {
    pendingReplies.set(`${replyKind}:${requestId}`, {
      resolve: (msg) => resolve(msg as Extract<HostMessage, { kind: K }>),
      reject,
    });
    send(build(requestId));
  });
}

/// Settle every in-flight host request with `HostRequestCancelled`. Called
/// when the view the requests belong to goes away (an include navigation or
/// doc switch remounts the editor; the editor unmounts entirely): a promise
/// left pending forever would wedge its awaiter (the edit engine's serialized
/// chain sits on these), and its reply, arriving after the remount, would
/// belong to a view that no longer exists.
export function cancelPendingHostRequests(reason: string): void {
  const pending = [...pendingReplies.values()];
  pendingReplies.clear();
  for (const p of pending) p.reject(new HostRequestCancelled(reason));
}

/// Drive one dispatcher storage verb through the host. `path` is the route
/// under `/storage/` (e.g. `files/download`); `body` is the JSON payload.
/// Resolves to the route's parsed response, or rejects with the host's
/// failure reason. Module-private: consumers go through the specific
/// wrappers (`resolveStoredFileUrl`), which name their contract.
async function storageCall<T = unknown>(path: string, body: unknown): Promise<T> {
  const reply = await hostRequest('storageResult', (requestId) => ({
    kind: 'storageCall',
    requestId,
    path,
    body,
  }));
  if (reply.error !== undefined) throw new Error(reply.error);
  return reply.result as T;
}

/// Read back the values some events of run `runId` name (`request`),
/// through the host (`readValues`). Resolves to the dispatcher's answer
/// (each value, in order); rejects when they could not be read at all.
export async function readValues(runId: string, request: ValuesRequest): Promise<ValuesAnswer> {
  const reply = await hostRequest('valuesRead', (requestId) => ({ kind: 'readValues', requestId, runId, ...request }));
  if ('error' in reply) throw new Error(reply.error);
  return { values: reply.values };
}

/// Drive one access-store verb through the host: `method` + the route
/// under `/access/` (e.g. `connect/begin`, `grants?service=slack`).
/// The host stamps the active project into POST bodies. Resolves to
/// the route's parsed response or rejects with the host's reason.
/// Secrets travel INTO this call (pasted fields going editor -> store)
/// and never back out.
export async function accessCall<T = unknown>(
  method: 'GET' | 'POST' | 'DELETE',
  path: string,
  body?: unknown,
): Promise<T> {
  const reply = await hostRequest('accessResult', (requestId) => ({
    kind: 'accessCall',
    requestId,
    method,
    path,
    body,
  }));
  if (reply.error !== undefined) throw new Error(reply.error);
  return reply.result as T;
}

/// Read or change the install's picks for the active project's own
/// connections (see `picksCall`). Resolves to the route's parsed answer or
/// rejects with the host's reason.
export async function picksCall<T = unknown>(method: 'GET' | 'PUT', body?: import('../protocol').ChangePicks): Promise<T> {
  const reply = await hostRequest('picksResult', (requestId) => ({
    kind: 'picksCall',
    requestId,
    method,
    body,
  }));
  if (reply.error !== undefined) throw new Error(reply.error);
  return reply.result as T;
}

/// Open a URL in the user's real browser (the OAuth consent page).
export function openExternalUrl(url: string): void {
  send({ kind: 'openExternalUrl', url });
}

/// Resolve a stored file to a short-lived presigned link straight to the
/// object store, for an inline <img>/<video>/<audio> to load (the store
/// answers any `Range` of it, so a video seeks). Rejects with the host's
/// reason (expired/deleted) so the caller can show a fallback.
export async function resolveStoredFileUrl(key: string): Promise<string> {
  const r = await storageCall<StoredFileDownload | undefined>('files/download', { key });
  if (!r?.url) throw new Error('stored file unavailable');
  return r.url;
}

/// Ask the host to produce asset-ref paths for the file-drop field: with
/// `dropped` the host stores those bytes as `assets/<name>` and returns
/// their paths; without, it runs its own picker (VS Code: the native
/// dialog, which selects several when `multiple` and references each pick
/// in place). Resolves to the paths, empty on user cancel, rejects on
/// failure.
export async function pickAsset(
  accept: string | undefined,
  options?: { multiple?: boolean; dropped?: { name: string; bytesBase64: string }[] },
): Promise<string[]> {
  const reply = await hostRequest('assetPicked', (requestId) => ({
    kind: 'pickAsset',
    requestId,
    accept,
    multiple: options?.multiple,
    dropped: options?.dropped,
  }));
  if (reply.error !== undefined) throw new Error(reply.error);
  return reply.paths ?? [];
}

/// The project's STORED runtime files (for the "pick a stored file" picker):
/// tenant-less keys + display metadata.
export async function listRuntimeFiles(): Promise<
  { key: string; filename: string; mimeType: string; sizeBytes: number }[]
> {
  const reply = await hostRequest('runtimeFiles', (requestId) => ({
    kind: 'listRuntimeFiles',
    requestId,
  }));
  if (reply.error !== undefined) throw new Error(reply.error);
  return reply.files;
}
