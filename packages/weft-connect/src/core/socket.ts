// A socket to one of a program's `Socket` routes that comes back on its own.
//
// A connection does not last: on a cloud install Google closes any request
// to weft after an hour, and a phone changing networks drops one sooner.
// Each connection is its own run, so what a conversation needs to survive
// lives in the program's storage, keyed by a session id the client sends on
// every connection. This keeps that id and reconnects whenever the socket
// closes, until the page closes it, the program ends the conversation, or
// the route refuses this caller.

/** The query parameter the session id rides on every connection. The
 *  program reads it off the trigger's `query` port. */
export const SESSION_PARAM = 'session';

/** The close code a program sends to say the conversation is over, not
 *  just this connection: no reconnect follows it. One of the codes the
 *  WebSocket standard leaves to applications (4000 to 4999), because a
 *  run that simply ends closes with 1000, and that ends only its own
 *  connection. */
export const CONVERSATION_OVER = 4000;

/** How long a connection has to stay open before the next drop waits the
 *  shortest time again. A program that accepts and at once fails would
 *  otherwise be called again at the shortest wait for ever. */
export const SETTLED_MS = 10_000;

export interface LiveSocketOptions {
	/** The route's address, `http(s)://.../connect/<tenant>/<project id>/<path>`. */
	url: string;
	/** The conversation this is, kept across reconnects. A fresh one is
	 *  made when absent; pass a stored one to resume a conversation after
	 *  the page reloads. */
	session?: string;
	/** Headers proving who calls (`Weft-Instance-Token`, `X-Api-Key`). A
	 *  browser cannot put headers on a socket's opening request, so with
	 *  these the socket opens in two steps: a plain `GET` carrying them
	 *  answers the address to open the socket at. Without them it opens at
	 *  `url` itself. */
	headers?: Record<string, string>;
	onMessage(data: string): void;
	/** A connection opened (the first, or a reconnect). */
	onOpen?(): void;
	/** A connection closed, or could not be opened, and another is coming
	 *  in `retryInMs`. A browser says nothing of why a socket did not open,
	 *  so `reason` then names the address that was tried. */
	onDrop?(drop: { code: number; reason: string; retryInMs: number }): void;
	/** The conversation ended: the program closed it with
	 *  [`CONVERSATION_OVER`], the route refused this caller (`status` is
	 *  its answer), the address cannot be opened from this page at all
	 *  (`url` is no address, or the browser refuses a socket there, as it
	 *  does for a plain `ws://` address on an `https` page), or `close()`
	 *  was called. Nothing reconnects after this. */
	onEnd?(end: { code: number; reason: string; status?: number }): void;
	/** Waits between reconnects, doubling from the first to the longest. */
	retry?: { firstMs: number; longestMs: number };
	/** Defaults to the global `fetch` and `WebSocket`. */
	fetcher?: typeof fetch;
	WebSocketImpl?: typeof WebSocket;
}

export interface LiveSocket {
	/** Sent now when connected, or as soon as the next connection opens.
	 *  Throws once the conversation has ended. */
	send(data: string): void;
	/** End the conversation from this side. */
	close(): void;
	readonly session: string;
}

/** Asking again gets the same answer: the route refused the caller itself
 *  (a revoked token, a route that is gone; `status` is its answer), or `url`
 *  is no address. */
class Refused extends Error {
	constructor(
		message: string,
		readonly status?: number,
	) {
		super(message);
	}
}

export function openLiveSocket(options: LiveSocketOptions): LiveSocket {
	const fetcher = options.fetcher ?? ((...args) => fetch(...args));
	const Ws = options.WebSocketImpl ?? WebSocket;
	const retry = options.retry ?? { firstMs: 500, longestMs: 15_000 };
	const session = options.session ?? crypto.randomUUID();
	const pending: string[] = [];
	let socket: WebSocket | null = null;
	let wait = retry.firstMs;
	let ended = false;
	let timer: ReturnType<typeof setTimeout> | null = null;

	const end = (code: number, reason: string, status?: number) => {
		if (ended) return;
		ended = true;
		if (timer !== null) clearTimeout(timer);
		pending.length = 0;
		options.onEnd?.({ code, reason, status });
	};

	const again = (code: number, reason: string) => {
		if (ended) return;
		const retryInMs = wait;
		wait = Math.min(wait * 2, retry.longestMs);
		options.onDrop?.({ code, reason, retryInMs });
		timer = setTimeout(connect, retryInMs);
	};

	async function connect(): Promise<void> {
		timer = null;
		let address: string;
		try {
			address = await socketAddress(options.url, session, options.headers, fetcher);
		} catch (e) {
			if (e instanceof Refused) end(0, e.message, e.status);
			else again(0, e instanceof Error ? e.message : String(e));
			return;
		}
		if (ended) return;
		let opened: WebSocket;
		try {
			opened = new Ws(address);
		} catch (e) {
			// The constructor throws only for an address the page may not open
			// at all, which no later try changes.
			end(0, `the browser refused to open a socket at ${address}: ${e instanceof Error ? e.message : String(e)}${insecureHint(address)}`);
			return;
		}
		socket = opened;
		let openedAt = 0;
		opened.onopen = () => {
			openedAt = Date.now();
			options.onOpen?.();
			for (const data of pending.splice(0)) opened.send(data);
		};
		opened.onmessage = (event) => options.onMessage(String(event.data));
		opened.onclose = (event) => {
			socket = null;
			if (event.code === CONVERSATION_OVER) {
				end(event.code, event.reason);
				return;
			}
			if (openedAt > 0 && Date.now() - openedAt >= SETTLED_MS) wait = retry.firstMs;
			again(event.code, event.reason || (openedAt === 0 ? `the socket at ${address} could not be opened` : ''));
		};
	}

	void connect();
	return {
		session,
		send(data) {
			if (ended) throw new Error('this conversation has ended; open a new socket to start another');
			if (socket !== null && socket.readyState === Ws.OPEN) socket.send(data);
			else pending.push(data);
		},
		close() {
			const open = socket;
			end(CONVERSATION_OVER, 'closed by this side');
			open?.close(CONVERSATION_OVER);
		},
	};
}

/** Where to open one connection: `url` itself with the session on it, or,
 *  with `headers`, the address a plain `GET` carrying them answers. A 4xx
 *  answer is the route refusing this caller ([`Refused`]), but for the two
 *  that mean "not now"; anything else that fails is worth asking again.
 *  SYNC: the ticket answer's shape <-> crates/weft-engine/src/door/mod.rs (the ticket answer) */
async function socketAddress(
	url: string,
	session: string,
	headers: Record<string, string> | undefined,
	fetcher: typeof fetch,
): Promise<string> {
	let withSession: URL;
	try {
		withSession = new URL(url);
	} catch {
		throw new Refused(`'${url}' is not an address a socket can open at; it has to be the route's whole address (https://.../connect/<tenant>/<project id>/<path>)`);
	}
	withSession.searchParams.set(SESSION_PARAM, session);
	const plain = withSession.protocol === 'http:' || withSession.protocol === 'ws:';
	if (!plain && withSession.protocol !== 'https:' && withSession.protocol !== 'wss:') {
		throw new Refused(`'${url}' is not an address a socket can open at: it starts with http://, https://, ws:// or wss://`);
	}
	// Refused here, before anything is asked: the browser would refuse the
	// socket in its constructor, and the `GET` below with a bare TypeError
	// that reads like a network that is down.
	if (plain && pageIsSecure() && !isLoopback(withSession.hostname)) {
		throw new Refused(`${url} cannot be reached from this page${INSECURE_HINT}`);
	}
	if (!headers || Object.keys(headers).length === 0) return asSocketUrl(withSession.toString());
	if (withSession.protocol === 'ws:' || withSession.protocol === 'wss:') {
		throw new Refused(
			`with \`headers\`, the socket's address is first asked for with a plain GET, which ${url} cannot take: give the route's http(s) address`,
		);
	}
	const answer = await fetcher(withSession.toString(), { method: 'GET', headers });
	// 408 and 429 say "not now" (a slow request, a rate limit), not "not you".
	if (answer.status >= 400 && answer.status < 500 && answer.status !== 408 && answer.status !== 429) {
		throw new Refused(`the route refused this caller (${answer.status}): ${await answer.text()}`, answer.status);
	}
	if (!answer.ok) throw new Error(`the route answered ${answer.status}: ${await answer.text()}`);
	const ticket = (await answer.json()) as { url?: unknown };
	if (typeof ticket.url !== 'string') throw new Error('the route answered no socket address');
	return asSocketUrl(ticket.url);
}

const INSECURE_HINT =
	'. This page is served over https, and a browser opens only a secure address from one: give the route an https address';

function pageIsSecure(): boolean {
	return (globalThis as { location?: { protocol?: string } }).location?.protocol === 'https:';
}

/** This machine itself, which a browser lets an `https` page reach
 *  without TLS. */
function isLoopback(hostname: string): boolean {
	return hostname === 'localhost' || hostname.endsWith('.localhost') || /^127(\.\d+){3}$/.test(hostname) || hostname === '[::1]';
}

/** What to change when a page served over `https` was given a plain
 *  `ws://` address, which a browser refuses to open from it. */
function insecureHint(address: string): string {
	return pageIsSecure() && address.startsWith('ws://') ? INSECURE_HINT : '';
}

function asSocketUrl(url: string): string {
	return url.replace(/^http(s?):\/\//, 'ws$1://');
}
