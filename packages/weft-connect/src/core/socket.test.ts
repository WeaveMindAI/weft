import { describe, expect, it, vi } from 'vitest';
import { CONVERSATION_OVER, SETTLED_MS, openLiveSocket } from './socket';

// A stand-in socket that records what it was opened at and sent, and lets
// the test open and close it.
class FakeSocket {
	static OPEN = 1;
	static made: FakeSocket[] = [];
	readyState = 0;
	sent: string[] = [];
	onopen: (() => void) | null = null;
	onmessage: ((e: { data: string }) => void) | null = null;
	onclose: ((e: { code: number; reason: string }) => void) | null = null;
	constructor(public url: string) {
		FakeSocket.made.push(this);
	}
	send(data: string) {
		this.sent.push(data);
	}
	close(code: number) {
		this.drop(code);
	}
	open() {
		this.readyState = FakeSocket.OPEN;
		this.onopen?.();
	}
	drop(code: number, reason = '') {
		this.readyState = 3;
		this.onclose?.({ code, reason });
	}
}

const flush = () => new Promise((r) => setTimeout(r, 0));

describe('openLiveSocket', () => {
	it('reconnects with the same session after a drop, and sends what waited', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		try {
			FakeSocket.made = [];
			const drops: number[] = [];
			const live = openLiveSocket({
				url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
				onMessage: () => {},
				onDrop: (d) => drops.push(d.retryInMs),
				retry: { firstMs: 100, longestMs: 400 },
				WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
			});
			await vi.waitFor(() => expect(FakeSocket.made.length).toBe(1));
			const first = FakeSocket.made[0];
			expect(first.url).toBe(`wss://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=${live.session}`);
			first.open();
			first.drop(1006);
			live.send('while away');
			await vi.advanceTimersByTimeAsync(100);
			await vi.waitFor(() => expect(FakeSocket.made.length).toBe(2));
			const second = FakeSocket.made[1];
			expect(second.url).toBe(first.url);
			second.open();
			expect(second.sent).toEqual(['while away']);
			expect(drops).toEqual([100]);
		} finally {
			vi.useRealTimers();
		}
	});

	it('stops when the program ends the conversation', async () => {
		FakeSocket.made = [];
		let ended = 0;
		openLiveSocket({
			url: 'http://127.0.0.1:14111/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
			session: 's1',
			onMessage: () => {},
			onEnd: (e) => (ended = e.code),
			WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
		});
		await vi.waitFor(() => expect(FakeSocket.made.length).toBe(1));
		expect(FakeSocket.made[0].url).toBe('ws://127.0.0.1:14111/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s1');
		FakeSocket.made[0].open();
		FakeSocket.made[0].drop(CONVERSATION_OVER);
		await flush();
		expect(ended).toBe(CONVERSATION_OVER);
		expect(FakeSocket.made.length).toBe(1);
	});

	it('ends when the route refuses the caller, and refuses a send afterwards', async () => {
		FakeSocket.made = [];
		let ended: { status?: number } | null = null;
		const fetcher = (async () => new Response('refused', { status: 401 })) as unknown as typeof fetch;
		const live = openLiveSocket({
			url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
			headers: { 'Weft-Instance-Token': 'revoked' },
			onMessage: () => {},
			onEnd: (e) => (ended = e),
			fetcher,
			WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
		});
		await vi.waitFor(() => expect(ended).not.toBeNull());
		expect(ended!.status).toBe(401);
		expect(FakeSocket.made.length).toBe(0);
		expect(() => live.send('late')).toThrow();
	});

	it('ends, saying why, when the browser refuses to open a socket at the address', async () => {
		// A browser's constructor throws for an address it will not open at all.
		class Forbidden {
			static OPEN = 1;
			constructor() {
				throw new Error('The URL is blocked by this page.');
			}
		}
		const ends: { reason: string }[] = [];
		const drops: unknown[] = [];
		const live = openLiveSocket({
			url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
			session: 's1',
			onMessage: () => {},
			onDrop: (d) => drops.push(d),
			onEnd: (e) => ends.push(e),
			WebSocketImpl: Forbidden as unknown as typeof WebSocket,
		});
		await vi.waitFor(() => expect(ends).toHaveLength(1));
		expect(ends[0].reason).toBe(
			'the browser refused to open a socket at wss://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s1: The URL is blocked by this page.',
		);
		// No later try changes it, so none is made, and nothing queues for one.
		expect(drops).toEqual([]);
		expect(() => live.send('late')).toThrow();
	});

	describe('on a page served over https', () => {
		const route = 'w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat';
		/** Open at `url` with `headers`, and say how it ended and what was asked. */
		async function opened(url: string, headers: Record<string, string> | undefined) {
			FakeSocket.made = [];
			const ends: { reason: string }[] = [];
			const drops: unknown[] = [];
			const asked: string[] = [];
			const fetcher = (async (at: string) => {
				asked.push(at);
				return new Response(JSON.stringify({ url: 'wss://w.example/ticket' }));
			}) as unknown as typeof fetch;
			vi.stubGlobal('location', { protocol: 'https:' });
			try {
				const live = openLiveSocket({
					url,
					session: 's1',
					headers,
					onMessage: () => {},
					onDrop: (d) => drops.push(d),
					onEnd: (e) => ends.push(e),
					fetcher,
					WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
				});
				await flush();
				await flush();
				const sockets = FakeSocket.made.map((made) => made.url);
				live.close();
				return { ends, drops, asked, sockets };
			} finally {
				vi.unstubAllGlobals();
			}
		}

		it('ends with the hint before asking anything, when given headers and an http address', async () => {
			const { ends, drops, asked, sockets } = await opened(`http://${route}`, { 'Weft-Instance-Token': 't' });
			expect(ends[0].reason).toContain(`http://${route} cannot be reached from this page`);
			expect(ends[0].reason).toContain('give the route an https address');
			expect(asked).toEqual([]);
			expect(sockets).toEqual([]);
			expect(drops).toEqual([]);
		});

		it('ends the same way without headers, before the browser is asked for a socket', async () => {
			const { ends, sockets } = await opened(`ws://${route}`, undefined);
			expect(ends[0].reason).toContain('give the route an https address');
			expect(sockets).toEqual([]);
		});

		it('ends when given headers and a socket address, which a GET cannot take', async () => {
			const { ends, drops, asked } = await opened(`wss://${route}`, { 'Weft-Instance-Token': 't' });
			expect(ends[0].reason).toContain("give the route's http(s) address");
			expect(asked).toEqual([]);
			expect(drops).toEqual([]);
		});

		it('still reaches this machine over http, which a browser allows', async () => {
			const local = 'http://localhost:14111/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat';
			const withHeaders = await opened(local, { 'Weft-Instance-Token': 't' });
			expect(withHeaders.asked).toEqual([`${local}?session=s1`]);
			expect(withHeaders.sockets).toEqual(['wss://w.example/ticket']);
			const bare = await opened(local.replace('localhost', '127.0.0.1'), undefined);
			expect(bare.sockets).toEqual([`${local.replace('localhost', '127.0.0.1').replace('http', 'ws')}?session=s1`]);
		});
	});

	it('ends, saying why, when the address is none', async () => {
		FakeSocket.made = [];
		const ends: { reason: string }[] = [];
		openLiveSocket({
			url: '/connect/local/chat',
			onMessage: () => {},
			onEnd: (e) => ends.push(e),
			WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
		});
		await vi.waitFor(() => expect(ends).toHaveLength(1));
		expect(ends[0].reason).toContain("'/connect/local/chat' is not an address a socket can open at");
		expect(FakeSocket.made).toHaveLength(0);
	});

	it('names the address when a connection closes without ever opening', async () => {
		FakeSocket.made = [];
		const drops: { code: number; reason: string }[] = [];
		const live = openLiveSocket({
			url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
			session: 's1',
			onMessage: () => {},
			onDrop: (d) => drops.push(d),
			retry: { firstMs: 1, longestMs: 1 },
			WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
		});
		await flush();
		// A browser closes a socket that never opened with 1006 and no reason.
		FakeSocket.made[0].drop(1006);
		expect(drops[0].reason).toBe(
			'the socket at wss://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s1 could not be opened',
		);
		// One that opened and then dropped keeps the reason it was given, even none.
		await vi.waitFor(() => expect(FakeSocket.made).toHaveLength(2));
		FakeSocket.made[1].open();
		FakeSocket.made[1].drop(1006);
		expect(drops[1].reason).toBe('');
		live.close();
	});

	it('keeps backing off while each connection drops at once, and starts over after one that lasted', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		try {
			FakeSocket.made = [];
			const drops: number[] = [];
			openLiveSocket({
				url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
				onMessage: () => {},
				onDrop: (d) => drops.push(d.retryInMs),
				retry: { firstMs: 100, longestMs: 1_000 },
				WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
			});
			for (let n = 1; n <= 3; n++) {
				await vi.waitFor(() => expect(FakeSocket.made.length).toBe(n));
				FakeSocket.made[n - 1].open();
				FakeSocket.made[n - 1].drop(1011);
				await vi.advanceTimersByTimeAsync(drops[drops.length - 1]);
			}
			expect(drops).toEqual([100, 200, 400]);
			// The fourth stays up past SETTLED_MS: its drop waits the first wait again.
			await vi.waitFor(() => expect(FakeSocket.made.length).toBe(4));
			FakeSocket.made[3].open();
			await vi.advanceTimersByTimeAsync(SETTLED_MS);
			FakeSocket.made[3].drop(1006);
			expect(drops).toEqual([100, 200, 400, 100]);
		} finally {
			vi.useRealTimers();
		}
	});

	it('with credentials, asks for the socket address first, carrying them', async () => {
		FakeSocket.made = [];
		const asked: { url: string; headers: HeadersInit | undefined }[] = [];
		const fetcher = (async (url: string, init?: RequestInit) => {
			asked.push({ url, headers: init?.headers });
			return new Response(JSON.stringify({ url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s2&wct=t', protocol: 'websocket' }));
		}) as unknown as typeof fetch;
		openLiveSocket({
			url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat',
			session: 's2',
			headers: { 'Weft-Instance-Token': 'wft-1' },
			onMessage: () => {},
			fetcher,
			WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
		});
		await vi.waitFor(() => expect(FakeSocket.made.length).toBe(1));
		expect(asked).toEqual([{ url: 'https://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s2', headers: { 'Weft-Instance-Token': 'wft-1' } }]);
		expect(FakeSocket.made[0].url).toBe('wss://w.example/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/chat?session=s2&wct=t');
	});
});
