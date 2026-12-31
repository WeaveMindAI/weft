import { afterEach, describe, expect, it, vi } from 'vitest';
import { FAILURE_MESSAGE_WAIT_MS, LARGEST_PART_BYTES, RUN_ID_HEADER, weftPassThrough, weftProgramPassThrough, type FailedCall, type PlainFailure } from './passthrough';

/** A dispatcher that records what reached it and echoes the body back. */
function fakeDispatcher(answer: (req: Request) => Response | Promise<Response> = () => new Response('ok')) {
	const seen: Request[] = [];
	const fetcher = (async (url: string, init: RequestInit) => {
		const req = new Request(url, init);
		seen.push(req.clone());
		return answer(req);
	}) as unknown as typeof fetch;
	return { fetcher, seen };
}

const site = 'https://site.example/weft';

describe('the pass-through', () => {
	it("forwards an instance door call with the instance's token and the query", async () => {
		const { fetcher, seen } = fakeDispatcher(() => new Response('[]', { headers: { 'content-type': 'application/json' } }));
		const pass = weftPassThrough({ dispatcher: 'http://127.0.0.1:14111/', fetcher });
		const res = await pass(
			new Request(`${site}/instance/connections?service=slack`, {
				headers: { Authorization: 'Bearer wft-m', Cookie: 'session=secret', 'Weft-Instance': 'someone-else' },
			}),
			'instance/connections',
		);
		expect(res.status).toBe(200);
		expect(res.headers.get('content-type')).toBe('application/json');
		expect(await res.text()).toBe('[]');
		expect(seen[0].url).toBe('http://127.0.0.1:14111/instance/connections?service=slack');
		expect(seen[0].headers.get('authorization')).toBe('Bearer wft-m');
		// The site's cookies and the server-only instance header stay behind.
		expect(seen[0].headers.get('cookie')).toBeNull();
		expect(seen[0].headers.get('weft-instance')).toBeNull();
		// The dispatcher learns the address the browser used, mount included.
		expect(seen[0].headers.get('x-forwarded-host')).toBe('site.example');
		expect(seen[0].headers.get('x-forwarded-proto')).toBe('https');
		expect(seen[0].headers.get('x-weft-forwarded-proto')).toBe('https');
		expect(seen[0].headers.get('x-forwarded-prefix')).toBe('/weft');
	});

	it("builds the forwarded address from the site's request, never from the browser's headers", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		await pass(
			new Request('http://127.0.0.1:5173/instance/fields', {
				headers: { 'X-Forwarded-Host': 'evil.example', 'X-Forwarded-Prefix': '/elsewhere' },
			}),
			'instance/fields',
		);
		expect(seen[0].headers.get('x-forwarded-host')).toBe('127.0.0.1:5173');
		expect(seen[0].headers.get('x-forwarded-proto')).toBe('http');
		// Mounted at the root: no prefix.
		expect(seen[0].headers.get('x-forwarded-prefix')).toBe('');
	});

	it("hands a door's redirect back with where it points", async () => {
		const { fetcher } = fakeDispatcher(
			() => new Response(null, { status: 303, headers: { location: 'https://site.example/weft/access/picker/st' } }),
		);
		const res = await weftPassThrough({ dispatcher: 'http://d', fetcher })(
			new Request(`${site}/signal/tok`),
			'signal/tok',
		);
		expect(res.status).toBe(303);
		expect(res.headers.get('location')).toBe('https://site.example/weft/access/picker/st');
	});

	it("reaches a field's chooser page and the result it posts, and nothing else under access", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		expect((await pass(new Request(`${site}/access/picker/st`), 'access/picker/st')).status).toBe(200);
		expect(
			(await pass(new Request(`${site}/access/picker/st/result`, { method: 'POST', body: '{}' }), 'access/picker/st/result')).status,
		).toBe(200);
		expect(seen.map((r) => r.url)).toEqual(['http://d/access/picker/st', 'http://d/access/picker/st/result']);
		for (const path of ['access/picker/begin', 'access/grants', 'access/picker', 'access/picker/st/other', 'access/picker/st/result/x']) {
			expect((await pass(new Request(`${site}/${path}`, { method: 'POST' }), path)).status).toBe(404);
		}
		expect(seen).toHaveLength(2);
	});

	it('streams a body through and keeps the status the dispatcher answered', async () => {
		const { fetcher, seen } = fakeDispatcher(async (req) => new Response(await req.text(), { status: 409 }));
		const pass = weftPassThrough({ dispatcher: () => 'http://d', fetcher });
		const res = await pass(
			new Request(`${site}/signal/tok/skip`, { method: 'POST', body: '{"a":1}', headers: { 'content-type': 'application/json' } }),
			'signal/tok/skip',
		);
		expect(res.status).toBe(409);
		expect(await res.text()).toBe('{"a":1}');
		expect(seen[0].method).toBe('POST');
		expect(seen[0].headers.get('content-type')).toBe('application/json');
	});

	it("calls a program's live route with the instance's token, streaming its body", async () => {
		let init: RequestInit | undefined;
		const fetcher = (async (url: string, given: RequestInit) => {
			init = given;
			return new Response('{"reply":"hi"}', { headers: { 'content-type': 'application/json' } });
		}) as unknown as typeof fetch;
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		const res = await pass(
			new Request(`${site}/connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/bot/ask`, {
				method: 'POST',
				body: '{"text":"hello"}',
				headers: { 'Weft-Instance-Token': 'wft-m', 'content-type': 'application/json' },
			}),
			'connect/local/2c65676f-ac18-496c-8e61-2d4a170d2f00/bot/ask',
		);
		expect(await res.text()).toBe('{"reply":"hi"}');
		// The dispatcher answers a route call in the one request, so its
		// body streams on as every door's does.
		expect(init?.redirect).toBe('manual');
		expect(await new Response(init?.body as ReadableStream).text()).toBe('{"text":"hello"}');
		expect(new Headers(init?.headers).get('weft-instance-token')).toBe('wft-m');
	});

	it("hands back which run answered, on a failure and on a success", async () => {
		const runId = '7f3c0d2e-0000-4000-8000-000000000001';
		const failure: PlainFailure = { error: 'Something went wrong', runId };
		for (const [status, body] of [
			[500, JSON.stringify(failure)],
			[200, '{"reply":"hi"}'],
		] as const) {
			const { fetcher } = fakeDispatcher(
				() => new Response(body, { status, headers: { 'content-type': 'application/json', [RUN_ID_HEADER]: runId } }),
			);
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
			const res = await pass(new Request(`${site}/connect/local/p/bot/ask`, { method: 'POST', body: '{}' }), 'connect/local/p/bot/ask');
			expect(res.status).toBe(status);
			expect(res.headers.get(RUN_ID_HEADER)).toBe(runId);
			expect(await res.text()).toBe(body);
		}
	});

	describe("the site's own words for a failed run", () => {
		const runId = '7f3c0d2e-0000-4000-8000-000000000001';
		const path = 'connect/local/p/bot/ask';
		const plain = JSON.stringify({ error: 'Something went wrong', runId } satisfies PlainFailure);

		/** Weft's plain failure, with whatever one case changes about it. */
		function answered(over: { status?: number; type?: string; run?: string | null; body?: BodyInit } = {}): Response {
			const run = over.run === undefined ? runId : over.run;
			const body = over.body ?? plain;
			return new Response(body, {
				status: over.status ?? 500,
				headers: {
					'content-type': over.type ?? 'application/json',
					...(run === null ? {} : { [RUN_ID_HEADER]: run }),
					...(typeof body === 'string' ? { 'content-length': String(new TextEncoder().encode(body).length) } : {}),
				},
			});
		}

		/** One call through a pass-through whose dispatcher answers `answer`,
		 *  with the failures its `failureMessage` was asked about. */
		async function call(answer: Response, message: (failed: FailedCall) => string | Promise<string> = () => 'Pardon') {
			const asked: FailedCall[] = [];
			const pass = weftPassThrough({
				dispatcher: 'http://d',
				fetcher: fakeDispatcher(() => answer).fetcher,
				failureMessage: (failed) => {
					asked.push(failed);
					return message(failed);
				},
			});
			const request = new Request(`${site}/${path}`, { method: 'POST', body: '{}', headers: { 'accept-language': 'fr' } });
			return { res: await pass(request, path), asked };
		}

		/** A body arriving in these pieces. */
		function pieces(...texts: string[]): ReadableStream<Uint8Array> {
			const left = texts.map((text) => new TextEncoder().encode(text));
			return new ReadableStream({
				pull(out) {
					const next = left.shift();
					if (next) out.enqueue(next);
					else out.close();
				},
			});
		}

		afterEach(() => vi.restoreAllMocks());

		it('replaces the sentence alone, on every status a failed run answers', async () => {
			for (const status of [500, 503, 504]) {
				const { res, asked } = await call(answered({ status }), async ({ request }) =>
					request.headers.get('accept-language') === 'fr' ? 'Désolé, réessayez plus tard' : 'Sorry',
				);
				expect(res.status).toBe(status);
				expect(res.headers.get(RUN_ID_HEADER)).toBe(runId);
				expect(res.headers.get('content-type')).toBe('application/json');
				const body = await res.text();
				expect(JSON.parse(body)).toEqual({ error: 'Désolé, réessayez plus tard', runId });
				expect(res.headers.get('content-length')).toBe(String(new TextEncoder().encode(body).length));
				expect(asked).toMatchObject([{ runId, status, path }]);
			}
		});

		it('knows the failure however its bytes are cut', async () => {
			const { res } = await call(answered({ body: pieces(plain.slice(0, 5), plain.slice(5, 40), plain.slice(40)) }));
			expect(await res.json()).toEqual({ error: 'Pardon', runId });
		});

		it('leaves every answer that is not that failure as it came', async () => {
			const other = '7f3c0d2e-0000-4000-8000-000000000002';
			for (const over of [
				{ status: 200 },
				{ status: 502 },
				{ type: 'text/plain; charset=utf-8' },
				// A refusal, or a stored file: no run answered.
				{ run: null },
				// A program handing on the failure of another run it called.
				{ run: other },
				{ body: '{"error":"Out of stock"}' },
				{ body: '' },
				{ body: plain.slice(0, -1) },
				{ body: `${plain}\n` },
				{ body: JSON.stringify({ error: 'Something went wrong', runId, status: 500 }) },
			]) {
				const { res, asked } = await call(answered(over));
				expect(asked, JSON.stringify(over)).toEqual([]);
				expect(res.status).toBe(over.status ?? 500);
				expect(await res.text()).toBe(over.body ?? plain);
			}
		});

		it("streams a program's own error on from its first piece, and lets go of it when the visitor leaves", async () => {
			let feed!: ReadableStreamDefaultController<Uint8Array>;
			let left = false;
			const body = new ReadableStream<Uint8Array>({
				start: (c) => void (feed = c),
				cancel: () => void (left = true),
			});
			feed.enqueue(new TextEncoder().encode('{"error":"Some'));
			feed.enqueue(new TextEncoder().encode(' stock is gone"'));
			// Nothing ended the body, and its answer is already here.
			const { res, asked } = await call(answered({ body }));
			const reader = res.body!.getReader();
			const text = async () => new TextDecoder().decode((await reader.read()).value);
			expect(await text()).toBe('{"error":"Some');
			expect(await text()).toBe(' stock is gone"');
			feed.enqueue(new TextEncoder().encode('}'));
			expect(await text()).toBe('}');
			await reader.cancel();
			expect(left).toBe(true);
			expect(asked).toEqual([]);
		});

		it('hands on a body that breaks off, broken off', async () => {
			let sent = false;
			const body = new ReadableStream<Uint8Array>({
				pull(out) {
					if (sent) out.error(new Error('the connection dropped'));
					else out.enqueue(new TextEncoder().encode(plain.slice(0, 10)));
					sent = true;
				},
			});
			const { res, asked } = await call(answered({ body }));
			const reader = res.body!.getReader();
			expect(new TextDecoder().decode((await reader.read()).value)).toBe(plain.slice(0, 10));
			await expect(reader.read()).rejects.toThrow('the connection dropped');
			expect(asked).toEqual([]);
		});

		it("passes a stream's failure on untouched: its status already went out", async () => {
			const body = `{"token":"a"}\n\n${JSON.stringify({ error: 'Something went wrong', runId, status: 500 })}\n`;
			const { res, asked } = await call(answered({ status: 200, type: 'application/x-ndjson', body }));
			expect(await res.text()).toBe(body);
			expect(asked).toEqual([]);
		});

		it("gives weft's own answer after 10 seconds of a sentence that never comes", async () => {
			vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
			try {
				const log = vi.spyOn(console, 'error').mockImplementation(() => {});
				let settled = false;
				let ask!: () => void;
				const asked = new Promise<void>((resolve) => (ask = resolve));
				const answer = call(answered(), () => {
					ask();
					return new Promise<string>(() => {});
				}).finally(() => (settled = true));
				await asked;
				await vi.advanceTimersByTimeAsync(FAILURE_MESSAGE_WAIT_MS - 1);
				expect(settled).toBe(false);
				await vi.advanceTimersByTimeAsync(1);
				const { res } = await answer;
				expect(res.status).toBe(500);
				expect(await res.text()).toBe(plain);
				expect(log.mock.calls).toEqual([[expect.stringContaining('had not returned after 10 seconds')]]);
				// A sentence that came in time leaves no clock running.
				await call(answered());
				expect(vi.getTimerCount()).toBe(0);
			} finally {
				vi.useRealTimers();
			}
		});

		it("falls back on weft's own answer, saying why in the log, when the site gives no sentence", async () => {
			const log = vi.spyOn(console, 'error').mockImplementation(() => {});
			for (const [message, why] of [
				[() => { throw new Error('no translations loaded'); }, 'no translations loaded'],
				[() => Promise.reject(new Error('the database is away')), 'the database is away'],
				[() => undefined as unknown as string, 'it returned no text'],
				[() => ' ', 'it returned no text'],
			] as const) {
				const { res } = await call(answered(), message);
				expect(res.status).toBe(500);
				expect(await res.text()).toBe(plain);
				expect(log).toHaveBeenCalledTimes(1);
				expect(log.mock.calls[0][0]).toContain(why);
				expect(log.mock.calls[0][0]).toContain(runId);
				log.mockClear();
			}
		});
	});

	it('reaches the display doors, keeping each segment one segment', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		await pass(new Request(`${site}/signal-token/displays/p/test.whatsapp`), 'signal-token/displays/p/test.whatsapp');
		expect(seen[0].url).toBe('http://d/signal-token/displays/p/test.whatsapp');
	});

	it("passes a stored file's link byte for byte, so its signature still matches", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		// A weft key is segments of [A-Za-z0-9._-] joined by '/', which
		// re-encoding each segment leaves as it was; the query carries the
		// signature with its escapes, and must reach the store unchanged.
		const key = 'runtime/local/project/0b6e8c1a-2f3d-4c5e-9a7b-1c2d3e4f5a6b/7f3e2a10-1b2c-4d5e-8f9a-0b1c2d3e4f5a';
		const query =
			'?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=weft%2F20261019%2Fus-east-1%2Fs3%2Faws4_request' +
			'&X-Amz-Date=20261019T101500Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host' +
			'&X-Amz-Signature=3f1c%2B0a&response-content-disposition=inline%3B%20filename%3D%22a%20b.png%22&x-id=GetObject';
		for (const name of ['a.B_c-9', 'with.many.dots', '_', '-']) {
			const path = `files/${key}/${name}`;
			await pass(new Request(`${site}/${path}${query}`), path);
		}
		expect(seen.map((r) => r.url)).toEqual(
			['a.B_c-9', 'with.many.dots', '_', '-'].map((name) => `http://d/files/${key}/${name}${query}`),
		);
	});

	it("asks the store for what a file read needs, and hands back what it answered", async () => {
		const answered = {
			'content-range': 'bytes 0-99/1000',
			'accept-ranges': 'bytes',
			etag: '"abc"',
			'last-modified': 'Mon, 19 Oct 2026 10:15:00 GMT',
			'x-content-type-options': 'nosniff',
		};
		const { fetcher, seen } = fakeDispatcher(() => new Response('x'.repeat(100), { status: 206, headers: answered }));
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		const asked = {
			range: 'bytes=0-99',
			'if-range': '"abc"',
			'if-none-match': '"old"',
			'if-modified-since': 'Sun, 18 Oct 2026 10:15:00 GMT',
		};
		const res = await pass(new Request(`${site}/files/runtime/t/f?sig=1`, { headers: asked }), 'files/runtime/t/f');
		expect(res.status).toBe(206);
		for (const [name, value] of Object.entries(asked)) expect(seen[0].headers.get(name)).toBe(value);
		for (const [name, value] of Object.entries(answered)) expect(res.headers.get(name)).toBe(value);
	});

	it("sends a part of an upload with its exact length, never chunked", async () => {
		let init: RequestInit | undefined;
		const fetcher = (async (_url: string, given: RequestInit) => {
			init = given;
			return new Response(null, { status: 200, headers: { etag: '"part-1"' } });
		}) as unknown as typeof fetch;
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		const part = new Uint8Array(1234).fill(7);
		const res = await pass(
			new Request(`${site}/files/runtime/t/upload?partNumber=1&sig=1`, {
				method: 'PUT',
				headers: { 'content-length': '1234' },
				body: new ReadableStream({
					start(c) {
						c.enqueue(part.subarray(0, 1000));
						c.enqueue(part.subarray(1000));
						c.close();
					},
				}),
				duplex: 'half',
			} as RequestInit),
			'files/runtime/t/upload',
		);
		expect(res.headers.get('etag')).toBe('"part-1"');
		// A whole body (not a stream), so fetch sends `Content-Length: 1234`.
		expect(init?.body).toBeInstanceOf(Blob);
		expect((init?.body as Blob).size).toBe(1234);
		expect((init as { duplex?: string }).duplex).toBeUndefined();
	});

	it("a part leaves through the real fetch with its Content-Length, unchunked and whole", async () => {
		const { createServer } = await import('node:http');
		const got: { length?: string; chunked?: string; body: Buffer[] } = { body: [] };
		const server = createServer((req, res) => {
			got.length = req.headers['content-length'];
			got.chunked = req.headers['transfer-encoding'];
			req.on('data', (chunk: Buffer) => got.body.push(chunk));
			req.on('end', () => res.writeHead(200, { etag: '"part-1"' }).end());
		});
		await new Promise<void>((up) => server.listen(0, '127.0.0.1', up));
		try {
			const { port } = server.address() as { port: number };
			const pass = weftPassThrough({ dispatcher: `http://127.0.0.1:${port}` });
			const part = new Uint8Array(200_000).map((_, i) => i % 251);
			const res = await pass(
				new Request(`${site}/files/runtime/t/upload?partNumber=1&sig=1`, {
					method: 'PUT',
					headers: { 'content-length': String(part.byteLength) },
					body: new ReadableStream({
						start(c) {
							c.enqueue(part.subarray(0, 70_000));
							c.enqueue(part.subarray(70_000));
							c.close();
						},
					}),
					duplex: 'half',
				} as RequestInit),
				'files/runtime/t/upload',
			);
			expect(res.status).toBe(200);
			expect(got.length).toBe('200000');
			expect(got.chunked).toBeUndefined();
			expect(Buffer.concat(got.body).equals(Buffer.from(part))).toBe(true);
		} finally {
			await new Promise((down) => server.close(down));
		}
	});

	it('refuses a part with no length, or a length past the largest part, before reading it', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		let pulled = false;
		const untouched = () =>
			// No high-water mark: the stream is pulled only when read.
			new ReadableStream(
				{
					pull() {
						pulled = true;
					},
				},
				{ highWaterMark: 0 },
			);
		const put = (headers: Record<string, string>) =>
			pass(
				new Request(`${site}/files/runtime/t/upload?partNumber=1`, { method: 'PUT', headers, body: untouched(), duplex: 'half' } as RequestInit),
				'files/runtime/t/upload',
			);
		expect((await put({})).status).toBe(411);
		const tooBig = await put({ 'content-length': String(LARGEST_PART_BYTES + 1) });
		expect(tooBig.status).toBe(413);
		expect(await tooBig.text()).toContain(`at most ${LARGEST_PART_BYTES} bytes`);
		expect(pulled).toBe(false);
		expect(seen).toHaveLength(0);
	});

	it('stops reading a part that carries more than it said', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		let sent = 0;
		const res = await pass(
			new Request(`${site}/files/runtime/t/upload?partNumber=1`, {
				method: 'PUT',
				headers: { 'content-length': '10' },
				// Endless: only stopping reading ends this test.
				body: new ReadableStream({
					pull(c) {
						sent++;
						c.enqueue(new Uint8Array(4));
					},
				}),
				duplex: 'half',
			} as RequestInit),
			'files/runtime/t/upload',
		);
		expect(res.status).toBe(413);
		expect(sent).toBeLessThan(5);
		expect(seen).toHaveLength(0);
	});

	describe('what it holds of upload parts', () => {
		const partRequest = (stated: number, body: BodyInit) =>
			new Request(`${site}/files/runtime/t/upload?partNumber=1`, {
				method: 'PUT',
				headers: { 'content-length': String(stated) },
				body,
				duplex: 'half',
			} as RequestInit);
		const bytes = (n: number) => new Uint8Array(n).fill(7);
		/** A dispatcher that keeps every part it is sent until `release` is called. */
		function slowDispatcher() {
			const waiting: (() => void)[] = [];
			const sizes: number[] = [];
			const fetcher = (async (_url: string, init: RequestInit) => {
				sizes.push((init.body as Blob).size);
				await new Promise<void>((done) => waiting.push(done));
				return new Response(null, { status: 200 });
			}) as unknown as typeof fetch;
			return { fetcher, sizes, release: () => waiting.splice(0).forEach((done) => done()) };
		}
		/** Let every part in flight reach the dispatcher or its refusal. */
		const settle = () => new Promise((done) => setTimeout(done, 0));

		it('counts the bytes that arrive, never the length a caller states', async () => {
			const { fetcher, sizes, release } = slowDispatcher();
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 100 });
			// Two parts each stating 80 of the 100 bytes allowed, each carrying 10:
			// a stated length reserves nothing, so both are held together.
			const both = [pass(partRequest(80, bytes(10)), 'files/runtime/t/upload'), pass(partRequest(80, bytes(10)), 'files/runtime/t/upload')];
			await settle();
			expect(sizes).toEqual([10, 10]);
			release();
			expect((await Promise.all(both)).map((r) => r.status)).toEqual([200, 200]);
		});

		it('holds a part once, so two parts that together make the limit are held together', async () => {
			const { fetcher, sizes, release } = slowDispatcher();
			const KIB = 1024;
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 400 * KIB });
			const both = [1, 2].map(() => pass(partRequest(200 * KIB, bytes(200 * KIB)), 'files/runtime/t/upload'));
			await settle();
			expect(sizes).toEqual([200 * KIB, 200 * KIB]);
			release();
			expect((await Promise.all(both)).map((r) => r.status)).toEqual([200, 200]);
		});

		it('holds nothing of a part the server had no memory left to keep', async () => {
			const { fetcher } = fakeDispatcher();
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 100 });
			const Real = Blob;
			let failing = true;
			class Short extends Real {
				constructor(...args: ConstructorParameters<typeof Blob>) {
					if (failing) throw new RangeError('Array buffer allocation failed');
					super(...args);
				}
			}
			vi.stubGlobal('Blob', Short);
			try {
				for (let i = 0; i < 3; i++) {
					await expect(pass(partRequest(60, bytes(60)), 'files/runtime/t/upload')).rejects.toThrow('allocation failed');
				}
				failing = false;
				expect((await pass(partRequest(100, bytes(100)), 'files/runtime/t/upload')).status).toBe(200);
			} finally {
				vi.unstubAllGlobals();
			}
		});

		it('refuses a part past what it may hold over every call in flight, and takes it once there is room', async () => {
			const { fetcher, sizes, release } = slowDispatcher();
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 100 });
			const first = pass(partRequest(60, bytes(60)), 'files/runtime/t/upload');
			await settle();
			const second = await pass(partRequest(60, bytes(60)), 'files/runtime/t/upload');
			expect(second.status).toBe(503);
			expect(second.headers.get('retry-after')).toBe('1');
			expect(await second.text()).toContain('already holding the 100 bytes of upload parts it allows at once');
			expect(sizes).toEqual([60]);
			release();
			expect((await first).status).toBe(200);
			// The first went out and the refused one gave back what it had counted.
			const again = pass(partRequest(100, bytes(100)), 'files/runtime/t/upload');
			await settle();
			release();
			expect((await again).status).toBe(200);
			expect(sizes).toEqual([60, 100]);
		});

		it('refuses a part that alone states more than it may hold, before reading it, naming the setting', async () => {
			const { fetcher, seen } = fakeDispatcher();
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 100 });
			let pulled = false;
			const untouched = new ReadableStream({ pull() { pulled = true; } }, { highWaterMark: 0 });
			const res = await pass(partRequest(101, untouched), 'files/runtime/t/upload');
			expect(res.status).toBe(413);
			expect(await res.text()).toContain('at most 100 bytes of upload parts at once, and this part says 101');
			expect(pulled).toBe(false);
			expect(seen).toHaveLength(0);
		});

		it('holds a part no longer once its caller went away mid-part or the dispatcher did not answer', async () => {
			let down = true;
			const fetcher = (async () => {
				if (down) throw new Error('connect ECONNREFUSED');
				return new Response(null, { status: 200 });
			}) as unknown as typeof fetch;
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher, uploadMemoryBytes: 100 });
			const gone = new ReadableStream<Uint8Array>({
				start(c) {
					c.enqueue(bytes(90));
				},
				pull(c) {
					c.error(new Error('the caller hung up'));
				},
			});
			await expect(pass(partRequest(100, gone), 'files/runtime/t/upload')).rejects.toThrow('the caller hung up');
			expect((await pass(partRequest(100, bytes(100)), 'files/runtime/t/upload')).status).toBe(502);
			down = false;
			expect((await pass(partRequest(100, bytes(100)), 'files/runtime/t/upload')).status).toBe(200);
		});

		it('takes the largest part weft signs unless told to hold less', async () => {
			const { fetcher } = fakeDispatcher();
			// The stated length is the largest there is; what is held is the 3 bytes that came.
			const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
			expect((await pass(partRequest(LARGEST_PART_BYTES, bytes(3)), 'files/runtime/t/upload')).status).toBe(200);
		});

		it('refuses a setting that is no number of bytes', () => {
			expect(() => weftPassThrough({ dispatcher: 'http://d', uploadMemoryBytes: 0 })).toThrow('uploadMemoryBytes');
		});
	});

	it("passes a write's version check on to the store", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		await pass(
			new Request(`${site}/files/runtime/t/f?sig=1`, { method: 'PUT', headers: { 'content-length': '1', 'if-match': '"v1"' }, body: 'x' }),
			'files/runtime/t/f',
		);
		expect(seen[0].headers.get('if-match')).toBe('"v1"');
	});

	it('writes a key the way its link was signed, whatever it holds', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		// What the signer wrote (RFC 3986), and the decoded path a site's
		// router hands over for it.
		const signed = 'files/runtime/t/a%20b%2Bc%25d%C3%A9%E2%82%AC%28x%29%21%2A%27';
		const decoded = "files/runtime/t/a b+c%dé€(x)!*'";
		await pass(new Request(`${site}/${signed}?X-Amz-Signature=ab%2F`), decoded);
		expect(seen[0].url).toBe(`http://d/${signed}?X-Amz-Signature=ab%2F`);
	});

	it("passes an upload's steps, and nothing else under files", async () => {
		const { fetcher, seen } = fakeDispatcher(
			() => new Response('being completed', { status: 409, headers: { 'x-weft-completing': '1', 'x-weft-install': '1' } }),
		);
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		const res = await pass(
			new Request(`${site}/files/upload/begin`, { method: 'POST', body: '{"slot":"weft-upload:t"}', headers: { 'content-type': 'application/json' } }),
			'files/upload/begin',
		);
		// The "being completed, ask again" mark comes back with the answer.
		expect(res.headers.get('x-weft-completing')).toBe('1');
		// So does the mark that weft itself answered.
		expect(res.headers.get('x-weft-install')).toBe('1');
		expect(seen.map((r) => r.url)).toEqual(['http://d/files/upload/begin']);
		expect(await seen[0].text()).toBe('{"slot":"weft-upload:t"}');
		for (const [method, path] of [
			['GET', 'files/other'],
			['GET', 'files/upload/begin'],
			['POST', 'files/upload'],
			['POST', 'files/upload/begin/x'],
			['POST', 'files/runtime/t/f'],
			['DELETE', 'files/runtime/t/f'],
			['GET', 'files/runtime'],
		]) {
			const refused = await pass(new Request(`${site}/${path}`, { method, ...(method === 'POST' ? { body: '{}' } : {}) }), path);
			expect(refused.status, `${method} ${path}`).toBe(404);
			expect(await refused.text()).toContain('under /files/ only');
		}
		expect(seen).toHaveLength(1);
	});

	it('refuses anything outside the weft doors without calling the dispatcher', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		for (const path of ['projects/1/activate', '', 'instance/../projects', 'signal/./x', 'public/files/tok', 'files', 'files/runtime/../chunks/x']) {
			expect((await pass(new Request(`${site}/${path}`), path)).status).toBe(404);
		}
		expect(seen).toHaveLength(0);
	});

	it('says which setting is missing when the address is not set', async () => {
		const pass = weftPassThrough({ dispatcher: () => undefined, fetcher: fakeDispatcher().fetcher });
		const res = await pass(new Request(`${site}/instance/fields`), 'instance/fields');
		expect(res.status).toBe(500);
		expect(await res.text()).toContain('WEFT_DISPATCHER_URL');
	});

	it('answers 502 naming the address when the dispatcher does not answer', async () => {
		const fetcher = (async () => {
			throw new TypeError('fetch failed');
		}) as unknown as typeof fetch;
		const res = await weftPassThrough({ dispatcher: 'http://127.0.0.1:14111', fetcher })(
			new Request(`${site}/instance/fields`),
			'instance/fields',
		);
		expect(res.status).toBe(502);
		expect(await res.text()).toContain('http://127.0.0.1:14111');
	});

	it('names the cause beneath a failed fetch', async () => {
		const fetcher = (async () => {
			const refused = Object.assign(new Error('connect ECONNREFUSED 10.10.0.2:14113'), { code: 'ECONNREFUSED' });
			throw new TypeError('fetch failed', { cause: refused });
		}) as unknown as typeof fetch;
		const res = await weftPassThrough({ dispatcher: 'http://10.10.0.2:14113', fetcher })(
			new Request(`${site}/instance/fields`),
			'instance/fields',
		);
		expect(await res.text()).toContain('fetch failed: connect ECONNREFUSED 10.10.0.2:14113');
	});
});

describe('the program pass-through', () => {
	it('presents the connections key the server holds, never what the page sent', async () => {
		const { fetcher, seen } = fakeDispatcher(() => new Response('[]', { headers: { 'content-type': 'application/json' } }));
		const pass = weftProgramPassThrough({ dispatcher: 'http://d', connectionsKey: () => 'wft-key', fetcher });
		const res = await pass(
			new Request('https://site.example/weft-admin/program/connections', {
				headers: { Authorization: 'Bearer from-the-page', Cookie: 'admin=1' },
			}),
			'program/connections',
			{ admin: true },
		);
		expect(res.status).toBe(200);
		expect(seen[0].url).toBe('http://d/program/connections');
		expect(seen[0].headers.get('authorization')).toBe('Bearer wft-key');
		expect(seen[0].headers.get('cookie')).toBeNull();
		expect(seen[0].headers.get('x-forwarded-prefix')).toBe('/weft-admin');
	});

	it('passes the program door alone', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftProgramPassThrough({ dispatcher: 'http://d', connectionsKey: 'wft-key', fetcher });
		for (const path of ['instance/fields', 'signal-token/signals', 'program/../instance/fields']) {
			const res = await pass(new Request(`https://site.example/weft-admin/${path}`), path, { admin: true });
			expect(res.status).toBe(404);
		}
		expect(seen).toHaveLength(0);
	});

	it("passes nothing on when the site's admin check refuses the caller", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftProgramPassThrough({ dispatcher: 'http://d', connectionsKey: 'wft-key', fetcher });
		const call = () => new Request('https://site.example/weft-admin/program/connections', { method: 'POST', body: '{}' });
		const refused = await pass(call(), 'program/connections', { admin: false });
		expect(refused.status).toBe(403);
		expect(await refused.text()).toContain("the site's admin check refused this call");
		// A plain JavaScript site that leaves the check out is refused the same way.
		const unchecked = pass as unknown as (request: Request, path: string) => Promise<Response>;
		expect((await unchecked(call(), 'program/connections')).status).toBe(403);
		expect(seen).toHaveLength(0);
	});

	it("passes the call on once the site's admin check lets it through", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftProgramPassThrough({ dispatcher: 'http://d', connectionsKey: 'wft-key', fetcher });
		const res = await pass(new Request('https://site.example/weft-admin/program/connections'), 'program/connections', { admin: true });
		expect(res.status).toBe(200);
		expect(seen).toHaveLength(1);
		expect(seen[0].url).toBe('http://d/program/connections');
	});

	it('says so when the key is not set', async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftProgramPassThrough({ dispatcher: 'http://d', connectionsKey: () => undefined, fetcher });
		const res = await pass(new Request('https://site.example/weft-admin/program/connections'), 'program/connections', { admin: true });
		expect(res.status).toBe(500);
		expect(await res.text()).toContain('WEFT_CONNECTIONS_KEY');
		expect(seen).toHaveLength(0);
	});

	it("never passes the program door on a visitor's route", async () => {
		const { fetcher, seen } = fakeDispatcher();
		const pass = weftPassThrough({ dispatcher: 'http://d', fetcher });
		const res = await pass(new Request(`${site}/program/connections`), 'program/connections');
		expect(res.status).toBe(404);
		expect(seen).toHaveLength(0);
	});
});
