import { describe, expect, it } from 'vitest';
import type { HostMessage } from '../protocol';
import { onMessage, setHostTransport, teardownTransport } from './host';

describe('messages the host sends as one', () => {
	it('reach every listener one by one, in order, within the task they came in', () => {
		let receive: (msg: HostMessage) => void = () => {};
		setHostTransport({
			post: () => {},
			subscribe: (r) => {
				receive = r;
				return () => {};
			},
		});
		const seen: string[] = [];
		const stop = onMessage((msg) => seen.push(msg.kind === 'runReset' || msg.kind === 'runTags' ? `${msg.kind}:${msg.runId}` : msg.kind));
		receive({
			kind: 'batch',
			messages: [
				{ kind: 'runReset', runId: 'r1' },
				{ kind: 'batch', messages: [{ kind: 'runTags', runId: 'r1', tags: ['a'] }] },
				{ kind: 'runCleared' },
			],
		});
		// All delivered before `receive` returned, and the wrapper itself to nobody.
		expect(seen).toEqual(['runReset:r1', 'runTags:r1', 'runCleared']);
		stop();
		teardownTransport();
	});
});
