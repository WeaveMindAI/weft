import { describe, expect, it } from 'vitest';
import { failedRunIn } from './failure';

const runId = '7f3c0d2e-0000-4000-8000-000000000001';

describe('failedRunIn', () => {
	it('reads the run out of every shape weft says a failure in', () => {
		for (const said of [
			`{"error":"Something went wrong","runId":"${runId}"}`,
			`{"error":"Something went wrong","runId":"${runId}","status":504}`,
			`\n{"error":"Something went wrong","runId":"${runId}","status":500}\n`,
			`[error] Something went wrong (run ${runId})`,
			`Something went wrong (run ${runId})`,
		]) {
			expect(failedRunIn(said), said).toBe(runId);
		}
	});

	it("leaves everything a program or a browser says alone", () => {
		for (const said of [
			'',
			'null',
			'{"error":',
			'{"error":"Something went wrong"}',
			'{"error":"Something went wrong","runId":"soon"}',
			`{"error":"Out of stock","runId":"${runId}"}`,
			`{"error":"Something went wrong","runId":"${runId}","item":3}`,
			`{"error":"Something went wrong","runId":"${runId}","status":"late"}`,
			`Oh no. Something went wrong (run ${runId})`,
			`Something went wrong (run ${runId}), try again`,
			'Something went wrong',
			'the socket at wss://x could not be opened',
		]) {
			expect(failedRunIn(said), said).toBeNull();
		}
	});
});
