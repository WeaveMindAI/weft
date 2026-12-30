import { describe, expect, it } from 'vitest';
import { heaviestWeight, outputWeightMark, outputWeightNote } from './output-weight';

describe('outputWeightNote', () => {
	it('says what was kept of a cut output and how to get all of it', () => {
		expect(outputWeightNote('body', { bytes: 300 * 1024, cut: { keptBytes: 100 * 1024, keptEnd: false, declare: 'File' } }))
			.toBe('cut: 300 KB, of which the first 100 KB went on. Declare it `File` (`-> (body: File)`) to get all of it as a stored file');
		expect(outputWeightNote('log', { bytes: 150 * 1024, cut: { keptBytes: 91_000, keptEnd: true, items: { kept: 3, of: 5 } } }))
			.toContain('the last 3 of 5 items went on');
	});

	it('offers File only where it compiles', () => {
		const cut = { bytes: 300 * 1024, cut: { keptBytes: 100 * 1024, keptEnd: false } };
		expect(outputWeightNote('schema', cut)).toContain('Have the node send less');
		expect(outputWeightNote('_error', cut)).toContain("in the run's log");
	});

	it('says an output nothing read was left out', () => {
		const left = { bytes: 300 * 1024, leftOut: true };
		expect(outputWeightNote('row', left)).toBe('left out: 300 KB, more than a wire carries, with no safe place to cut. Nothing in this run read it');
		expect(outputWeightMark(left)).toBe('left out');
	});

	it('says an output only came close', () => {
		expect(outputWeightNote('body', { bytes: 90 * 1024 })).toBe('90 KB, close to the 100 KB a wire carries');
	});
});

describe('heaviestWeight', () => {
	const cut = (bytes: number) => ({ bytes, cut: { keptBytes: 100, keptEnd: false } });

	it('a cut wins over one that came close, then the heaviest', () => {
		const firings = [{ outputWeights: { a: { bytes: 100_000 } } }, {}, { outputWeights: { a: cut(200_000) } }, { outputWeights: { a: cut(300_000), b: { bytes: 90_000 } } }];
		expect(heaviestWeight(firings, 'a')).toEqual(cut(300_000));
		expect(heaviestWeight(firings, 'b')).toEqual({ bytes: 90_000 });
		expect(heaviestWeight(firings, 'c')).toBeUndefined();
		const left = { bytes: 400_000, leftOut: true };
		expect(heaviestWeight([{ outputWeights: { a: left } }, ...firings], 'a')).toEqual(cut(300_000));
		expect(heaviestWeight([{ outputWeights: { b: left } }, ...firings], 'b')).toEqual(left);
	});
});
